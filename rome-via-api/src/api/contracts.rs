/// Contracts list: GET /api/v1/contracts?verified=all|yes|no&q=&cursor=&limit=
///
/// Behind `[features] contracts_list` (404 while off). Same order as `/addresses` (`tx_count DESC,
/// address ASC`) and the same signed keyset cursor, so a deep page costs what the first does.
///
/// - `no`:  today's `kind=contract` set of `/addresses`, minus the verified contracts.
/// - `yes`: every row of `contract_verification`, driven from that table, so a verified contract
///   with no `address_stats` row is listed with a zero count.
/// - `all`: both, so `yes` and `no` are subsets of it and `all` holds every `kind=contract` row.
use axum::{
    extract::{Query, State},
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use utoipa::ToSchema;

use crate::{
    api::{
        address_kind::intrinsic_kind_addresses,
        addresses::{escape_like, normalized_query, resolve_limit},
        models::Page,
    },
    cursor::AddressCursor,
    error::AppError,
    state::AppState,
};

/// Freshness of a cached page.
const CACHE_TTL_SECS: u64 = 60;

#[derive(Debug, Clone, Deserialize)]
pub struct ContractsQuery {
    /// Opaque token of the previous page's `nextCursor`.
    pub cursor: Option<String>,
    /// Items per page (default 50, max 100).
    pub limit: Option<i64>,
    /// `all` (default), `yes` or `no`.
    pub verified: Option<String>,
    /// Matches the address by prefix, and the label or verified name by substring.
    pub q: Option<String>,
}

/// One contract of the list.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ContractSummary {
    pub address: String,
    /// The label, else the verified contract name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub tx_count: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_seen: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label_detail: Option<String>,
    /// Arena app name (`[features] arena_app_names`); absent when off.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_name: Option<String>,
    pub verified: bool,
    /// `exact_match` or `match`; null when not verified.
    pub verified_match: Option<String>,
    pub verified_at: Option<String>,
    /// Compilation name from the verifier; null until its detail is read.
    pub verified_name: Option<String>,
    /// Compiler, e.g. `solc`.
    pub compiler: Option<String>,
    /// Compiler version without the commit suffix, e.g. `0.8.20`.
    pub compiler_version: Option<String>,
    /// Creator: the deployer of a direct deploy, or the factory that made the contract; null otherwise.
    pub creator: Option<String>,
    pub creation_tx: Option<String>,
    /// Block time of the creation tx (ISO-8601 UTC); null when `creationTx` is.
    pub created: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verified {
    All,
    Yes,
    No,
}

impl Verified {
    fn as_str(self) -> &'static str {
        match self {
            Verified::All => "all",
            Verified::Yes => "yes",
            Verified::No => "no",
        }
    }
}

/// A typo must not degrade to "all": absent is the only way to ask for everything.
fn parse_verified(raw: Option<&str>) -> Result<Verified, AppError> {
    match raw {
        None | Some("all") => Ok(Verified::All),
        Some("yes") => Ok(Verified::Yes),
        Some("no") => Ok(Verified::No),
        Some(v) => Err(AppError::BadRequest(format!(
            "verified must be one of [\"all\", \"yes\", \"no\"] (got {v:?})"
        ))),
    }
}

/// Where a page starts: the top, or after the row `(tx_count, address)`.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Start {
    Top,
    After { tx_count: i64, address: String },
}

/// Only a token this API signed for this chain is a position; numbers and anything else are a 400.
fn resolve_start(state: &AppState, raw: Option<&str>) -> Result<Start, AppError> {
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(Start::Top);
    };
    let cur: AddressCursor = crate::cursor::decode(raw, &state.cursor_secret)?;
    if cur.chain_id != state.chain_id {
        return Err(AppError::ChainNotSupported(format!(
            "cursor is for chain {} but this API serves {}",
            cur.chain_id, state.chain_id
        )));
    }
    Ok(Start::After {
        tx_count: cur.last_tx_count,
        address: cur.last_address,
    })
}

/// Own namespace. The position is the decoded, signature-checked cursor, so only real pages
/// get a key; the search term is lowercased (the match ignores case) and hashed.
fn cache_key(
    chain_id: i64,
    verified: Verified,
    q: Option<&str>,
    start: &Start,
    limit: i64,
) -> String {
    use sha2::{Digest, Sha256};
    let qh = q
        .map(|q| hex::encode(&Sha256::digest(q.to_lowercase().as_bytes())[..8]))
        .unwrap_or_else(|| "-".to_string());
    let at = match start {
        Start::Top => "top".to_string(),
        Start::After { tx_count, address } => format!("k{tx_count}.{address}"),
    };
    format!(
        "rome_via:contracts_list:{chain_id}:{}:{qh}:{at}:{limit}",
        verified.as_str()
    )
}

// $1 chain, $2 limit + 1, $3 address_kind_from_code, $4 intrinsic addresses, $5 search term,
// $6/$7 the keyset position (only in the SQL when there is one).
const SEARCH_VERIFIED: &str = "AND ($5::TEXT IS NULL
       OR v.address ILIKE $5 || '%' ESCAPE '\\'
       OR cl.display_label ILIKE '%' || $5 || '%' ESCAPE '\\'
       OR v.name ILIKE '%' || $5 || '%' ESCAPE '\\')";
const SEARCH_OTHER: &str = "AND ($5::TEXT IS NULL
       OR a.address ILIKE $5 || '%' ESCAPE '\\'
       OR cl.display_label ILIKE '%' || $5 || '%' ESCAPE '\\')";
const KEYSET_VERIFIED: &str =
    "AND (COALESCE(a.tx_count, 0) <= $6 AND (COALESCE(a.tx_count, 0) < $6 OR v.address > $7))";

/// The verified branch: driven from the verification table (a few hundred rows).
fn verified_branch(keyset: bool) -> String {
    format!(
        "SELECT v.address::TEXT AS address, COALESCE(a.tx_count, 0) AS tx_count
         FROM rome_via.contract_verification v
         LEFT JOIN rome_via.address_stats a ON a.chain_id = v.chain_id AND a.address = v.address
         LEFT JOIN rome_via.contract_labels cl ON cl.chain_id = v.chain_id AND cl.address = v.address
         WHERE v.chain_id = $1 {SEARCH_VERIFIED} {}
         ORDER BY COALESCE(a.tx_count, 0) DESC, v.address ASC
         LIMIT $2",
        if keyset { KEYSET_VERIFIED } else { "" }
    )
}

/// One scan of the not-verified branch: the `kind=contract` predicate of `/addresses` (with its
/// `address_kind_from_code` clause) in the keyset index order of `address_stats`, and one
/// primary-key probe on the verification table per candidate row.
fn other_scan(position: &str, order: &str) -> String {
    format!(
        "SELECT a.address::TEXT AS address, a.tx_count AS tx_count
         FROM rome_via.address_stats a
         LEFT JOIN rome_via.contract_labels cl ON cl.chain_id = $1 AND cl.address = a.address
         WHERE a.chain_id = $1 {position}
           AND (a.is_contract
                OR ($3::BOOLEAN AND COALESCE(cl.has_code, false) AND a.address <> ALL($4::TEXT[])))
           AND NOT EXISTS (SELECT 1 FROM rome_via.contract_verification v
                            WHERE v.chain_id = a.chain_id AND v.address = a.address)
           {SEARCH_OTHER}
         ORDER BY {order}
         LIMIT $2"
    )
}

/// The not-verified branch. After a position it is two scans: the rest of the position's own
/// `tx_count`, then the lower counts. `tx_count <= $6 AND (tx_count < $6 OR address > $7)` would
/// start the index scan at the top of the position's count and filter the addresses already
/// served one row at a time (measured: 383 000 rows removed for one page in the `tx_count = 1`
/// tail); an equality on `tx_count` gives `address > $7` a place in the index condition.
fn other_branch(keyset: bool) -> String {
    if !keyset {
        return other_scan("", "a.tx_count DESC, a.address ASC");
    }
    format!(
        "({}) UNION ALL ({}) ORDER BY tx_count DESC, address ASC LIMIT $2",
        other_scan("AND a.tx_count = $6 AND a.address > $7", "a.address ASC"),
        other_scan("AND a.tx_count < $6", "a.tx_count DESC, a.address ASC"),
    )
}

/// The whole query. `page` is cut first (each branch has its own LIMIT, so `all` never builds
/// the full contract set); the joins for the shown columns run on at most `limit + 1` rows.
fn page_sql(verified: Verified, keyset: bool) -> String {
    let page = match verified {
        Verified::Yes => verified_branch(keyset),
        Verified::No => other_branch(keyset),
        Verified::All => format!(
            "({}) UNION ALL ({}) ORDER BY tx_count DESC, address ASC LIMIT $2",
            verified_branch(keyset),
            other_branch(keyset)
        ),
    };
    format!(
        "WITH page AS ({page})
         SELECT p.address, p.tx_count,
                to_char(a.last_seen AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS last_seen_str,
                cl.display_label AS label, cl.display_label_detail AS label_detail,
                COALESCE(cl.display_label, v.name) AS name,
                (v.address IS NOT NULL) AS verified,
                v.match_kind AS verified_match,
                to_char(v.verified_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS verified_at_str,
                v.name AS verified_name, v.compiler,
                split_part(v.compiler_version, '+', 1) AS compiler_version,
                cl.creator, cl.creation_tx,
                cr.created
         FROM page p
         LEFT JOIN rome_via.address_stats a ON a.chain_id = $1 AND a.address = p.address
         LEFT JOIN rome_via.contract_labels cl ON cl.chain_id = $1 AND cl.address = p.address
         LEFT JOIN rome_via.contract_verification v ON v.chain_id = $1 AND v.address = p.address
         LEFT JOIN LATERAL (
             SELECT to_char(to_timestamp(eb.params_block_timestamp::float8) AT TIME ZONE 'UTC',
                            'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS created
             FROM rome_via.eth_block_txs ebt
             JOIN rome_via.eth_block eb
               ON eb.chain_id = ebt.chain_id AND eb.slot_number = ebt.slot_number
              AND eb.slot_block_idx = ebt.slot_block_idx
             WHERE cl.creation_tx IS NOT NULL AND ebt.chain_id = $1 AND ebt.tx_hash = cl.creation_tx
             ORDER BY ebt.slot_number
             LIMIT 1
         ) cr ON TRUE
         ORDER BY p.tx_count DESC, p.address ASC"
    )
}

/// Block time of a creation tx, the same lookup as the `cr` LATERAL of [`page_sql`]
/// (`GET /addresses/:a` with `creation_details`).
pub(crate) const CREATION_TIME_SQL: &str = "SELECT to_char(to_timestamp(eb.params_block_timestamp::float8) AT TIME ZONE 'UTC',
                'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS created
 FROM rome_via.eth_block_txs ebt
 JOIN rome_via.eth_block eb
   ON eb.chain_id = ebt.chain_id AND eb.slot_number = ebt.slot_number
  AND eb.slot_block_idx = ebt.slot_block_idx
 WHERE ebt.chain_id = $1 AND ebt.tx_hash = $2
 ORDER BY ebt.slot_number
 LIMIT 1";

/// The query behind [`list_contracts`].
pub async fn list_contracts_page(
    state: AppState,
    params: ContractsQuery,
) -> Result<Page<ContractSummary>, AppError> {
    let limit = resolve_limit(params.limit)?;
    let verified = parse_verified(params.verified.as_deref())?;
    let q = normalized_query(params.q.as_deref()).map(|q| escape_like(&q));
    let start = resolve_start(&state, params.cursor.as_deref())?;

    let sql = page_sql(verified, matches!(start, Start::After { .. }));
    let mut query = sqlx::query(&sql)
        .bind(state.chain_id)
        .bind(limit + 1)
        .bind(state.address_kind_from_code)
        .bind(intrinsic_kind_addresses())
        .bind(q.as_deref());
    if let Start::After { tx_count, address } = &start {
        query = query.bind(*tx_count).bind(address.as_str());
    }
    let rows = query
        .fetch_all(&state.db)
        .await
        .map_err(|e| AppError::InternalError(anyhow::anyhow!(e.to_string())))?;

    let has_more = rows.len() as i64 > limit;
    let mut items: Vec<ContractSummary> = rows
        .into_iter()
        .take(limit as usize)
        .map(|r| {
            let text = |c: &str| r.try_get::<Option<String>, _>(c).ok().flatten();
            ContractSummary {
                address: r.try_get("address").unwrap_or_default(),
                name: text("name"),
                tx_count: r.try_get("tx_count").unwrap_or(0),
                last_seen: text("last_seen_str"),
                label: text("label"),
                label_detail: text("label_detail"),
                app_name: None,
                verified: r.try_get("verified").unwrap_or(false),
                verified_match: text("verified_match"),
                verified_at: text("verified_at_str"),
                verified_name: text("verified_name"),
                compiler: text("compiler"),
                compiler_version: text("compiler_version").filter(|v| !v.is_empty()),
                creator: text("creator"),
                creation_tx: text("creation_tx"),
                created: text("created"),
            }
        })
        .collect();
    if state.arena_app_names {
        let addrs: Vec<String> = items.iter().map(|i| i.address.clone()).collect();
        let names = crate::api::names::app_names(&state, &addrs).await;
        for i in items.iter_mut() {
            i.app_name = names.get(&i.address).cloned();
        }
    }

    let next_cursor = match (has_more, items.last()) {
        (true, Some(last)) => Some(
            crate::cursor::encode(
                &AddressCursor {
                    chain_id: state.chain_id,
                    last_tx_count: last.tx_count,
                    last_address: last.address.clone(),
                },
                &state.cursor_secret,
            )
            .map_err(AppError::InternalError)?,
        ),
        _ => None,
    };
    Ok(Page {
        items,
        next_cursor,
        has_more,
    })
}

/// GET /api/v1/contracts — contracts by tx count with their verification status. 404 while
/// `[features] contracts_list` is off. A page is cached 60 s per validated
/// (verified, q, cursor, limit).
#[utoipa::path(
    get,
    path = "/api/v1/contracts",
    params(
        ("verified" = Option<String>, Query, description = "all (default) | yes | no"),
        ("q" = Option<String>, Query, description = "Search: address prefix, or label / verified name substring (case-insensitive)"),
        ("cursor" = Option<String>, Query, description = "nextCursor of the previous response"),
        ("limit" = Option<i64>, Query, description = "Items per page (default 50, max 100)"),
    ),
    responses(
        (status = 200, description = "Page of contracts", body = inline(Page<ContractSummary>)),
        (status = 400, description = "Malformed verified filter or cursor", body = crate::error::ProblemJson),
        (status = 404, description = "Switched off", body = crate::error::ProblemJson),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson),
    ),
    tag = "addresses"
)]
pub async fn list_contracts(
    State(state): State<AppState>,
    Query(params): Query<ContractsQuery>,
) -> Result<Response, AppError> {
    if !state.features.contracts_list {
        return Err(AppError::NotFound(
            "the contracts list is not enabled".to_string(),
        ));
    }
    // Validate first: only a request that would succeed gets a cache key.
    let limit = resolve_limit(params.limit)?;
    let verified = parse_verified(params.verified.as_deref())?;
    let q = normalized_query(params.q.as_deref());
    let start = resolve_start(&state, params.cursor.as_deref())?;
    let key = cache_key(state.chain_id, verified, q.as_deref(), &start, limit);
    let compute_state = state.clone();
    let body = crate::cache::cached_json(&state, &key, CACHE_TTL_SECS, move || async move {
        let page = list_contracts_page(compute_state, params).await?;
        serde_json::to_value(page).map_err(|e| AppError::Internal(e.to_string()))
    })
    .await?;
    Ok(Json(body).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verified_filter_accepts_the_three_values_and_refuses_the_rest() {
        assert_eq!(parse_verified(None).unwrap(), Verified::All);
        assert_eq!(parse_verified(Some("all")).unwrap(), Verified::All);
        assert_eq!(parse_verified(Some("yes")).unwrap(), Verified::Yes);
        assert_eq!(parse_verified(Some("no")).unwrap(), Verified::No);
        for bad in ["", "true", "YES", "verified", "1"] {
            assert!(
                matches!(parse_verified(Some(bad)), Err(AppError::BadRequest(_))),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn the_key_differs_per_filter_search_position_and_limit() {
        let top = Start::Top;
        let after = Start::After {
            tx_count: 5,
            address: "0xa".to_string(),
        };
        let keys = [
            cache_key(1, Verified::All, None, &top, 50),
            cache_key(1, Verified::Yes, None, &top, 50),
            cache_key(1, Verified::No, None, &top, 50),
            cache_key(1, Verified::All, Some("arc"), &top, 50),
            cache_key(1, Verified::All, None, &after, 50),
            cache_key(1, Verified::All, None, &top, 20),
            cache_key(2, Verified::All, None, &top, 50),
        ];
        let mut unique = keys.to_vec();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), keys.len(), "{keys:?}");
        assert!(keys
            .iter()
            .all(|k| k.starts_with("rome_via:contracts_list:")));
        assert_eq!(
            cache_key(1, Verified::All, Some("ARC"), &top, 50),
            cache_key(1, Verified::All, Some("arc"), &top, 50),
            "the search ignores case"
        );
    }

    #[test]
    fn the_keyset_predicate_is_in_the_sql_only_with_a_position() {
        for v in [Verified::All, Verified::Yes, Verified::No] {
            assert!(!page_sql(v, false).contains("$6"), "{v:?}");
            assert!(page_sql(v, true).contains("$7"), "{v:?}");
        }
        let unions = |v, k| page_sql(v, k).matches("UNION ALL").count();
        assert_eq!(
            [
                unions(Verified::Yes, false),
                unions(Verified::No, false),
                unions(Verified::All, false)
            ],
            [0, 0, 1]
        );
        // After a position the not-verified branch is two scans (equal count, then lower counts).
        assert_eq!(
            [
                unions(Verified::Yes, true),
                unions(Verified::No, true),
                unions(Verified::All, true)
            ],
            [0, 1, 2]
        );
    }
}

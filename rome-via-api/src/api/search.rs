/// Search endpoint.
///
/// GET /api/v1/search?q=<query>
///
/// Uses pg_trgm similarity on the `search_index` table.
/// Returns up to 20 results ordered by (similarity DESC, weight DESC) so the
/// most relevant (highest-similarity) hits win, with the per-type `weight` only
/// breaking ties between equally-similar matches.
/// `partial: true` is set on a query timeout OR when the result count hits the
/// LIMIT (more matches may exist beyond the cap).
use axum::{
    extract::{Query, State},
    Json,
};
use serde::Deserialize;
use sqlx::Row;

use crate::{
    api::models::{SearchHit, SearchResults},
    error::AppError,
    state::AppState,
};

/// Maximum query length (characters) — prevents expensive trgm on huge inputs.
const MAX_QUERY_LEN: usize = 80;

/// Maximum number of search results returned. When the query returns exactly
/// this many rows the result set is (silently) truncated by the SQL `LIMIT`,
/// so `partial` is set to flag that more matches may exist.
const SEARCH_LIMIT: usize = 20;

/// Decide whether the result set was truncated by the `LIMIT`.
///
/// The search query caps rows at `SEARCH_LIMIT`. If the DB returned exactly
/// that many, more matching rows may exist beyond the cap — flag the response
/// as `partial` so the UI can hint "refine your query". A short result set
/// (`count < limit`) is complete. Pure so it can be unit-tested without a DB.
fn is_partial(count: usize, limit: usize) -> bool {
    count >= limit
}

/// Shortest input the trigram index can serve.
const MIN_TRGM_LEN: usize = 3;

/// The similarity query used with `search_contains` off. It cannot use the trigram index.
pub const SEARCH_LEGACY_SQL: &str = "SELECT si.entity_type, si.entity_id, si.display_label, si.weight,
                tm.kind AS token_kind,
                similarity(si.display_label, $2) AS sim
         FROM rome_via.search_index si
         LEFT JOIN rome_via.token_metadata tm
           ON tm.chain_id = $1 AND tm.address = lower(si.entity_id)
         WHERE si.chain_id = $1
           AND similarity(si.display_label, $2) > 0.05
         ORDER BY sim DESC, si.weight DESC
         LIMIT 20";

/// `search_contains`: names holding the input, served by `ix_search_index_trgm`.
pub const SEARCH_CONTAINS_SQL: &str = "SELECT si.entity_type, si.entity_id, si.display_label, si.weight,
                tm.kind AS token_kind,
                similarity(si.display_label, $2) AS sim
         FROM rome_via.search_index si
         LEFT JOIN rome_via.token_metadata tm
           ON tm.chain_id = $1 AND tm.address = lower(si.entity_id)
         WHERE si.chain_id = $1
           AND si.display_label ILIKE '%' || $3 || '%' ESCAPE '\\'
         ORDER BY sim DESC, si.weight DESC
         LIMIT 20";

/// `search_contains` for an input under three characters: token names only.
pub const SEARCH_CONTAINS_SHORT_SQL: &str = "SELECT si.entity_type, si.entity_id, si.display_label, si.weight,
                tm.kind AS token_kind,
                similarity(si.display_label, $2) AS sim
         FROM rome_via.search_index si
         LEFT JOIN rome_via.token_metadata tm
           ON tm.chain_id = $1 AND tm.address = lower(si.entity_id)
         WHERE si.chain_id = $1
           AND si.entity_type = 'token'
           AND si.display_label ILIKE '%' || $3 || '%' ESCAPE '\\'
         ORDER BY sim DESC, si.weight DESC
         LIMIT 20";

/// `search_exact_ids`: a full tx hash, by the primary key of `evm_tx` (the tx must be in a block,
/// as the tx page requires).
pub const SEARCH_EXACT_TX_SQL: &str = "SELECT 'tx'::text AS entity_type, et.tx_hash::text AS entity_id,
                et.tx_hash::text AS display_label, 100 AS weight,
                NULL::text AS token_kind
         FROM rome_via.evm_tx et
         WHERE et.chain_id = $1
           AND et.tx_hash = $2
           AND EXISTS (SELECT 1 FROM rome_via.eth_block_txs ebt
                        WHERE ebt.chain_id = $1 AND ebt.tx_hash = $2)
         LIMIT 1";

/// `search_exact_ids`: a full address, by the primary key of `search_index`: the token, the
/// labelled contract and the plain address rows of it, with the label each carries.
pub const SEARCH_EXACT_ADDRESS_SQL: &str = "SELECT si.entity_type, si.entity_id, si.display_label, si.weight,
                tm.kind AS token_kind
         FROM rome_via.search_index si
         LEFT JOIN rome_via.token_metadata tm
           ON tm.chain_id = $1 AND tm.address = si.entity_id
         WHERE si.chain_id = $1
           AND si.entity_type IN ('token', 'address')
           AND si.entity_id = $2
         ORDER BY si.weight DESC
         LIMIT 20";

#[derive(Debug, Deserialize)]
pub struct SearchQuery {
    pub q: String,
}

/// GET /api/v1/search?q= — fuzzy text search over the search_index table.
///
/// Returns up to 20 results. Sets `partial: true` if results may be incomplete.
#[utoipa::path(
    get,
    path = "/api/v1/search",
    params(("q" = String, Query, description = "Search query (max 80 chars)")),
    responses(
        (status = 200, description = "Search results"),
        (status = 400, description = "Bad request (query too long)", body = crate::error::ProblemJson),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson),
    )
)]
pub async fn search(
    State(state): State<AppState>,
    Query(params): Query<SearchQuery>,
) -> Result<Json<SearchResults>, AppError> {
    let q = params.q.trim().to_string();

    if q.is_empty() {
        return Ok(Json(SearchResults {
            results: vec![],
            partial: false,
        }));
    }

    if q.len() > MAX_QUERY_LEN {
        return Err(AppError::BadRequest(format!(
            "search query too long (max {MAX_QUERY_LEN} chars)"
        )));
    }

    // Use pg_trgm similarity. Minimum similarity threshold of 0.05 to avoid noise.
    //
    // Ordering: relevance (trigram similarity) is PRIMARY; entity `weight`
    // (the per-type prior: tx 100 / block 90 / token 80 / contract-label 60 /
    // address 50 — see search_indexer) is only the tiebreaker. The old
    // `weight DESC, sim DESC` let a weak fuzzy tx/block hit (weight 100,
    // sim ~0.06) outrank an exact token/address hit (weight 80, sim 1.0). A
    // multiplicative blend (`sim * weight`) wouldn't fix it — a 0.7-sim weight-100
    // row still beats a 1.0-sim weight-50 row. `sim DESC, weight DESC` puts
    // exact / high-similarity matches on top unconditionally, then uses weight
    // to break ties between equally-similar hits.
    //
    // Note: statement_timeout is applied via a tx wrapping the query so sqlx's
    // prepared-statement requirement (single SQL command) is respected.
    let mut tx = state
        .db
        .begin()
        .await
        .map_err(|e| AppError::InternalError(anyhow::anyhow!(e)))?;
    sqlx::query("SET LOCAL statement_timeout = '2000ms'")
        .execute(&mut *tx)
        .await
        .map_err(|e| AppError::InternalError(anyhow::anyhow!(e)))?;
    // LEFT JOIN token_metadata to surface `kind` for token-type hits so the
    // dropdown can relabel (e.g. SPL → "Wrapped SPL"). Only token entities have
    // a matching row — `si.entity_id` for a token is its (lowercased) address,
    // which equals `token_metadata.address` (stored lowercased; see tokens.rs
    // lookup + metadata worker). Non-token hits get NULL kind. `lower()` guards
    // against any case drift between the search index and the metadata table.
    let rows = if let Some(kind) = state
        .features
        .search_exact_ids
        .then(|| exact_kind(&q))
        .flatten()
    {
        // Stored hashes and addresses are lowercase.
        let sql = match kind {
            ExactKind::Tx => SEARCH_EXACT_TX_SQL,
            ExactKind::Address => SEARCH_EXACT_ADDRESS_SQL,
        };
        sqlx::query(sql)
            .bind(state.chain_id)
            .bind(q.to_ascii_lowercase())
    } else if state.features.search_contains {
        // Contains-match through the trigram index, best (closest) match first. `$3` is the
        // input with LIKE metacharacters escaped. Under three characters the index has no
        // trigram to serve, so only token names are searched.
        let sql = if q.chars().count() < MIN_TRGM_LEN {
            SEARCH_CONTAINS_SHORT_SQL
        } else {
            SEARCH_CONTAINS_SQL
        };
        sqlx::query(sql)
            .bind(state.chain_id)
            .bind(&q)
            .bind(crate::api::addresses::escape_like(&q))
    } else {
        sqlx::query(SEARCH_LEGACY_SQL).bind(state.chain_id).bind(&q)
    }
    .fetch_all(&mut *tx)
    .await;

    let (rows, partial) = match rows {
        // A full page (len == LIMIT) means the result set was truncated by the
        // SQL `LIMIT` — flag partial so callers know more matches may exist.
        Ok(r) => {
            let partial = is_partial(r.len(), SEARCH_LIMIT);
            (r, partial)
        }
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("statement timeout") || msg.contains("canceling statement") {
                // Timeout — return empty partial result rather than 500.
                return Ok(Json(SearchResults {
                    results: vec![],
                    partial: true,
                }));
            }
            return Err(AppError::InternalError(anyhow::anyhow!(msg)));
        }
    };

    let mut results: Vec<SearchHit> = rows
        .iter()
        .map(|row| {
            let entity_type: String = row.get("entity_type");
            let entity_id: String = row.get("entity_id");
            let url = build_url(&entity_type, &entity_id);
            // NULL for every non-token hit (no matching token_metadata row), so
            // we don't fabricate a kind for blocks / addresses / txs.
            let kind: Option<String> = row.get("token_kind");
            SearchHit {
                entity_type,
                entity_id,
                display_label: row.get("display_label"),
                url,
                kind,
            }
        })
        .collect();

    // The header opens the first hit on Enter. With block rows gone from the index
    // (`search_no_block_rows`), tx hashes and token addresses holding the digits would outrank
    // the block the user typed, so that block goes first and any indexed twin is dropped.
    if state.features.search_contains && is_block_number(&q) {
        results.retain(|h| !(h.entity_type == "block" && h.entity_id == q));
        results.insert(
            0,
            SearchHit {
                entity_type: "block".into(),
                entity_id: q.clone(),
                display_label: format!("Block #{q}"),
                url: build_url("block", &q),
                kind: None,
            },
        );
        results.truncate(SEARCH_LIMIT);
    }

    Ok(Json(SearchResults { results, partial }))
}

/// What a full 0x id is.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum ExactKind {
    Tx,
    Address,
}

/// A full 0x tx hash (66 characters) or address (42 characters) of hex digits.
fn exact_kind(q: &str) -> Option<ExactKind> {
    let hex = q.strip_prefix("0x").or_else(|| q.strip_prefix("0X"))?;
    if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    match hex.len() {
        64 => Some(ExactKind::Tx),
        40 => Some(ExactKind::Address),
        _ => None,
    }
}

/// All ASCII digits and short enough to be a block number.
fn is_block_number(q: &str) -> bool {
    q.len() <= 18 && q.bytes().all(|b| b.is_ascii_digit())
}

/// Build the UI navigation URL for a search hit.
fn build_url(entity_type: &str, entity_id: &str) -> String {
    match entity_type {
        "tx" => format!("/tx/{entity_id}"),
        "block" => format!("/block/{entity_id}"),
        "address" => format!("/address/{entity_id}"),
        "token" => format!("/token/{entity_id}"),
        _ => format!("/{entity_type}/{entity_id}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_number_input() {
        assert!(is_block_number("1234"));
        assert!(is_block_number("7"));
        assert!(!is_block_number("12x4"));
        assert!(!is_block_number("0x12"));
        assert!(!is_block_number(&"9".repeat(19)));
    }

    #[test]
    fn exact_ids_are_full_hex_hashes_and_addresses_only() {
        let tx = format!("0x{}", "ab".repeat(32));
        let addr = format!("0x{}", "Cd".repeat(20));
        assert_eq!(exact_kind(&tx), Some(ExactKind::Tx));
        let upper = tx.to_uppercase().replacen("0X", "0x", 1);
        assert_eq!(exact_kind(&upper), Some(ExactKind::Tx));
        assert_eq!(exact_kind(&addr), Some(ExactKind::Address));
        let big_x = format!("0X{}", "ab".repeat(20));
        assert_eq!(exact_kind(&big_x), Some(ExactKind::Address));
        assert_eq!(exact_kind(&tx[..65]), None, "one digit short");
        assert_eq!(exact_kind(&format!("{tx}0")), None, "one digit over");
        assert_eq!(exact_kind(&addr[..41]), None);
        assert_eq!(exact_kind(&"ab".repeat(20)), None, "no 0x");
        let not_hex = format!("0x{}g", "a".repeat(39));
        assert_eq!(exact_kind(&not_hex), None, "not hex");
        assert_eq!(exact_kind(""), None);
        assert_eq!(exact_kind("0x"), None);
    }

    #[test]
    fn build_url_tx() {
        assert_eq!(
            build_url("tx", "0xabcd"),
            "/tx/0xabcd"
        );
    }

    #[test]
    fn build_url_block() {
        assert_eq!(build_url("block", "12345"), "/block/12345");
    }

    #[test]
    fn build_url_address() {
        assert_eq!(
            build_url("address", "0x1234"),
            "/address/0x1234"
        );
    }

    #[test]
    fn build_url_token() {
        assert_eq!(
            build_url("token", "0xusdc"),
            "/token/0xusdc"
        );
    }

    // ── partial-truncation flag ─────────────────────────────────────────────
    // `partial` was only ever set on a statement-timeout; a full page of
    // results (count == LIMIT) silently dropped any further matches. Flag
    // partial whenever the result count hits the cap.
    #[test]
    fn is_partial_true_when_count_hits_limit() {
        assert!(is_partial(SEARCH_LIMIT, SEARCH_LIMIT));
        // Defensive: an over-count (shouldn't happen with LIMIT, but the
        // predicate is >=) is also partial.
        assert!(is_partial(SEARCH_LIMIT + 1, SEARCH_LIMIT));
    }

    #[test]
    fn is_partial_false_when_count_below_limit() {
        assert!(!is_partial(SEARCH_LIMIT - 1, SEARCH_LIMIT));
        assert!(!is_partial(0, SEARCH_LIMIT));
    }
}

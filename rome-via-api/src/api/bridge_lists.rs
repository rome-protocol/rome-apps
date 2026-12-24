/// The lists behind the counts of Apps > Bridge (`[features] solgate_stats` + `solgate_solana`).
///
/// - GET /api/v1/apps/bridge/transfers  Solgate transfers, newest first, with filters and a signed
///   keyset cursor; the first page also carries a summary (routes and assets under the same filter)
/// - GET /api/v1/apps/bridge/addresses  the distinct Rome addresses that sent or claimed, newest
///   activity first
///
/// Every count on the Bridge page is the answer of one of these lists under the same predicate, so
/// the page and its lists agree. Both endpoints answer 404 while a switch is off or `[solgate]` is
/// not configured, and 503 until the Solana replay has caught up (the same gate as the page's Solana
/// fields). No new index: the existing primary key and `ix_solgate_transfers_slot` serve the small
/// Solgate tables; the WHERE is built with only the filters that are given, so the planner never sees
/// `$x IS NULL OR ...`.
use axum::{
    extract::{Query, State},
    Json,
};
use serde::Deserialize;
use serde_json::Value;
use sqlx::{postgres::PgRow, PgPool, Postgres, QueryBuilder, Row};

use crate::{
    api::{
        apps::{iso_from_unix, network_name, solana_ready, BRIDGE_TTL_SECS},
        models::{
            BridgeAddressItem, BridgeAddressPage, BridgeListAsset, BridgeListItem,
            BridgeListRoute, BridgeListSummary, BridgeOrigin, BridgeTransferPage,
        },
    },
    config::SolgateApiConfig,
    cursor::{BridgeAddressCursor, BridgeTransferCursor},
    error::AppError,
    state::AppState,
};

const DEFAULT_LIMIT: i64 = 25;
const MAX_LIMIT: i64 = 100;
/// Assets listed in a summary; the rest are counted in `assetsMore`.
const SUMMARY_ASSETS: usize = 12;

/// Query of `GET /apps/bridge/transfers`. Every value is taken as text and checked here, so a bad
/// one is a 400 problem+json (never "unfiltered").
#[derive(Debug, Clone, Default, Deserialize)]
pub struct TransfersQuery {
    pub dir: Option<String>,
    pub network: Option<String>,
    pub wallet: Option<String>,
    pub asset: Option<String>,
    pub address: Option<String>,
    pub cursor: Option<String>,
    pub limit: Option<i64>,
}

/// Query of `GET /apps/bridge/addresses`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct AddressesQuery {
    pub cursor: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssetFilter {
    /// One asset: the origin network and token its transfers carry.
    Origin(i64, String),
    /// Origins the bridge never mapped, or mapped with no symbol.
    Other,
}

/// The checked, normalized filter (addresses lowercased).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TransferFilter {
    pub dir: Option<String>,
    pub network: Option<i64>,
    /// `true`: a Solana wallet (`solana_wallet IS NOT NULL`); `false`: an EVM wallet.
    pub solana_wallet: Option<bool>,
    pub asset: Option<AssetFilter>,
    pub address: Option<String>,
}

fn is_hex_address(v: &str) -> bool {
    v.len() == 42 && v.starts_with("0x") && v[2..].bytes().all(|b| b.is_ascii_hexdigit())
}

fn parse_address(name: &str, raw: &str) -> Result<String, AppError> {
    let v = raw.to_lowercase();
    if !is_hex_address(&v) {
        return Err(AppError::BadRequest(format!(
            "{name} must be a 0x-prefixed 40-hex address (got {raw:?})"
        )));
    }
    Ok(v)
}

/// Check the query's filters; `cursor` and `limit` are separate.
pub fn parse_filter(q: &TransfersQuery) -> Result<TransferFilter, AppError> {
    let dir = match q.dir.as_deref() {
        None => None,
        Some(d @ ("out" | "in")) => Some(d.to_string()),
        Some(d) => {
            return Err(AppError::BadRequest(format!("dir must be out or in (got {d:?})")))
        }
    };
    let network = match q.network.as_deref() {
        None => None,
        Some(n) => Some(
            n.parse::<u32>()
                .map(i64::from)
                .map_err(|_| AppError::BadRequest(format!("network must be a network id (got {n:?})")))?,
        ),
    };
    let solana_wallet = match q.wallet.as_deref() {
        None => None,
        Some("solana") => Some(true),
        Some("evm") => Some(false),
        Some(w) => {
            return Err(AppError::BadRequest(format!(
                "wallet must be solana or evm (got {w:?})"
            )))
        }
    };
    let asset = match q.asset.as_deref() {
        None => None,
        Some("other") => Some(AssetFilter::Other),
        Some(a) => {
            let bad = || {
                AppError::BadRequest(format!(
                    "asset must be other or <originNetwork>:<0x address> (got {a:?})"
                ))
            };
            let (net, addr) = a.split_once(':').ok_or_else(bad)?;
            let net = net.parse::<u32>().map(i64::from).map_err(|_| bad())?;
            Some(AssetFilter::Origin(net, parse_address("asset", addr).map_err(|_| bad())?))
        }
    };
    let address = match q.address.as_deref() {
        None => None,
        Some(a) => Some(parse_address("address", a)?),
    };
    Ok(TransferFilter { dir, network, solana_wallet, asset, address })
}

fn resolve_limit(limit: Option<i64>) -> Result<i64, AppError> {
    match limit {
        None => Ok(DEFAULT_LIMIT),
        Some(l) if (1..=MAX_LIMIT).contains(&l) => Ok(l),
        Some(l) => Err(AppError::BadRequest(format!(
            "limit must be between 1 and {MAX_LIMIT} (got {l})"
        ))),
    }
}

/// The first page's cache key: every parameter, `limit` included, in a fixed order (empty when
/// absent), so two requests that differ in any of them never share an entry.
pub fn transfers_cache_key(chain_id: i64, f: &TransferFilter, limit: i64) -> String {
    let asset = match &f.asset {
        None => String::new(),
        Some(AssetFilter::Other) => "other".to_string(),
        Some(AssetFilter::Origin(n, a)) => format!("{n}:{a}"),
    };
    format!(
        "rome_via:apps_bridge_transfers:{chain_id}:dir={}:network={}:wallet={}:asset={}:address={}:limit={limit}",
        f.dir.clone().unwrap_or_default(),
        f.network.map(|n| n.to_string()).unwrap_or_default(),
        match f.solana_wallet {
            None => "",
            Some(true) => "solana",
            Some(false) => "evm",
        },
        asset,
        f.address.clone().unwrap_or_default(),
    )
}

pub fn addresses_cache_key(chain_id: i64, limit: i64) -> String {
    format!("rome_via:apps_bridge_addresses:{chain_id}:limit={limit}")
}

/// 404 while a switch is off or `[solgate]` is not configured; 503 until the replay caught up.
async fn gate(state: &AppState) -> Result<SolgateApiConfig, AppError> {
    let sg = match state.apps.solgate.clone() {
        Some(sg) if state.features.solgate_stats && state.features.solgate_solana => sg,
        _ => {
            return Err(AppError::NotFound(
                "the bridge lists are not enabled".to_string(),
            ))
        }
    };
    if !solana_ready(&state.db, state.chain_id).await? {
        return Err(AppError::Unavailable("the bridge list is catching up".to_string()));
    }
    Ok(sg)
}

const FROM: &str = r#"
        FROM rome_via.solgate_transfers st
        LEFT JOIN rome_via.solgate_tokens t
               ON t.chain_id = st.chain_id AND t.origin_network = st.origin_network
              AND t.origin_address = st.origin_address
        LEFT JOIN rome_via.token_metadata tm
               ON tm.chain_id = st.chain_id AND tm.address = COALESCE(t.wrapper, t.rome_token)
"#;

/// `WHERE st.chain_id = $ AND ...`, only the filters that are given.
fn push_where(qb: &mut QueryBuilder<'_, Postgres>, chain_id: i64, f: &TransferFilter) {
    qb.push(" WHERE st.chain_id = ").push_bind(chain_id);
    if let Some(d) = &f.dir {
        qb.push(" AND st.direction = ").push_bind(d.clone());
    }
    if let Some(n) = f.network {
        qb.push(" AND st.network_id = ").push_bind(n);
    }
    match f.solana_wallet {
        Some(true) => {
            qb.push(" AND st.solana_wallet IS NOT NULL");
        }
        Some(false) => {
            qb.push(" AND st.solana_wallet IS NULL");
        }
        None => {}
    }
    match &f.asset {
        Some(AssetFilter::Origin(n, a)) => {
            qb.push(" AND st.origin_network = ").push_bind(*n);
            qb.push(" AND st.origin_address = ").push_bind(a.clone());
        }
        Some(AssetFilter::Other) => {
            qb.push(" AND (t.chain_id IS NULL OR COALESCE(NULLIF(t.symbol, ''), tm.symbol) IS NULL)");
        }
        None => {}
    }
    if let Some(a) = &f.address {
        qb.push(" AND st.rome_address = ").push_bind(a.clone());
    }
}

fn wallet_name(solana: bool) -> String {
    (if solana { "solana" } else { "evm" }).to_string()
}

fn item_of(sg: &SolgateApiConfig, r: &PgRow) -> BridgeListItem {
    let network_id = r.try_get::<i64, _>("network_id").unwrap_or(0);
    let solana_wallet = r.try_get::<Option<String>, _>("solana_wallet").ok().flatten();
    let asset_addr = r.try_get::<Option<String>, _>("token_addr").ok().flatten();
    BridgeListItem {
        direction: r.try_get::<String, _>("direction").unwrap_or_default(),
        network_id,
        network_name: network_name(sg, network_id),
        wallet: wallet_name(solana_wallet.is_some()),
        solana_wallet,
        rome_address: r.try_get::<Option<String>, _>("rome_address").ok().flatten(),
        origin: BridgeOrigin {
            network_id: r.try_get::<i64, _>("origin_network").unwrap_or(0),
            address: r.try_get::<String, _>("origin_address").unwrap_or_default(),
        },
        erc20: asset_addr,
        symbol: r.try_get::<Option<String>, _>("symbol").ok().flatten(),
        decimals: r.try_get::<Option<i32>, _>("decimals").ok().flatten(),
        amount: r
            .try_get::<Option<String>, _>("amount")
            .ok()
            .flatten()
            .unwrap_or_else(|| "0".to_string()),
        tx_hash: r.try_get::<String, _>("tx_hash").unwrap_or_default(),
        log_index: r.try_get::<i32, _>("log_index").unwrap_or(0),
        block_ts: r
            .try_get::<Option<i64>, _>("block_ts")
            .ok()
            .flatten()
            .map(iso_from_unix),
    }
}

/// The summary of the first page: routes and assets under the same FROM, joins and filters.
async fn summary(
    db: &PgPool,
    chain_id: i64,
    sg: &SolgateApiConfig,
    f: &TransferFilter,
) -> Result<BridgeListSummary, AppError> {
    let mut qb = QueryBuilder::<Postgres>::new(
        "SELECT st.direction, st.network_id, (st.solana_wallet IS NOT NULL) AS solana, \
         COUNT(*)::BIGINT AS n, TRUNC(SUM(st.amount))::TEXT AS amount",
    );
    qb.push(FROM);
    push_where(&mut qb, chain_id, f);
    qb.push(" GROUP BY 1, 2, 3 ORDER BY n DESC, 1, 2, 3");
    let route_rows = qb.build().fetch_all(db).await?;
    let one_unit = matches!(f.asset, Some(AssetFilter::Origin(..)));
    let routes: Vec<BridgeListRoute> = route_rows
        .iter()
        .map(|r| {
            let network_id = r.try_get::<i64, _>("network_id").unwrap_or(0);
            BridgeListRoute {
                direction: r.try_get::<String, _>("direction").unwrap_or_default(),
                network_id,
                network_name: network_name(sg, network_id),
                wallet: wallet_name(r.try_get::<bool, _>("solana").unwrap_or(false)),
                count: r.try_get::<i64, _>("n").unwrap_or(0),
                amount: if one_unit {
                    r.try_get::<Option<String>, _>("amount").ok().flatten()
                } else {
                    None
                },
            }
        })
        .collect();
    let total = routes.iter().map(|r| r.count).sum();

    let mut qb = QueryBuilder::<Postgres>::new(
        "SELECT st.origin_network, st.origin_address, \
         MAX(COALESCE(t.wrapper, t.rome_token)) AS token_addr, \
         MAX(COALESCE(NULLIF(t.symbol, ''), tm.symbol)) AS symbol, \
         MAX(COALESCE(t.decimals, tm.decimals::INT)) AS decimals, \
         BOOL_OR(t.chain_id IS NOT NULL) AS mapped, \
         COUNT(*)::BIGINT AS n, TRUNC(SUM(st.amount))::TEXT AS amount",
    );
    qb.push(FROM);
    push_where(&mut qb, chain_id, f);
    qb.push(" GROUP BY 1, 2 ORDER BY n DESC, 1, 2");
    let asset_rows = qb.build().fetch_all(db).await?;
    let assets_more = asset_rows.len().saturating_sub(SUMMARY_ASSETS) as i64;
    let assets = asset_rows
        .iter()
        .take(SUMMARY_ASSETS)
        .map(|r| {
            let mapped = r.try_get::<bool, _>("mapped").unwrap_or(false);
            let asset_addr = r.try_get::<Option<String>, _>("token_addr").ok().flatten();
            BridgeListAsset {
                origin: BridgeOrigin {
                    network_id: r.try_get::<i64, _>("origin_network").unwrap_or(0),
                    address: r.try_get::<String, _>("origin_address").unwrap_or_default(),
                },
                erc20: asset_addr,
                symbol: r.try_get::<Option<String>, _>("symbol").ok().flatten(),
                decimals: r.try_get::<Option<i32>, _>("decimals").ok().flatten(),
                count: r.try_get::<i64, _>("n").unwrap_or(0),
                amount: if mapped {
                    r.try_get::<Option<String>, _>("amount").ok().flatten()
                } else {
                    None
                },
            }
        })
        .collect();
    Ok(BridgeListSummary { total, routes, assets, assets_more })
}

/// One page of transfers (and, without a cursor, the summary).
pub async fn transfers_compute(
    db: &PgPool,
    cursor_key: &[u8],
    chain_id: i64,
    sg: &SolgateApiConfig,
    f: &TransferFilter,
    cursor: Option<&BridgeTransferCursor>,
    limit: i64,
) -> Result<BridgeTransferPage, AppError> {
    let mut qb = QueryBuilder::<Postgres>::new(
        "SELECT st.direction, st.network_id, st.solana_wallet, st.rome_address, \
         TRUNC(st.amount)::TEXT AS amount, st.origin_network, st.origin_address, \
         COALESCE(t.wrapper, t.rome_token) AS token_addr, \
         COALESCE(NULLIF(t.symbol, ''), tm.symbol) AS symbol, \
         COALESCE(t.decimals, tm.decimals::INT) AS decimals, \
         st.slot_number, st.log_index, st.tx_hash, st.block_ts",
    );
    qb.push(FROM);
    push_where(&mut qb, chain_id, f);
    if let Some(c) = cursor {
        qb.push(" AND (st.slot_number, st.log_index, st.tx_hash) < (")
            .push_bind(c.last_slot)
            .push(", ")
            .push_bind(c.last_log_idx)
            .push(", ")
            .push_bind(c.last_tx.clone())
            .push(")");
    }
    qb.push(" ORDER BY st.slot_number DESC, st.log_index DESC, st.tx_hash DESC LIMIT ")
        .push_bind(limit + 1);
    let rows = qb.build().fetch_all(db).await?;

    let more = rows.len() as i64 > limit;
    let kept = &rows[..rows.len().min(limit as usize)];
    let items: Vec<BridgeListItem> = kept.iter().map(|r| item_of(sg, r)).collect();
    let next_cursor = match (more, kept.last()) {
        (true, Some(last)) => Some(
            crate::cursor::encode(
                &BridgeTransferCursor {
                    chain_id,
                    last_slot: last.try_get::<i64, _>("slot_number").unwrap_or(0),
                    last_log_idx: last.try_get::<i32, _>("log_index").unwrap_or(0),
                    last_tx: last.try_get::<String, _>("tx_hash").unwrap_or_default(),
                },
                cursor_key,
            )
            .map_err(|e| AppError::Internal(e.to_string()))?,
        ),
        _ => None,
    };
    let summary = if cursor.is_none() {
        Some(summary(db, chain_id, sg, f).await?)
    } else {
        None
    };
    Ok(BridgeTransferPage { items, next_cursor, summary })
}

fn check_chain(cursor_chain: i64, state: &AppState) -> Result<(), AppError> {
    if cursor_chain != state.chain_id {
        return Err(AppError::ChainNotSupported(format!(
            "cursor is for chain {cursor_chain} but this API serves {}",
            state.chain_id
        )));
    }
    Ok(())
}

/// GET /api/v1/apps/bridge/transfers — Solgate transfers, newest first, filtered; the first page
/// carries the summary. 404 while `solgate_stats` or `solgate_solana` is off, 503 until the Solana
/// replay has caught up.
#[utoipa::path(
    get,
    path = "/api/v1/apps/bridge/transfers",
    params(
        ("dir" = Option<String>, Query, description = "`out` (sent) or `in` (claimed)"),
        ("network" = Option<u32>, Query, description = "The other side's AggLayer network id"),
        ("wallet" = Option<String>, Query, description = "`solana` (the Rome side is a Solana wallet) or `evm`"),
        ("asset" = Option<String>, Query, description = "`<originNetwork>:<0x address>` (the origin key of an asset) or `other` (unmapped, or mapped with no symbol)"),
        ("address" = Option<String>, Query, description = "The Rome-side address (0x)"),
        ("cursor" = Option<String>, Query, description = "The signed token of the previous page's `nextCursor`"),
        ("limit" = Option<i64>, Query, description = "Items per page (1-100, default 25)"),
    ),
    responses(
        (status = 200, description = "`items` [{direction, networkId, networkName, wallet solana|evm, solanaWallet?, romeAddress?, origin {networkId,address}, token?, symbol?, decimals?, amount (raw), txHash, logIndex, blockTs?}], `nextCursor` (null on the last page) and, on the first page (no `cursor`), `summary` {total, routes [{direction, networkId, networkName, wallet, count, amount|null (set only when one asset is fixed)}], assets [top 12: {origin, token?, symbol?, decimals?, count, amount|null}], assetsMore}"),
        (status = 400, description = "A filter or the cursor is not valid", body = crate::error::ProblemJson),
        (status = 404, description = "Switched off or not configured", body = crate::error::ProblemJson),
        (status = 503, description = "The Solana replay has not caught up yet", body = crate::error::ProblemJson),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson)
    ),
    tag = "apps"
)]
pub async fn transfers(
    State(state): State<AppState>,
    Query(q): Query<TransfersQuery>,
) -> Result<Json<Value>, AppError> {
    let sg = gate(&state).await?;
    let filter = parse_filter(&q)?;
    let limit = resolve_limit(q.limit)?;
    let chain_id = state.chain_id;
    let db = state.db.clone();
    let cursor_key = state.cursor_secret.clone();

    if let Some(tok) = q.cursor.as_deref() {
        let cur: BridgeTransferCursor = crate::cursor::decode(tok, &state.cursor_secret)?;
        check_chain(cur.chain_id, &state)?;
        let page =
            transfers_compute(&db, &cursor_key, chain_id, &sg, &filter, Some(&cur), limit).await?;
        return Ok(Json(
            serde_json::to_value(page).map_err(|e| AppError::Internal(e.to_string()))?,
        ));
    }
    let key = transfers_cache_key(chain_id, &filter, limit);
    let body = crate::cache::cached_json(&state, &key, BRIDGE_TTL_SECS, move || async move {
        let page = transfers_compute(&db, &cursor_key, chain_id, &sg, &filter, None, limit).await?;
        serde_json::to_value(page).map_err(|e| AppError::Internal(e.to_string()))
    })
    .await?;
    Ok(Json(body))
}

/// One page of addresses (and, without a cursor, the total).
pub async fn addresses_compute(
    db: &PgPool,
    cursor_key: &[u8],
    chain_id: i64,
    cursor: Option<&BridgeAddressCursor>,
    limit: i64,
) -> Result<BridgeAddressPage, AppError> {
    let mut qb = QueryBuilder::<Postgres>::new(
        r#"WITH a AS (
             SELECT rome_address,
                    MAX(solana_wallet)                                AS solana_wallet,
                    COUNT(*) FILTER (WHERE direction = 'out')::BIGINT AS out_n,
                    COUNT(*) FILTER (WHERE direction = 'in')::BIGINT  AS in_n,
                    MAX(slot_number)                                  AS last_slot,
                    MAX(block_ts)                                     AS last_ts,
                    (ARRAY_AGG(tx_hash ORDER BY slot_number DESC, log_index DESC))[1] AS last_tx
             FROM rome_via.solgate_transfers
             WHERE chain_id = "#,
    );
    qb.push_bind(chain_id);
    qb.push(
        " AND rome_address IS NOT NULL GROUP BY rome_address) \
         SELECT rome_address, solana_wallet, out_n, in_n, last_slot, last_ts, last_tx FROM a",
    );
    if let Some(c) = cursor {
        qb.push(" WHERE (last_slot, rome_address) < (")
            .push_bind(c.last_slot)
            .push(", ")
            .push_bind(c.last_address.clone())
            .push(")");
    }
    qb.push(" ORDER BY last_slot DESC, rome_address DESC LIMIT ")
        .push_bind(limit + 1);
    let rows = qb.build().fetch_all(db).await?;

    let more = rows.len() as i64 > limit;
    let kept = &rows[..rows.len().min(limit as usize)];
    let items = kept
        .iter()
        .map(|r| BridgeAddressItem {
            rome_address: r.try_get::<String, _>("rome_address").unwrap_or_default(),
            solana_wallet: r.try_get::<Option<String>, _>("solana_wallet").ok().flatten(),
            out: r.try_get::<i64, _>("out_n").unwrap_or(0),
            in_: r.try_get::<i64, _>("in_n").unwrap_or(0),
            last_ts: r
                .try_get::<Option<i64>, _>("last_ts")
                .ok()
                .flatten()
                .map(iso_from_unix),
            last_tx: r.try_get::<String, _>("last_tx").unwrap_or_default(),
        })
        .collect();
    let next_cursor = match (more, kept.last()) {
        (true, Some(last)) => Some(
            crate::cursor::encode(
                &BridgeAddressCursor {
                    chain_id,
                    last_slot: last.try_get::<i64, _>("last_slot").unwrap_or(0),
                    last_address: last.try_get::<String, _>("rome_address").unwrap_or_default(),
                },
                cursor_key,
            )
            .map_err(|e| AppError::Internal(e.to_string()))?,
        ),
        _ => None,
    };
    let total = if cursor.is_none() {
        Some(
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(DISTINCT rome_address)::BIGINT FROM rome_via.solgate_transfers WHERE chain_id = $1",
            )
            .bind(chain_id)
            .fetch_one(db)
            .await?,
        )
    } else {
        None
    };
    Ok(BridgeAddressPage { items, next_cursor, total })
}

/// GET /api/v1/apps/bridge/addresses — the distinct Rome addresses that sent or claimed, newest
/// activity first. Same gates, cache and cursor as the transfer list.
#[utoipa::path(
    get,
    path = "/api/v1/apps/bridge/addresses",
    params(
        ("cursor" = Option<String>, Query, description = "The signed token of the previous page's `nextCursor`"),
        ("limit" = Option<i64>, Query, description = "Items per page (1-100, default 25)"),
    ),
    responses(
        (status = 200, description = "`items` [{romeAddress, solanaWallet?, out, in, lastTs?, lastTx}], `nextCursor` (null on the last page) and, on the first page, `total` (the distinct addresses: the Bridge tile's number). An address active again can repeat or be skipped across pages while paging"),
        (status = 400, description = "The cursor or the limit is not valid", body = crate::error::ProblemJson),
        (status = 404, description = "Switched off or not configured", body = crate::error::ProblemJson),
        (status = 503, description = "The Solana replay has not caught up yet", body = crate::error::ProblemJson),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson)
    ),
    tag = "apps"
)]
pub async fn addresses(
    State(state): State<AppState>,
    Query(q): Query<AddressesQuery>,
) -> Result<Json<Value>, AppError> {
    gate(&state).await?;
    let limit = resolve_limit(q.limit)?;
    let chain_id = state.chain_id;
    let db = state.db.clone();
    let cursor_key = state.cursor_secret.clone();

    if let Some(tok) = q.cursor.as_deref() {
        let cur: BridgeAddressCursor = crate::cursor::decode(tok, &state.cursor_secret)?;
        check_chain(cur.chain_id, &state)?;
        let page = addresses_compute(&db, &cursor_key, chain_id, Some(&cur), limit).await?;
        return Ok(Json(
            serde_json::to_value(page).map_err(|e| AppError::Internal(e.to_string()))?,
        ));
    }
    let key = addresses_cache_key(chain_id, limit);
    let body = crate::cache::cached_json(&state, &key, BRIDGE_TTL_SECS, move || async move {
        let page = addresses_compute(&db, &cursor_key, chain_id, None, limit).await?;
        serde_json::to_value(page).map_err(|e| AppError::Internal(e.to_string()))
    })
    .await?;
    Ok(Json(body))
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "0x800b2965aac6efdcfca13f0c719307760b6780dc";

    fn q() -> TransfersQuery {
        TransfersQuery::default()
    }

    #[test]
    fn no_filter_is_the_empty_filter() {
        assert_eq!(parse_filter(&q()).unwrap(), TransferFilter::default());
    }

    #[test]
    fn filters_are_checked_and_normalized() {
        let f = parse_filter(&TransfersQuery {
            dir: Some("out".into()),
            network: Some("75".into()),
            wallet: Some("solana".into()),
            asset: Some(format!("74:{}", A.to_uppercase().replace("0X", "0x"))),
            address: Some(A.to_uppercase().replace("0X", "0x")),
            ..q()
        })
        .unwrap();
        assert_eq!(f.dir.as_deref(), Some("out"));
        assert_eq!(f.network, Some(75));
        assert_eq!(f.solana_wallet, Some(true));
        assert_eq!(f.asset, Some(AssetFilter::Origin(74, A.to_string())));
        assert_eq!(f.address.as_deref(), Some(A));
        let f = parse_filter(&TransfersQuery { asset: Some("other".into()), wallet: Some("evm".into()), ..q() }).unwrap();
        assert_eq!(f.asset, Some(AssetFilter::Other));
        assert_eq!(f.solana_wallet, Some(false));
    }

    #[test]
    fn a_bad_value_is_a_400_never_unfiltered() {
        for bad in [
            TransfersQuery { dir: Some("sideways".into()), ..q() },
            TransfersQuery { network: Some("-1".into()), ..q() },
            TransfersQuery { network: Some("x".into()), ..q() },
            TransfersQuery { wallet: Some("sol".into()), ..q() },
            TransfersQuery { asset: Some("74".into()), ..q() },
            TransfersQuery { asset: Some("74:0x12".into()), ..q() },
            TransfersQuery { asset: Some(format!("x:{A}")), ..q() },
            TransfersQuery { address: Some("0xabc".into()), ..q() },
        ] {
            assert!(matches!(parse_filter(&bad), Err(AppError::BadRequest(_))), "{bad:?}");
        }
    }

    #[test]
    fn limit_is_checked_not_clamped() {
        assert_eq!(resolve_limit(None).unwrap(), 25);
        assert_eq!(resolve_limit(Some(1)).unwrap(), 1);
        assert_eq!(resolve_limit(Some(100)).unwrap(), 100);
        assert!(resolve_limit(Some(0)).is_err());
        assert!(resolve_limit(Some(101)).is_err());
    }

    #[test]
    fn the_cache_key_holds_every_parameter() {
        let base = TransferFilter::default();
        let key = |f: &TransferFilter, l: i64| transfers_cache_key(7, f, l);
        let mut keys = vec![
            key(&base, 25),
            key(&base, 1),
            key(&TransferFilter { dir: Some("out".into()), ..base.clone() }, 25),
            key(&TransferFilter { dir: Some("in".into()), ..base.clone() }, 25),
            key(&TransferFilter { network: Some(0), ..base.clone() }, 25),
            key(&TransferFilter { solana_wallet: Some(true), ..base.clone() }, 25),
            key(&TransferFilter { solana_wallet: Some(false), ..base.clone() }, 25),
            key(&TransferFilter { asset: Some(AssetFilter::Other), ..base.clone() }, 25),
            key(&TransferFilter { asset: Some(AssetFilter::Origin(74, A.into())), ..base.clone() }, 25),
            key(&TransferFilter { address: Some(A.into()), ..base.clone() }, 25),
        ];
        let n = keys.len();
        keys.sort();
        keys.dedup();
        assert_eq!(keys.len(), n, "every parameter makes its own key");
        assert_eq!(
            key(&base, 25),
            "rome_via:apps_bridge_transfers:7:dir=:network=:wallet=:asset=:address=:limit=25"
        );
        assert_ne!(addresses_cache_key(7, 1), addresses_cache_key(7, 25));
    }
}

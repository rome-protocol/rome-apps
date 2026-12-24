/// Apps: the tabs of the explorer's Apps section and what each one shows.
///
/// - GET /api/v1/apps         the configured app tabs (config only, no query)
/// - GET /api/v1/apps/pools   Rome DEX pools and Aave v3 / v4 markets, from a snapshot in memory
/// - GET /api/v1/apps/bridge  Solgate stats, from the tables rome-via-enrich fills
///   (the token pages behind it are in `pair_detail`)
///
/// The explorer core knows nothing of any app: an app is a tab here, with its own source in the
/// config (`[apps.pools]`, `[solgate]`) and its own switch. Adding one means adding a tab, a source
/// and a switch in this file.
///
/// Load: a request never calls out. The pools come from a snapshot an apps poller refreshes every
/// `apps_poll_secs` (one request per source, 5 s timeout, 1 MB cap); the bridge stats are bounded
/// queries over the small Solgate tables, cached 30 s.
use axum::{extract::State, response::IntoResponse, Json};
use serde_json::Value;
use sqlx::Row;

use crate::{
    api::models::{
        AaveMarket, AaveSnapshot, AaveTotals, AppTab, AppsResponse, BridgeAmount, BridgeAsset,
        BridgeBalance, BridgeChain, BridgeEnd, BridgeHeld, BridgeMint, BridgeMintAdded, BridgeMintHome,
        BridgeOrigin, BridgeSince, BridgeSolanaCount, BridgeStats, BridgeTotals, BridgeTransfer,
        PoolsResponse, RomeDexPool, RomeDexSnapshot, RomeDexTotals,
    },
    config::Features,
    error::AppError,
    state::{AppState, AppsRuntime},
};

/// Largest answer the poller reads from an app.
const MAX_BODY_BYTES: usize = 1_000_000;
/// Timeout of one fetch from an app.
const FETCH_TIMEOUT_SECS: u64 = 5;
/// Pools kept per kind (a runaway source cannot grow the snapshot).
const MAX_POOLS: usize = 200;
/// How long the Redis copy of the snapshot lives (it only warms a restart).
const SNAPSHOT_REDIS_TTL_SECS: u64 = 3_600;
/// Freshness of the cached bridge answer.
pub(crate) const BRIDGE_TTL_SECS: u64 = 30;
/// Transfers listed in `recent`.
const RECENT_LIMIT: i64 = 20;
/// Name of the bridge product when `[solgate] name` is not set.
const DEFAULT_BRIDGE_NAME: &str = "Solgate";

// ─────────────────────────────────────────────────────────────────────────────
// GET /apps
// ─────────────────────────────────────────────────────────────────────────────

/// The tabs: an app appears only when its source is configured and its switch is on.
pub fn build_apps(features: &Features, rt: &AppsRuntime) -> Vec<AppTab> {
    let mut apps = Vec::new();
    if features.app_pools && rt.pools.is_some() {
        apps.push(AppTab {
            key: "pools".to_string(),
            title: "Pools".to_string(),
            name: None,
            url: None,
        });
    }
    if features.solgate_stats {
        if let Some(sg) = &rt.solgate {
            apps.push(AppTab {
                key: "bridge".to_string(),
                title: "Bridge".to_string(),
                name: Some(bridge_name(sg)),
                url: sg.app_url.clone(),
            });
        }
    }
    apps
}

fn bridge_name(sg: &crate::config::SolgateApiConfig) -> String {
    sg.name
        .as_deref()
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .unwrap_or(DEFAULT_BRIDGE_NAME)
        .to_string()
}

/// GET /api/v1/apps — the configured app tabs. An empty list means no Apps section.
#[utoipa::path(
    get,
    path = "/api/v1/apps",
    responses((status = 200, description = "The configured app tabs (key, title, name, url)")),
    tag = "apps"
)]
pub async fn list_apps(State(state): State<AppState>) -> impl IntoResponse {
    Json(AppsResponse {
        apps: build_apps(&state.features, &state.apps),
    })
}

// ─────────────────────────────────────────────────────────────────────────────
// GET /apps/pools
// ─────────────────────────────────────────────────────────────────────────────

fn num(v: &Value) -> Option<f64> {
    v.as_f64().filter(|x| x.is_finite())
}

fn text(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// `DRJV…6nPb` for a long address.
pub(crate) fn short(addr: &str) -> String {
    let chars: Vec<char> = addr.chars().collect();
    if chars.len() <= 10 {
        return addr.to_string();
    }
    let head: String = chars[..4].iter().collect();
    let tail: String = chars[chars.len() - 4..].iter().collect();
    format!("{head}…{tail}")
}

fn by_tvl_desc(a: &RomeDexPool, b: &RomeDexPool) -> std::cmp::Ordering {
    b.tvl_usd
        .unwrap_or(-1.0)
        .partial_cmp(&a.tvl_usd.unwrap_or(-1.0))
        .unwrap_or(std::cmp::Ordering::Equal)
}

/// The concentrated pools of one chain in Rome DEX's `/api/chains` (the array of chains; the
/// entry whose `chainId` matches has `clmm.pools[]` with `pool`, `feePips`, `symbol0`, `symbol1`).
/// The pair is "SYM0 / SYM1" and the fee tier comes from `feePips`; the endpoint carries no
/// value, so TVL and volume stay `null`.
pub fn project_clmm_pools(chains: &Value, chain_id: i64) -> Vec<RomeDexPool> {
    let Some(entry) = chains.as_array().and_then(|list| {
        list.iter().find(|c| {
            c.get("chainId").is_some_and(|id| {
                id.as_str()
                    .map(str::to_owned)
                    .or_else(|| id.as_i64().map(|n| n.to_string()))
                    == Some(chain_id.to_string())
            })
        })
    }) else {
        return Vec::new();
    };
    let Some(pools) = entry
        .get("clmm")
        .and_then(|c| c.get("pools"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    pools
        .iter()
        .filter_map(|p| {
            let addr = p.get("pool")?.as_str()?;
            let tier = p
                .get("feePips")
                .and_then(num)
                .map(|fee| format!("{:.2}%", fee / 10_000.0))
                .unwrap_or_default();
            let pair = match (text(p.get("symbol0")), text(p.get("symbol1"))) {
                (Some(a), Some(b)) => format!("{a} / {b}"),
                _ => short(addr),
            };
            Some(RomeDexPool {
                pair,
                tier,
                kind: "clmm".to_string(),
                tvl_usd: None,
                tvl_partial: false,
                vol24h_usd: None,
                vol7d_usd: None,
                pool_id: addr.to_string(),
            })
        })
        .take(MAX_POOLS)
        .collect()
}

/// Rome DEX: the constant-product pools of `/api/analytics` (pair, tier, TVL, 24 h and 7 d
/// volume) followed by the concentrated pools. `clmm` is the concentrated pools to list (fresh
/// from `project_clmm_pools`, or the previous snapshot's when that fetch failed). The total is
/// the analytics total plus its concentrated TVL. `None` when `analytics` is not an analytics
/// answer.
pub fn project_rome_dex(
    analytics: &Value,
    clmm: Vec<RomeDexPool>,
    fetched_at: &str,
) -> Option<RomeDexSnapshot> {
    if analytics.get("ok").and_then(Value::as_bool) == Some(false) {
        return None;
    }
    let pools = analytics.get("pools")?.as_array()?;
    let mut cp: Vec<RomeDexPool> = pools
        .iter()
        .filter_map(|p| {
            let a = p.get("symbolA")?.as_str()?;
            let b = p.get("symbolB")?.as_str()?;
            Some(RomeDexPool {
                pair: format!("{a} / {b}"),
                tier: p
                    .get("tier")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                kind: "cp".to_string(),
                tvl_usd: p.get("tvlUsd").and_then(num),
                tvl_partial: p
                    .get("tvlPartial")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                vol24h_usd: p.get("volumeUsd24h").and_then(num),
                vol7d_usd: p.get("volumeUsd7d").and_then(num),
                pool_id: text(p.get("poolId")).unwrap_or_default(),
            })
        })
        .take(MAX_POOLS)
        .collect();
    cp.sort_by(by_tvl_desc);

    let totals = analytics.get("totals");
    let tvl = totals.and_then(|t| t.get("tvlUsd")).and_then(num);
    let conc = totals
        .and_then(|t| t.get("concentratedTvlUsd"))
        .and_then(num)
        .unwrap_or(0.0);
    let tvl_partial = totals
        .and_then(|t| t.get("tvlPartial"))
        .and_then(Value::as_bool)
        .unwrap_or(false);

    cp.extend(clmm.into_iter().take(MAX_POOLS));
    Some(RomeDexSnapshot {
        fetched_at: fetched_at.to_string(),
        totals: RomeDexTotals {
            tvl_usd: tvl.map(|t| t + conc),
            tvl_partial,
        },
        pools: cp,
    })
}

/// An Aave market (v3 `/api/aave-config`, v4 `/api/aave-v4-config`): one row per reserve with the
/// token amounts supplied and borrowed and the two APYs (fractions). TVL is the value left in the
/// pool: supplied minus borrowed, as the app reports it (`marketTotals.availableUsd`). `None`
/// when `config` carries no reserves.
pub fn project_aave(config: &Value, fetched_at: &str) -> Option<AaveSnapshot> {
    let reserves = config.get("reserves")?.as_array()?;
    let markets: Vec<AaveMarket> = reserves
        .iter()
        .filter_map(|r| {
            Some(AaveMarket {
                asset: r.get("symbol")?.as_str()?.to_string(),
                supplied: r.get("totalSupply").and_then(num),
                borrowed: r.get("totalBorrow").and_then(num),
                supply_apy: r.get("supplyApy").and_then(num),
                borrow_apy: r.get("borrowApy").and_then(num),
            })
        })
        .take(MAX_POOLS)
        .collect();
    let tvl = config
        .get("marketTotals")
        .and_then(|m| m.get("availableUsd"))
        .and_then(num)
        .or_else(|| {
            let sum = |key: &str| -> Option<f64> {
                let vals: Vec<f64> = reserves
                    .iter()
                    .filter_map(|r| r.get(key).and_then(num))
                    .collect();
                if vals.is_empty() {
                    None
                } else {
                    Some(vals.iter().sum())
                }
            };
            Some((sum("totalSupplyUsd")? - sum("totalBorrowUsd").unwrap_or(0.0)).max(0.0))
        });
    Some(AaveSnapshot {
        fetched_at: fetched_at.to_string(),
        totals: AaveTotals { tvl_usd: tvl },
        markets,
    })
}

/// GET `url` and parse JSON: 5 s timeout, 1 MB cap (the body is read in chunks and dropped past
/// the cap), 2xx only.
async fn fetch_json(client: &reqwest::Client, url: &str) -> Result<Value, String> {
    let mut resp = client
        .get(url)
        .timeout(std::time::Duration::from_secs(FETCH_TIMEOUT_SECS))
        .header(reqwest::header::ACCEPT, "application/json")
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("status {}", resp.status()));
    }
    if resp
        .content_length()
        .is_some_and(|l| l as usize > MAX_BODY_BYTES)
    {
        return Err("response too large".to_string());
    }
    let mut buf: Vec<u8> = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|e| e.to_string())? {
        if buf.len() + chunk.len() > MAX_BODY_BYTES {
            return Err("response too large".to_string());
        }
        buf.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&buf).map_err(|e| e.to_string())
}

fn join_url(base: &str, path: &str) -> String {
    format!("{}{}", base.trim().trim_end_matches('/'), path)
}

fn now_iso() -> String {
    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn pools_redis_key(chain_id: i64) -> String {
    format!("rome_via:apps_pools:{chain_id}")
}

/// A source with no URL in config is not served: set it to `None`, so a snapshot loaded from
/// Redis (or kept from an earlier config) never outlives its source.
pub fn drop_unconfigured(snap: &mut PoolsResponse, cfg: &crate::config::PoolsConfig) {
    if cfg.rome_dex_url.is_none() {
        snap.rome_dex = None;
    }
    if cfg.aave_url.is_none() {
        snap.aave = None;
    }
    if cfg.aave_v4_url.is_none() {
        snap.aave_v4 = None;
    }
}

/// One round of the apps poller: fetch every configured source, keep the previous snapshot of a
/// source that fails, store the result in memory (and a copy in Redis for a restart).
pub async fn refresh_pools_once(state: &AppState) {
    let Some(cfg) = state.apps.pools.clone() else {
        return;
    };
    let chain = state.chain_id;
    let mut snap = state.pools.read().await.clone();
    drop_unconfigured(&mut snap, &cfg);
    let fetched_at = now_iso();

    if let Some(base) = &cfg.rome_dex_url {
        match fetch_json(
            &state.http,
            &join_url(base, &format!("/api/analytics?chain={chain}")),
        )
        .await
        {
            Ok(analytics) => {
                let clmm = match fetch_json(&state.http, &join_url(base, "/api/chains")).await {
                    Ok(v) => project_clmm_pools(&v, chain),
                    Err(e) => {
                        tracing::warn!(error = %e, "apps poller: rome dex chains failed, keeping the last ones");
                        snap.rome_dex
                            .as_ref()
                            .map(|s| {
                                s.pools
                                    .iter()
                                    .filter(|p| p.kind == "clmm")
                                    .cloned()
                                    .collect::<Vec<RomeDexPool>>()
                            })
                            .unwrap_or_default()
                    }
                };
                match project_rome_dex(&analytics, clmm, &fetched_at) {
                    Some(s) => snap.rome_dex = Some(s),
                    None => tracing::warn!(
                        "apps poller: rome dex analytics has no pools, keeping the last snapshot"
                    ),
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "apps poller: rome dex analytics failed, keeping the last snapshot")
            }
        }
    }
    if let Some(base) = &cfg.aave_url {
        match fetch_json(
            &state.http,
            &join_url(base, &format!("/api/aave-config?chainId={chain}")),
        )
        .await
        {
            Ok(v) => match project_aave(&v, &fetched_at) {
                Some(s) => snap.aave = Some(s),
                None => tracing::warn!(
                    "apps poller: aave v3 answer has no reserves, keeping the last snapshot"
                ),
            },
            Err(e) => {
                tracing::warn!(error = %e, "apps poller: aave v3 failed, keeping the last snapshot")
            }
        }
    }
    if let Some(base) = &cfg.aave_v4_url {
        match fetch_json(
            &state.http,
            &join_url(base, &format!("/api/aave-v4-config?chainId={chain}")),
        )
        .await
        {
            Ok(v) => match project_aave(&v, &fetched_at) {
                Some(s) => snap.aave_v4 = Some(s),
                None => tracing::warn!(
                    "apps poller: aave v4 answer has no reserves, keeping the last snapshot"
                ),
            },
            Err(e) => {
                tracing::warn!(error = %e, "apps poller: aave v4 failed, keeping the last snapshot")
            }
        }
    }

    *state.pools.write().await = snap.clone();
    if let Some(mut redis) = state.redis.clone() {
        if let Ok(raw) = serde_json::to_string(&snap) {
            let _: Result<String, _> = redis::AsyncCommands::set_ex(
                &mut redis,
                pools_redis_key(chain),
                raw,
                SNAPSHOT_REDIS_TTL_SECS,
            )
            .await;
        }
    }
}

/// Load the snapshot a previous process left in Redis, so a restart serves data at once.
pub async fn warm_pools_from_redis(state: &AppState) {
    let Some(mut redis) = state.redis.clone() else {
        return;
    };
    let cached: Result<Option<String>, _> =
        redis::AsyncCommands::get(&mut redis, pools_redis_key(state.chain_id)).await;
    if let Ok(Some(raw)) = cached {
        if let Ok(mut snap) = serde_json::from_str::<PoolsResponse>(&raw) {
            if let Some(cfg) = &state.apps.pools {
                drop_unconfigured(&mut snap, cfg);
            }
            *state.pools.write().await = snap;
        }
    }
}

/// Spawn the apps poller: one task per process, a round every `every`, the first one at once.
/// Call it only with `[features] app_pools` on and `[apps.pools]` configured.
pub fn spawn_pools_poller(state: AppState, every: std::time::Duration) {
    tokio::spawn(async move {
        warm_pools_from_redis(&state).await;
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            refresh_pools_once(&state).await;
        }
    });
}

/// GET /api/v1/apps/pools — Rome DEX pools and Aave v3 / v4 markets from the poller's snapshot
/// (a memory read). A source is `null` until its first fetch succeeds. 404 while
/// `[features] app_pools` is off or `[apps.pools]` is not configured.
#[utoipa::path(
    get,
    path = "/api/v1/apps/pools",
    responses(
        (status = 200, description = "Snapshot of Rome DEX pools and Aave v3 / v4 markets (romeDex, aave, aaveV4)"),
        (status = 404, description = "Switched off or not configured", body = crate::error::ProblemJson)
    ),
    tag = "apps"
)]
pub async fn pools(State(state): State<AppState>) -> Result<impl IntoResponse, AppError> {
    if !state.features.app_pools || state.apps.pools.is_none() {
        return Err(AppError::NotFound("pools are not enabled".to_string()));
    }
    let snap = state.pools.read().await.clone();
    Ok(Json(snap))
}

// ─────────────────────────────────────────────────────────────────────────────
// GET /apps/bridge
// ─────────────────────────────────────────────────────────────────────────────

pub(crate) fn iso_from_unix(ts: i64) -> String {
    chrono::DateTime::from_timestamp(ts, 0)
        .unwrap_or_default()
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string()
}

pub(crate) fn network_name(sg: &crate::config::SolgateApiConfig, id: i64) -> String {
    sg.networks
        .iter()
        .find(|n| n.id as i64 == id)
        .map(|n| n.name.clone())
        .unwrap_or_else(|| format!("Network {id}"))
}

/// `held` kind as the response names it.
fn held_kind_name(stored: &str) -> String {
    match stored {
        "wrapped_supply" => "wrapped".to_string(),
        other => other.to_string(),
    }
}

/// Solgate stats from the tables rome-via-enrich fills (`solgate_transfers`, `solgate_tokens`,
/// `solgate_token_forms`, `solgate_held`, `token_metadata`): per-direction counts, distinct users,
/// per-asset and per-network sums, the latest transfers. Amounts are raw integer strings.
///
/// An asset is an origin token, whatever Rome forms it has had: its in and out sum over all its
/// transfers, and its held amount sums the held read of every form the bridge has had (with the
/// Solana side on, a removed one too; with it off, only the ones the bridge still has). The token
/// shown is the current form's `wrapper()` (the Rome ERC-20 users hold) when it is an adapter, else
/// the current form. Transfers of an origin the bridge never mapped are one "Other tokens" group,
/// with counts only (no common unit).
pub async fn bridge_stats(
    db: &sqlx::PgPool,
    chain_id: i64,
    sg: &crate::config::SolgateApiConfig,
) -> Result<BridgeStats, AppError> {
    bridge_stats_with(db, chain_id, sg, false).await
}

/// `enrich_cursors.worker` of rome-via-enrich's Solana replay marker and of the bridge tail.
const SOLANA_MARKER_WORKER: &str = "solgate_solana";
const BRIDGE_CURSOR_WORKER: &str = "solgate_bridge";

/// Whether the Solana data is complete: the enrich marker exists and the bridge tail's cursor has
/// reached the slot the marker holds. Before that (switch off in enrich, replay running, or enrich
/// not yet migrated) the Solana fields would show a partial picture, so they are left out.
pub async fn solana_ready(db: &sqlx::PgPool, chain_id: i64) -> Result<bool, AppError> {
    let row = sqlx::query(
        r#"
        SELECT (SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2) AS marker,
               (SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $3) AS cursor
        "#,
    )
    .bind(chain_id)
    .bind(SOLANA_MARKER_WORKER)
    .bind(BRIDGE_CURSOR_WORKER)
    .fetch_one(db)
    .await?;
    let marker = row.try_get::<Option<i64>, _>("marker").ok().flatten();
    let cursor = row.try_get::<Option<i64>, _>("cursor").ok().flatten();
    Ok(matches!((marker, cursor), (Some(m), Some(c)) if c >= m))
}

/// [`bridge_stats`], plus the Solana fields when `solana` is true (the API switch is on) and
/// [`solana_ready`] holds. With `solana` false the queries and the answer are today's.
pub async fn bridge_stats_with(
    db: &sqlx::PgPool,
    chain_id: i64,
    sg: &crate::config::SolgateApiConfig,
    solana: bool,
) -> Result<BridgeStats, AppError> {
    let solana = solana && solana_ready(db, chain_id).await?;
    let totals_row = sqlx::query(
        r#"
        SELECT COUNT(*) FILTER (WHERE direction = 'out')::BIGINT AS outs,
               COUNT(*) FILTER (WHERE direction = 'in')::BIGINT  AS ins,
               COUNT(DISTINCT rome_address)::BIGINT              AS users,
               COUNT(DISTINCT network_id)::BIGINT                AS chains
        FROM rome_via.solgate_transfers
        WHERE chain_id = $1
        "#,
    )
    .bind(chain_id)
    .fetch_one(db)
    .await?;
    let get = |r: &sqlx::postgres::PgRow, k: &str| -> i64 {
        r.try_get::<Option<i64>, _>(k).ok().flatten().unwrap_or(0)
    };
    let totals = BridgeTotals {
        out: get(&totals_row, "outs"),
        in_: get(&totals_row, "ins"),
        distinct_addresses: get(&totals_row, "users"),
        connected_chains: get(&totals_row, "chains"),
    };

    let asset_rows = sqlx::query(
        r#"
        SELECT COALESCE(t.wrapper, t.rome_token) AS asset_addr,
               (t.chain_id IS NOT NULL)          AS mapped,
               g.origin_network, g.origin_address,
               tm.mint                           AS tm_mint,
               g.out_n, g.out_amt, g.in_n, g.in_amt,
               COALESCE(NULLIF(t.symbol, ''), tm.symbol) AS symbol,
               COALESCE(t.decimals, tm.decimals::INT)    AS decimals,
               hh.held_amt                       AS held_amt,
               hh.held_kind                      AS held_kind,
               to_char(hh.read_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS read_at
        FROM (
            SELECT st.origin_network, st.origin_address,
                   COUNT(*) FILTER (WHERE st.direction = 'out')::BIGINT AS out_n,
                   COALESCE(TRUNC(SUM(st.amount) FILTER (WHERE st.direction = 'out')), 0)::TEXT AS out_amt,
                   COUNT(*) FILTER (WHERE st.direction = 'in')::BIGINT  AS in_n,
                   COALESCE(TRUNC(SUM(st.amount) FILTER (WHERE st.direction = 'in')), 0)::TEXT  AS in_amt
            FROM rome_via.solgate_transfers st
            WHERE st.chain_id = $1
            GROUP BY st.origin_network, st.origin_address
        ) g
        LEFT JOIN rome_via.solgate_tokens t
               ON t.chain_id = $1 AND t.origin_network = g.origin_network AND t.origin_address = g.origin_address
        LEFT JOIN rome_via.token_metadata tm
               ON tm.chain_id = $1 AND tm.address = COALESCE(t.wrapper, t.rome_token)
        LEFT JOIN LATERAL (
            SELECT SUM(h.held_raw)::TEXT AS held_amt,
                   (ARRAY_AGG(h.held_kind ORDER BY (f.rome_token <> t.rome_token), f.first_slot DESC)
                        FILTER (WHERE h.rome_token IS NOT NULL))[1] AS held_kind,
                   MIN(h.read_at) AS read_at
            FROM rome_via.solgate_token_forms f
            LEFT JOIN rome_via.solgate_held h USING (chain_id, rome_token)
            WHERE f.chain_id = $1
              AND f.origin_network = g.origin_network AND f.origin_address = g.origin_address
              AND ($2 OR f.removed_slot IS NULL)
        ) hh ON true
        "#,
    )
    .bind(chain_id)
    .bind(solana)
    .fetch_all(db)
    .await?;
    // With the Solana side on every form counts, one the bridge removed too (its holders keep that
    // supply), so a factory replacement or upgrade never breaks the balance.
    let balances = if solana {
        Some(load_balances(db, chain_id).await?)
    } else {
        None
    };

    let mint_kinds = if solana {
        Some(load_mint_kinds(db, chain_id).await?)
    } else {
        None
    };
    let mut assets: Vec<BridgeAsset> = Vec::new();
    let mut other: Option<BridgeAsset> = None;
    for r in &asset_rows {
        let asset_addr: Option<String> = r
            .try_get::<Option<String>, _>("asset_addr")
            .ok()
            .flatten()
            .filter(|_| r.try_get::<bool, _>("mapped").unwrap_or(false));
        let out_n = get(r, "out_n");
        let in_n = get(r, "in_n");
        match asset_addr {
            Some(addr) => {
                let symbol = r
                    .try_get::<Option<String>, _>("symbol")
                    .ok()
                    .flatten()
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| short(&addr));
                let held = r
                    .try_get::<Option<String>, _>("held_amt")
                    .ok()
                    .flatten()
                    .map(|amount| BridgeHeld {
                        amount,
                        kind: held_kind_name(
                            &r.try_get::<Option<String>, _>("held_kind")
                                .ok()
                                .flatten()
                                .unwrap_or_default(),
                        ),
                        read_at: r
                            .try_get::<Option<String>, _>("read_at")
                            .ok()
                            .flatten()
                            .unwrap_or_default(),
                    });
                assets.push(BridgeAsset {
                    token: Some(addr.clone()),
                    symbol,
                    decimals: r.try_get::<Option<i32>, _>("decimals").ok().flatten(),
                    out: BridgeAmount {
                        count: out_n,
                        amount: r.try_get::<Option<String>, _>("out_amt").ok().flatten(),
                    },
                    in_: BridgeAmount {
                        count: in_n,
                        amount: r.try_get::<Option<String>, _>("in_amt").ok().flatten(),
                    },
                    held,
                    balance: balances.as_ref().and_then(|b| {
                        b.get(&(
                            r.try_get::<i64, _>("origin_network").unwrap_or(0),
                            r.try_get::<String, _>("origin_address").unwrap_or_default(),
                        ))
                        .cloned()
                    }),
                    origin: mint_kinds.as_ref().map(|_| {
                        Some(BridgeOrigin {
                            network_id: r.try_get::<i64, _>("origin_network").unwrap_or(0),
                            address: r
                                .try_get::<String, _>("origin_address")
                                .unwrap_or_default(),
                        })
                    }),
                    start: mint_kinds.as_ref().map(|kinds| {
                        start_of(
                            sg,
                            kinds,
                            Some(addr.as_str()),
                            r.try_get::<i64, _>("origin_network").unwrap_or(0),
                            r.try_get::<Option<String>, _>("tm_mint")
                                .ok()
                                .flatten()
                                .as_deref(),
                        )
                    }),
                });
            }
            None => {
                let o = other.get_or_insert_with(|| BridgeAsset {
                    token: None,
                    symbol: "Other tokens".to_string(),
                    decimals: None,
                    out: BridgeAmount {
                        count: 0,
                        amount: None,
                    },
                    in_: BridgeAmount {
                        count: 0,
                        amount: None,
                    },
                    held: None,
                    balance: None,
                    origin: mint_kinds.as_ref().map(|_| None),
                    start: mint_kinds.as_ref().map(|_| None),
                });
                o.out.count += out_n;
                o.in_.count += in_n;
            }
        }
    }
    assets.sort_by(|a, b| {
        (b.out.count + b.in_.count)
            .cmp(&(a.out.count + a.in_.count))
            .then_with(|| a.symbol.cmp(&b.symbol))
    });
    assets.extend(other);

    let chain_rows = sqlx::query(
        r#"
        SELECT network_id,
               COUNT(*) FILTER (WHERE direction = 'out')::BIGINT AS out_n,
               COUNT(*) FILTER (WHERE direction = 'in')::BIGINT  AS in_n
        FROM rome_via.solgate_transfers
        WHERE chain_id = $1
        GROUP BY network_id
        "#,
    )
    .bind(chain_id)
    .fetch_all(db)
    .await?;
    let mut chains: Vec<BridgeChain> = chain_rows
        .iter()
        .map(|r| {
            let network_id = r.try_get::<i64, _>("network_id").unwrap_or(0);
            BridgeChain {
                network_id,
                name: network_name(sg, network_id),
                out: get(r, "out_n"),
                in_: get(r, "in_n"),
                solana: None,
            }
        })
        .collect();
    let mut solana_total: Option<BridgeSolanaCount> = None;
    if solana {
        let split = sqlx::query(
            r#"
            SELECT network_id,
                   COUNT(*) FILTER (WHERE direction = 'out' AND solana_wallet IS NOT NULL)::BIGINT AS out_n,
                   COUNT(*) FILTER (WHERE direction = 'in'  AND solana_wallet IS NOT NULL)::BIGINT AS in_n
            FROM rome_via.solgate_transfers
            WHERE chain_id = $1
            GROUP BY network_id
            "#,
        )
        .bind(chain_id)
        .fetch_all(db)
        .await?;
        let mut total = BridgeSolanaCount { out: 0, in_: 0 };
        for r in &split {
            let id = r.try_get::<i64, _>("network_id").unwrap_or(0);
            let c = BridgeSolanaCount {
                out: get(r, "out_n"),
                in_: get(r, "in_n"),
            };
            total.out += c.out;
            total.in_ += c.in_;
            if let Some(ch) = chains.iter_mut().find(|ch| ch.network_id == id) {
                ch.solana = Some(c);
            }
        }
        for ch in chains.iter_mut() {
            ch.solana.get_or_insert(BridgeSolanaCount { out: 0, in_: 0 });
        }
        solana_total = Some(total);
    }
    chains.sort_by(|a, b| {
        (b.out + b.in_)
            .cmp(&(a.out + a.in_))
            .then_with(|| a.network_id.cmp(&b.network_id))
    });

    let wallet_col = if solana { ",\n               st.solana_wallet" } else { "" };
    let recent_sql = format!(
        r#"
        SELECT st.direction,
               TRUNC(st.amount)::TEXT AS amount,
               COALESCE(t.wrapper, t.rome_token) AS token_addr,
               COALESCE(NULLIF(t.symbol, ''), tm.symbol) AS symbol,
               COALESCE(t.decimals, tm.decimals::INT)    AS decimals,
               st.network_id,
               st.rome_address,
               st.tx_hash,
               st.block_ts{wallet_col}
        FROM rome_via.solgate_transfers st
        LEFT JOIN rome_via.solgate_tokens t
               ON t.chain_id = st.chain_id AND t.origin_network = st.origin_network
              AND t.origin_address = st.origin_address
        LEFT JOIN rome_via.token_metadata tm
               ON tm.chain_id = st.chain_id AND tm.address = COALESCE(t.wrapper, t.rome_token)
        WHERE st.chain_id = $1
        ORDER BY st.slot_number DESC, st.log_index DESC, st.tx_hash DESC
        LIMIT $2
        "#
    );
    let recent_rows = sqlx::query(&recent_sql)
    .bind(chain_id)
    .bind(RECENT_LIMIT)
    .fetch_all(db)
    .await?;
    let recent: Vec<BridgeTransfer> = recent_rows
        .iter()
        .map(|r| {
            let recent_token: Option<String> =
                r.try_get::<Option<String>, _>("token_addr").ok().flatten();
            BridgeTransfer {
                direction: r.try_get::<String, _>("direction").unwrap_or_default(),
                amount: r
                    .try_get::<Option<String>, _>("amount")
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| "0".to_string()),
                token: recent_token,
                symbol: r.try_get::<Option<String>, _>("symbol").ok().flatten(),
                decimals: r.try_get::<Option<i32>, _>("decimals").ok().flatten(),
                network_id: r.try_get::<i64, _>("network_id").unwrap_or(0),
                rome_address: r
                    .try_get::<Option<String>, _>("rome_address")
                    .ok()
                    .flatten(),
                tx_hash: r.try_get::<String, _>("tx_hash").unwrap_or_default(),
                block_ts: r
                    .try_get::<Option<i64>, _>("block_ts")
                    .ok()
                    .flatten()
                    .map(iso_from_unix),
                solana_wallet: if solana {
                    r.try_get::<Option<String>, _>("solana_wallet")
                        .ok()
                        .flatten()
                } else {
                    None
                },
            }
        })
        .collect();

    let mints = if let Some(kinds) = &mint_kinds {
        Some(solana_mints(db, chain_id, sg, &chains, kinds).await?)
    } else {
        None
    };

    let start_block = sg.start_block.min(i64::MAX as u64) as i64;
    let since_ts: Option<i64> = sqlx::query_scalar::<_, Option<i64>>(
        "SELECT params_block_timestamp::BIGINT FROM rome_via.eth_block
         WHERE chain_id = $1 AND params_number >= $2
         ORDER BY params_number ASC LIMIT 1",
    )
    .bind(chain_id)
    .bind(start_block)
    .fetch_optional(db)
    .await?
    .flatten();

    Ok(BridgeStats {
        name: bridge_name(sg),
        url: sg.app_url.clone(),
        bridge: sg.bridge_address.to_lowercase(),
        network_id: sg.network_id.unwrap_or(0) as i64,
        since: BridgeSince {
            block: start_block,
            ts: since_ts.map(iso_from_unix),
        },
        totals,
        assets,
        chains,
        recent,
        solana: solana_total,
        mints,
        issuer_tokens: None,
    })
}

/// The balance of each asset (origin key), from one read: what the asset's forms held, as of one slot
/// of the tail, against what its transfers up to that slot say. A row is returned only for an asset
/// the comparison is exact for: every form has a held row, all rows are of the same slot `S`, the
/// bridge cursor has reached `S`, and no form is a funded reserve (a not-mintable sovereign form
/// holds a reserve, not a transfer result).
///
/// With `in_S`, `out_S`, `rb_S` the sums of the in rows, the out rows and the rolled-back sends with
/// slot at most `S` (a rolled-back send is still an outflow: its tokens stay burned or locked):
/// - held read as the bridge's balance (a Rome-origin token): `expected = out_S + rb_S - in_S`;
/// - held read as supply (wrapped or sovereign mintable): `expected = in_S - out_S - rb_S`;
/// - `diff = held - expected`; `state` is `balanced` at 0, `off` otherwise. Integers only.
pub(crate) async fn load_balances(
    db: &sqlx::PgPool,
    chain_id: i64,
) -> Result<std::collections::HashMap<(i64, String), BridgeBalance>, AppError> {
    let cursor: Option<i64> = sqlx::query_scalar(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2",
    )
    .bind(chain_id)
    .bind(BRIDGE_CURSOR_WORKER)
    .fetch_optional(db)
    .await?;
    let rows = sqlx::query(
        r#"
        SELECT g.origin_network, g.origin_address,
               hh.held_amt, hh.held_kind, hh.forms_n, hh.read_n, hh.marked_n, hh.as_of_min, hh.as_of_max,
               hh.as_of_block, hh.reserve,
               TRUNC(tt.in_s)::TEXT AS in_s, TRUNC(tt.out_s)::TEXT AS out_s,
               rb.rb_n, TRUNC(rb.rb_amt)::TEXT AS rb_amt,
               TRUNC(CASE WHEN hh.held_kind = 'held' THEN tt.out_s + rb.rb_amt - tt.in_s
                          ELSE tt.in_s - tt.out_s - rb.rb_amt END)::TEXT AS expected,
               TRUNC(hh.held_raw - CASE WHEN hh.held_kind = 'held' THEN tt.out_s + rb.rb_amt - tt.in_s
                                        ELSE tt.in_s - tt.out_s - rb.rb_amt END)::TEXT AS diff
        FROM (SELECT DISTINCT origin_network, origin_address
              FROM rome_via.solgate_transfers WHERE chain_id = $1) g
        LEFT JOIN rome_via.solgate_tokens t
               ON t.chain_id = $1 AND t.origin_network = g.origin_network AND t.origin_address = g.origin_address
        LEFT JOIN LATERAL (
            SELECT SUM(h.held_raw) AS held_raw,
                   TRUNC(SUM(h.held_raw))::TEXT AS held_amt,
                   (ARRAY_AGG(h.held_kind ORDER BY (f.rome_token <> t.rome_token), f.first_slot DESC)
                        FILTER (WHERE h.rome_token IS NOT NULL))[1] AS held_kind,
                   COUNT(*)::BIGINT AS forms_n,
                   COUNT(h.rome_token)::BIGINT AS read_n,
                   COUNT(h.as_of_slot)::BIGINT AS marked_n,
                   MIN(h.as_of_slot) AS as_of_min, MAX(h.as_of_slot) AS as_of_max,
                   MAX(h.as_of_block) AS as_of_block,
                   COALESCE(BOOL_OR(f.not_mintable AND f.kind <> 'rome'), false) AS reserve
            FROM rome_via.solgate_token_forms f
            LEFT JOIN rome_via.solgate_held h USING (chain_id, rome_token)
            WHERE f.chain_id = $1
              AND f.origin_network = g.origin_network AND f.origin_address = g.origin_address
        ) hh ON true
        LEFT JOIN LATERAL (
            SELECT COALESCE(SUM(st.amount) FILTER (WHERE st.direction = 'in'), 0)  AS in_s,
                   COALESCE(SUM(st.amount) FILTER (WHERE st.direction = 'out'), 0) AS out_s
            FROM rome_via.solgate_transfers st
            WHERE st.chain_id = $1 AND st.origin_network = g.origin_network
              AND st.origin_address = g.origin_address AND st.slot_number <= hh.as_of_max
        ) tt ON true
        LEFT JOIN LATERAL (
            SELECT COUNT(*)::BIGINT AS rb_n, COALESCE(SUM(r.amount), 0) AS rb_amt
            FROM rome_via.solgate_rolled_back r
            WHERE r.chain_id = $1 AND r.origin_network = g.origin_network
              AND r.origin_address = g.origin_address AND r.slot_number <= hh.as_of_max
        ) rb ON true
        "#,
    )
    .bind(chain_id)
    .fetch_all(db)
    .await?;
    let mut out = std::collections::HashMap::new();
    for r in &rows {
        let n = |k: &str| r.try_get::<Option<i64>, _>(k).ok().flatten();
        let text = |k: &str| r.try_get::<Option<String>, _>(k).ok().flatten();
        let (Some(forms), Some(read), Some(marked)) = (n("forms_n"), n("read_n"), n("marked_n"))
        else {
            continue;
        };
        let (Some(lo), Some(hi)) = (n("as_of_min"), n("as_of_max")) else {
            continue;
        };
        let reserve = r.try_get::<bool, _>("reserve").unwrap_or(true);
        if forms == 0 || forms != read || forms != marked || lo != hi || reserve || !cursor.is_some_and(|c| c >= hi) {
            continue;
        }
        let (Some(held), Some(expected), Some(diff)) =
            (text("held_amt"), text("expected"), text("diff"))
        else {
            continue;
        };
        let rb_n = n("rb_n").unwrap_or(0);
        let rolled_back = (rb_n > 0).then(|| BridgeAmount {
            count: rb_n,
            amount: text("rb_amt"),
        });
        let state = if diff == "0" { "balanced" } else { "off" };
        out.insert(
            (
                r.try_get::<i64, _>("origin_network").unwrap_or(0),
                r.try_get::<String, _>("origin_address").unwrap_or_default(),
            ),
            BridgeBalance {
                expected,
                held,
                diff,
                state: state.to_string(),
                as_of_block: n("as_of_block").unwrap_or(0),
                rolled_back,
            },
        );
    }
    Ok(out)
}

/// What `solgate_mints` says a token is: where it was born and, for an EVM-born one, the home network.
/// Looked up by the ERC-20 (`token`) or by the adapter an EVM-born row also carries.
pub(crate) struct MintKinds {
    by_token: std::collections::HashMap<String, (String, Option<i64>)>,
    by_adapter: std::collections::HashMap<String, (String, Option<i64>)>,
}

impl MintKinds {
    fn get(&self, token: &str) -> Option<&(String, Option<i64>)> {
        self.by_token.get(token).or_else(|| self.by_adapter.get(token))
    }
}

/// Every `solgate_mints` row of the chain, a live row over a not-live one and a newer over an older
/// when a token has several.
pub(crate) async fn load_mint_kinds(db: &sqlx::PgPool, chain_id: i64) -> Result<MintKinds, AppError> {
    let rows = sqlx::query(
        r#"
        SELECT token, adapter, born, origin_network
        FROM rome_via.solgate_mints
        WHERE chain_id = $1
        ORDER BY (live IS TRUE), added_slot, added_by
        "#,
    )
    .bind(chain_id)
    .fetch_all(db)
    .await?;
    let mut kinds = MintKinds {
        by_token: Default::default(),
        by_adapter: Default::default(),
    };
    for r in &rows {
        let born = r.try_get::<String, _>("born").unwrap_or_default();
        let home = r.try_get::<Option<i64>, _>("origin_network").ok().flatten();
        if let Ok(erc20) = r.try_get::<String, _>("token") {
            kinds.by_token.insert(erc20, (born.clone(), home));
        }
        if let Some(adapter) = r.try_get::<Option<String>, _>("adapter").ok().flatten() {
            kinds.by_adapter.insert(adapter, (born, home));
        }
    }
    Ok(kinds)
}

fn end_chain(sg: &crate::config::SolgateApiConfig, id: i64) -> BridgeEnd {
    BridgeEnd {
        end: "chain".to_string(),
        network_id: Some(id),
        name: Some(network_name(sg, id)),
    }
}

fn end_plain(end: &str) -> BridgeEnd {
    BridgeEnd {
        end: end.to_string(),
        network_id: None,
        name: None,
    }
}

/// Where an asset started. One rule for By asset and Token pairs, so they always agree:
/// 1. `solgate_mints` knows the asset's ERC-20: `solana` when born on Solana, else its home network;
/// 2. else the bridge records it as a Rome token (origin network = this chain's network id):
///    `solana` when `token_metadata.mint` is set (the ERC-20 is the view of a Solana mint), else `rome`;
/// 3. else the chain it came from (`origin_network`).
///
/// "Other tokens" (no mapped token) has no start; its caller does not ask.
pub(crate) fn start_of(
    sg: &crate::config::SolgateApiConfig,
    kinds: &MintKinds,
    token: Option<&str>,
    origin_network: i64,
    metadata_mint: Option<&str>,
) -> Option<BridgeEnd> {
    if let Some((born, home)) = token.and_then(|t| kinds.get(t)) {
        if born == "solana" {
            return Some(end_plain("solana"));
        }
        if let Some(net) = home {
            return Some(end_chain(sg, *net));
        }
    }
    if sg.network_id.map(|n| n as i64) == Some(origin_network) {
        return Some(end_plain(if metadata_mint.is_some_and(|m| !m.is_empty()) {
            "solana"
        } else {
            "rome"
        }));
    }
    Some(end_chain(sg, origin_network))
}

/// The ends every origin reached, from `solgate_transfers`: a chain it was sent to, `rome` when an
/// EVM wallet claimed it, `solana` when a Solana wallet claimed it.
async fn went_to_by_origin(
    db: &sqlx::PgPool,
    chain_id: i64,
) -> Result<std::collections::HashMap<(i64, String), Vec<(String, Option<i64>)>>, AppError> {
    let rows = sqlx::query(
        r#"
        SELECT st.origin_network, st.origin_address,
               CASE WHEN st.direction = 'out'         THEN 'chain'
                    WHEN st.solana_wallet IS NOT NULL THEN 'solana'
                    ELSE 'rome' END                                  AS end_kind,
               CASE WHEN st.direction = 'out' THEN st.network_id END AS end_network
        FROM rome_via.solgate_transfers st
        WHERE st.chain_id = $1
        GROUP BY 1, 2, 3, 4
        "#,
    )
    .bind(chain_id)
    .fetch_all(db)
    .await?;
    let mut by: std::collections::HashMap<(i64, String), Vec<(String, Option<i64>)>> =
        Default::default();
    for r in &rows {
        let key = (
            r.try_get::<i64, _>("origin_network").unwrap_or(0),
            r.try_get::<String, _>("origin_address").unwrap_or_default(),
        );
        by.entry(key).or_default().push((
            r.try_get::<String, _>("end_kind").unwrap_or_default(),
            r.try_get::<Option<i64>, _>("end_network").ok().flatten(),
        ));
    }
    Ok(by)
}

/// The Solana mints and ERC-20s Solgate carries today, newest first: the `solgate_mints` rows whose
/// last read of the current book said the asset can move (`live`). An EVM-born row also needs the
/// bridge to map its origin to the adapter. Each row carries where it started and the ends it
/// reached (`wentTo`: Solana, Rome, then chains in the `chains` order, the start left out).
async fn solana_mints(
    db: &sqlx::PgPool,
    chain_id: i64,
    sg: &crate::config::SolgateApiConfig,
    chains: &[BridgeChain],
    kinds: &MintKinds,
) -> Result<Vec<BridgeMint>, AppError> {
    let rows = sqlx::query(
        r#"
        SELECT m.token, m.born, COALESCE(m.mint, tm.mint) AS mint,
               m.origin_network, m.origin_address,
               m.added_event, m.added_by, m.added_tx, m.added_ts,
               COALESCE(NULLIF(tk.symbol, ''), tm.symbol) AS symbol,
               COALESCE(tk.decimals, tm.decimals::INT)     AS decimals
        FROM rome_via.solgate_mints m
        LEFT JOIN rome_via.token_metadata tm
               ON tm.chain_id = m.chain_id AND tm.address = m.token
        LEFT JOIN LATERAL (
            SELECT k.symbol, k.decimals, k.chain_id
            FROM rome_via.solgate_tokens k
            WHERE k.chain_id = m.chain_id
              AND k.rome_token = COALESCE(m.adapter, m.token)
              AND (m.born = 'solana'
                   OR (k.origin_network = m.origin_network AND k.origin_address = m.origin_address))
            ORDER BY k.set_slot DESC NULLS LAST
            LIMIT 1
        ) tk ON true
        WHERE m.chain_id = $1
          AND m.live = true
          AND (m.born = 'solana' OR tk.chain_id IS NOT NULL)
        ORDER BY m.added_slot DESC, m.token
        "#,
    )
    .bind(chain_id)
    .fetch_all(db)
    .await?;
    let reached = went_to_by_origin(db, chain_id).await?;
    let text = |r: &sqlx::postgres::PgRow, k: &str| -> Option<String> {
        r.try_get::<Option<String>, _>(k).ok().flatten()
    };
    // Order of ends: Solana, Rome, then the chains as `chains` lists them.
    let rank = |e: &BridgeEnd| -> usize {
        match e.end.as_str() {
            "solana" => 0,
            "rome" => 1,
            _ => {
                2 + chains
                    .iter()
                    .position(|c| Some(c.network_id) == e.network_id)
                    .unwrap_or(chains.len())
            }
        }
    };
    Ok(rows
        .iter()
        .map(|r| {
            let born = text(r, "born").unwrap_or_default();
            let token = text(r, "token").unwrap_or_default();
            let origin_net = r.try_get::<Option<i64>, _>("origin_network").ok().flatten();
            let origin_addr = text(r, "origin_address");
            let home = if born == "evm" {
                match (origin_net, origin_addr.clone()) {
                    (Some(network_id), Some(address)) => Some(BridgeMintHome {
                        name: network_name(sg, network_id),
                        network_id,
                        address,
                    }),
                    _ => None,
                }
            } else {
                None
            };
            let start = start_of(sg, kinds, Some(&token), origin_net.unwrap_or(0), None)
                .unwrap_or_else(|| end_plain("solana"));
            // The origin key the bridge's transfers carry: a Solana-born token is a Rome-origin
            // token of this chain; an EVM-born one is its home token.
            let origin_key = if born == "solana" {
                sg.network_id.map(|n| (n as i64, token.clone()))
            } else {
                origin_net.zip(origin_addr)
            };
            let mut went_to: Vec<BridgeEnd> = origin_key
                .and_then(|k| reached.get(&k))
                .map(|ends| {
                    ends.iter()
                        .map(|(kind, net)| match (kind.as_str(), net) {
                            ("chain", Some(n)) => end_chain(sg, *n),
                            (other, _) => end_plain(other),
                        })
                        .filter(|e| *e != start)
                        .collect()
                })
                .unwrap_or_default();
            went_to.sort_by_key(|e| rank(e));
            went_to.dedup();
            BridgeMint {
                token,
                symbol: text(r, "symbol").filter(|v| !v.is_empty()),
                decimals: r.try_get::<Option<i32>, _>("decimals").ok().flatten(),
                mint: text(r, "mint"),
                born,
                home,
                added: BridgeMintAdded {
                    ts: r
                        .try_get::<Option<i64>, _>("added_ts")
                        .ok()
                        .flatten()
                        .map(iso_from_unix),
                    tx_hash: text(r, "added_tx").unwrap_or_default(),
                    contract: text(r, "added_by").unwrap_or_default(),
                    event: text(r, "added_event").unwrap_or_default(),
                },
                start,
                went_to,
            }
        })
        .collect())
}

/// GET /api/v1/apps/bridge — Solgate stats since the bridge start block, from the logs the bridge
/// itself emitted. 404 while `[features] solgate_stats` is off or `[solgate]` is not configured.
#[utoipa::path(
    get,
    path = "/api/v1/apps/bridge",
    responses(
        (status = 200, description = "Solgate totals, per-asset and per-network figures, latest transfers. With the solgate_solana switch on and its replay caught up: also `solana` {out,in} (transfers whose Rome side is a Solana wallet), `chains[].solana` {out,in}, `recent[].solanaWallet` (base58) and `mints[]` (token, symbol, decimals, mint, born evm|solana, home {networkId,address,name}|null, added {ts,txHash,contract,event}, start {end,networkId?,name?}, wentTo [{end,networkId?,name?}]), `assets[].origin` {networkId,address}|null, `assets[].start` {end,networkId?,name?}|null and `assets[].balance` {expected,held,diff (signed),state balanced|off,asOfBlock,rolledBack? {count,amount}} (raw integer strings; present when every form of the asset was read at one block of the tail and the asset is not a funded reserve); the fields are absent otherwise"),
        (status = 404, description = "Switched off or not configured", body = crate::error::ProblemJson),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson)
    ),
    tag = "apps"
)]
pub async fn bridge(State(state): State<AppState>) -> Result<impl IntoResponse, AppError> {
    let sg = match state.apps.solgate.clone() {
        Some(sg) if state.features.solgate_stats => sg,
        _ => {
            return Err(AppError::NotFound(
                "the bridge stats are not enabled".to_string(),
            ))
        }
    };
    let chain_id = state.chain_id;
    let db = state.db.clone();
    let solana = state.features.solgate_solana;
    let pairs = state.features.solgate_pair_detail;
    let verified = state.verified_tokens.clone();
    // The answer differs with the switch, so it has its own cache key: a deploy that turns it on
    // never serves the old shape from the shared cache (and the other way round).
    let key = if pairs {
        format!("rome_via:apps_bridge_pairs:{chain_id}")
    } else if solana {
        format!("rome_via:apps_bridge_solana_v2:{chain_id}")
    } else {
        format!("rome_via:apps_bridge:{chain_id}")
    };
    let body = crate::cache::cached_json(
        &state,
        &key,
        BRIDGE_TTL_SECS,
        move || async move {
            let mut stats = bridge_stats_with(&db, chain_id, &sg, solana).await?;
            if pairs {
                let tokens = super::pair_detail::issuer_tokens(&db, chain_id, &sg, &verified).await?;
                stats.issuer_tokens = Some(tokens);
            }
            serde_json::to_value(stats).map_err(|e| AppError::Internal(e.to_string()))
        },
    )
    .await?;
    Ok(Json(body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{PoolsConfig, SolgateApiConfig};

    fn analytics() -> Value {
        serde_json::json!({
            "ok": true,
            "pools": [
                {"poolId": 5, "pairId": "USDC-SOL", "tier": "0.05%", "symbolA": "USDC", "symbolB": "SOL",
                 "tvlUsd": 5417.86, "tvlPartial": false, "volumeUsd24h": 0, "volumeUsd7d": 251.56},
                {"poolId": 3030, "tier": "0.30%", "symbolA": "tROME", "symbolB": "SOL",
                 "tvlUsd": 13634.0, "tvlPartial": true, "volumeUsd24h": 0, "volumeUsd7d": 1096.0},
                {"poolId": 7, "tier": "0.30%", "symbolA": "ETH", "symbolB": "USDC",
                 "tvlUsd": null, "tvlPartial": true, "volumeUsd24h": 2.0, "volumeUsd7d": 1143.0},
                {"poolId": 9, "tier": "1%"}
            ],
            "totals": {"tvlUsd": 46382.69, "tvlPartial": true, "concentratedTvlUsd": 2581.15}
        })
    }

    fn clmm() -> Value {
        serde_json::json!([
            {"chainId": "121214", "status": "live"},
            {"chainId": "200010", "status": "live", "clmm": {"pools": [
                {"pool": "DRJV98CXhHnWML6wpK81NkWHest4wUTcTUVQiAvZ6nPb", "feePips": 3000, "symbol0": "SOL", "symbol1": "USDC"},
                {"pool": "HyQpAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAEAgQ", "feePips": 500, "symbol0": "SOL", "symbol1": "mSOL"},
                {"pool": "CD9zVVXdC4NFj5Es7ZpZd6qeP5uvENmUSET3Mwrh9asb", "feePips": 100},
                {"feePips": 100, "symbol0": "A", "symbol1": "B"}
            ]}}
        ])
    }

    #[test]
    fn rome_dex_projects_cp_pools_sorted_by_tvl_with_unpriced_last() {
        let s = project_rome_dex(&analytics(), vec![], "2026-11-14T00:00:00Z").unwrap();
        let pairs: Vec<&str> = s.pools.iter().map(|p| p.pair.as_str()).collect();
        assert_eq!(
            pairs,
            ["tROME / SOL", "USDC / SOL", "ETH / USDC"],
            "a pool without symbols is dropped"
        );
        let first = &s.pools[0];
        assert_eq!(first.kind, "cp");
        assert_eq!(first.tier, "0.30%");
        assert!(first.tvl_partial);
        assert_eq!(first.vol7d_usd, Some(1096.0));
        assert_eq!(first.pool_id, "3030");
        assert_eq!(s.pools[2].tvl_usd, None);
        assert_eq!(s.fetched_at, "2026-11-14T00:00:00Z");
    }

    #[test]
    fn rome_dex_total_is_analytics_total_plus_concentrated_tvl() {
        let s = project_rome_dex(&analytics(), vec![], "t").unwrap();
        assert!((s.totals.tvl_usd.unwrap() - (46382.69 + 2581.15)).abs() < 1e-6);
        assert!(s.totals.tvl_partial);
    }

    #[test]
    fn clmm_pools_come_from_the_chain_entry_with_pair_address_and_fee_tier() {
        let pools = project_clmm_pools(&clmm(), 200010);
        assert_eq!(pools.len(), 3, "a row without a pool address is dropped");
        assert_eq!(pools[0].pair, "SOL / USDC");
        assert_eq!(pools[0].tier, "0.30%");
        assert_eq!(pools[1].pair, "SOL / mSOL");
        assert_eq!(pools[1].tier, "0.05%");
        assert_eq!(
            pools[2].pair, "CD9z…9asb",
            "no symbols: the shortened address"
        );
        assert_eq!(pools[0].kind, "clmm");
        assert_eq!(
            pools[0].pool_id,
            "DRJV98CXhHnWML6wpK81NkWHest4wUTcTUVQiAvZ6nPb"
        );
        assert!(
            pools[0].tvl_usd.is_none() && pools[0].vol24h_usd.is_none() && !pools[0].tvl_partial
        );
    }

    #[test]
    fn clmm_pools_of_a_chain_without_an_entry_or_without_clmm_are_empty() {
        assert!(project_clmm_pools(&clmm(), 999).is_empty());
        assert!(project_clmm_pools(&clmm(), 121214).is_empty());
        assert!(project_clmm_pools(&serde_json::json!({"ok": false}), 200010).is_empty());
    }

    #[test]
    fn concentrated_pools_follow_the_constant_product_ones() {
        let s = project_rome_dex(&analytics(), project_clmm_pools(&clmm(), 200010), "t").unwrap();
        let kinds: Vec<&str> = s.pools.iter().map(|p| p.kind.as_str()).collect();
        assert_eq!(kinds, ["cp", "cp", "cp", "clmm", "clmm", "clmm"]);
    }

    #[test]
    fn a_source_removed_from_config_is_dropped_from_the_snapshot() {
        let dex = project_rome_dex(&analytics(), vec![], "t").unwrap();
        let aave = project_aave(&aave_config(), "t").unwrap();
        let full = PoolsResponse {
            rome_dex: Some(dex),
            aave: Some(aave.clone()),
            aave_v4: Some(aave),
        };
        let cfg = |dex: bool, v3: bool, v4: bool| PoolsConfig {
            rome_dex_url: dex.then(|| "https://dex.example".to_string()),
            aave_url: v3.then(|| "https://aave.example".to_string()),
            aave_v4_url: v4.then(|| "https://aave.example".to_string()),
        };
        let mut s = full.clone();
        drop_unconfigured(&mut s, &cfg(true, true, true));
        assert!(s.rome_dex.is_some() && s.aave.is_some() && s.aave_v4.is_some());
        let mut s = full.clone();
        drop_unconfigured(&mut s, &cfg(true, true, false));
        assert!(s.rome_dex.is_some() && s.aave.is_some() && s.aave_v4.is_none());
        let mut s = full;
        drop_unconfigured(&mut s, &cfg(false, false, false));
        assert!(s.rome_dex.is_none() && s.aave.is_none() && s.aave_v4.is_none());
    }

    #[test]
    fn rome_dex_rejects_an_error_answer_and_a_shapeless_one() {
        assert!(
            project_rome_dex(&serde_json::json!({"ok": false, "error": "x"}), vec![], "t")
                .is_none()
        );
        assert!(
            project_rome_dex(&serde_json::json!({"status": "building"}), vec![], "t").is_none()
        );
    }

    fn aave_config() -> Value {
        serde_json::json!({
            "reserves": [
                {"symbol": "USDC", "totalSupply": 3.601393, "totalBorrow": 0.210204, "totalSupplyUsd": 3.6,
                 "totalBorrowUsd": 0.21, "supplyApy": 0.0001697, "borrowApy": 0.002913},
                {"symbol": "ETH", "totalSupply": 0.0101, "totalBorrow": 0, "supplyApy": 0, "borrowApy": 0},
                {"totalSupply": 1}
            ],
            "marketTotals": {"totalSizeUsd": 40.0, "totalBorrowsUsd": 0.21, "availableUsd": 39.79}
        })
    }

    #[test]
    fn aave_projects_markets_and_tvl_from_the_market_totals() {
        let s = project_aave(&aave_config(), "t").unwrap();
        assert_eq!(s.markets.len(), 2, "a reserve without a symbol is dropped");
        assert_eq!(s.markets[0].asset, "USDC");
        assert_eq!(s.markets[0].supplied, Some(3.601393));
        assert_eq!(s.markets[0].borrowed, Some(0.210204));
        assert_eq!(s.markets[0].supply_apy, Some(0.0001697));
        assert_eq!(s.markets[0].borrow_apy, Some(0.002913));
        assert_eq!(s.totals.tvl_usd, Some(39.79));
    }

    #[test]
    fn aave_tvl_falls_back_to_supplied_minus_borrowed() {
        let mut v = aave_config();
        v.as_object_mut().unwrap().remove("marketTotals");
        let s = project_aave(&v, "t").unwrap();
        assert!((s.totals.tvl_usd.unwrap() - (3.6 - 0.21)).abs() < 1e-9);
    }

    #[test]
    fn aave_rejects_an_answer_without_reserves() {
        assert!(project_aave(&serde_json::json!({"status": "building"}), "t").is_none());
        assert!(project_aave(&serde_json::json!({"error": "Aave v4 is off"}), "t").is_none());
    }

    #[test]
    fn the_pools_response_names_match_the_ui_client() {
        let v = serde_json::to_value(PoolsResponse::default()).unwrap();
        for k in ["romeDex", "aave", "aaveV4"] {
            assert!(
                v.get(k).is_some_and(Value::is_null),
                "{k} is null, not absent, before a snapshot"
            );
        }
        let s = project_rome_dex(&analytics(), vec![], "t").unwrap();
        let v = serde_json::to_value(&s).unwrap();
        assert!(v["pools"][0].get("vol24hUsd").is_some() && v["pools"][0].get("poolId").is_some());
        assert!(v["totals"].get("tvlPartial").is_some());
        let a = serde_json::to_value(project_aave(&aave_config(), "t").unwrap()).unwrap();
        assert!(a["markets"][0].get("supplyApy").is_some() && a["totals"].get("tvlUsd").is_some());
    }

    fn rt(pools: bool, solgate: bool) -> AppsRuntime {
        AppsRuntime {
            pools: pools.then(|| PoolsConfig {
                rome_dex_url: Some("http://dex".to_string()),
                ..Default::default()
            }),
            solgate: solgate.then(|| SolgateApiConfig {
                bridge_address: "0x5366000000000000000000000000000000000af1".to_string(),
                network_id: Some(74),
                app_url: Some("https://bridge.example".to_string()),
                ..Default::default()
            }),
        }
    }

    #[test]
    fn an_app_is_listed_only_with_its_source_and_its_switch() {
        let off = Features::default();
        assert!(
            build_apps(&off, &rt(true, true)).is_empty(),
            "sources without switches list nothing"
        );
        let on = Features {
            app_pools: true,
            solgate_stats: true,
            ..Features::default()
        };
        assert!(
            build_apps(&on, &rt(false, false)).is_empty(),
            "switches without sources list nothing"
        );
        let tabs = build_apps(&on, &rt(true, true));
        assert_eq!(tabs.len(), 2);
        assert_eq!(
            (tabs[0].key.as_str(), tabs[0].title.as_str()),
            ("pools", "Pools")
        );
        assert_eq!(tabs[1].key, "bridge");
        assert_eq!(tabs[1].name.as_deref(), Some("Solgate"));
        assert_eq!(tabs[1].url.as_deref(), Some("https://bridge.example"));
        let only_bridge = Features {
            solgate_stats: true,
            ..Features::default()
        };
        let tabs = build_apps(&only_bridge, &rt(true, true));
        assert_eq!(tabs.len(), 1);
    }

    #[test]
    fn the_product_name_comes_from_config() {
        let mut runtime = rt(false, true);
        runtime.solgate.as_mut().unwrap().name = Some("Other Bridge".to_string());
        let on = Features {
            solgate_stats: true,
            ..Features::default()
        };
        assert_eq!(
            build_apps(&on, &runtime)[0].name.as_deref(),
            Some("Other Bridge")
        );
    }

    #[test]
    fn urls_join_without_a_double_slash() {
        assert_eq!(join_url("https://a.b/", "/api/x"), "https://a.b/api/x");
        assert_eq!(join_url(" https://a.b ", "/api/x"), "https://a.b/api/x");
    }

    #[test]
    fn wrapped_supply_is_named_wrapped() {
        assert_eq!(held_kind_name("wrapped_supply"), "wrapped");
        assert_eq!(held_kind_name("held"), "held");
    }

    fn sg_cfg(network_id: Option<u64>) -> crate::config::SolgateApiConfig {
        crate::config::SolgateApiConfig {
            bridge_address: "0x0".to_string(),
            network_id,
            start_block: 0,
            name: None,
            app_url: None,
            networks: vec![crate::config::SolgateNetwork { id: 0, name: "Sepolia".to_string() }],
        }
    }

    fn kinds() -> MintKinds {
        let mut k = MintKinds { by_token: Default::default(), by_adapter: Default::default() };
        k.by_token.insert("0xsol".to_string(), ("solana".to_string(), None));
        k.by_token.insert("0xeth".to_string(), ("evm".to_string(), Some(0)));
        k.by_adapter.insert("0xadapter".to_string(), ("evm".to_string(), Some(0)));
        k
    }

    fn end(kind: &str, id: Option<i64>, name: Option<&str>) -> BridgeEnd {
        BridgeEnd { end: kind.to_string(), network_id: id, name: name.map(String::from) }
    }

    #[test]
    fn start_rule_one_a_mint_token_starts_where_it_was_born() {
        let (sg, k) = (sg_cfg(Some(74)), kinds());
        // Solana-born, even though the bridge sees its ERC-20 as a Rome-origin token.
        assert_eq!(start_of(&sg, &k, Some("0xsol"), 74, None), Some(end("solana", None, None)));
        // EVM-born: its home network, whatever origin the transfers carry.
        assert_eq!(
            start_of(&sg, &k, Some("0xeth"), 74, None),
            Some(end("chain", Some(0), Some("Sepolia")))
        );
        // Found by the adapter too.
        assert_eq!(
            start_of(&sg, &k, Some("0xadapter"), 0, None),
            Some(end("chain", Some(0), Some("Sepolia")))
        );
    }

    #[test]
    fn start_rule_two_a_rome_origin_token_is_solana_with_a_mint_else_rome() {
        let (sg, k) = (sg_cfg(Some(74)), kinds());
        assert_eq!(start_of(&sg, &k, Some("0xt"), 74, Some("Mint1")), Some(end("solana", None, None)));
        assert_eq!(start_of(&sg, &k, Some("0xt"), 74, None), Some(end("rome", None, None)));
        assert_eq!(start_of(&sg, &k, Some("0xt"), 74, Some("")), Some(end("rome", None, None)));
        // No network id configured: rule 2 cannot match, the origin network is the chain.
        let sg = sg_cfg(None);
        assert_eq!(
            start_of(&sg, &k, Some("0xt"), 74, Some("Mint1")),
            Some(end("chain", Some(74), Some("Network 74")))
        );
    }

    #[test]
    fn start_rule_three_else_the_chain_it_came_from() {
        let (sg, k) = (sg_cfg(Some(74)), kinds());
        assert_eq!(start_of(&sg, &k, Some("0xt"), 0, None), Some(end("chain", Some(0), Some("Sepolia"))));
        assert_eq!(
            start_of(&sg, &k, Some("0xt"), 3, Some("Mint1")),
            Some(end("chain", Some(3), Some("Network 3"))),
            "a mint in token_metadata matters only for a Rome-origin token"
        );
    }
}

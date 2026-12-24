//! Sanity worker (`[features] sanity_checks`, default off): cheap invariants that tell whether
//! Via's data is CORRECT, not just alive. With the switch off [`spawn`] returns `None`: no task, no
//! query, no connection.
//!
//! Every check reads only new rows, a recent slot window or a capped sample (never full history),
//! inside a read-only transaction with a `statement_timeout`. Results go to
//! `rome_via.sanity_checks` (one row per chain and check, served by rome-via-api
//! `GET /api/v1/stats/sanity`) and every violation is one WARN line starting
//! `via sanity violation check=<name>` (see [`sanity_logic::violation_line`]).
//!
//! | check | what | severity | rule |
//! |---|---|---|---|
//! | `hash_multi_slot` | one EVM tx hash in more than one slot (`eth_block_txs`, `evm_tx_result`), cursor over new slots + index probe | critical | any non-allowlisted hit; sticky |
//! | `signer_vs_from` | for sampled Solana-origin txs, `getTransaction(sig)` and the sender derived from the Ed25519 signer (the SDK's `derive_synthetic_sender`) against `evm_tx.from_addr` | critical | a mismatch found again on the next run; sticky |
//! | `nonce_drift` | Via's sent count against the proxy's `eth_getTransactionCount` for sampled recent senders | warning | 2 or more addresses out of tolerance in 2 runs in a row |
//! | `hercules_counts` | `eth_block_txs` and `evm_tx_result` rows of a closed slot window, Hercules against Via | warning | a mismatch that holds when the same window is read again |
//!
//! Sender-bound ids change nothing here: the check is about the
//! SENDER, found from the Solana tx by the signatures `evm_tx_sol_tx` holds for the hash.
//!
//! A sticky violation stays in `sanity_checks` until the operator clears it (delete the row; for
//! `hash_multi_slot` add the hash to `sanity_hash_allowlist`).

use super::hercules_source::HerculesSource;
use super::sanity_logic::*;
use crate::config::ViaEnrichConfig;
use crate::supervisor::supervise;
use serde_json::{json, Value};
use sqlx::{PgPool, Postgres, Transaction};
use std::future::Future;
use std::time::Duration;
use tokio::task::JoinHandle;
use tracing::{info, warn};

pub const CHECK_HASH: &str = "hash_multi_slot";
pub const CHECK_SIGNER: &str = "signer_vs_from";
pub const CHECK_NONCE: &str = "nonce_drift";
pub const CHECK_HERCULES: &str = "hercules_counts";

pub const CRITICAL: &str = "critical";
pub const WARNING: &str = "warning";

pub const OK: &str = "ok";
pub const PENDING: &str = "pending";
pub const VIOLATION: &str = "violation";
pub const SKIPPED: &str = "skipped";

/// `enrich_cursors.worker` of the `hash_multi_slot` cursor.
pub const HASH_CURSOR_WORKER: &str = "sanity_hash_multi_slot";

/// Steps of `sanity_hash_max_slots_per_run` slots one run may take while catching up.
const MAX_HASH_STEPS: usize = 4;
/// Solana `getTransaction` calls one `signer_vs_from` run may make.
const MAX_FETCHES_PER_RUN: usize = 120;
/// Slots the first `signer_vs_from` run reads at most.
const SIGNER_FIRST_WINDOW: i64 = 5000;
/// Tries of a suspect that cannot be judged (no evidence) before it is dropped.
const MAX_SUSPECT_TRIES: i64 = 5;
/// Stored violations / samples per check.
const MAX_FOUND: usize = 100;
const MAX_SAMPLE: usize = 20;

// ─── Settings ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct Settings {
    pub interval: Duration,
    pub statement_timeout_ms: u64,
    pub allowlist: Vec<String>,
    pub hash_max_slots: i64,
    pub hash_lookback: i64,
    pub signer_sample: i64,
    pub signer_window: i64,
    pub signer_sigs_per_tx: i64,
    pub rome_evm_program_id: String,
    pub nonce_sample: usize,
    pub nonce_window: i64,
    pub nonce_max_sent: i64,
    pub hercules_back: i64,
    pub hercules_window: i64,
}

impl Settings {
    /// The defaults of the config keys, for tests.
    pub fn defaults() -> Self {
        Self {
            interval: Duration::from_secs(600),
            statement_timeout_ms: 5000,
            allowlist: Vec::new(),
            hash_max_slots: 6000,
            hash_lookback: 20_000,
            signer_sample: 20,
            signer_window: 50_000,
            signer_sigs_per_tx: 12,
            rome_evm_program_id: String::new(),
            nonce_sample: 20,
            nonce_window: 3000,
            nonce_max_sent: 2000,
            hercules_back: 1000,
            hercules_window: 1000,
        }
    }
}

/// The settings when the switch is on, `None` (nothing runs) when it is off.
pub fn settings(cfg: &ViaEnrichConfig) -> Option<Settings> {
    if !cfg.features.sanity_checks {
        return None;
    }
    Some(Settings {
        interval: Duration::from_secs(cfg.sanity_interval_secs),
        statement_timeout_ms: cfg.sanity_statement_timeout_ms,
        allowlist: cfg.sanity_hash_allowlist.clone(),
        hash_max_slots: cfg.sanity_hash_max_slots_per_run,
        hash_lookback: cfg.sanity_hash_initial_lookback_slots,
        signer_sample: cfg.sanity_signer_sample,
        signer_window: cfg.sanity_signer_window_slots,
        signer_sigs_per_tx: cfg.sanity_signer_sigs_per_tx,
        rome_evm_program_id: cfg.rome_evm_program_id.clone(),
        nonce_sample: cfg.sanity_nonce_sample as usize,
        nonce_window: cfg.sanity_nonce_window_slots,
        nonce_max_sent: cfg.sanity_nonce_max_sent,
        hercules_back: cfg.sanity_hercules_back_slots,
        hercules_window: cfg.sanity_hercules_window_slots,
    })
}

// ─── Outside sources (traits, so tests can feed them) ────────────────────────

/// A Solana transaction by signature (`getTransaction` `result`, `null` when unavailable).
pub trait SolanaTxSource {
    fn get_transaction(&self, sig: &str) -> impl Future<Output = anyhow::Result<Value>> + Send;
}

/// The on-chain nonce of an address.
pub trait NonceSource {
    fn nonce(&self, address: &str) -> impl Future<Output = anyhow::Result<i64>> + Send;
}

/// Row counts of the Hercules database for a slot window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowCounts {
    pub eth_block_txs: i64,
    pub evm_tx_result: i64,
}

pub trait HerculesCounts {
    fn counts(&self, lo: i64, hi: i64) -> impl Future<Output = anyhow::Result<WindowCounts>> + Send;
}

/// POST a JSON-RPC body. A transport error is returned without its URL: the Solana RPC URL carries
/// the provider token in its path, and the error text goes to the logs.
async fn post_json(http: &reqwest::Client, url: &str, body: &Value) -> anyhow::Result<Value> {
    let resp = http.post(url).json(body).send().await.map_err(|e| e.without_url())?;
    let resp = resp.error_for_status().map_err(|e| e.without_url())?;
    Ok(resp.json().await.map_err(|e| e.without_url())?)
}

/// `getTransaction` through the configured Solana RPC (`solana_rpc_url`;
/// `validate` refuses the public endpoints).
#[derive(Clone)]
pub struct RpcSolana {
    pub http: reqwest::Client,
    pub url: String,
}

impl SolanaTxSource for RpcSolana {
    fn get_transaction(&self, sig: &str) -> impl Future<Output = anyhow::Result<Value>> + Send {
        let (http, url) = (self.http.clone(), self.url.clone());
        let body = json!({
            "jsonrpc": "2.0", "id": 1, "method": "getTransaction",
            "params": [sig, {"commitment": "confirmed", "maxSupportedTransactionVersion": 1}],
        });
        async move {
            let resp = post_json(&http, &url, &body).await?;
            if let Some(e) = resp.get("error") {
                anyhow::bail!("getTransaction error: {e}");
            }
            Ok(resp.get("result").cloned().unwrap_or(Value::Null))
        }
    }
}

/// `eth_getTransactionCount(addr, "latest")` through the proxy.
#[derive(Clone)]
pub struct ProxyNonce {
    pub http: reqwest::Client,
    pub url: String,
}

impl NonceSource for ProxyNonce {
    fn nonce(&self, address: &str) -> impl Future<Output = anyhow::Result<i64>> + Send {
        let (http, url) = (self.http.clone(), self.url.clone());
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": "eth_getTransactionCount", "params": [address, "latest"]});
        async move {
            let resp = post_json(&http, &url, &body).await?;
            let q = resp.get("result").and_then(Value::as_str).ok_or_else(|| anyhow::anyhow!("no result: {}", resp.get("error").unwrap_or(&Value::Null)))?;
            parse_quantity(q).ok_or_else(|| anyhow::anyhow!("bad quantity {q}"))
        }
    }
}

impl HerculesCounts for HerculesSource {
    fn counts(&self, lo: i64, hi: i64) -> impl Future<Output = anyhow::Result<WindowCounts>> + Send {
        async move { self.window_counts(lo, hi).await }
    }
}

// ─── Outcome and storage ─────────────────────────────────────────────────────

/// What one check run decided, to be stored.
#[derive(Debug, Clone)]
pub struct Outcome {
    pub status: &'static str,
    pub violations: i32,
    pub streak: i32,
    pub message: String,
    pub sample: Value,
    pub state: Value,
    /// WARN lines, one per new violation.
    pub lines: Vec<String>,
    /// `enrich_cursors` write done in the same transaction.
    pub cursor: Option<(&'static str, i64)>,
}

impl Outcome {
    fn skipped(prev: &Prev, message: &str) -> Self {
        Self {
            status: SKIPPED,
            violations: prev.violations,
            streak: prev.streak,
            message: message.to_string(),
            sample: Value::Object(Default::default()),
            state: prev.state.clone(),
            lines: Vec::new(),
            cursor: None,
        }
    }
}

/// The stored state a check starts from.
#[derive(Debug, Clone, Default)]
pub struct Prev {
    pub streak: i32,
    pub violations: i32,
    pub state: Value,
}

pub async fn load_prev(pool: &PgPool, chain_id: i64, check: &str) -> sqlx::Result<Prev> {
    let row: Option<(i32, i32, Value)> = sqlx::query_as(
        "SELECT streak, violations, state_json FROM rome_via.sanity_checks WHERE chain_id = $1 AND check_name = $2",
    )
    .bind(chain_id)
    .bind(check)
    .fetch_optional(pool)
    .await?;
    Ok(row
        .map(|(streak, violations, state)| Prev { streak, violations, state })
        .unwrap_or_else(|| Prev { state: json!({}), ..Default::default() }))
}

async fn record(pool: &PgPool, chain_id: i64, check: &str, severity: &str, o: &Outcome) -> sqlx::Result<()> {
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT set_config('lock_timeout', '2000', true), set_config('statement_timeout', '5000', true)")
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO rome_via.sanity_checks
             (chain_id, check_name, severity, status, last_run, last_ok, violations, streak, message, sample_json, state_json)
         VALUES ($1, $2, $3, $4, NOW(), CASE WHEN $4 = 'ok' THEN NOW() END, $5, $6, $7, $8, $9)
         ON CONFLICT (chain_id, check_name) DO UPDATE SET
             severity = EXCLUDED.severity, status = EXCLUDED.status, last_run = NOW(),
             last_ok = CASE WHEN EXCLUDED.status = 'ok' THEN NOW() ELSE rome_via.sanity_checks.last_ok END,
             violations = EXCLUDED.violations, streak = EXCLUDED.streak, message = EXCLUDED.message,
             sample_json = EXCLUDED.sample_json, state_json = EXCLUDED.state_json",
    )
    .bind(chain_id)
    .bind(check)
    .bind(severity)
    .bind(o.status)
    .bind(o.violations)
    .bind(o.streak)
    .bind(&o.message)
    .bind(&o.sample)
    .bind(&o.state)
    .execute(&mut *tx)
    .await?;
    if let Some((worker, slot)) = o.cursor {
        sqlx::query(
            "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed, last_processed_at)
             VALUES ($1, $2, $3, NOW())
             ON CONFLICT (chain_id, worker) DO UPDATE
                 SET last_processed = EXCLUDED.last_processed, last_processed_at = NOW()",
        )
        .bind(chain_id)
        .bind(worker)
        .bind(slot)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await
}

/// A failed run: the status and message change, `last_run`, the counters and the state do not (a
/// check that keeps failing goes stale, which is its own alert).
async fn record_error(pool: &PgPool, chain_id: i64, check: &str, severity: &str, message: &str) -> sqlx::Result<()> {
    sqlx::query(
        "INSERT INTO rome_via.sanity_checks (chain_id, check_name, severity, status, message)
         VALUES ($1, $2, $3, 'error', $4)
         ON CONFLICT (chain_id, check_name) DO UPDATE SET status = 'error', message = EXCLUDED.message",
    )
    .bind(chain_id)
    .bind(check)
    .bind(severity)
    .bind(message)
    .execute(pool)
    .await?;
    Ok(())
}

/// A read-only transaction with the sanity `statement_timeout`.
async fn read_tx(pool: &PgPool, timeout_ms: u64) -> sqlx::Result<Transaction<'_, Postgres>> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION READ ONLY").execute(&mut *tx).await?;
    sqlx::query("SELECT set_config('statement_timeout', $1, true)")
        .bind(timeout_ms.to_string())
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

/// The slot via-sync has copied through for all three tables the checks read.
pub async fn via_tip(tx: &mut Transaction<'_, Postgres>, chain_id: i64) -> sqlx::Result<Option<i64>> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT table_name, last_synced_slot FROM rome_via.sync_cursors
         WHERE chain_id = $1 AND table_name IN ('evm_tx', 'eth_block_txs', 'evm_tx_result')",
    )
    .bind(chain_id)
    .fetch_all(&mut **tx)
    .await?;
    Ok(if rows.len() == 3 { rows.iter().map(|r| r.1).min() } else { None })
}

fn iso_now() -> String {
    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

// ─── (a) one hash in several slots ───────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hit {
    pub hash: String,
    pub slots: Vec<i64>,
}

/// Hashes with a row in more than one slot, among the rows of slots `(lo, hi]`, in
/// `eth_block_txs` or `evm_tx_result`: a pkey range of the new rows, one index probe each.
pub async fn hash_hits(pool: &PgPool, chain_id: i64, lo: i64, hi: i64, timeout_ms: u64) -> sqlx::Result<Vec<Hit>> {
    let mut tx = read_tx(pool, timeout_ms).await?;
    let mut hashes: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT b.tx_hash FROM rome_via.eth_block_txs b
         WHERE b.chain_id = $1 AND b.slot_number > $2 AND b.slot_number <= $3
           AND EXISTS (SELECT 1 FROM rome_via.eth_block_txs o
                       WHERE o.chain_id = b.chain_id AND o.tx_hash = b.tx_hash AND o.slot_number <> b.slot_number)
         LIMIT 100",
    )
    .bind(chain_id)
    .bind(lo)
    .bind(hi)
    .fetch_all(&mut *tx)
    .await?;
    let more: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT r.tx_hash FROM rome_via.evm_tx_result r
         WHERE r.chain_id = $1 AND r.slot_number > $2 AND r.slot_number <= $3
           AND EXISTS (SELECT 1 FROM rome_via.evm_tx_result o
                       WHERE o.chain_id = r.chain_id AND o.tx_hash = r.tx_hash AND o.slot_number <> r.slot_number)
         LIMIT 100",
    )
    .bind(chain_id)
    .bind(lo)
    .bind(hi)
    .fetch_all(&mut *tx)
    .await?;
    for h in more {
        if !hashes.contains(&h) {
            hashes.push(h);
        }
    }
    let mut out = Vec::new();
    for hash in hashes {
        let slots: Vec<i64> = sqlx::query_scalar(
            "SELECT slot_number FROM (
                 SELECT slot_number FROM rome_via.eth_block_txs WHERE chain_id = $1 AND tx_hash = $2
                 UNION
                 SELECT slot_number FROM rome_via.evm_tx_result WHERE chain_id = $1 AND tx_hash = $2
             ) s ORDER BY slot_number LIMIT 50",
        )
        .bind(chain_id)
        .bind(&hash)
        .fetch_all(&mut *tx)
        .await?;
        out.push(Hit { hash, slots });
    }
    tx.commit().await?;
    Ok(out)
}

pub async fn check_hash_multi_slot(pool: &PgPool, chain_id: i64, s: &Settings, prev: &Prev) -> anyhow::Result<Outcome> {
    let allow = allowlist_set(&s.allowlist);
    let tip = {
        let mut tx = read_tx(pool, s.statement_timeout_ms).await?;
        via_tip(&mut tx, chain_id).await?
    };
    let Some(tip) = tip else {
        return Ok(Outcome::skipped(prev, "via-sync has not recorded all its cursors yet"));
    };
    let stored: Option<i64> = sqlx::query_scalar("SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2")
        .bind(chain_id)
        .bind(HASH_CURSOR_WORKER)
        .fetch_optional(pool)
        .await?;
    let mut cur = stored.unwrap_or_else(|| (tip - s.hash_lookback).max(0));

    // What was found before, minus what the allowlist now covers.
    let mut found: Vec<Value> = prev.state.get("found").and_then(Value::as_array).cloned().unwrap_or_default();
    found.retain(|f| !f.get("txHash").and_then(Value::as_str).is_some_and(|h| is_allowlisted(&allow, h)));
    let mut allowlisted_seen = prev.state.get("allowlistedSeen").and_then(Value::as_i64).unwrap_or(0);
    let mut lines = Vec::new();

    let start = cur;
    let mut span = s.hash_max_slots.max(1);
    let mut steps = 0;
    while cur < tip && steps < MAX_HASH_STEPS {
        let hi = tip.min(cur + span);
        let hits = match hash_hits(pool, chain_id, cur, hi, s.statement_timeout_ms).await {
            Ok(h) => h,
            // A step that timed out is retried on half the slots, so the cursor cannot wedge on a
            // range that is too heavy for the timeout.
            Err(e) if halve_span(span).is_some() => {
                warn!(from = cur, to = hi, error = %e, "sanity: hash_multi_slot step failed, retrying on half the slots");
                span = halve_span(span).unwrap_or(span);
                continue;
            }
            // At the floor: keep what the earlier steps of this run covered, or report the error.
            Err(e) if cur > start => {
                warn!(from = cur, to = hi, error = %e, "sanity: hash_multi_slot step failed, keeping the progress so far");
                break;
            }
            Err(e) => return Err(e.into()),
        };
        for hit in hits {
            if is_allowlisted(&allow, &hit.hash) {
                allowlisted_seen += 1;
                continue;
            }
            if found.iter().any(|f| f.get("txHash").and_then(Value::as_str) == Some(hit.hash.as_str())) || found.len() >= MAX_FOUND {
                continue;
            }
            let slots = hit.slots.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
            lines.push(violation_line(CHECK_HASH, CRITICAL, chain_id, &format!("tx_hash={} slots={}", hit.hash, slots)));
            found.push(json!({"txHash": hit.hash, "slots": hit.slots, "firstSeen": iso_now()}));
        }
        cur = hi;
        steps += 1;
    }

    let violations = found.len() as i32;
    Ok(Outcome {
        status: if violations > 0 { VIOLATION } else { OK },
        violations,
        streak: 0,
        message: format!("{} hash(es) in several slots, cursor {cur} of {tip}", violations),
        sample: json!({"found": found.iter().take(MAX_SAMPLE).collect::<Vec<_>>(), "allowlistedSeen": allowlisted_seen, "cursor": cur, "tip": tip}),
        state: json!({"found": found, "allowlistedSeen": allowlisted_seen}),
        lines,
        cursor: Some((HASH_CURSOR_WORKER, cur)),
    })
}

// ─── (d) Solana signer against the indexed from ──────────────────────────────

async fn signer_candidates(pool: &PgPool, chain_id: i64, s: &Settings, lo: i64, tip: i64) -> sqlx::Result<Vec<(String, String)>> {
    let mut tx = read_tx(pool, s.statement_timeout_ms).await?;
    let rows: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT b.tx_hash, COALESCE(t.from_addr, t.from_address)
         FROM rome_via.eth_block_txs b
         JOIN rome_via.evm_tx t ON t.chain_id = b.chain_id AND t.tx_hash = b.tx_hash
         WHERE b.chain_id = $1 AND b.slot_number > $2 AND b.slot_number <= $3
           AND t.origination = 'solana_unsigned'
         ORDER BY b.slot_number DESC, b.tx_hash
         LIMIT $4",
    )
    .bind(chain_id)
    .bind(lo)
    .bind(tip)
    .bind(s.signer_sample.max(1) * 3)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    let mut seen = std::collections::HashSet::new();
    Ok(rows
        .into_iter()
        .filter_map(|(h, f)| f.map(|f| (h, f.to_lowercase())))
        .filter(|(h, _)| seen.insert(h.clone()))
        .take(s.signer_sample.max(1) as usize)
        .collect())
}

async fn tx_from_and_sigs(pool: &PgPool, chain_id: i64, s: &Settings, hash: &str) -> sqlx::Result<Option<(String, Vec<String>)>> {
    let mut tx = read_tx(pool, s.statement_timeout_ms).await?;
    let from: Option<Option<String>> = sqlx::query_scalar(
        "SELECT COALESCE(from_addr, from_address) FROM rome_via.evm_tx WHERE chain_id = $1 AND tx_hash = $2",
    )
    .bind(chain_id)
    .bind(hash)
    .fetch_optional(&mut *tx)
    .await?;
    let Some(Some(from)) = from else {
        return Ok(None);
    };
    let sigs: Vec<String> = sqlx::query_scalar(
        "SELECT sol_signature FROM rome_via.evm_tx_sol_tx WHERE chain_id = $1 AND evm_tx_hash = $2 ORDER BY slot_number DESC, sol_signature LIMIT $3",
    )
    .bind(chain_id)
    .bind(hash)
    .bind(s.signer_sigs_per_tx.max(1))
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some((from.to_lowercase(), sigs)))
}

/// Judge one tx: `None` when nothing could be read.
async fn judge_tx<S: SolanaTxSource>(sol: &S, program: &str, from: &str, sigs: &[String], fetches: &mut usize) -> Option<Verdict> {
    let mut evidence = Vec::new();
    for sig in sigs {
        if *fetches >= MAX_FETCHES_PER_RUN {
            break;
        }
        *fetches += 1;
        match sol.get_transaction(sig).await {
            Ok(v) => match parse_sol_tx(&v, program) {
                Ok(e) => evidence.push(e),
                Err(e) => info!(sig, error = %e, "sanity: Solana tx not readable"),
            },
            Err(e) => info!(sig, error = %e, "sanity: getTransaction failed"),
        }
    }
    if evidence.is_empty() {
        return None;
    }
    Some(judge(from, &evidence))
}

pub async fn check_signer<S: SolanaTxSource>(pool: &PgPool, chain_id: i64, s: &Settings, prev: &Prev, sol: &S) -> anyhow::Result<Outcome> {
    let tip = {
        let mut tx = read_tx(pool, s.statement_timeout_ms).await?;
        via_tip(&mut tx, chain_id).await?
    };
    let Some(tip) = tip else {
        return Ok(Outcome::skipped(prev, "via-sync has not recorded all its cursors yet"));
    };
    let cursor = prev.state.get("cursor").and_then(Value::as_i64).unwrap_or(0);
    let mut found: Vec<Value> = prev.state.get("found").and_then(Value::as_array).cloned().unwrap_or_default();
    // (hash, tries) of the txs that mismatched last run: read again before they count.
    let suspects: Vec<(String, i64)> = prev
        .state
        .get("suspects")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|s| Some((s.get("txHash")?.as_str()?.to_string(), s.get("tries").and_then(Value::as_i64).unwrap_or(1))))
                .collect()
        })
        .unwrap_or_default();

    // The first run reads a small window only (a busy chain would time out on 50k slots).
    let window = if cursor == 0 { s.signer_window.min(SIGNER_FIRST_WINDOW) } else { s.signer_window };
    let lo = cursor.max(tip - window).max(0);
    let fresh = if lo < tip { signer_candidates(pool, chain_id, s, lo, tip).await? } else { Vec::new() };

    let mut work: Vec<(String, Option<i64>)> = suspects.iter().map(|(h, t)| (h.clone(), Some(*t))).collect();
    for (h, _) in &fresh {
        if !work.iter().any(|(w, _)| w == h) && !found.iter().any(|f| f.get("txHash").and_then(Value::as_str) == Some(h.as_str())) {
            work.push((h.clone(), None));
        }
    }

    let mut next_suspects: Vec<Value> = Vec::new();
    let mut lines = Vec::new();
    let (mut fetches, mut checked, mut unreadable) = (0usize, 0usize, 0usize);
    for (hash, tries) in work {
        if fetches >= MAX_FETCHES_PER_RUN {
            // Out of budget: a suspect waits for the next run, a fresh tx is simply not sampled.
            if let Some(t) = tries {
                next_suspects.push(json!({"txHash": hash, "tries": t}));
            }
            continue;
        }
        let Some((from, sigs)) = tx_from_and_sigs(pool, chain_id, s, &hash).await? else {
            continue;
        };
        let verdict = if sigs.is_empty() { None } else { judge_tx(sol, &s.rome_evm_program_id, &from, &sigs, &mut fetches).await };
        match verdict {
            Some(Verdict::Match) => checked += 1,
            Some(Verdict::Mismatch { expected }) => {
                checked += 1;
                if tries.is_some() {
                    if found.len() < MAX_FOUND {
                        lines.push(violation_line(
                            CHECK_SIGNER,
                            CRITICAL,
                            chain_id,
                            &format!("tx_hash={hash} from={from} expected={}", expected.join(",")),
                        ));
                        found.push(json!({"txHash": hash, "from": from, "expected": expected, "firstSeen": iso_now()}));
                    }
                } else {
                    next_suspects.push(json!({"txHash": hash, "tries": 1}));
                }
            }
            Some(Verdict::NoEvidence) | None => {
                unreadable += 1;
                if let Some(t) = tries {
                    if t < MAX_SUSPECT_TRIES {
                        next_suspects.push(json!({"txHash": hash, "tries": t + 1}));
                    }
                }
            }
        }
    }

    let violations = found.len() as i32;
    let status = if violations > 0 {
        VIOLATION
    } else if !next_suspects.is_empty() {
        PENDING
    } else {
        OK
    };
    Ok(Outcome {
        status,
        violations,
        streak: next_suspects.len() as i32,
        message: format!(
            "{checked} tx(s) judged, {unreadable} not readable, {} suspect(s), {violations} confirmed",
            next_suspects.len()
        ),
        sample: json!({"found": found.iter().take(MAX_SAMPLE).collect::<Vec<_>>(), "suspects": next_suspects, "fetches": fetches, "tip": tip}),
        state: json!({"cursor": tip, "suspects": next_suspects, "found": found}),
        lines,
        cursor: None,
    })
}

// ─── (b) sent count against the on-chain nonce ───────────────────────────────

async fn sender_pool(pool: &PgPool, chain_id: i64, s: &Settings, tip: i64) -> sqlx::Result<Vec<String>> {
    let mut tx = read_tx(pool, s.statement_timeout_ms).await?;
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT t.from_addr
         FROM (SELECT tx_hash FROM rome_via.eth_block_txs
               WHERE chain_id = $1 AND slot_number > $2 AND slot_number <= $3
               ORDER BY slot_number DESC LIMIT $4) b
         JOIN rome_via.evm_tx t ON t.chain_id = $1 AND t.tx_hash = b.tx_hash
         WHERE t.from_addr IS NOT NULL AND t.from_addr <> '0x0000000000000000000000000000000000000000'",
    )
    .bind(chain_id)
    .bind(tip - s.nonce_window)
    .bind(tip)
    .bind((s.nonce_sample as i64).max(1) * 20)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(rows)
}

/// The sender's evm_tx rows, capped at `cap + 1`: an index-only walk of `ix_evm_tx_from`, cheap
/// enough to run on every sampled sender before the costly [`sent_count`].
pub async fn sender_rows_capped(pool: &PgPool, chain_id: i64, sender: &str, cap: i64, timeout_ms: u64) -> sqlx::Result<i64> {
    let mut tx = read_tx(pool, timeout_ms).await?;
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (SELECT 1 FROM rome_via.evm_tx WHERE chain_id = $1 AND from_addr = $2 LIMIT $3) c",
    )
    .bind(chain_id)
    .bind(sender)
    .bind(cap + 1)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(n)
}

/// `(tx hash, slot)` rows Via holds for `sender`, capped at `cap + 1`: the quantity that inflates
/// when one hash lands in several slots (for example 4 hashes in 11
/// slots each is 44 against a nonce of 4), so it is counted through `eth_block_txs` (the covering hash index, index-only). A
/// tx with no `eth_block_txs` row yet counts once. The zero-gas `timestamp = 0` results (extra
/// rows under other hashes for a nonce-0 ecdsa tx) are not counted.
pub async fn sent_count(pool: &PgPool, chain_id: i64, sender: &str, cap: i64, timeout_ms: u64) -> sqlx::Result<i64> {
    let mut tx = read_tx(pool, timeout_ms).await?;
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (
             SELECT 1 FROM rome_via.evm_tx t
             LEFT JOIN rome_via.eth_block_txs b ON b.chain_id = t.chain_id AND b.tx_hash = t.tx_hash
             WHERE t.chain_id = $1 AND t.from_addr = $2
               AND NOT EXISTS (SELECT 1 FROM rome_via.evm_tx_result r
                               WHERE r.chain_id = t.chain_id AND r.tx_hash = t.tx_hash AND r.tx_result @> '{\"timestamp\": 0}'::jsonb)
             LIMIT $3
         ) c",
    )
    .bind(chain_id)
    .bind(sender)
    .bind(cap + 1)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(n)
}

/// The sender's counted rows, `None` when the sender is above `nonce_max_sent` (skipped before the
/// costly count when the cheap index-only pre-count already says so).
async fn bounded_sent(pool: &PgPool, chain_id: i64, sender: &str, s: &Settings) -> sqlx::Result<Option<i64>> {
    if sender_rows_capped(pool, chain_id, sender, s.nonce_max_sent, s.statement_timeout_ms).await? > s.nonce_max_sent {
        return Ok(None);
    }
    let sent = sent_count(pool, chain_id, sender, s.nonce_max_sent, s.statement_timeout_ms).await?;
    Ok((sent <= s.nonce_max_sent).then_some(sent))
}

pub async fn check_nonce<N: NonceSource>(pool: &PgPool, chain_id: i64, s: &Settings, prev: &Prev, nonces: &N, seed: u64) -> anyhow::Result<Outcome> {
    let tip = {
        let mut tx = read_tx(pool, s.statement_timeout_ms).await?;
        via_tip(&mut tx, chain_id).await?
    };
    let Some(tip) = tip else {
        return Ok(Outcome::skipped(prev, "via-sync has not recorded all its cursors yet"));
    };
    let senders = pick_sample(sender_pool(pool, chain_id, s, tip).await?, s.nonce_sample, seed);
    let (mut checked, mut skipped_big, mut skipped_slow, mut unreadable) = (0usize, 0usize, 0usize, 0usize);
    let mut breaches: Vec<Value> = Vec::new();
    for a in &senders {
        // One big or slow sender is skipped, never a failed check.
        let sent = match bounded_sent(pool, chain_id, a, s).await {
            Ok(Some(n)) => n,
            Ok(None) => {
                skipped_big += 1;
                continue;
            }
            Err(e) => {
                warn!(address = %a, error = %e, "sanity: sent count failed, sender skipped");
                skipped_slow += 1;
                continue;
            }
        };
        let nonce = match nonces.nonce(a).await {
            Ok(n) => n,
            Err(e) => {
                info!(address = %a, error = %e, "sanity: nonce read failed");
                unreadable += 1;
                continue;
            }
        };
        checked += 1;
        if nonce_breach(sent, nonce) {
            breaches.push(json!({"address": a, "viaSent": sent, "nonce": nonce}));
        }
    }
    if checked == 0 {
        return Ok(Outcome::skipped(prev, &format!(
                "no sender could be compared ({} sampled, {skipped_big} too large, {skipped_slow} too slow, {unreadable} unreadable)",
                senders.len()
            )));
    }
    let breached = breaches.len() >= 2;
    let streak = advance_streak(prev.streak, breached);
    let confirmed = streak_confirmed(streak);
    let violations = if confirmed { breaches.len() as i32 } else { 0 };
    let lines = if confirmed {
        breaches
            .iter()
            .map(|b| {
                violation_line(
                    CHECK_NONCE,
                    WARNING,
                    chain_id,
                    &format!("address={} via_sent={} nonce={}", b["address"].as_str().unwrap_or(""), b["viaSent"], b["nonce"]),
                )
            })
            .collect()
    } else {
        Vec::new()
    };
    Ok(Outcome {
        status: if confirmed { VIOLATION } else if streak > 0 { PENDING } else { OK },
        violations,
        streak,
        message: format!(
            "{checked} sender(s) compared, {} out of tolerance, {skipped_big} too large, {skipped_slow} too slow, {unreadable} unreadable",
            breaches.len()
        ),
        sample: json!({"breaches": breaches, "checked": checked, "tip": tip}),
        state: json!({}),
        lines,
        cursor: None,
    })
}

// ─── (h) Hercules against Via row counts ─────────────────────────────────────

/// Rows of slots `[lo, hi]` in Via.
pub async fn via_window_counts(pool: &PgPool, chain_id: i64, lo: i64, hi: i64, timeout_ms: u64) -> sqlx::Result<WindowCounts> {
    let mut tx = read_tx(pool, timeout_ms).await?;
    let eth_block_txs: i64 = sqlx::query_scalar("SELECT count(*) FROM rome_via.eth_block_txs WHERE chain_id = $1 AND slot_number BETWEEN $2 AND $3")
        .bind(chain_id)
        .bind(lo)
        .bind(hi)
        .fetch_one(&mut *tx)
        .await?;
    let evm_tx_result: i64 = sqlx::query_scalar("SELECT count(*) FROM rome_via.evm_tx_result WHERE chain_id = $1 AND slot_number BETWEEN $2 AND $3")
        .bind(chain_id)
        .bind(lo)
        .bind(hi)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(WindowCounts { eth_block_txs, evm_tx_result })
}

pub async fn check_hercules<H: HerculesCounts>(pool: &PgPool, chain_id: i64, s: &Settings, prev: &Prev, herc: Option<&H>) -> anyhow::Result<Outcome> {
    let Some(herc) = herc else {
        return Ok(Outcome::skipped(prev, "no source_db_url (Hercules) configured"));
    };
    let tip = {
        let mut tx = read_tx(pool, s.statement_timeout_ms).await?;
        via_tip(&mut tx, chain_id).await?
    };
    let Some(tip) = tip else {
        return Ok(Outcome::skipped(prev, "via-sync has not recorded all its cursors yet"));
    };
    // A window that mismatched last run is read again as it was, before a new one is taken.
    let pending = prev.state.get("pending").and_then(|p| Some((p.get("lo")?.as_i64()?, p.get("hi")?.as_i64()?)));
    let rechecking = pending.is_some();
    let Some((lo, hi)) = pending.or_else(|| closed_window(tip, s.hercules_back, s.hercules_window)) else {
        return Ok(Outcome::skipped(prev, "the chain is younger than the comparison window"));
    };
    let via = via_window_counts(pool, chain_id, lo, hi, s.statement_timeout_ms).await?;
    let hercules = herc.counts(lo, hi).await?;
    let differing = (via.eth_block_txs != hercules.eth_block_txs) as i32 + (via.evm_tx_result != hercules.evm_tx_result) as i32;
    let streak = advance_streak(if rechecking { prev.streak } else { 0 }, differing > 0);
    let confirmed = streak_confirmed(streak);
    let sample = json!({
        "window": [lo, hi],
        "via": {"ethBlockTxs": via.eth_block_txs, "evmTxResult": via.evm_tx_result},
        "hercules": {"ethBlockTxs": hercules.eth_block_txs, "evmTxResult": hercules.evm_tx_result},
    });
    let lines = if confirmed {
        vec![violation_line(
            CHECK_HERCULES,
            WARNING,
            chain_id,
            &format!(
                "window={lo}-{hi} eth_block_txs via={} hercules={} evm_tx_result via={} hercules={}",
                via.eth_block_txs, hercules.eth_block_txs, via.evm_tx_result, hercules.evm_tx_result
            ),
        )]
    } else {
        Vec::new()
    };
    Ok(Outcome {
        status: if confirmed { VIOLATION } else if differing > 0 { PENDING } else { OK },
        violations: if confirmed { differing } else { 0 },
        streak,
        message: format!("window {lo}-{hi}: {differing} table count(s) differ"),
        sample,
        // The window stays pinned while it still differs (a lasting drift stays a violation instead
        // of alternating with pending); it is dropped once it agrees.
        state: if differing > 0 { json!({"pending": {"lo": lo, "hi": hi}}) } else { json!({}) },
        lines,
        cursor: None,
    })
}

// ─── Run ─────────────────────────────────────────────────────────────────────

/// One pass of the four checks. A check that fails is recorded as an error and does not stop the
/// others.
pub async fn run_once<S, N, H>(pool: &PgPool, chain_id: i64, s: &Settings, sol: &S, nonces: &N, herc: Option<&H>, seed: u64)
where
    S: SolanaTxSource,
    N: NonceSource,
    H: HerculesCounts,
{
    async fn finish(pool: &PgPool, chain_id: i64, check: &str, severity: &str, res: anyhow::Result<Outcome>) {
        match res {
            Ok(o) => {
                for line in &o.lines {
                    warn!("{line}");
                }
                info!(check, status = o.status, violations = o.violations, streak = o.streak, "sanity: {}", o.message);
                if let Err(e) = record(pool, chain_id, check, severity, &o).await {
                    warn!(check, error = %e, "sanity: could not store the result");
                }
            }
            Err(e) => {
                warn!(check, error = %e, "sanity: check failed");
                let _ = record_error(pool, chain_id, check, severity, &e.to_string()).await;
            }
        }
    }
    // A stored state that cannot be read is an error of the check, never an empty state: running on
    // an empty one would overwrite the sticky violations and reset the cursors.
    macro_rules! check {
        ($name:expr, $sev:expr, |$p:ident| $run:expr) => {
            match load_prev(pool, chain_id, $name).await {
                Ok($p) => finish(pool, chain_id, $name, $sev, $run.await).await,
                Err(e) => {
                    warn!(check = $name, error = %e, "sanity: stored state not readable, check skipped");
                    let _ = record_error(pool, chain_id, $name, $sev, &format!("stored state not readable: {e}")).await;
                }
            }
        };
    }
    check!(CHECK_HASH, CRITICAL, |p| check_hash_multi_slot(pool, chain_id, s, &p));
    check!(CHECK_SIGNER, CRITICAL, |p| check_signer(pool, chain_id, s, &p, sol));
    check!(CHECK_NONCE, WARNING, |p| check_nonce(pool, chain_id, s, &p, nonces, seed));
    check!(CHECK_HERCULES, WARNING, |p| check_hercules(pool, chain_id, s, &p, herc));
}

async fn run(pool: PgPool, chain_id: i64, s: Settings, sol: RpcSolana, nonces: ProxyNonce, herc: Option<HerculesSource>) -> anyhow::Result<()> {
    // Let the boot settle (migrations, first sync cycle) before the first pass.
    tokio::time::sleep(Duration::from_secs(15)).await;
    loop {
        let seed = chrono::Utc::now().timestamp() as u64;
        run_once(&pool, chain_id, &s, &sol, &nonces, herc.as_ref(), seed).await;
        tokio::time::sleep(s.interval).await;
    }
}

/// Start the supervised worker. With the switch off nothing is spawned.
pub fn spawn(pool: &PgPool, cfg: &ViaEnrichConfig) -> Option<JoinHandle<()>> {
    let s = settings(cfg)?;
    let chain_id = cfg.chain_id as i64;
    let http = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().ok()?;
    let sol = RpcSolana { http: http.clone(), url: cfg.solana_rpc_url.clone() };
    let nonces = ProxyNonce { http, url: cfg.proxy_url.clone() };
    let herc = cfg.source_db_url.as_deref().filter(|u| !u.is_empty()).and_then(|url| {
        HerculesSource::connect_lazy(url, cfg.hercules_statement_timeout_ms, cfg.hercules_max_slots_per_query)
            .map_err(|e| warn!(error = %rome_via_classify::redact::redact_text(&e.to_string()), "sanity: Hercules source not usable, hercules_counts is skipped"))
            .ok()
    });
    info!(
        interval_secs = s.interval.as_secs(),
        hercules = herc.is_some(),
        allowlisted = s.allowlist.len(),
        "sanity checks on (read-only, capped samples)"
    );
    let pool = pool.clone();
    Some(supervise("sanity", move || {
        run(pool.clone(), chain_id, s.clone(), sol.clone(), nonces.clone(), herc.clone())
    }))
}

//! Scoped read of stored Solana blocks from the Hercules database, for the
//! `cross_chain` worker (`[features] cross_chain_tx_from_hercules`).
//!
//! Hercules is the indexer of the live chain and Via is only a view of it, so
//! this read is built to cost the indexer next to nothing:
//! * its own pool of at most one connection, opened lazily, so nothing connects
//!   until the first poll that needs a block;
//! * every session read-only (`default_transaction_read_only = on`) with a short
//!   `statement_timeout`, plus a client-side timeout around the whole call;
//! * one primary-key query per poll (`WHERE slot_number = ANY($1)`), over the
//!   distinct slots of the current batch, capped at `max_slots`; never a range
//!   scan, never a search inside `block_data`;
//! * nothing kept after the batch: the decoded transactions live in the returned
//!   [`HerculesBatch`] and are dropped when the poll ends.
//!
//! A failed or timed-out read returns `None`; the worker then reads from the RPC
//! as it does with the switch off. It never waits on Hercules.
use super::batch_cursor::BatchPlan;
use super::solana_block_decode::{scan_block, BlockScan};
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};
use tracing::{info, warn};

/// The only query run against Hercules.
pub(crate) const BLOCK_QUERY: &str =
    "SELECT slot_number, block_data FROM sol_block WHERE slot_number = ANY($1)";

pub(crate) const DEFAULT_MAX_SLOTS: usize = 100;
pub(crate) const DEFAULT_STATEMENT_TIMEOUT_MS: u64 = 3000;
/// Added to the statement timeout for the client-side timeout (connect + fetch).
const CLIENT_TIMEOUT_MARGIN: Duration = Duration::from_secs(2);

/// Connection options for the Hercules pool: read-only sessions with a statement
/// timeout, sent as startup parameters so they hold for the whole session.
pub(crate) fn connect_options(url: &str, statement_timeout_ms: u64) -> Result<PgConnectOptions, sqlx::Error> {
    let opts: PgConnectOptions = url.parse()?;
    Ok(opts.options([
        ("default_transaction_read_only", "on".to_string()),
        ("statement_timeout", statement_timeout_ms.to_string()),
    ]))
}

#[derive(Clone)]
pub struct HerculesSource {
    pool: PgPool,
    max_slots: usize,
    client_timeout: Duration,
}

/// What one Hercules read gave for the signatures a batch asked about.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct HerculesBatch {
    /// Signature -> `getTransaction`-shaped result, for the signatures found.
    pub results: HashMap<String, Value>,
    /// Signatures whose block was read in full and does not hold them (or whose
    /// slot has no stored block at all). Only these count as "Hercules has no
    /// copy"; a signature in neither set was not reliably read.
    pub absent: HashSet<String>,
    pub slots_requested: usize,
    pub rows_read: usize,
    pub bytes_read: usize,
}

impl HerculesSource {
    /// Build the pool. Nothing connects here.
    pub fn connect_lazy(url: &str, statement_timeout_ms: u64, max_slots: usize) -> anyhow::Result<Self> {
        let opts = connect_options(url, statement_timeout_ms)?;
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_millis(statement_timeout_ms))
            .idle_timeout(Some(Duration::from_secs(60)))
            .connect_lazy_with(opts);
        Ok(Self {
            pool,
            max_slots,
            client_timeout: Duration::from_millis(statement_timeout_ms) + CLIENT_TIMEOUT_MARGIN,
        })
    }

    pub(crate) fn max_slots(&self) -> usize {
        self.max_slots
    }

    /// Row counts of slots `[lo, hi]` for the `sanity` worker (`hercules_counts`): two
    /// primary-key range counts, through the same read-only, timed-out session.
    pub async fn window_counts(&self, lo: i64, hi: i64) -> anyhow::Result<super::sanity::WindowCounts> {
        match tokio::time::timeout(self.client_timeout, count_window(&self.pool, lo, hi)).await {
            Ok(counts) => Ok(counts?),
            Err(_) => Err(anyhow::anyhow!("timed out after {:?}", self.client_timeout)),
        }
    }

    /// One query for the stored blocks of `slots`. `None` data = a row with no block.
    async fn fetch_blocks(&self, slots: Vec<i64>) -> anyhow::Result<Vec<(i64, Option<Vec<u8>>)>> {
        let query = sqlx::query_as::<_, (i64, Option<Vec<u8>>)>(BLOCK_QUERY)
            .bind(slots)
            .fetch_all(&self.pool);
        match tokio::time::timeout(self.client_timeout, query).await {
            Ok(rows) => Ok(rows?),
            Err(_) => Err(anyhow::anyhow!("timed out after {:?}", self.client_timeout)),
        }
    }

    /// Read the blocks holding `wanted` (signature -> Solana slot) and decode the
    /// wanted transactions. At most one query; `None` when it fails.
    pub(crate) async fn read_batch(&self, wanted: &HashMap<String, i64>) -> Option<HerculesBatch> {
        let slots = requested_slots(wanted.values().copied(), self.max_slots);
        if slots.is_empty() {
            return Some(HerculesBatch::default());
        }
        let started = Instant::now();
        let rows = match self.fetch_blocks(slots.clone()).await {
            Ok(rows) => rows,
            Err(e) => {
                warn!(worker = "cross_chain", error = %e, slots = slots.len(),
                      "Hercules block read failed — reading these txs from the RPC");
                return None;
            }
        };
        let wanted = wanted.clone();
        let requested = slots.clone();
        let batch = tokio::task::spawn_blocking(move || classify_rows(&wanted, &requested, rows))
            .await
            .map_err(|e| warn!(worker = "cross_chain", error = %e, "Hercules block decode task failed"))
            .ok()?;
        info!(
            worker = "cross_chain",
            slots_requested = batch.slots_requested,
            rows_read = batch.rows_read,
            bytes_read = batch.bytes_read,
            txs_found = batch.results.len(),
            txs_absent = batch.absent.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "Hercules block read"
        );
        Some(batch)
    }
}

/// The two counts of [`HerculesSource::window_counts`]; Hercules keeps one chain per database, so
/// there is no `chain_id` column.
pub async fn count_window(pool: &PgPool, lo: i64, hi: i64) -> Result<super::sanity::WindowCounts, sqlx::Error> {
    let eth_block_txs: i64 = sqlx::query_scalar("SELECT count(*) FROM eth_block_txs WHERE slot_number BETWEEN $1 AND $2")
        .bind(lo)
        .bind(hi)
        .fetch_one(pool)
        .await?;
    let evm_tx_result: i64 = sqlx::query_scalar("SELECT count(*) FROM evm_tx_result WHERE slot_number BETWEEN $1 AND $2")
        .bind(lo)
        .bind(hi)
        .fetch_one(pool)
        .await?;
    Ok(super::sanity::WindowCounts { eth_block_txs, evm_tx_result })
}

/// The distinct slots to read, ascending, at most `cap` of them.
pub(crate) fn requested_slots(slots: impl Iterator<Item = i64>, cap: usize) -> Vec<i64> {
    slots.collect::<BTreeSet<i64>>().into_iter().take(cap).collect()
}

/// Turn the rows Hercules returned into per-signature outcomes. Only signatures
/// whose slot was requested are judged; the others are left out of both sets.
/// A slot with no row at all, or a block that was read and decoded without the
/// signature, is "absent". A row with no block, a block that is not valid JSON,
/// or one with a transaction this reader cannot decode, leaves its signatures
/// unjudged, so the caller keeps its normal hold.
pub(crate) fn classify_rows(
    wanted: &HashMap<String, i64>,
    requested: &[i64],
    rows: Vec<(i64, Option<Vec<u8>>)>,
) -> HerculesBatch {
    let requested: HashSet<i64> = requested.iter().copied().collect();
    let mut batch = HerculesBatch {
        slots_requested: requested.len(),
        rows_read: rows.len(),
        ..Default::default()
    };
    let mut by_slot: HashMap<i64, HashSet<String>> = HashMap::new();
    for (sig, slot) in wanted {
        if requested.contains(slot) {
            by_slot.entry(*slot).or_default().insert(sig.clone());
        }
    }
    let mut row_slots: HashSet<i64> = HashSet::new();
    let mut scans: HashMap<i64, BlockScan> = HashMap::new();
    for (slot, data) in rows {
        row_slots.insert(slot);
        let Some(data) = data else { continue };
        batch.bytes_read += data.len();
        let Some(sigs) = by_slot.get(&slot) else { continue };
        match scan_block(slot, &data, sigs) {
            Ok(scan) => {
                scans.insert(slot, scan);
            }
            Err(e) => warn!(worker = "cross_chain", slot, error = %e, "stored Hercules block is not valid JSON"),
        }
    }
    for (slot, sigs) in by_slot {
        if !row_slots.contains(&slot) {
            batch.absent.extend(sigs);
            continue;
        }
        let Some(mut scan) = scans.remove(&slot) else { continue };
        for sig in sigs {
            match scan.found.remove(&sig) {
                Some(result) => {
                    batch.results.insert(sig, result);
                }
                None if !scan.unreadable => {
                    batch.absent.insert(sig);
                }
                None => {}
            }
        }
    }
    batch
}

/// Restrict a planned batch so the rows it processes need at most `cap` distinct
/// Solana slots. `row_slots` is the EVM slot of every fetched row (ascending);
/// `needs[i]` the Solana slots of row `i`, for the rows the plan processes. The
/// batch is cut at an EVM-slot boundary (rows of one slot are never split), and
/// the first slot is always kept, so the worker always makes progress; if that
/// slot alone needs more than `cap`, the extra Solana slots fall back to the RPC.
pub(crate) fn cap_plan_to_slots(plan: BatchPlan, row_slots: &[i64], needs: &[Vec<i64>], cap: usize) -> BatchPlan {
    let mut seen: HashSet<i64> = HashSet::new();
    let mut start = 0usize;
    while start < plan.process_count {
        let mut end = start;
        while end < plan.process_count && row_slots[end] == row_slots[start] {
            end += 1;
        }
        let mut union = seen.clone();
        for need in &needs[start..end] {
            union.extend(need.iter().copied());
        }
        if union.len() > cap && start > 0 {
            return BatchPlan {
                process_count: start,
                new_cursor: row_slots[start - 1],
                giant_slot: plan.giant_slot,
            };
        }
        seen = union;
        start = end;
    }
    plan
}

/// A poll that restarts at a held cursor only needs the held slot: a held row is
/// re-read until it resolves or is given up, and every later slot comes back
/// next poll anyway. With the Hercules read on, cut the plan to the first EVM
/// slot's rows (`held_restart`: the previous poll held and the cursor is where it
/// left it) so the poll reads that slot's blocks, not the whole batch again. A
/// plan that already ends inside the first slot is returned unchanged.
pub(crate) fn cut_plan_to_held_slot(plan: BatchPlan, row_slots: &[i64], held_restart: bool) -> BatchPlan {
    if !held_restart || plan.process_count == 0 {
        return plan;
    }
    let first = row_slots[0];
    let count = row_slots[..plan.process_count].iter().take_while(|s| **s == first).count();
    if count == plan.process_count {
        return plan;
    }
    BatchPlan {
        process_count: count,
        new_cursor: first,
        giant_slot: false,
    }
}

/// Whether the row loop stops at an earlier held miss. With the Hercules read on
/// a held miss means the cursor stays below its slot, so every later slot comes
/// back next poll; reading them again now only repeats work. Rows of the miss's
/// own slot are still processed, because a give-up advances past that slot. With
/// the switch off the loop never stops early (today's behaviour).
pub(crate) fn stop_after_held_miss(hercules_on: bool, earliest_miss_slot: Option<i64>, row_slot: i64) -> bool {
    hercules_on && earliest_miss_slot.is_some_and(|miss| row_slot > miss)
}

/// One terminal RPC miss of a Solana signature.
#[derive(Debug, Clone, Copy)]
pub(crate) struct MissedSig {
    pub slot: Option<i64>,
    /// Hercules was read for this signature's block and holds no copy.
    pub absent_in_hercules: bool,
}

/// Whether a row's misses are permanent: every missed signature is absent from
/// Hercules and sits in a slot below the RPC node's first available block, so
/// no later poll can find it anywhere. Anything unknown (slot, Hercules state,
/// first available block) is not permanent.
pub(crate) fn permanently_unavailable(missed: &[MissedSig], rpc_first_available: Option<i64>) -> bool {
    let Some(first) = rpc_first_available else { return false };
    !missed.is_empty()
        && missed
            .iter()
            .all(|m| m.absent_in_hercules && m.slot.is_some_and(|s| s < first))
}

#[cfg(test)]
mod tests {
    use super::*;

    const BLOCK: &str = include_str!("../../tests/fixtures/hercules/block_521562437.json");
    const CPI_SIG: &str =
        "4wnjqPnji4gwqgQKMGedCKJsh5ZPfYMuQh7C2eFgJx3Ndeymv6WrD5uL3FsQBXmazwVS7fio4wW1HX6nGdAzHJo5";
    const SLOT: i64 = 521562437;

    fn wanted(items: &[(&str, i64)]) -> HashMap<String, i64> {
        items.iter().map(|(s, n)| (s.to_string(), *n)).collect()
    }

    // ── the query and the session settings ───────────────────────────────────

    #[test]
    fn the_only_query_is_a_primary_key_lookup() {
        let q = BLOCK_QUERY.to_lowercase();
        assert!(q.starts_with("select slot_number, block_data from sol_block where slot_number = any($1)"));
        for banned in ["like", "between", ">", "<", "limit", "order by", "join", "block_data ="] {
            assert!(!q.contains(banned), "query must not contain {banned}");
        }
    }

    #[test]
    fn sessions_are_read_only_with_a_statement_timeout() {
        let opts = connect_options("postgres://reader@db.example:5432/hadrian?sslmode=prefer", 2500).unwrap();
        let o = opts.get_options().unwrap();
        assert!(o.contains("-c default_transaction_read_only=on"), "{o}");
        assert!(o.contains("-c statement_timeout=2500"), "{o}");
        assert!(connect_options("not a url", 1000).is_err());
    }

    #[tokio::test]
    async fn the_pool_is_lazy_and_a_dead_database_falls_back_at_once() {
        // Port 1 refuses connections. Building the source must not connect, and a
        // read must give up inside the timeout and return None (RPC fallback).
        let src = HerculesSource::connect_lazy("postgres://reader@127.0.0.1:1/hadrian", 300, 100).unwrap();
        assert_eq!(src.max_slots(), 100);
        let started = Instant::now();
        let out = src.read_batch(&wanted(&[(CPI_SIG, SLOT)])).await;
        assert!(out.is_none());
        assert!(started.elapsed() < Duration::from_secs(5));
        // Nothing to read: no query, no connection attempt, an empty answer.
        assert_eq!(src.read_batch(&HashMap::new()).await, Some(HerculesBatch::default()));
    }

    // ── what a read means ────────────────────────────────────────────────────

    #[test]
    fn slots_are_distinct_ascending_and_capped() {
        assert_eq!(requested_slots([5, 3, 5, 9, 3, 1].into_iter(), 10), vec![1, 3, 5, 9]);
        assert_eq!(requested_slots([5, 3, 5, 9, 3, 1].into_iter(), 2), vec![1, 3]);
        assert!(requested_slots(std::iter::empty(), 5).is_empty());
    }

    #[test]
    fn a_stored_block_gives_the_wanted_transaction_and_counts_bytes() {
        let w = wanted(&[(CPI_SIG, SLOT)]);
        let b = classify_rows(&w, &[SLOT], vec![(SLOT, Some(BLOCK.as_bytes().to_vec()))]);
        assert_eq!(b.results.len(), 1);
        assert!(b.results.contains_key(CPI_SIG));
        assert!(b.absent.is_empty());
        assert_eq!((b.slots_requested, b.rows_read, b.bytes_read), (1, 1, BLOCK.len()));
    }

    #[test]
    fn a_block_that_lacks_the_signature_marks_it_absent() {
        let w = wanted(&[("SigNotInTheBlock", SLOT)]);
        let b = classify_rows(&w, &[SLOT], vec![(SLOT, Some(BLOCK.as_bytes().to_vec()))]);
        assert!(b.results.is_empty());
        assert_eq!(b.absent, HashSet::from(["SigNotInTheBlock".to_string()]));
    }

    #[test]
    fn a_slot_with_no_stored_row_is_absent() {
        let w = wanted(&[("S1", 7), ("S2", 8)]);
        let b = classify_rows(&w, &[7, 8], vec![]);
        assert_eq!(b.absent.len(), 2);
        assert_eq!(b.rows_read, 0);
    }

    #[test]
    fn a_row_without_a_usable_block_is_not_judged() {
        let w = wanted(&[("S1", 1), ("S2", 2), ("S3", 3)]);
        let unreadable = br#"{"transactions":[{"transaction":["AAAA","base64"],"meta":null}]}"#.to_vec();
        let b = classify_rows(
            &w,
            &[1, 2, 3],
            vec![(1, None), (2, Some(b"not json".to_vec())), (3, Some(unreadable))],
        );
        assert!(b.results.is_empty());
        assert!(b.absent.is_empty(), "NULL, invalid and undecodable blocks are neither found nor absent");
    }

    #[test]
    fn signatures_beyond_the_cap_are_not_judged() {
        // Slot 9 was not requested (over the cap): its signature is in neither set.
        let w = wanted(&[(CPI_SIG, SLOT), ("Late", 9)]);
        let b = classify_rows(&w, &[SLOT], vec![(SLOT, Some(BLOCK.as_bytes().to_vec()))]);
        assert!(b.results.contains_key(CPI_SIG));
        assert!(!b.absent.contains("Late") && !b.results.contains_key("Late"));
    }

    // ── cutting a batch to the slot cap ──────────────────────────────────────

    fn plan(n: usize, cursor: i64) -> BatchPlan {
        BatchPlan { process_count: n, new_cursor: cursor, giant_slot: false }
    }

    #[test]
    fn a_batch_within_the_cap_is_unchanged() {
        let slots = [10i64, 10, 11];
        let needs = vec![vec![100], vec![100, 101], vec![102]];
        assert_eq!(cap_plan_to_slots(plan(3, 11), &slots, &needs, 3), plan(3, 11));
    }

    #[test]
    fn a_batch_over_the_cap_is_cut_at_an_evm_slot_boundary() {
        let slots = [10i64, 10, 11, 12];
        let needs = vec![vec![100], vec![101], vec![102], vec![103]];
        // cap 2: slot 10 needs {100,101}; slot 11 would make 3 -> cut before it.
        assert_eq!(cap_plan_to_slots(plan(4, 12), &slots, &needs, 2), plan(2, 10));
    }

    #[test]
    fn rows_of_one_slot_sharing_solana_slots_count_once() {
        let slots = [10i64, 11, 12];
        let needs = vec![vec![100], vec![100], vec![100]];
        assert_eq!(cap_plan_to_slots(plan(3, 12), &slots, &needs, 1), plan(3, 12));
    }

    #[test]
    fn the_first_slot_is_always_kept_even_when_it_alone_exceeds_the_cap() {
        let slots = [10i64, 10, 11];
        let needs = vec![vec![1, 2, 3], vec![4, 5], vec![6]];
        assert_eq!(cap_plan_to_slots(plan(3, 11), &slots, &needs, 2), plan(2, 10));
    }

    #[test]
    fn the_cut_keeps_the_giant_slot_flag() {
        let slots = [10i64, 11];
        let needs = vec![vec![1], vec![2]];
        let p = BatchPlan { process_count: 2, new_cursor: 11, giant_slot: true };
        assert!(cap_plan_to_slots(p, &slots, &needs, 1).giant_slot);
    }

    // ── permanent misses ─────────────────────────────────────────────────────

    fn miss(slot: Option<i64>, absent: bool) -> MissedSig {
        MissedSig { slot, absent_in_hercules: absent }
    }

    #[test]
    fn a_miss_is_permanent_only_when_absent_everywhere_and_below_history() {
        assert!(permanently_unavailable(&[miss(Some(10), true)], Some(100)));
        assert!(permanently_unavailable(&[miss(Some(10), true), miss(Some(99), true)], Some(100)));
        // at or above the first available block: the RPC could still get it
        assert!(!permanently_unavailable(&[miss(Some(100), true)], Some(100)));
        // Hercules not read or erroring: keep the hold
        assert!(!permanently_unavailable(&[miss(Some(10), false)], Some(100)));
        // one leg that could still resolve keeps the whole row held
        assert!(!permanently_unavailable(&[miss(Some(10), true), miss(Some(150), true)], Some(100)));
        // unknown slot, unknown first block, or nothing missed
        assert!(!permanently_unavailable(&[miss(None, true)], Some(100)));
        assert!(!permanently_unavailable(&[miss(Some(10), true)], None));
        assert!(!permanently_unavailable(&[], Some(100)));
    }

    #[test]
    fn a_held_restart_is_cut_to_the_first_slot() {
        let slots = [10, 10, 11, 12];
        let cut = cut_plan_to_held_slot(plan(4, 12), &slots, true);
        assert_eq!(cut, plan(2, 10));
    }

    #[test]
    fn a_fresh_poll_is_not_cut() {
        let slots = [10, 10, 11, 12];
        assert_eq!(cut_plan_to_held_slot(plan(4, 12), &slots, false), plan(4, 12));
    }

    #[test]
    fn a_plan_already_inside_the_first_slot_is_unchanged() {
        let slots = [10, 10, 10];
        assert_eq!(cut_plan_to_held_slot(plan(3, 10), &slots, true), plan(3, 10));
        assert_eq!(cut_plan_to_held_slot(plan(2, 9), &[10, 10, 10], true), plan(2, 9));
    }

    #[test]
    fn a_held_miss_stops_the_batch_only_with_the_switch_on_and_only_for_later_slots() {
        assert!(stop_after_held_miss(true, Some(10), 11));
        assert!(!stop_after_held_miss(true, Some(10), 10), "same slot is still processed");
        assert!(!stop_after_held_miss(true, None, 11), "no miss yet");
        assert!(!stop_after_held_miss(false, Some(10), 11), "switch off: never stops early");
    }
}

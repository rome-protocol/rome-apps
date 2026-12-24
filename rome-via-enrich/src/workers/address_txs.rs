//! Keeps `rome_via.address_txs`: one row per (address, tx) in feed order, so the API reads a page of
//! `GET /addresses/:a/txs` with one backward range scan instead of collecting every tx of the address.
//!
//! Runs only with `[features] address_txs_index` on (see `main`). This module is the FORWARD fill:
//! every tx from the start slot `S0` onward. `S0` is the newest slot all of via-sync's copies had
//! reached when the switch first turned on; it is stored once (`enrich_cursors`, worker
//! `address_txs_start`) and never moves, so a reset of the forward cursor refills from `S0`, not
//! from a new head. The newest txs before `S0` per address are `address_txs_history`'s job.
//!
//! It is a background task like the other workers: it never touches boot, it walks `eth_block_txs`
//! forward with its own cursor (`enrich_cursors`, worker `address_txs`), and it is idempotent, so a
//! crash, a restart or an overlap re-reads rows it already wrote and changes nothing.
//!
//! One pass over a window `(from, to]`:
//! - each tx of `eth_block_txs` in the window that has an `evm_tx` row gives up to three rows: the
//!   sender (`from_addr`), the recipient (`to_addr`) and the fee recipient
//!   (`evm_tx_result.tx_result.gas_report.gas_recipient`, lowercased): the three matches the feed
//!   query makes. An address that holds two roles in one tx (from = to) gets one row (primary key).
//!   A hash that sits in several slots is expanded to all of its slots, with the roles of every
//!   result it has, as the feed matches by hash;
//! - the window holds about `batch_rows` txs (a slot is never split) and starts `overlap_slots`
//!   below the cursor, so a tx whose `evm_tx` or result row landed a moment after its
//!   `eth_block_txs` row is picked up by the next pass, and it ends at most at via-sync's `evm_tx`
//!   / `evm_tx_result` cursors, so a copy that trails `eth_block_txs` by more than the overlap
//!   cannot lose a row.
//!
//! The API uses the table only once this cursor is within `address_txs_max_lag_slots` of the head,
//! so it is safe to switch the API on at any time.

use std::time::Duration;

use sqlx::PgPool;
use tracing::{debug, info};

pub const WORKER: &str = "address_txs";
/// `enrich_cursors` row holding `S0`, the first slot the forward fill covers.
pub const START_WORKER: &str = "address_txs_start";

#[derive(Debug, Clone, Copy)]
pub struct Settings {
    /// About how many txs one window holds (a slot is never split, so a pass may exceed it).
    pub batch_rows: i64,
    /// How far below the cursor each window reaches back.
    pub overlap_slots: i64,
    /// Sleep between two passes while the fill is still behind the head.
    pub pause: Duration,
    /// Sleep between two passes once caught up.
    pub poll: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            batch_rows: 20_000,
            overlap_slots: 16,
            pause: Duration::from_millis(50),
            poll: Duration::from_secs(5),
        }
    }
}

/// The rows of one window. `$1` chain, `$2` exclusive lower slot, `$3` inclusive upper slot.
///
/// The window's hashes are expanded to every slot they sit in (`t` joins by hash) and every result
/// they have (the fee recipient comes from any result of the hash), the feed's own `hit` match.
/// The length test keeps a malformed recipient (longer than the column) from failing the whole
/// window; the feed query could not match such a value either, as its address is 42 characters.
pub const INSERT_SQL: &str = "INSERT INTO rome_via.address_txs
            (chain_id, address, slot_number, tx_idx, tx_hash, slot_block_idx)
     SELECT t.chain_id, a.addr, t.slot_number, t.tx_idx, t.tx_hash, t.slot_block_idx
       FROM (SELECT DISTINCT tx_hash FROM rome_via.eth_block_txs
              WHERE chain_id = $1 AND slot_number > $2 AND slot_number <= $3) w
       JOIN rome_via.evm_tx tx
         ON tx.chain_id = $1 AND tx.tx_hash = w.tx_hash
       JOIN rome_via.eth_block_txs t
         ON t.chain_id = $1 AND t.tx_hash = w.tx_hash
      CROSS JOIN LATERAL (
                 SELECT tx.from_addr::text AS addr
                 UNION
                 SELECT tx.to_addr::text
                 UNION
                 SELECT lower((r.tx_result -> 'gas_report') ->> 'gas_recipient')
                   FROM rome_via.evm_tx_result r
                  WHERE r.chain_id = $1 AND r.tx_hash = w.tx_hash
             ) AS a
      WHERE a.addr IS NOT NULL AND length(a.addr) <= 42
     ON CONFLICT DO NOTHING";

/// What one pass did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Step {
    /// Rows written (rows that already existed are not counted).
    pub rows: u64,
    /// The cursor after the pass.
    pub cursor: i64,
    /// The newest slot a pass may reach when it started: the newest slot in `eth_block_txs`, held
    /// down to via-sync's `evm_tx` and `evm_tx_result` cursors; `None` on an empty chain.
    pub head: Option<i64>,
}

impl Step {
    /// True when the pass reached the head: the next pass only re-reads the overlap and new slots.
    pub fn caught_up(&self) -> bool {
        self.head.is_none_or(|h| self.cursor >= h)
    }
}

/// `S0`, once the forward fill has started.
pub async fn start_slot(pool: &PgPool, chain_id: i64) -> anyhow::Result<Option<i64>> {
    Ok(sqlx::query_scalar(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2",
    )
    .bind(chain_id)
    .bind(START_WORKER)
    .fetch_optional(pool)
    .await?)
}

/// One pass reads the cursor, writes the rows of the next window and advances the cursor, in one
/// transaction. The first pass fixes `S0` at the head and starts there.
pub async fn step(pool: &PgPool, chain_id: i64, s: &Settings) -> anyhow::Result<Step> {
    let head: Option<i64> = sqlx::query_scalar(
        "SELECT slot_number FROM rome_via.eth_block_txs
          WHERE chain_id = $1 ORDER BY slot_number DESC LIMIT 1",
    )
    .bind(chain_id)
    .fetch_optional(pool)
    .await?;
    let Some(block_head) = head else {
        return Ok(Step {
            rows: 0,
            cursor: 0,
            head: None,
        });
    };
    // via-sync copies `eth_block_txs` ahead of `evm_tx` and `evm_tx_result`, each with its own
    // cursor. A window must not pass the slowest copy, or a tx whose rows land later than the
    // overlap would never be written. A missing cursor row (not yet synced, or a test) does not cap.
    let synced: Option<i64> = sqlx::query_scalar(
        "SELECT min(last_synced_slot) FROM rome_via.sync_cursors
          WHERE chain_id = $1 AND table_name IN ('evm_tx', 'evm_tx_result')",
    )
    .bind(chain_id)
    .fetch_one(pool)
    .await?;
    let head_slot = synced.map_or(block_head, |c| c.min(block_head));

    // S0 is fixed once, at the first pass. Everything before it is `address_txs_history`'s.
    let s0 = match start_slot(pool, chain_id).await? {
        Some(s0) => s0,
        None => {
            sqlx::query(
                "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed, last_processed_at)
                 VALUES ($1, $2, $3, NOW()) ON CONFLICT (chain_id, worker) DO NOTHING",
            )
            .bind(chain_id)
            .bind(START_WORKER)
            .bind(head_slot)
            .execute(pool)
            .await?;
            info!(
                worker = WORKER,
                start_slot = head_slot,
                "address_txs forward fill starts here"
            );
            start_slot(pool, chain_id).await?.unwrap_or(head_slot)
        }
    };

    let stored: Option<i64> = sqlx::query_scalar(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2",
    )
    .bind(chain_id)
    .bind(WORKER)
    .fetch_optional(pool)
    .await?;
    // Nothing done yet: start just below S0. The overlap never reaches below S0 either.
    let cursor = stored.unwrap_or(s0 - 1);
    let from = (cursor - s.overlap_slots.max(0)).max(s0 - 1);
    // Window end: the slot holding the `batch_rows`-th tx above the cursor, or the head.
    let edge: Option<i64> = sqlx::query_scalar(
        "SELECT max(slot_number) FROM (
             SELECT slot_number FROM rome_via.eth_block_txs
              WHERE chain_id = $1 AND slot_number > $2 AND slot_number <= $3
              ORDER BY slot_number LIMIT $4) w",
    )
    .bind(chain_id)
    .bind(cursor)
    .bind(head_slot)
    .bind(s.batch_rows.max(1))
    .fetch_one(pool)
    .await?;
    let to = edge.unwrap_or(cursor).max(cursor);

    let mut tx = pool.begin().await?;
    let rows = sqlx::query(INSERT_SQL)
        .bind(chain_id)
        .bind(from)
        .bind(to)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    sqlx::query(
        "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed, last_processed_at)
         VALUES ($1, $2, $3, NOW())
         ON CONFLICT (chain_id, worker) DO UPDATE
             SET last_processed    = GREATEST(rome_via.enrich_cursors.last_processed, EXCLUDED.last_processed),
                 last_processed_at = NOW()",
    )
    .bind(chain_id)
    .bind(WORKER)
    .bind(to)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    debug!(
        worker = WORKER,
        from,
        to,
        rows,
        head = head_slot,
        block_head,
        "address_txs pass"
    );
    Ok(Step {
        rows,
        cursor: to.max(cursor),
        head: Some(head_slot),
    })
}

pub async fn run(pool: PgPool, chain_id: i64, s: Settings) -> anyhow::Result<()> {
    info!(
        worker = WORKER,
        batch_rows = s.batch_rows,
        overlap_slots = s.overlap_slots,
        pause_ms = s.pause.as_millis() as u64,
        "address_txs index running"
    );
    loop {
        let st = step(&pool, chain_id, &s).await?;
        tokio::time::sleep(if st.caught_up() { s.poll } else { s.pause }).await;
    }
}

//! Per-minute activity rollup (`rome_via.activity_minute`, migration 0240), kept by the
//! `throughput_record` worker while `[features] activity_rollup` is on.
//!
//! The worker already loads one [`Point`] per block (block, timestamp, total and app tx counts) for
//! every poll. With the switch on it folds the points above its cursor into minute buckets and adds
//! them to the table **in the same transaction as its cursor advance**, so a failed write rolls back
//! the buckets with the cursor and a retry cannot count a block twice.
//!
//! The table is complete up to a marker, `enrich_cursors` worker `activity_minute`, which holds the
//! block the throughput cursor had when the table was last written. The marker moves with the
//! throughput cursor in the same transaction. When it is missing or behind the throughput cursor
//! (the table was never filled, or the switch was off for a while) the worker rebuilds the last 24 h
//! from `eth_block` once, through the timestamp index, and sets the marker; the rebuild is absolute
//! (delete the window, insert the sums), so running it twice gives the same rows.

use super::calc::Point;
use rome_via_classify::ORACLE_SELECTORS;
use sqlx::{PgConnection, PgPool, Row};
use std::collections::BTreeMap;

/// `enrich_cursors.worker` of the marker.
pub const MARKER_WORKER: &str = "activity_minute";

/// How far back the rebuild reaches (the activity stats serve 24 h).
pub const WINDOW_SECS: i64 = 86_400;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bucket {
    /// Unix time of the start of the minute.
    pub minute_ts: i64,
    pub txs: i64,
    pub app_txs: i64,
    /// Blocks of the minute that carry at least one tx.
    pub evm_blocks: i64,
    /// Every block of the minute.
    pub blocks: i64,
}

/// Start of the minute a unix-seconds timestamp falls in.
pub fn minute_of(ts: i64) -> i64 {
    ts - ts.rem_euclid(60)
}

/// Minute buckets of the points with `block > after_block` (the points at or below it were
/// counted by an earlier pass). A point without a timestamp (`ts <= 0`) has no minute and is
/// left out. Ascending by minute.
pub fn minute_buckets(points: &[Point], after_block: i64) -> Vec<Bucket> {
    let mut by_minute: BTreeMap<i64, Bucket> = BTreeMap::new();
    for p in points.iter().filter(|p| p.block > after_block && p.ts > 0) {
        let minute_ts = minute_of(p.ts);
        let b = by_minute.entry(minute_ts).or_insert(Bucket {
            minute_ts,
            txs: 0,
            app_txs: 0,
            evm_blocks: 0,
            blocks: 0,
        });
        b.txs += p.total_txs;
        b.app_txs += p.app_txs;
        b.blocks += 1;
        if p.total_txs > 0 {
            b.evm_blocks += 1;
        }
    }
    by_minute.into_values().collect()
}

/// Add the buckets to the table (a bucket that exists is increased). Runs inside the caller's
/// transaction, with the cursor advance.
pub async fn add_buckets(
    conn: &mut PgConnection,
    chain_id: i64,
    buckets: &[Bucket],
) -> anyhow::Result<()> {
    if buckets.is_empty() {
        return Ok(());
    }
    let minutes: Vec<i64> = buckets.iter().map(|b| b.minute_ts).collect();
    let txs: Vec<i64> = buckets.iter().map(|b| b.txs).collect();
    let app_txs: Vec<i64> = buckets.iter().map(|b| b.app_txs).collect();
    let evm_blocks: Vec<i64> = buckets.iter().map(|b| b.evm_blocks).collect();
    let blocks: Vec<i64> = buckets.iter().map(|b| b.blocks).collect();
    sqlx::query(
        "INSERT INTO rome_via.activity_minute (chain_id, minute_ts, txs, app_txs, evm_blocks, blocks)
         SELECT $1, m, t, a, e, b
         FROM UNNEST($2::BIGINT[], $3::BIGINT[], $4::BIGINT[], $5::BIGINT[], $6::BIGINT[]) AS u(m, t, a, e, b)
         ON CONFLICT (chain_id, minute_ts) DO UPDATE
             SET txs        = rome_via.activity_minute.txs + EXCLUDED.txs,
                 app_txs    = rome_via.activity_minute.app_txs + EXCLUDED.app_txs,
                 evm_blocks = rome_via.activity_minute.evm_blocks + EXCLUDED.evm_blocks,
                 blocks     = rome_via.activity_minute.blocks + EXCLUDED.blocks",
    )
    .bind(chain_id)
    .bind(&minutes)
    .bind(&txs)
    .bind(&app_txs)
    .bind(&evm_blocks)
    .bind(&blocks)
    .execute(conn)
    .await?;
    Ok(())
}

const UPSERT_MARKER_SQL: &str =
    "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed, last_processed_at)
     VALUES ($1, $2, $3, NOW())
     ON CONFLICT (chain_id, worker) DO UPDATE
         SET last_processed    = EXCLUDED.last_processed,
             last_processed_at = NOW()";

/// Move the marker to `block`, inside the caller's transaction.
pub async fn write_marker(
    conn: &mut PgConnection,
    chain_id: i64,
    block: i64,
) -> anyhow::Result<()> {
    sqlx::query(UPSERT_MARKER_SQL)
        .bind(chain_id)
        .bind(MARKER_WORKER)
        .bind(block)
        .execute(conn)
        .await?;
    Ok(())
}

/// The block the table is complete up to, `None` when it was never written.
pub async fn read_marker(pool: &PgPool, chain_id: i64) -> anyhow::Result<Option<i64>> {
    let row = sqlx::query(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id=$1 AND worker=$2",
    )
    .bind(chain_id)
    .bind(MARKER_WORKER)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|r| r.get::<i64, _>("last_processed")))
}

/// Unix time the rebuild window starts at, for a clock reading of `now_secs`: 24 h back, rounded
/// down to a whole minute so the oldest bucket is complete.
pub fn window_start(now_secs: i64) -> i64 {
    minute_of(now_secs - WINDOW_SECS)
}

/// Rebuild the buckets of the blocks with `params_number <= cursor_block` and a timestamp at or
/// above `since_ts` (bounded through `rome_via_eth_block_ts`), and set the marker to
/// `cursor_block`: one transaction. Absolute, so a repeat gives the same rows. Returns the number
/// of minute rows written.
pub async fn rebuild_window(
    pool: &PgPool,
    chain_id: i64,
    cursor_block: i64,
    since_ts: i64,
) -> anyhow::Result<u64> {
    rebuild_window_to_slot(pool, chain_id, cursor_block, since_ts, i64::MAX).await
}

/// [`rebuild_window`] reading only blocks with `slot_number <= slot_cap`
/// (`[features] throughput_sync_cap`; `i64::MAX` is no cap).
pub async fn rebuild_window_to_slot(
    pool: &PgPool,
    chain_id: i64,
    cursor_block: i64,
    since_ts: i64,
    slot_cap: i64,
) -> anyhow::Result<u64> {
    rebuild_window_oracle(pool, chain_id, cursor_block, since_ts, slot_cap, ORACLE_SELECTORS).await
}

/// [`rebuild_window_to_slot`] with the oracle selector set that `app_txs` excludes (today's
/// `ORACLE_SELECTORS`, or the set with the Atlas selector under `atlas_book_oracle`).
pub async fn rebuild_window_oracle(
    pool: &PgPool,
    chain_id: i64,
    cursor_block: i64,
    since_ts: i64,
    slot_cap: i64,
    oracle: &[&str],
) -> anyhow::Result<u64> {
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM rome_via.activity_minute WHERE chain_id = $1 AND minute_ts >= $2")
        .bind(chain_id)
        .bind(since_ts)
        .execute(&mut *tx)
        .await?;
    let res = sqlx::query(
        "WITH per_block AS (
             SELECT eb.params_block_timestamp::BIGINT AS ts,
                    COUNT(ebt.tx_hash)::BIGINT AS total_txs,
                    COUNT(ebt.tx_hash) FILTER (WHERE NOT COALESCE(et.method_id = ANY($3), false))::BIGINT AS app_txs
             FROM rome_via.eth_block eb
             LEFT JOIN rome_via.eth_block_txs ebt
               ON ebt.slot_number = eb.slot_number AND ebt.slot_block_idx = eb.slot_block_idx AND ebt.chain_id = eb.chain_id
             LEFT JOIN rome_via.evm_tx et ON et.tx_hash = ebt.tx_hash AND et.chain_id = eb.chain_id
             WHERE eb.chain_id = $1
               AND eb.params_block_timestamp >= $2::BIGINT
               AND eb.params_number <= $4::BIGINT
               AND eb.slot_number <= $5::BIGINT
             GROUP BY eb.slot_number, eb.slot_block_idx, eb.params_block_timestamp
         )
         INSERT INTO rome_via.activity_minute (chain_id, minute_ts, txs, app_txs, evm_blocks, blocks)
         SELECT $1::BIGINT, (ts / 60) * 60, SUM(total_txs)::BIGINT, SUM(app_txs)::BIGINT,
                COUNT(*) FILTER (WHERE total_txs > 0)::BIGINT, COUNT(*)::BIGINT
         FROM per_block
         WHERE ts > 0
         GROUP BY (ts / 60) * 60",
    )
    .bind(chain_id)
    .bind(since_ts)
    .bind(oracle)
    .bind(cursor_block)
    .bind(slot_cap)
    .execute(&mut *tx)
    .await?;
    write_marker(&mut tx, chain_id, cursor_block).await?;
    tx.commit().await?;
    Ok(res.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pt(block: i64, ts: i64, total: i64, app: i64) -> Point {
        Point {
            block,
            slot: block * 2,
            ts,
            total_txs: total,
            app_txs: app,
            gas_used: 0,
        }
    }

    #[test]
    fn minute_of_rounds_down_to_the_minute() {
        assert_eq!(minute_of(0), 0);
        assert_eq!(minute_of(59), 0);
        assert_eq!(minute_of(60), 60);
        assert_eq!(minute_of(1_700_000_123), 1_700_000_100);
    }

    #[test]
    fn buckets_sum_the_per_block_points_by_minute() {
        let pts = vec![
            pt(1, 120, 3, 3), // minute 120
            pt(2, 130, 0, 0), // minute 120, empty block
            pt(3, 179, 5, 1), // minute 120
            pt(4, 180, 2, 2), // minute 180
        ];
        let b = minute_buckets(&pts, 0);
        assert_eq!(
            b,
            vec![
                Bucket {
                    minute_ts: 120,
                    txs: 8,
                    app_txs: 4,
                    evm_blocks: 2,
                    blocks: 3
                },
                Bucket {
                    minute_ts: 180,
                    txs: 2,
                    app_txs: 2,
                    evm_blocks: 1,
                    blocks: 1
                },
            ]
        );
        // The totals equal the sum of the points.
        assert_eq!(
            b.iter().map(|x| x.txs).sum::<i64>(),
            pts.iter().map(|p| p.total_txs).sum::<i64>()
        );
        assert_eq!(b.iter().map(|x| x.blocks).sum::<i64>(), pts.len() as i64);
    }

    #[test]
    fn points_at_or_below_the_cursor_are_not_counted_again() {
        // The incremental page carries a W-1 overlap of blocks the previous pass already counted.
        let pts = vec![
            pt(8, 100, 1, 1),
            pt(9, 110, 1, 1),
            pt(10, 120, 4, 4),
            pt(11, 125, 2, 2),
        ];
        let b = minute_buckets(&pts, 9);
        assert_eq!(
            b,
            vec![Bucket {
                minute_ts: 120,
                txs: 6,
                app_txs: 6,
                evm_blocks: 2,
                blocks: 2
            },]
        );
    }

    #[test]
    fn points_without_a_timestamp_have_no_minute() {
        let pts = vec![pt(1, 0, 3, 3), pt(2, -5, 3, 3), pt(3, 61, 1, 1)];
        assert_eq!(
            minute_buckets(&pts, 0),
            vec![Bucket {
                minute_ts: 60,
                txs: 1,
                app_txs: 1,
                evm_blocks: 1,
                blocks: 1
            }]
        );
    }

    #[test]
    fn two_blocks_sharing_a_block_number_stay_separate_points() {
        // eth_block is keyed by (slot, slot_block_idx), so a block number can repeat.
        let pts = vec![pt(5, 60, 1, 1), pt(5, 61, 2, 2)];
        let b = minute_buckets(&pts, 4);
        assert_eq!(
            b,
            vec![Bucket {
                minute_ts: 60,
                txs: 3,
                app_txs: 3,
                evm_blocks: 2,
                blocks: 2
            }]
        );
    }

    #[test]
    fn window_start_is_a_whole_minute_24h_back() {
        let now = 1_700_000_123;
        let s = window_start(now);
        assert_eq!(s % 60, 0);
        assert!(s <= now - WINDOW_SECS && s > now - WINDOW_SECS - 60);
    }
}

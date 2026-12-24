// The activity minute rollup (`[features] activity_rollup`, table `activity_minute`) of the
// throughput_record worker, against a real Postgres:
//   - the minute buckets equal the per-block points (sums by minute of the seeded blocks);
//   - a poll with nothing new, and a retry after a rolled-back write, add nothing twice;
//   - the 24 h rebuild covers only the last 24 h, and runs again after the switch was off;
//   - with the switch off the table and its marker are never touched.
//
// Needs a Postgres (see tests/support); skips without one outside CI.

mod support;

use rome_via_enrich::workers::throughput_record::{self, activity};
use sqlx::PgPool;
use std::collections::BTreeMap;

const CHAIN: i64 = 4242;
const ORACLE: &str = "0xae27861b";

/// One seeded block: number, unix time, user txs, oracle txs.
#[derive(Clone, Copy)]
struct Spec {
    number: i64,
    ts: i64,
    user: i64,
    oracle: i64,
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

async fn seed(pool: &PgPool, s: Spec) {
    let slot = 1000 + s.number;
    support::seed_block(pool, CHAIN, slot, 0, s.number, s.ts).await;
    for k in 0..(s.user + s.oracle) {
        let method = if k < s.user {
            Some("0xa9059cbb")
        } else {
            Some(ORACLE)
        };
        support::seed_tx(
            pool,
            CHAIN,
            slot,
            0,
            k as i32,
            &format!("0x{:04x}{:02x}", s.number, k),
            Some("0x00000000000000000000000000000000000000a1"),
            method,
        )
        .await;
    }
}

/// What the table must hold: the seeded blocks summed by minute, restricted to `since`.
fn expected(specs: &[Spec], since: i64) -> Vec<(i64, i64, i64, i64, i64)> {
    let mut m: BTreeMap<i64, (i64, i64, i64, i64)> = BTreeMap::new();
    for s in specs.iter().filter(|s| s.ts >= since) {
        let e = m.entry(s.ts - s.ts % 60).or_default();
        e.0 += s.user + s.oracle;
        e.1 += s.user;
        e.2 += i64::from(s.user + s.oracle > 0);
        e.3 += 1;
    }
    m.into_iter()
        .map(|(k, v)| (k, v.0, v.1, v.2, v.3))
        .collect()
}

async fn table(pool: &PgPool) -> Vec<(i64, i64, i64, i64, i64)> {
    sqlx::query_as(
        "SELECT minute_ts, txs, app_txs, evm_blocks, blocks FROM rome_via.activity_minute
         WHERE chain_id = $1 ORDER BY minute_ts",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

fn base() -> i64 {
    // A whole minute an hour ago: inside the 24 h window, away from the window edge.
    activity::minute_of(now()) - 3600
}

fn first_blocks() -> Vec<Spec> {
    let b = base();
    vec![
        // an old block, outside the 24 h window
        Spec {
            number: 1,
            ts: b - 3 * 86_400,
            user: 2,
            oracle: 0,
        },
        Spec {
            number: 2,
            ts: b + 5,
            user: 3,
            oracle: 1,
        },
        Spec {
            number: 3,
            ts: b + 20,
            user: 0,
            oracle: 0,
        },
        Spec {
            number: 4,
            ts: b + 59,
            user: 0,
            oracle: 2,
        },
        Spec {
            number: 5,
            ts: b + 61,
            user: 4,
            oracle: 0,
        },
        Spec {
            number: 6,
            ts: b + 130,
            user: 1,
            oracle: 1,
        },
    ]
}

#[tokio::test]
async fn buckets_equal_the_per_block_points_and_a_repeat_adds_nothing() {
    let Some(db) = support::TestDb::new("via_s1_act").await else {
        return;
    };
    let pool = &db.pool;
    let mut specs = first_blocks();
    for s in &specs {
        seed(pool, *s).await;
    }

    // First poll seeds the throughput record (no cursor yet); the table is not filled by a seed.
    throughput_record::poll_once(pool, CHAIN, true)
        .await
        .expect("seed poll");
    assert!(table(pool).await.is_empty());
    // Second poll: the marker is missing, so the last 24 h are rebuilt and the marker set.
    throughput_record::poll_once(pool, CHAIN, true)
        .await
        .expect("rebuild poll");
    let since = activity::window_start(now());
    assert_eq!(
        table(pool).await,
        expected(&specs, since),
        "rebuild = the per-block sums of the last 24 h"
    );
    assert_eq!(activity::read_marker(pool, CHAIN).await.unwrap(), Some(6));
    assert!(
        table(pool).await.iter().all(|r| r.0 >= since),
        "nothing older than the window"
    );

    // More blocks, one sharing the last minute: added to the buckets.
    let b = base();
    let more = vec![
        Spec {
            number: 7,
            ts: b + 135,
            user: 2,
            oracle: 0,
        },
        Spec {
            number: 8,
            ts: b + 200,
            user: 0,
            oracle: 1,
        },
        Spec {
            number: 9,
            ts: b + 201,
            user: 5,
            oracle: 0,
        },
    ];
    for s in &more {
        seed(pool, *s).await;
    }
    specs.extend(more);
    throughput_record::poll_once(pool, CHAIN, true)
        .await
        .expect("incremental poll");
    assert_eq!(table(pool).await, expected(&specs, since));
    assert_eq!(activity::read_marker(pool, CHAIN).await.unwrap(), Some(9));

    // Polling again with nothing new changes nothing (no double count on a retry).
    for _ in 0..3 {
        throughput_record::poll_once(pool, CHAIN, true)
            .await
            .expect("idle poll");
    }
    assert_eq!(table(pool).await, expected(&specs, since));

    // The totals are the tx and block counts of the blocks in the window.
    let (txs, blocks): (i64, i64) =
        sqlx::query_as("SELECT SUM(txs)::BIGINT, SUM(blocks)::BIGINT FROM rome_via.activity_minute WHERE chain_id = $1")
            .bind(CHAIN)
            .fetch_one(pool)
            .await
            .unwrap();
    let in_window: Vec<&Spec> = specs.iter().filter(|s| s.ts >= since).collect();
    assert_eq!(
        txs,
        in_window.iter().map(|s| s.user + s.oracle).sum::<i64>()
    );
    assert_eq!(blocks, in_window.len() as i64);
}

#[tokio::test]
async fn a_rolled_back_write_leaves_neither_buckets_nor_marker() {
    let Some(db) = support::TestDb::new("via_s1_actrb").await else {
        return;
    };
    let pool = &db.pool;
    let buckets = vec![activity::Bucket {
        minute_ts: 120,
        txs: 5,
        app_txs: 5,
        evm_blocks: 1,
        blocks: 1,
    }];

    // The worker writes buckets and the marker in its cursor transaction; if that transaction
    // fails (here: is dropped without commit), neither survives, so the retry counts once.
    {
        let mut tx = pool.begin().await.unwrap();
        activity::add_buckets(&mut tx, CHAIN, &buckets)
            .await
            .unwrap();
        activity::write_marker(&mut tx, CHAIN, 7).await.unwrap();
        // dropped: rolled back
    }
    assert!(table(pool).await.is_empty());
    assert_eq!(activity::read_marker(pool, CHAIN).await.unwrap(), None);

    // The retry writes them once.
    let mut tx = pool.begin().await.unwrap();
    activity::add_buckets(&mut tx, CHAIN, &buckets)
        .await
        .unwrap();
    activity::write_marker(&mut tx, CHAIN, 7).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(table(pool).await, vec![(120, 5, 5, 1, 1)]);
    assert_eq!(activity::read_marker(pool, CHAIN).await.unwrap(), Some(7));
}

#[tokio::test]
async fn with_the_switch_off_the_table_and_marker_are_never_touched() {
    let Some(db) = support::TestDb::new("via_s1_actoff").await else {
        return;
    };
    let pool = &db.pool;
    let b = base();
    for s in [
        Spec {
            number: 1,
            ts: b + 1,
            user: 2,
            oracle: 0,
        },
        Spec {
            number: 2,
            ts: b + 2,
            user: 1,
            oracle: 0,
        },
    ] {
        seed(pool, s).await;
    }
    throughput_record::poll_once(pool, CHAIN, false)
        .await
        .unwrap();
    seed(
        pool,
        Spec {
            number: 3,
            ts: b + 70,
            user: 1,
            oracle: 1,
        },
    )
    .await;
    throughput_record::poll_once(pool, CHAIN, false)
        .await
        .unwrap();
    assert!(table(pool).await.is_empty());
    assert_eq!(activity::read_marker(pool, CHAIN).await.unwrap(), None);
    // The throughput cursor itself did advance, as it does without the feature.
    let cursor: i64 = sqlx::query_scalar(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = 'throughput_record'",
    )
    .bind(CHAIN)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(cursor, 3);
}

#[tokio::test]
async fn the_window_is_rebuilt_when_the_switch_was_off_for_a_while() {
    let Some(db) = support::TestDb::new("via_s1_actgap").await else {
        return;
    };
    let pool = &db.pool;
    let b = base();
    let mut specs = vec![
        Spec {
            number: 1,
            ts: b + 1,
            user: 2,
            oracle: 0,
        },
        Spec {
            number: 2,
            ts: b + 62,
            user: 1,
            oracle: 1,
        },
    ];
    for s in &specs {
        seed(pool, *s).await;
    }
    throughput_record::poll_once(pool, CHAIN, true)
        .await
        .unwrap(); // seed
    throughput_record::poll_once(pool, CHAIN, true)
        .await
        .unwrap(); // rebuild
    let since = activity::window_start(now());
    assert_eq!(table(pool).await, expected(&specs, since));

    // Off: blocks 3 and 4 arrive and the throughput cursor moves; the table does not.
    let off = vec![
        Spec {
            number: 3,
            ts: b + 70,
            user: 4,
            oracle: 0,
        },
        Spec {
            number: 4,
            ts: b + 190,
            user: 1,
            oracle: 0,
        },
    ];
    for s in &off {
        seed(pool, *s).await;
    }
    specs.extend(off);
    throughput_record::poll_once(pool, CHAIN, false)
        .await
        .unwrap();
    assert_eq!(
        activity::read_marker(pool, CHAIN).await.unwrap(),
        Some(2),
        "the marker stays behind"
    );

    // On again: the marker is behind the cursor, so the window is rebuilt (absolute: no double
    // count of blocks 1 and 2), then the next blocks are added.
    throughput_record::poll_once(pool, CHAIN, true)
        .await
        .unwrap();
    assert_eq!(table(pool).await, expected(&specs, since));
    assert_eq!(activity::read_marker(pool, CHAIN).await.unwrap(), Some(4));
    let more = Spec {
        number: 5,
        ts: b + 195,
        user: 3,
        oracle: 0,
    };
    seed(pool, more).await;
    specs.push(more);
    throughput_record::poll_once(pool, CHAIN, true)
        .await
        .unwrap();
    assert_eq!(table(pool).await, expected(&specs, since));
}

#[tokio::test]
async fn rebuilding_twice_gives_the_same_rows() {
    let Some(db) = support::TestDb::new("via_s1_actrb2").await else {
        return;
    };
    let pool = &db.pool;
    let specs = first_blocks();
    for s in &specs {
        seed(pool, *s).await;
    }
    let since = activity::window_start(now());
    activity::rebuild_window(pool, CHAIN, 6, since)
        .await
        .unwrap();
    let once = table(pool).await;
    activity::rebuild_window(pool, CHAIN, 6, since)
        .await
        .unwrap();
    assert_eq!(table(pool).await, once);
    assert_eq!(once, expected(&specs, since));
    // Blocks above the cursor are not part of a rebuild (the incremental pass adds them).
    activity::rebuild_window(pool, CHAIN, 3, since)
        .await
        .unwrap();
    assert_eq!(table(pool).await, expected(&specs[..3], since));
}

async fn set_sync_cursors(pool: &PgPool, slot: i64) {
    for table in ["evm_tx", "eth_block_txs"] {
        sqlx::query(
            "INSERT INTO rome_via.sync_cursors (chain_id, table_name, last_synced_slot)
             VALUES ($1, $2, $3)
             ON CONFLICT (chain_id, table_name) DO UPDATE SET last_synced_slot = EXCLUDED.last_synced_slot",
        )
        .bind(CHAIN)
        .bind(table)
        .bind(slot)
        .execute(pool)
        .await
        .unwrap();
    }
}

async fn throughput_cursor(pool: &PgPool) -> Option<i64> {
    sqlx::query_scalar(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = 'throughput_record'",
    )
    .bind(CHAIN)
    .fetch_optional(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn with_the_sync_cap_a_block_ahead_of_its_txs_is_not_folded_empty() {
    let Some(db) = support::TestDb::new("via_s1_actcap").await else {
        return;
    };
    let pool = &db.pool;
    let b = base();
    let mut specs = vec![
        Spec { number: 1, ts: b + 1, user: 2, oracle: 0 },
        Spec { number: 2, ts: b + 62, user: 1, oracle: 1 },
        Spec { number: 3, ts: b + 70, user: 3, oracle: 0 },
    ];
    for s in &specs {
        seed(pool, *s).await;
    }
    let since = activity::window_start(now());

    // No sync watermark yet: the poll is skipped, nothing is written.
    throughput_record::poll_once_capped(pool, CHAIN, true, true).await.unwrap();
    assert_eq!(throughput_cursor(pool).await, None);

    set_sync_cursors(pool, 1003).await;
    throughput_record::poll_once_capped(pool, CHAIN, true, true).await.unwrap(); // seed
    throughput_record::poll_once_capped(pool, CHAIN, true, true).await.unwrap(); // rebuild
    assert_eq!(table(pool).await, expected(&specs, since));

    // Block 4 reached eth_block, its txs have not: the cursor and the table stay put.
    support::seed_block(pool, CHAIN, 1004, 0, 4, b + 130).await;
    for _ in 0..2 {
        throughput_record::poll_once_capped(pool, CHAIN, true, true).await.unwrap();
    }
    assert_eq!(throughput_cursor(pool).await, Some(3));
    assert_eq!(table(pool).await, expected(&specs, since));

    // Its txs land and the sync cursors pass the slot: block 4 is counted with them.
    for k in 0..2 {
        support::seed_tx(
            pool, CHAIN, 1004, 0, k, &format!("0x0004{k:02x}"),
            Some("0x00000000000000000000000000000000000000a1"), Some("0xa9059cbb"),
        )
        .await;
    }
    set_sync_cursors(pool, 1004).await;
    specs.push(Spec { number: 4, ts: b + 130, user: 2, oracle: 0 });
    throughput_record::poll_once_capped(pool, CHAIN, true, true).await.unwrap();
    assert_eq!(throughput_cursor(pool).await, Some(4));
    assert_eq!(table(pool).await, expected(&specs, since));

    // The 24 h rebuild is capped too: a block above the watermark stays out of it.
    support::seed_block(pool, CHAIN, 1005, 0, 5, b + 135).await;
    activity::rebuild_window_to_slot(pool, CHAIN, 5, since, 1004).await.unwrap();
    assert_eq!(table(pool).await, expected(&specs, since));
}

#[tokio::test]
async fn with_the_sync_cap_off_a_block_ahead_of_its_txs_is_folded_as_today() {
    let Some(db) = support::TestDb::new("via_s1_actcapoff").await else {
        return;
    };
    let pool = &db.pool;
    let b = base();
    seed(pool, Spec { number: 1, ts: b + 1, user: 2, oracle: 0 }).await;
    set_sync_cursors(pool, 1001).await;
    throughput_record::poll_once_capped(pool, CHAIN, false, false).await.unwrap();
    support::seed_block(pool, CHAIN, 1002, 0, 2, b + 70).await;
    throughput_record::poll_once_capped(pool, CHAIN, false, false).await.unwrap();
    assert_eq!(throughput_cursor(pool).await, Some(2), "off: no cap, the cursor passes the block");
}

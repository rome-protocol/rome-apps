// The steady-state scans of `batch_trace` and `contract_labels` against a real Postgres, with
// `[features] batch_trace_cursor` / `contract_labels_keyset` on: a pass that finds nothing is not
// repeated over the whole range, rows that arrive above the watermark are still found, and with the
// switches off the original queries are the ones that run.
//
// Needs a Postgres (see tests/support); skips without one outside CI.

mod support;

use rome_via_enrich::workers::batch_cursor::{start_above, trace_cursor_after};
use rome_via_enrich::workers::batch_trace::{TRACE_CANDIDATES_AFTER_SQL, TRACE_CANDIDATES_SQL};
use rome_via_enrich::workers::contract_labels::{
    has_code_backfill, store_cursor_row, tail_new_recipients_poll, unlabelled_recipients_sql, TAIL_RECIPIENTS_SQL,
    TAIL_WORKER, WALK_WORKER,
};
use sqlx::PgPool;

const CHAIN: i64 = 7701;

async fn add_leg(pool: &PgPool, hash: &str, slot: i64) {
    sqlx::query(
        "INSERT INTO rome_via.evm_tx_sol_tx (chain_id, evm_tx_hash, sol_signature, slot_number)
         VALUES ($1, $2, $3, $4)",
    )
    .bind(CHAIN)
    .bind(hash)
    .bind(format!("sig-{hash}"))
    .bind(slot)
    .execute(pool)
    .await
    .expect("seed leg");
}

async fn set_synced(pool: &PgPool, table: &str, slot: i64) {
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
    .expect("set synced");
}

/// The candidates of one batch_trace poll with the cursor on, as the worker asks for them.
async fn candidates(pool: &PgPool, stored: i64, synced: i64, rpc_first: Option<i64>) -> Vec<(String, i64)> {
    let rows: Vec<(String, String, i64)> = sqlx::query_as(TRACE_CANDIDATES_AFTER_SQL)
        .bind(CHAIN)
        .bind(start_above(stored, Some(synced), rpc_first))
        .bind(500i64)
        .fetch_all(pool)
        .await
        .expect("candidates");
    rows.into_iter().map(|r| (r.0, r.2)).collect()
}

#[tokio::test]
async fn batch_trace_jumps_over_slots_the_rpc_no_longer_has_and_finds_new_legs() {
    let Some(db) = support::TestDb::new("steady_trace").await else { return };
    let pool = &db.pool;
    // Untraced legs at slots 10 and 20 (below the RPC's first available block, 25), at 30 (inside
    // its window), and nothing else yet.
    for (hash, slot) in [("0xa", 10i64), ("0xb", 20), ("0xc", 30)] {
        add_leg(pool, hash, slot).await;
    }
    set_synced(pool, "evm_tx_sol_tx", 30).await;

    // Without a floor the cursor 0 offers every untraced leg (today's behaviour).
    assert_eq!(candidates(pool, 0, 30, None).await.len(), 3);
    // With the floor the legs below it are not offered, and the start is just below it.
    assert_eq!(start_above(0, Some(30), Some(25)), 24);
    assert_eq!(candidates(pool, 0, 30, Some(25)).await, vec![("0xc".to_string(), 30)]);
    // A floor above the synced slot never skips a leg sync has not written: start at synced.
    assert_eq!(start_above(0, Some(30), Some(5_000)), 30);

    // (a) The poll traced the leg at 30: the empty poll after it moves the cursor to the synced
    // slot, and the next poll asks above it, so it finds nothing and does not scan the old range.
    sqlx::query("INSERT INTO rome_via.batch_traces (chain_id, tx_hash, trace) VALUES ($1, '0xc', '{}'::jsonb)")
        .bind(CHAIN)
        .execute(pool)
        .await
        .expect("trace");
    let cursor = trace_cursor_after(&[], 500, Some(30), None);
    assert_eq!(cursor, 30);
    assert!(candidates(pool, cursor, 30, Some(25)).await.is_empty());
    // Even with no floor at all the stored cursor keeps the untraced leg at 10 out of the poll.
    assert!(candidates(pool, cursor, 30, None).await.is_empty());

    // (b) A leg that arrives above the watermark is found once sync has copied its slot.
    add_leg(pool, "0xd", 40).await;
    set_synced(pool, "evm_tx_sol_tx", 40).await;
    assert_eq!(candidates(pool, cursor, 40, Some(25)).await, vec![("0xd".to_string(), 40)]);
}

#[tokio::test]
async fn batch_trace_switch_off_runs_the_original_query_over_every_slot() {
    let Some(db) = support::TestDb::new("steady_trace_off").await else { return };
    let pool = &db.pool;
    for (hash, slot) in [("0xa", 10i64), ("0xb", 20)] {
        add_leg(pool, hash, slot).await;
    }
    // No cursor, no floor: the untraced leg with the lowest slot comes first, whatever the cursor
    // table holds.
    sqlx::query("INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed) VALUES ($1, 'batch_trace', 20)")
        .bind(CHAIN)
        .execute(pool)
        .await
        .expect("cursor");
    let rows: Vec<(String, String)> = sqlx::query_as(TRACE_CANDIDATES_SQL)
        .bind(CHAIN)
        .bind(500i64)
        .fetch_all(pool)
        .await
        .expect("original");
    assert_eq!(rows.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(), vec!["0xa", "0xb"]);
}

async fn add_tx(pool: &PgPool, hash: &str, slot: i64, to: Option<&str>) {
    sqlx::query("INSERT INTO rome_via.evm_tx (chain_id, tx_hash, to_addr) VALUES ($1, $2, $3)")
        .bind(CHAIN)
        .bind(hash)
        .bind(to)
        .execute(pool)
        .await
        .expect("seed evm_tx");
    sqlx::query(
        "INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx)
         VALUES ($1, $2, 0, $3, 0)",
    )
    .bind(CHAIN)
    .bind(slot)
    .bind(hash)
    .execute(pool)
    .await
    .expect("seed eth_block_txs");
}

async fn stored_cursor(pool: &PgPool, worker: &str) -> Option<i64> {
    sqlx::query_scalar("SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2")
        .bind(CHAIN)
        .bind(worker)
        .fetch_optional(pool)
        .await
        .expect("cursor")
}

/// One tail poll the way the worker runs it: read, resolve (nothing to resolve here), then store
/// the cursor it moved.
async fn tail_poll(pool: &PgPool, batch: i64) -> Vec<String> {
    let (addrs, moved) = tail_new_recipients_poll(pool, CHAIN, batch).await;
    if let Some(next) = moved {
        store_cursor_row(pool, CHAIN, TAIL_WORKER, next).await;
    }
    addrs
}

#[tokio::test]
async fn contract_labels_tail_labels_new_recipients_only_and_does_not_rescan() {
    let Some(db) = support::TestDb::new("steady_labels").await else { return };
    let pool = &db.pool;

    // Old traffic before the tail exists: slot 100, recipient 0xold (the full walk's job).
    add_tx(pool, "0xt0", 100, Some("0xold")).await;
    set_synced(pool, "evm_tx", 100).await;
    set_synced(pool, "eth_block_txs", 100).await;
    assert!(tail_poll(pool, 500).await.is_empty(), "first poll only starts the cursor");
    assert_eq!(stored_cursor(pool, TAIL_WORKER).await, Some(100));

    // New txs: two to 0xn1, one to an already labelled 0xl, one creation (NULL recipient).
    sqlx::query("INSERT INTO rome_via.contract_labels (chain_id, address) VALUES ($1, '0xl')")
        .bind(CHAIN)
        .execute(pool)
        .await
        .expect("label");
    add_tx(pool, "0xt1", 101, Some("0xn1")).await;
    add_tx(pool, "0xt2", 102, Some("0xn1")).await;
    add_tx(pool, "0xt3", 103, Some("0xl")).await;
    add_tx(pool, "0xt4", 104, None).await;
    // Slot 105 is not copied yet (sync is at 104): not offered.
    add_tx(pool, "0xt5", 105, Some("0xn2")).await;
    set_synced(pool, "evm_tx", 104).await;
    set_synced(pool, "eth_block_txs", 104).await;
    assert_eq!(tail_poll(pool, 500).await, vec!["0xn1".to_string()]);
    assert_eq!(stored_cursor(pool, TAIL_WORKER).await, Some(104));

    // (a) Nothing new: the next poll reads nothing and the cursor stays where it is.
    let again: Vec<(i64, Option<String>, bool)> = sqlx::query_as(TAIL_RECIPIENTS_SQL)
        .bind(CHAIN)
        .bind(104i64)
        .bind(104i64)
        .bind(500i64)
        .fetch_all(pool)
        .await
        .expect("tail");
    assert!(again.is_empty());
    assert!(tail_poll(pool, 500).await.is_empty());
    assert_eq!(stored_cursor(pool, TAIL_WORKER).await, Some(104));

    // (b) Once sync copies slot 105, its new recipient is found.
    set_synced(pool, "evm_tx", 105).await;
    set_synced(pool, "eth_block_txs", 105).await;
    assert_eq!(tail_poll(pool, 500).await, vec!["0xn2".to_string()]);
    assert_eq!(stored_cursor(pool, TAIL_WORKER).await, Some(105));
}

#[tokio::test]
async fn contract_labels_tail_stops_at_the_lower_of_the_two_sync_cursors() {
    let Some(db) = support::TestDb::new("steady_labels_lower").await else { return };
    let pool = &db.pool;
    // evm_tx is a slot ahead of eth_block_txs (via-sync advances them separately).
    set_synced(pool, "evm_tx", 104).await;
    set_synced(pool, "eth_block_txs", 104).await;
    store_cursor_row(pool, CHAIN, TAIL_WORKER, 104).await;
    set_synced(pool, "evm_tx", 105).await;
    assert!(tail_poll(pool, 500).await.is_empty());
    assert_eq!(stored_cursor(pool, TAIL_WORKER).await, Some(104), "not past eth_block_txs");
    // Either row missing: nothing is read and the cursor stays.
    sqlx::query("DELETE FROM rome_via.sync_cursors WHERE chain_id = $1 AND table_name = 'eth_block_txs'")
        .bind(CHAIN)
        .execute(pool)
        .await
        .expect("delete");
    assert!(tail_poll(pool, 500).await.is_empty());
    assert_eq!(stored_cursor(pool, TAIL_WORKER).await, Some(104));
    // Once eth_block_txs catches up, the slot's recipient is found.
    add_tx(pool, "0xz1", 105, Some("0xz")).await;
    set_synced(pool, "eth_block_txs", 105).await;
    assert_eq!(tail_poll(pool, 500).await, vec!["0xz".to_string()]);
    assert_eq!(stored_cursor(pool, TAIL_WORKER).await, Some(105));
}

#[tokio::test]
async fn contract_labels_tail_defers_the_top_slot_of_a_full_batch() {
    let Some(db) = support::TestDb::new("steady_labels_full").await else { return };
    let pool = &db.pool;
    set_synced(pool, "evm_tx", 200).await;
    set_synced(pool, "eth_block_txs", 200).await;
    store_cursor_row(pool, CHAIN, TAIL_WORKER, 200).await;
    add_tx(pool, "0xu1", 201, Some("0xr1")).await;
    add_tx(pool, "0xu2", 202, Some("0xr2")).await;
    add_tx(pool, "0xu3", 203, Some("0xr3")).await;
    set_synced(pool, "evm_tx", 203).await;
    set_synced(pool, "eth_block_txs", 203).await;
    // Batch of 2 is full: slot 202 may have been cut, so only 201 is processed and the cursor
    // stops there; the rest follow in the next polls with nothing lost.
    assert_eq!(tail_poll(pool, 2).await, vec!["0xr1".to_string()]);
    assert_eq!(stored_cursor(pool, TAIL_WORKER).await, Some(201));
    assert_eq!(tail_poll(pool, 2).await, vec!["0xr2".to_string()]);
    assert_eq!(stored_cursor(pool, TAIL_WORKER).await, Some(202));
    assert_eq!(tail_poll(pool, 2).await, vec!["0xr3".to_string()]);
    assert_eq!(stored_cursor(pool, TAIL_WORKER).await, Some(203));
}

#[tokio::test]
async fn contract_labels_walk_finish_time_is_stored_and_switch_off_keeps_the_original_walk() {
    let Some(db) = support::TestDb::new("steady_labels_walk").await else { return };
    let pool = &db.pool;
    // The finish time of a pass survives a restart: it is an enrich_cursors row.
    store_cursor_row(pool, CHAIN, WALK_WORKER, 0).await;
    let age: f64 = sqlx::query_scalar(
        "SELECT EXTRACT(EPOCH FROM (NOW() - last_processed_at))::float8
           FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2",
    )
    .bind(CHAIN)
    .bind(WALK_WORKER)
    .fetch_one(pool)
    .await
    .expect("age");
    assert!((0.0..60.0).contains(&age), "{age}");

    // Switch off: the original walk query finds every unlabelled recipient from the lowest
    // address, however the tail cursor and the walk row look.
    add_tx(pool, "0xw1", 1, Some("0xr1")).await;
    add_tx(pool, "0xw2", 2, Some("0xr2")).await;
    store_cursor_row(pool, CHAIN, TAIL_WORKER, 2).await;
    let rows: Vec<(String,)> = sqlx::query_as(unlabelled_recipients_sql())
        .bind(CHAIN)
        .bind(10i64)
        .fetch_all(pool)
        .await
        .expect("original");
    assert_eq!(rows, vec![("0xr1".to_string(),), ("0xr2".to_string(),)]);
}

#[tokio::test]
async fn contract_labels_backfill_offers_rows_without_has_code() {
    let Some(db) = support::TestDb::new("steady_labels_backfill").await else { return };
    let pool = &db.pool;
    // A row the way contract_creation inserts it: creator and creation tx, has_code NULL.
    sqlx::query(
        "INSERT INTO rome_via.contract_labels (chain_id, address, creator, creation_tx)
         VALUES ($1, '0xnew', '0xc', '0xtx')",
    )
    .bind(CHAIN)
    .execute(pool)
    .await
    .expect("creation row");
    sqlx::query("INSERT INTO rome_via.contract_labels (chain_id, address, has_code) VALUES ($1, '0xdone', true)")
        .bind(CHAIN)
        .execute(pool)
        .await
        .expect("resolved row");
    assert_eq!(has_code_backfill(pool, CHAIN, 500).await, vec![("0xnew".to_string(),)]);
}

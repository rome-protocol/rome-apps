// `[features] address_txs_join_by_slot`, `address_stats` worker: the batch query joins
// `evm_tx_result` on `(tx_hash, slot_number, chain_id)`. A hash in N slots with a result in each
// was counted N x N times on the old `tx_hash` join; with the switch on it is counted N times
// (once per `eth_block_txs` row), and with the switch off it is counted as before.
//
// The `evm_tx` and `evm_tx_result` joins also match `chain_id`: a second chain holding the SAME
// hash (with its own `evm_tx` and `evm_tx_result` rows) must not change the counts.
//
// Needs a Postgres (see tests/support): each test gets a fresh database; it skips without one
// outside CI and fails under GitHub Actions.

mod support;

use rome_via_enrich::workers::address_stats::{next_batch_sql, run};
use sqlx::PgPool;
use std::time::Duration;

const ON_CHAIN: i64 = 990058;
const OFF_CHAIN: i64 = 990059;
const OTHER_CHAIN: i64 = 990060;
const ADDR: &str = "0x520ca20fa0c270ab0d53f6efaaa5aa327934cba7";
const FEE: &str = "0x00000000000000000000000000000000000fee00";
const SLOTS: [i64; 3] = [100, 101, 102];

/// One hash in three slots with a result (and a fee recipient) in each, plus one ordinary tx.
/// `chain` may reuse the hashes of another chain.
async fn seed(pool: &PgPool, chain: i64, shared: &str, single: &str) {
    for slot in [100_i64, 101, 102, 103] {
        sqlx::query(
            "INSERT INTO rome_via.eth_block
                 (chain_id, slot_number, slot_block_idx, block_gas_used, params_number, params_block_timestamp)
             VALUES ($1, $2, 0, 21000, $3, $4)",
        )
        .bind(chain)
        .bind(slot)
        .bind(1000 + slot)
        .bind(1_700_000_000 + slot)
        .execute(pool)
        .await
        .expect("seed block");
    }
    sqlx::query("INSERT INTO rome_via.evm_tx (chain_id, tx_hash, from_addr) VALUES ($1, $2, $3)")
        .bind(chain)
        .bind(shared)
        .bind(ADDR)
        .execute(pool)
        .await
        .expect("seed evm_tx");
    sqlx::query("INSERT INTO rome_via.evm_tx (chain_id, tx_hash, from_addr) VALUES ($1, $2, '0xcafe')")
        .bind(chain)
        .bind(single)
        .execute(pool)
        .await
        .expect("seed evm_tx");
    for (slot, hash) in SLOTS.iter().map(|s| (*s, shared)).chain([(103, single)]) {
        sqlx::query(
            "INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx)
             VALUES ($1, $2, 0, $3, 0)",
        )
        .bind(chain)
        .bind(slot)
        .bind(hash)
        .execute(pool)
        .await
        .expect("seed eth_block_txs");
        sqlx::query(
            "INSERT INTO rome_via.evm_tx_result (chain_id, slot_number, tx_hash, tx_result)
             VALUES ($1, $2, $3, $4)",
        )
        .bind(chain)
        .bind(slot)
        .bind(hash)
        .bind(serde_json::json!({ "gas_report": { "gas_recipient": FEE } }))
        .execute(pool)
        .await
        .expect("seed result");
    }
}

async fn batch_rows(pool: &PgPool, chain: i64, by_slot: bool) -> Vec<(String, i64)> {
    let rows: Vec<(String, Option<String>, Option<String>, Option<String>, i64)> =
        sqlx::query_as(&next_batch_sql(by_slot))
            .bind(chain)
            .bind(0i64)
            .bind(1000i64)
            .fetch_all(pool)
            .await
            .expect("batch");
    rows.into_iter().map(|r| (r.0, r.4)).collect()
}

/// Run the worker until its cursor reaches the last slot, then stop it.
async fn run_worker(pool: &PgPool, chain: i64, by_slot: bool) {
    let handle = tokio::spawn(run(
        pool.clone(),
        chain,
        Duration::from_millis(50),
        1000,
        false,
        Duration::from_secs(600),
        by_slot,
    ));
    let mut done = false;
    for _ in 0..200 {
        let cur: Option<i64> = sqlx::query_scalar(
            "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = 'address_stats'",
        )
        .bind(chain)
        .fetch_optional(pool)
        .await
        .expect("cursor");
        if cur == Some(103) {
            done = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    handle.abort();
    assert!(done, "the worker did not reach slot 103");
}

async fn count(pool: &PgPool, chain: i64, addr: &str) -> i64 {
    sqlx::query_scalar("SELECT tx_count FROM rome_via.address_stats WHERE chain_id = $1 AND address = $2")
        .bind(chain)
        .bind(addr)
        .fetch_one(pool)
        .await
        .expect("address_stats row")
}

async fn seed_hashes(pool: &PgPool, chain: i64) -> (String, String) {
    let shared = format!("0xaaaa{:060x}", 1);
    let single = format!("0xbbbb{:060x}", 2);
    seed(pool, chain, &shared, &single).await;
    (shared, single)
}

#[tokio::test]
async fn by_slot_counts_each_hash_and_slot_once_and_ignores_the_same_hash_on_another_chain() {
    let Some(db) = support::TestDb::new("via_addr_slot_on").await else { return };
    let pool = &db.pool;
    let (shared, _) = seed_hashes(pool, ON_CHAIN).await;
    // The other chain holds the same hashes, with evm_tx and evm_tx_result rows of its own.
    seed_hashes(pool, OTHER_CHAIN).await;

    // The batch query: 3 + 1 rows for the chain (the other chain's rows add nothing).
    let on_rows = batch_rows(pool, ON_CHAIN, true).await;
    assert_eq!(on_rows.iter().filter(|r| r.0 == shared).count(), 3);
    assert_eq!(on_rows.len(), 4);

    // The worker: the shared hash adds N = 3 to its sender and to the fee recipient (which also
    // got the ordinary tx), not 9 and not doubled by the other chain.
    run_worker(pool, ON_CHAIN, true).await;
    assert_eq!(count(pool, ON_CHAIN, ADDR).await, 3);
    assert_eq!(count(pool, ON_CHAIN, FEE).await, 4);
    assert_eq!(count(pool, ON_CHAIN, "0xcafe").await, 1);
}

#[tokio::test]
async fn by_slot_off_is_unchanged() {
    let Some(db) = support::TestDb::new("via_addr_slot_off").await else { return };
    let pool = &db.pool;
    let (shared, _) = seed_hashes(pool, OFF_CHAIN).await;

    // 9 + 1 rows without the switch (3 slots x 3 results).
    let off_rows = batch_rows(pool, OFF_CHAIN, false).await;
    assert_eq!(off_rows.iter().filter(|r| r.0 == shared).count(), 9);
    assert_eq!(off_rows.len(), 10);

    run_worker(pool, OFF_CHAIN, false).await;
    assert_eq!(count(pool, OFF_CHAIN, ADDR).await, 9, "off: today's count");
    assert_eq!(count(pool, OFF_CHAIN, FEE).await, 10);
}

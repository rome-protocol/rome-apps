// `[features] address_txs_join_by_slot`: the address tx list joins `evm_tx_result` on
// `(tx_hash, slot_number, chain_id)`. A hash that sits in N slots
// and has a result in each of them gave N x N rows on the old `tx_hash` join; with the switch on
// it gives N, and with the switch off it still gives N x N (today's behaviour, untouched).

mod support;

use axum::extract::{Path, Query, State};
use rome_via_api::api::addresses::{address_txs_sql, list_address_txs, AddressTxsQuery};
use rome_via_api::config::Features;
use support::{seed_block, state, TestDb};

const CHAIN: i64 = 991058;
const OTHER_CHAIN: i64 = 991059;
const ADDR: &str = "0x520ca20fa0c270ab0d53f6efaaa5aa327934cba7";
const SHARED: &str = "0xaaaa000000000000000000000000000000000000000000000000000000000001";
const SINGLE: &str = "0xbbbb000000000000000000000000000000000000000000000000000000000002";
/// Block number of slot S is 1000 + S.
const SLOTS: [i64; 3] = [100, 101, 102];

async fn seed(pool: &sqlx::PgPool) {
    for slot in [100_i64, 101, 102, 103] {
        seed_block(pool, CHAIN, slot, 0, 1000 + slot, 1_700_000_000 + slot, 21_000).await;
    }
    // `SHARED`: one hash, three slots, a result in each.
    for (idx, slot) in SLOTS.into_iter().enumerate() {
        sqlx::query(
            "INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx)
             VALUES ($1, $2, 0, $3, 0)",
        )
        .bind(CHAIN)
        .bind(slot)
        .bind(SHARED)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO rome_via.evm_tx_result (chain_id, slot_number, tx_hash, tx_result)
             VALUES ($1, $2, $3, $4)",
        )
        .bind(CHAIN)
        .bind(slot)
        .bind(SHARED)
        .bind(serde_json::json!({ "gas_report": { "gas_used": 21_000 + idx as i64 } }))
        .execute(pool)
        .await
        .unwrap();
    }
    // The same hash on ANOTHER chain, with results: must never join in.
    sqlx::query(
        "INSERT INTO rome_via.evm_tx_result (chain_id, slot_number, tx_hash, tx_result)
         VALUES ($1, 100, $2, '{}'::jsonb)",
    )
    .bind(OTHER_CHAIN)
    .bind(SHARED)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO rome_via.evm_tx (chain_id, tx_hash, from_addr) VALUES ($1, $2, $3)")
        .bind(CHAIN)
        .bind(SHARED)
        .bind(ADDR)
        .execute(pool)
        .await
        .unwrap();
    // `SINGLE`: an ordinary tx, one slot, one result.
    sqlx::query(
        "INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx)
         VALUES ($1, 103, 0, $2, 0)",
    )
    .bind(CHAIN)
    .bind(SINGLE)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rome_via.evm_tx_result (chain_id, slot_number, tx_hash, tx_result)
         VALUES ($1, 103, $2, '{}'::jsonb)",
    )
    .bind(CHAIN)
    .bind(SINGLE)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO rome_via.evm_tx (chain_id, tx_hash, to_addr) VALUES ($1, $2, $3)")
        .bind(CHAIN)
        .bind(SINGLE)
        .bind(ADDR)
        .execute(pool)
        .await
        .unwrap();
}

async fn rows(st: &rome_via_api::state::AppState) -> Vec<(String, i64)> {
    let page = list_address_txs(
        State(st.clone()),
        Path(ADDR.to_string()),
        Query(AddressTxsQuery { cursor: None, limit: Some(100) }),
    )
    .await
    .unwrap()
    .0;
    page.items.iter().map(|t| (t.hash.clone(), t.block_number.unwrap_or_default())).collect()
}

#[tokio::test]
async fn by_slot_on_gives_one_row_per_hash_and_slot() {
    let Some(db) = TestDb::new("addr_txs_slot_on").await else { return };
    seed(&db.pool).await;
    let st = state(db.pool.clone(), CHAIN)
        .with_features(Features { address_txs_join_by_slot: true, ..Default::default() });
    let got = rows(&st).await;
    let shared: Vec<i64> = got.iter().filter(|r| r.0 == SHARED).map(|r| r.1).collect();
    assert_eq!(shared, vec![1102, 1101, 1100], "N rows (block number = 1000 + slot) for N slots, newest first, not N x N");
    assert_eq!(got.iter().filter(|r| r.0 == SINGLE).count(), 1);
    assert_eq!(got.len(), 4);
}

#[tokio::test]
async fn by_slot_off_is_the_old_cross_multiplication() {
    let Some(db) = TestDb::new("addr_txs_slot_off").await else { return };
    seed(&db.pool).await;
    let st = state(db.pool.clone(), CHAIN);
    assert!(!st.features.address_txs_join_by_slot, "default off");
    let got = rows(&st).await;
    assert_eq!(got.iter().filter(|r| r.0 == SHARED).count(), 9, "3 slots x 3 results, as before");
    assert_eq!(got.iter().filter(|r| r.0 == SINGLE).count(), 1);
}

#[test]
fn off_text_is_the_original_join_and_on_text_adds_the_slot() {
    let off = address_txs_sql(false);
    let on = address_txs_sql(true);
    assert!(off.contains(
        "LEFT JOIN rome_via.evm_tx_result r
             ON r.tx_hash = page.tx_hash AND r.chain_id = $1
"
    ));
    assert!(!off.contains("r.slot_number"));
    assert!(on.contains("ON r.tx_hash = page.tx_hash AND r.slot_number = page.slot_number AND r.chain_id = $1"));
    // Only that join differs.
    assert_eq!(
        on.replace(" AND r.slot_number = page.slot_number", ""),
        off,
    );
}

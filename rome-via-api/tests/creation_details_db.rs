// `GET /addresses/:a` carries `created` (the block time of `contract_labels.creation_tx`) only with
// `[features] creation_details` on; absent when the switch is off or the creation tx is unknown.
// Each test has its own database (tests/support).

mod support;

use axum::extract::{Path, State};
use rome_via_api::api::addresses::get_address;
use rome_via_api::config::Features;
use support::{seed_block, seed_txs, state, TestDb};

const CHAIN: i64 = 991041;
const KNOWN: &str = "0x00000000000000000000000000000000000000a1";
const NO_BLOCK: &str = "0x00000000000000000000000000000000000000a2";
const NO_TX: &str = "0x00000000000000000000000000000000000000a3";
const NULL_TS: &str = "0x00000000000000000000000000000000000000a4";

async fn seed(pool: &sqlx::PgPool) {
    seed_block(pool, CHAIN, 700, 0, 70, 1_760_000_000, 1).await;
    seed_txs(pool, CHAIN, 700, 0, 1).await;
    let tx = format!("0x{CHAIN:016x}{:016x}{:08x}{:024x}", 700, 0, 0);
    // A block whose timestamp is NULL (via-sync can leave it so for good).
    seed_block(pool, CHAIN, 701, 0, 71, 0, 1).await;
    sqlx::query("UPDATE rome_via.eth_block SET params_block_timestamp = NULL WHERE chain_id = $1 AND slot_number = 701")
        .bind(CHAIN)
        .execute(pool)
        .await
        .unwrap();
    seed_txs(pool, CHAIN, 701, 0, 1).await;
    let null_tx = format!("0x{CHAIN:016x}{:016x}{:08x}{:024x}", 701, 0, 0);
    for (addr, creation_tx) in [
        (KNOWN, Some(tx.as_str())),
        (NO_BLOCK, Some("0xdead")),
        (NO_TX, None),
        (NULL_TS, Some(null_tx.as_str())),
    ] {
        sqlx::query(
            "INSERT INTO rome_via.contract_labels (chain_id, address, has_code, creator, creation_tx)
             VALUES ($1, $2, true, $3, $4)",
        )
        .bind(CHAIN)
        .bind(addr)
        .bind("0x00000000000000000000000000000000000000f0")
        .bind(creation_tx)
        .execute(pool)
        .await
        .unwrap();
    }
}

async fn detail(db: &TestDb, on: bool, addr: &str) -> serde_json::Value {
    let st = state(db.pool.clone(), CHAIN).with_features(Features {
        creation_details: on,
        ..Default::default()
    });
    let d = get_address(State(st), Path(addr.to_string())).await.expect("detail");
    serde_json::to_value(&d.0).unwrap()
}

#[tokio::test]
async fn created_is_the_creation_tx_block_time_with_the_switch_on() {
    let Some(db) = TestDb::new("creation_details_on").await else { return };
    seed(&db.pool).await;
    let d = detail(&db, true, KNOWN).await;
    assert_eq!(d["created"], "2025-10-09T08:53:20Z");
    assert_eq!(d["creator"], "0x00000000000000000000000000000000000000f0");
    // Unknown block, no creation tx, or a block with no timestamp: absent, not null, no error.
    for a in [NO_BLOCK, NO_TX, NULL_TS] {
        assert!(detail(&db, true, a).await.get("created").is_none(), "{a}");
    }
}

#[tokio::test]
async fn created_is_absent_with_the_switch_off() {
    let Some(db) = TestDb::new("creation_details_off").await else { return };
    seed(&db.pool).await;
    let d = detail(&db, false, KNOWN).await;
    assert!(d.get("created").is_none(), "{d}");
    assert!(d["creationTx"].is_string(), "creator and creationTx are unchanged");
}

// Integration test for the `cpi_detail_enabled` switch.
//
// The tx detail response carries `cpiDetail` (inner-call tree + token movements
// stored by rome-via-enrich in `cross_chain_correlations.cpi_detail`, with token
// symbols joined from `token_metadata`) only with the switch on AND data stored
// for the tx. With the switch off, or with no stored detail, the key is absent
// and every other field is the same.
//
// Requires HERCULES_TEST_DATABASE_URL pointing at a throwaway/dev Postgres, like
// the other *_db.rs tests. Skips cleanly when unset.

use rome_via_api::api::txs::get_tx_internal;
use rome_via_api::state::AppState;
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use std::collections::HashMap;
use std::sync::Arc;

const THROWAWAY_CHAIN_ID: i64 = 990031;
const WITH_DETAIL: &str = "0x00000000000000000000000000000000000000000000000000000000000c0001";
const WITHOUT_DETAIL: &str = "0x00000000000000000000000000000000000000000000000000000000000c0002";
const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const OTHER_MINT: &str = "B8V6WVjPxW1UGwVDfxH2d2r8SyT4cqn7dQRK6XneVa7D";
// Two wrappers on the USDC mint: the factory one has the LOWER address, the one in the verified token set wins
// (both labels are 'onchain', as on Hadrian where tokens.json wrappers are not label-projected).
const WRAPPER: &str = "0x00000000000000000000000000000000000c0a01";
const REGISTRY_WRAPPER: &str = "0x00000000000000000000000000000000000c0a02";

fn test_db_url() -> Option<String> {
    std::env::var("HERCULES_TEST_DATABASE_URL").ok()
}

async fn setup_schema(pool: &sqlx::PgPool) {
    let mut sync_migrator = sqlx::migrate!("../rome-via-sync/migrations");
    sync_migrator.set_ignore_missing(true);
    sync_migrator.run(pool).await.expect("rome-via-sync migrations");

    let mut enrich_migrator = sqlx::migrate!("../rome-via-enrich/migrations");
    enrich_migrator.set_ignore_missing(true);
    enrich_migrator.run(pool).await.expect("rome-via-enrich migrations");
}

fn app_state(pool: sqlx::PgPool, on: bool) -> AppState {
    AppState::new(
        pool,
        THROWAWAY_CHAIN_ID,
        vec![0u8; 32],
        "http://127.0.0.1:1".to_string(),
        None,
        Arc::new(HashMap::new()),
        Arc::new(HashMap::new()),
    )
    .with_cpi_detail_enabled(on)
    // As on Hadrian: the registry wrapper is only in the verified token set (its label is
    // 'onchain'); the config lists addresses in any case.
    .with_verified_tokens([REGISTRY_WRAPPER.to_ascii_uppercase().replacen("0X", "0x", 1)])
}

async fn cleanup(pool: &sqlx::PgPool) {
    for sql in [
        "DELETE FROM rome_via.cross_chain_correlations WHERE chain_id=$1",
        "DELETE FROM rome_via.token_metadata WHERE chain_id=$1",
        "DELETE FROM rome_via.contract_labels WHERE chain_id=$1",
        "DELETE FROM rome_via.eth_block_txs WHERE chain_id=$1",
        "DELETE FROM rome_via.eth_block WHERE chain_id=$1",
        "DELETE FROM rome_via.evm_tx WHERE chain_id=$1",
    ] {
        sqlx::query(sql).bind(THROWAWAY_CHAIN_ID).execute(pool).await.expect("cleanup");
    }
}

fn stored_detail() -> serde_json::Value {
    json!({
        "version": 1,
        "solSignature": "sig39",
        "calls": [
            {"depth": 1, "program": "Rome", "instruction": "Atomic transaction"},
            {"depth": 2, "program": "KLend", "label": "kaminoLend", "instruction": "DepositReserveLiquidity"},
            {"depth": 3, "program": "Tokenkeg", "label": "SPL-Token", "instruction": "TransferChecked"}
        ],
        "tokenMovements": [
            {"tokenAccount": "a1", "owner": "o1", "mint": OTHER_MINT, "decimals": 6, "delta": "9147599"},
            {"tokenAccount": "a2", "owner": "o1", "mint": USDC_MINT, "decimals": 6, "delta": "-11067064"}
        ]
    })
}

async fn seed(pool: &sqlx::PgPool) {
    sqlx::query(
        "INSERT INTO rome_via.eth_block
            (chain_id, slot_number, slot_block_idx, block_gas_used, params_number, params_block_timestamp)
         VALUES ($1, 5000, 0, 0, 7000, 1700000000)",
    )
    .bind(THROWAWAY_CHAIN_ID)
    .execute(pool)
    .await
    .expect("seed eth_block");
    for (i, hash) in [WITH_DETAIL, WITHOUT_DETAIL].iter().enumerate() {
        sqlx::query(
            "INSERT INTO rome_via.evm_tx (chain_id, tx_hash, from_addr) VALUES ($1, $2, '0x1111')",
        )
        .bind(THROWAWAY_CHAIN_ID)
        .bind(hash)
        .execute(pool)
        .await
        .expect("seed evm_tx");
        sqlx::query(
            "INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx)
             VALUES ($1, 5000, 0, $2, $3)",
        )
        .bind(THROWAWAY_CHAIN_ID)
        .bind(hash)
        .bind(i as i32)
        .execute(pool)
        .await
        .expect("seed eth_block_txs");
        sqlx::query(
            "INSERT INTO rome_via.cross_chain_correlations
                (chain_id, tx_hash, rome_tx_type, block_number, cpi_program, cpi_instruction, cpi_detail)
             VALUES ($1, $2, 'Rhea', 7000, 'KLend', 'DepositReserveLiquidity', $3)",
        )
        .bind(THROWAWAY_CHAIN_ID)
        .bind(hash)
        .bind(if i == 0 { Some(stored_detail()) } else { None })
        .execute(pool)
        .await
        .expect("seed cross_chain_correlations");
    }
    sqlx::query(
        "INSERT INTO rome_via.token_metadata (chain_id, address, symbol, decimals, mint)
         VALUES ($1, $2, 'USDC', 6, $3)",
    )
    .bind(THROWAWAY_CHAIN_ID)
    .bind(WRAPPER)
    .bind(USDC_MINT)
    .execute(pool)
    .await
    .expect("seed token_metadata");
    sqlx::query(
        "INSERT INTO rome_via.token_metadata (chain_id, address, symbol, decimals, mint)
         VALUES ($1, $2, 'wUSDC', 6, $3)",
    )
    .bind(THROWAWAY_CHAIN_ID)
    .bind(REGISTRY_WRAPPER)
    .bind(USDC_MINT)
    .execute(pool)
    .await
    .expect("seed registry token_metadata");
    sqlx::query(
        "INSERT INTO rome_via.contract_labels (chain_id, address, display_label, provenance, has_code)
         VALUES ($1, $2, 'wUSDC', 'onchain', true), ($1, $3, 'USDC', 'onchain', true)",
    )
    .bind(THROWAWAY_CHAIN_ID)
    .bind(REGISTRY_WRAPPER)
    .bind(WRAPPER)
    .execute(pool)
    .await
    .expect("seed contract_labels");
}

#[tokio::test]
async fn cpi_detail_follows_the_switch_and_the_stored_data() {
    let Some(url) = test_db_url() else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let pool = PgPoolOptions::new().max_connections(4).connect(&url).await.expect("connect");
    setup_schema(&pool).await;
    cleanup(&pool).await;
    seed(&pool).await;

    // Switch off: the field is absent even though the data is stored.
    let off = get_tx_internal(&app_state(pool.clone(), false), WITH_DETAIL).await.expect("tx off");
    assert!(off.cpi_detail.is_none());
    let off_json = serde_json::to_value(&off).unwrap();
    assert!(off_json.get("cpiDetail").is_none());
    // The existing CPI fields are untouched.
    assert_eq!(off_json["cpiProgram"], "KLend");
    assert_eq!(off_json["cpiInstruction"], "DepositReserveLiquidity");

    // Switch on: present, symbols joined by mint (registry wrapper first), display amounts computed.
    let on = get_tx_internal(&app_state(pool.clone(), true), WITH_DETAIL).await.expect("tx on");
    let on_json = serde_json::to_value(&on).unwrap();
    let d = &on_json["cpiDetail"];
    assert_eq!(d["solSignature"], "sig39");
    assert_eq!(d["calls"].as_array().unwrap().len(), 3);
    assert_eq!(d["calls"][1]["label"], "kaminoLend");
    assert_eq!(d["tokenMovements"][0]["mint"], OTHER_MINT);
    assert!(d["tokenMovements"][0].get("symbol").is_none(), "no wrapper, no symbol");
    assert_eq!(d["tokenMovements"][0]["deltaDisplay"], "9.147599");
    assert_eq!(d["tokenMovements"][1]["symbol"], "wUSDC", "registry wrapper over the lower factory address");
    assert_eq!(d["tokenMovements"][1]["deltaDisplay"], "-11.067064");
    // Everything but the new key is the same as with the switch off.
    let mut stripped = on_json.clone();
    stripped.as_object_mut().unwrap().remove("cpiDetail");
    assert_eq!(stripped, off_json);

    // Switch on, nothing stored for this tx (written before the switch): absent.
    let none = get_tx_internal(&app_state(pool.clone(), true), WITHOUT_DETAIL).await.expect("tx");
    assert!(serde_json::to_value(&none).unwrap().get("cpiDetail").is_none());

    cleanup(&pool).await;
}

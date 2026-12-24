// `[features] atlas_book_oracle` on the cross_vm_seams worker, against a real Postgres: a
// Solana-originated AtlasBook `update(bytes4[])` (0xb316a698) is written with is_oracle = true
// with the switch on, and is_oracle = false (as before) with it off; an ordinary Solana-originated
// call is never oracle. Needs a Postgres (see tests/support); skips without one outside CI.

mod support;

use rome_via_enrich::workers::cross_vm_seams::process_batch;
use sqlx::PgPool;

const CHAIN: i64 = 4343;
const WORKER: &str = "cross_vm_seams";

async fn seed(pool: &PgPool, hash: &str, tx_idx: i32, method_id: &str) {
    support::seed_tx(pool, CHAIN, 2000, 0, tx_idx, hash, Some("0x00000000000000000000000000000000000000a1"), Some(method_id)).await;
    sqlx::query(
        "UPDATE rome_via.evm_tx SET origination = 'solana_unsigned', solana_signer = 'SoLsig',
                to_addr = '0xaf802e6a32a2341f9d8a893a32f390887a3a3e71'
         WHERE chain_id = $1 AND tx_hash = $2",
    )
    .bind(CHAIN)
    .bind(hash)
    .execute(pool)
    .await
    .expect("mark solana-originated");
}

async fn flags(pool: &PgPool) -> Vec<(String, bool)> {
    sqlx::query_as("SELECT tx_hash, is_oracle FROM rome_via.cross_vm_seams WHERE chain_id = $1 ORDER BY tx_hash")
        .bind(CHAIN)
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn run_once(pool: &PgPool, atlas: bool) {
    sqlx::query("DELETE FROM rome_via.cross_vm_seams WHERE chain_id = $1")
        .bind(CHAIN)
        .execute(pool)
        .await
        .unwrap();
    process_batch(pool, CHAIN, WORKER, 0, 500, atlas).await.expect("process batch");
}

#[tokio::test]
async fn atlas_update_is_flagged_oracle_only_with_the_switch_on() {
    let Some(db) = support::TestDb::new("cvs_atlas").await else { return };
    let pool = &db.pool;
    support::seed_block(pool, CHAIN, 2000, 0, 1, 1_700_000_000).await;
    seed(pool, "0xa1", 0, "0xb316a698").await; // AtlasBook update(bytes4[])
    seed(pool, "0xa2", 1, "0xa9059cbb").await; // an ordinary call
    seed(pool, "0xa3", 2, "0xae27861b").await; // PriceBook refreshAll

    run_once(pool, false).await;
    assert_eq!(
        flags(pool).await,
        vec![("0xa1".into(), false), ("0xa2".into(), false), ("0xa3".into(), true)],
        "off: Atlas update is a crossing but not oracle, as before"
    );

    run_once(pool, true).await;
    assert_eq!(
        flags(pool).await,
        vec![("0xa1".into(), true), ("0xa2".into(), false), ("0xa3".into(), true)],
        "on: Atlas update is oracle; the ordinary call is not"
    );
}

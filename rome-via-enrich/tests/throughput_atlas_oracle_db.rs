// `[features] atlas_book_oracle` on the throughput_record worker, against a real Postgres: the
// activity rollup's `app_txs` leaves out the AtlasBook `update(bytes4[])` (0xb316a698) with the
// switch on, and counts it as an application tx (as before) with it off. `txs` is the same
// either way. Needs a Postgres (see tests/support); skips without one outside CI.

mod support;

use rome_via_classify::oracle_selectors;
use rome_via_enrich::workers::throughput_record::{self, activity};
use sqlx::PgPool;

const CHAIN: i64 = 4444;

async fn seed(pool: &PgPool, ts: i64) {
    support::seed_block(pool, CHAIN, 3000, 0, 1, ts).await;
    let user = Some("0x00000000000000000000000000000000000000a1");
    for (k, method) in ["0xa9059cbb", "0xa9059cbb", "0xb316a698", "0xae27861b"].iter().enumerate() {
        support::seed_tx(pool, CHAIN, 3000, 0, k as i32, &format!("0x{k:02x}"), user, Some(method)).await;
    }
}

async fn minute_totals(pool: &PgPool) -> (i64, i64) {
    sqlx::query_as("SELECT COALESCE(SUM(txs), 0)::BIGINT, COALESCE(SUM(app_txs), 0)::BIGINT FROM rome_via.activity_minute WHERE chain_id = $1")
        .bind(CHAIN)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn the_activity_rollup_excludes_atlas_updates_only_with_the_switch_on() {
    let Some(db) = support::TestDb::new("tp_atlas").await else { return };
    let pool = &db.pool;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64;
    seed(pool, now - 120).await;
    let since = activity::window_start(now);

    activity::rebuild_window_oracle(pool, CHAIN, 1, since, i64::MAX, oracle_selectors(false)).await.unwrap();
    assert_eq!(minute_totals(pool).await, (4, 3), "off: Atlas update counts as an application tx, as before");

    activity::rebuild_window_oracle(pool, CHAIN, 1, since, i64::MAX, oracle_selectors(true)).await.unwrap();
    assert_eq!(minute_totals(pool).await, (4, 2), "on: only the two user txs are application txs");
}

#[tokio::test]
async fn a_poll_with_the_atlas_set_seeds_the_record_without_error() {
    let Some(db) = support::TestDb::new("tp_atlas_poll").await else { return };
    let pool = &db.pool;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs() as i64;
    seed(pool, now - 120).await;
    throughput_record::poll_once_oracle(pool, CHAIN, true, false, oracle_selectors(true)).await.unwrap();
    throughput_record::poll_once_oracle(pool, CHAIN, true, false, oracle_selectors(true)).await.unwrap();
    assert_eq!(minute_totals(pool).await, (4, 2));
}

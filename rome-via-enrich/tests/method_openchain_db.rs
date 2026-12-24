// Integration test for the openchain fallback's SQL: `UPSERT_OPENCHAIN_SQL` fills only a raw
// 4byte placeholder, a resolved openchain row is never re-asked, and a miss leaves today's raw
// placeholder with its 30-day recheck.
//
// Requires HERCULES_TEST_DATABASE_URL (a throwaway Postgres); skips cleanly when unset.

use rome_via_enrich::workers::method_decoder::{
    seed_static, unknown_selectors_sql, UPSERT_OPENCHAIN_SQL, UPSERT_RAW_PLACEHOLDER_SQL,
    UPSERT_RESOLVED_SQL,
};
use sqlx::postgres::PgPoolOptions;

const CHAIN_ID: i64 = 990024;
const SELECTORS: [&str; 7] = [
    "0xee000001", // raw placeholder, replaced by openchain
    "0xee000002", // seed row
    "0xee000003", // manual row
    "0xee000004", // 4byte resolved row
    "0xee000005", // openchain resolved row, old
    "0xee000006", // openchain miss: raw placeholder
    "0xee000007", // no row
];

async fn connect() -> Option<sqlx::PgPool> {
    let url = std::env::var("HERCULES_TEST_DATABASE_URL").ok()?;
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect");
    let mut sync = sqlx::migrate!("../rome-via-sync/migrations");
    sync.set_ignore_missing(true);
    sync.run(&pool).await.expect("sync migrations");
    let mut enrich = sqlx::migrate!("../rome-via-enrich/migrations");
    enrich.set_ignore_missing(true);
    enrich.run(&pool).await.expect("enrich migrations");
    Some(pool)
}

async fn clean(pool: &sqlx::PgPool) {
    sqlx::query("DELETE FROM rome_via.evm_tx WHERE chain_id=$1")
        .bind(CHAIN_ID)
        .execute(pool)
        .await
        .expect("clean evm_tx");
    sqlx::query("DELETE FROM rome_via.method_signatures WHERE selector = ANY($1)")
        .bind(&SELECTORS as &[&str])
        .execute(pool)
        .await
        .expect("clean method_signatures");
}

async fn put(pool: &sqlx::PgPool, selector: &str, signature: &str, source: &str, age: &str) {
    sqlx::query(
        "INSERT INTO rome_via.method_signatures (selector, signature, source, added_at)
         VALUES ($1, $2, $3, NOW() - $4::interval)",
    )
    .bind(selector)
    .bind(signature)
    .bind(source)
    .bind(age)
    .execute(pool)
    .await
    .expect("seed row");
}

async fn row(pool: &sqlx::PgPool, selector: &str) -> (String, String) {
    sqlx::query_as("SELECT signature, source FROM rome_via.method_signatures WHERE selector=$1")
        .bind(selector)
        .fetch_one(pool)
        .await
        .expect("row")
}

async fn openchain_upsert(pool: &sqlx::PgPool, selector: &str, name: &str) {
    sqlx::query(UPSERT_OPENCHAIN_SQL)
        .bind(selector)
        .bind(name)
        .execute(pool)
        .await
        .expect("openchain upsert");
}

async fn unknowns(pool: &sqlx::PgPool) -> std::collections::HashSet<String> {
    for (i, sel) in SELECTORS.iter().enumerate() {
        sqlx::query(
            "INSERT INTO rome_via.evm_tx (chain_id, tx_hash, method_id) VALUES ($1, $2, $3)
             ON CONFLICT (chain_id, tx_hash) DO UPDATE SET method_id = EXCLUDED.method_id",
        )
        .bind(CHAIN_ID)
        .bind(format!("0xopenchain{i:053}"))
        .bind(*sel)
        .execute(pool)
        .await
        .expect("seed evm_tx");
    }
    let rows: Vec<(String,)> = sqlx::query_as(&unknown_selectors_sql())
        .bind(CHAIN_ID)
        .bind(100i64)
        .fetch_all(pool)
        .await
        .expect("unknown selectors");
    rows.into_iter().map(|(s,)| s).collect()
}

#[tokio::test]
#[serial_test::serial]
async fn openchain_upsert_replaces_a_raw_placeholder_and_nothing_else() {
    let Some(pool) = connect().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    clean(&pool).await;

    put(&pool, SELECTORS[0], SELECTORS[0], "4byte", "1 day").await;
    put(&pool, SELECTORS[1], "seeded()", "seed", "1 day").await;
    put(&pool, SELECTORS[2], "manual()", "manual", "1 day").await;
    put(&pool, SELECTORS[3], "fromFourbyte()", "4byte", "1 day").await;

    openchain_upsert(&pool, SELECTORS[0], "named(uint256)").await;
    for s in &SELECTORS[1..4] {
        openchain_upsert(&pool, s, "fromOpenchain()").await;
    }
    // A selector with no row at all gets one.
    openchain_upsert(&pool, SELECTORS[6], "fresh()").await;

    assert_eq!(
        row(&pool, SELECTORS[0]).await,
        ("named(uint256)".into(), "openchain".into())
    );
    assert_eq!(
        row(&pool, SELECTORS[1]).await,
        ("seeded()".into(), "seed".into())
    );
    assert_eq!(
        row(&pool, SELECTORS[2]).await,
        ("manual()".into(), "manual".into())
    );
    assert_eq!(
        row(&pool, SELECTORS[3]).await,
        ("fromFourbyte()".into(), "4byte".into())
    );
    assert_eq!(
        row(&pool, SELECTORS[6]).await,
        ("fresh()".into(), "openchain".into())
    );

    clean(&pool).await;
}

#[tokio::test]
#[serial_test::serial]
async fn openchain_row_is_never_reasked_and_is_not_overwritten_by_4byte() {
    let Some(pool) = connect().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    clean(&pool).await;

    put(
        &pool,
        SELECTORS[4],
        "named(uint256)",
        "openchain",
        "365 days",
    )
    .await;
    let asked = unknowns(&pool).await;
    assert!(
        !asked.contains(SELECTORS[4]),
        "resolved openchain row, any age: {asked:?}"
    );

    // The 4byte upserts guard on source = '4byte', so they leave an openchain row alone.
    for sql in [UPSERT_RESOLVED_SQL, UPSERT_RAW_PLACEHOLDER_SQL] {
        sqlx::query(sql)
            .bind(SELECTORS[4])
            .bind("other()")
            .execute(&pool)
            .await
            .expect("4byte upsert");
    }
    assert_eq!(
        row(&pool, SELECTORS[4]).await,
        ("named(uint256)".into(), "openchain".into())
    );

    clean(&pool).await;
}

#[tokio::test]
#[serial_test::serial]
async fn openchain_miss_leaves_a_raw_placeholder_that_is_rechecked_after_30_days() {
    let Some(pool) = connect().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    clean(&pool).await;

    // A miss writes today's raw 4byte placeholder.
    sqlx::query(UPSERT_RAW_PLACEHOLDER_SQL)
        .bind(SELECTORS[5])
        .bind(SELECTORS[5])
        .execute(&pool)
        .await
        .expect("raw placeholder");
    assert_eq!(
        row(&pool, SELECTORS[5]).await,
        (SELECTORS[5].into(), "4byte".into())
    );
    let asked = unknowns(&pool).await;
    assert!(
        !asked.contains(SELECTORS[5]),
        "fresh placeholder is not re-asked: {asked:?}"
    );

    // Past the TTL it is asked again (no loop, no permanent miss).
    sqlx::query("UPDATE rome_via.method_signatures SET added_at = NOW() - INTERVAL '31 days' WHERE selector=$1")
        .bind(SELECTORS[5])
        .execute(&pool)
        .await
        .expect("age it");
    let asked = unknowns(&pool).await;
    assert!(
        asked.contains(SELECTORS[5]),
        "stale placeholder is re-asked: {asked:?}"
    );

    // The existing 4byte upserts still refresh it, and openchain can still fill it later.
    sqlx::query(UPSERT_RESOLVED_SQL)
        .bind(SELECTORS[5])
        .bind("viaFourbyte()")
        .execute(&pool)
        .await
        .expect("4byte resolve");
    assert_eq!(
        row(&pool, SELECTORS[5]).await,
        ("viaFourbyte()".into(), "4byte".into())
    );

    sqlx::query(UPSERT_RAW_PLACEHOLDER_SQL)
        .bind(SELECTORS[5])
        .bind(SELECTORS[5])
        .execute(&pool)
        .await
        .expect("raw again");
    openchain_upsert(&pool, SELECTORS[5], "viaOpenchain()").await;
    assert_eq!(
        row(&pool, SELECTORS[5]).await,
        ("viaOpenchain()".into(), "openchain".into())
    );

    clean(&pool).await;
}

#[tokio::test]
#[serial_test::serial]
async fn seed_overwrites_an_openchain_row() {
    let Some(pool) = connect().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    clean(&pool).await;

    // transfer(address,uint256): a hand-seeded selector.
    let (sel, sig) = ("0xa9059cbb", "transfer(address,uint256)");
    sqlx::query("DELETE FROM rome_via.method_signatures WHERE selector = $1")
        .bind(sel)
        .execute(&pool)
        .await
        .expect("delete seed row");
    put(&pool, sel, "other()", "openchain", "1 day").await;

    seed_static(&pool, false).await.expect("seed");
    assert_eq!(row(&pool, sel).await, (sig.into(), "seed".into()));

    clean(&pool).await;
}

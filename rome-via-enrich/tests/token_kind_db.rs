// Integration test for `[features] wrapper_kind_no_guess` against Postgres: the
// worker's poll predicate (off / on) and the one-time `reconcile_kinds` pass,
// with a local stand-in for the Solana RPC.
//
// Requires HERCULES_TEST_DATABASE_URL pointing at a throwaway/dev Postgres,
// like the other *_db.rs tests; rows live under a throwaway chain_id and are
// removed afterwards. Skips cleanly when unset.

use axum::routing::post;
use axum::{Json, Router};
use rome_via_enrich::workers::metadata::{poll_sql, reconcile_kinds, KIND_RETRY_SECS};
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;

const CHAIN: i64 = 9_100_001;
const TOKEN_2022: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
const SPL: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const MINT_T22: &str = "5XDYZf7jGWQ4joBjPAuL2Y21ZtD31utViik4t81fxQEM";
const MINT_SPL: &str = "So11111111111111111111111111111111111111112";
const MINT_GONE: &str = "CwSxw9sbuWHYytSZ9esA9thujjUb2wUuAX48Vspiebrh";

fn addr(n: u8) -> String {
    format!("0x{n:040x}")
}

async fn setup_schema(pool: &sqlx::PgPool) {
    let mut sync_migrator = sqlx::migrate!("../rome-via-sync/migrations");
    sync_migrator.set_ignore_missing(true);
    sync_migrator.run(pool).await.expect("rome-via-sync migrations");
    let mut enrich_migrator = sqlx::migrate!("../rome-via-enrich/migrations");
    enrich_migrator.set_ignore_missing(true);
    enrich_migrator.run(pool).await.expect("rome-via-enrich migrations");
}

async fn seed(pool: &sqlx::PgPool, a: &str, kind: Option<&str>, mint: Option<&str>, age_secs: i64) {
    sqlx::query(
        "INSERT INTO rome_via.token_metadata
            (chain_id, address, name, gated, kind, mint, updated_at)
         VALUES ($1, $2, 'n', false, $3, $4, NOW() - make_interval(secs => $5))",
    )
    .bind(CHAIN)
    .bind(a)
    .bind(kind)
    .bind(mint)
    .bind(age_secs as f64)
    .execute(pool)
    .await
    .expect("seed");
}

async fn kind_of(pool: &sqlx::PgPool, a: &str) -> Option<String> {
    sqlx::query_scalar("SELECT kind FROM rome_via.token_metadata WHERE chain_id = $1 AND address = $2")
        .bind(CHAIN)
        .bind(a)
        .fetch_one(pool)
        .await
        .expect("kind")
}

async fn picked(pool: &sqlx::PgPool, on: bool) -> Vec<String> {
    let q = sqlx::query_as::<_, (String,)>(poll_sql(on)).bind(CHAIN).bind(100_i64);
    let q = if on { q.bind(KIND_RETRY_SECS as f64) } else { q };
    let mut v: Vec<String> = q.fetch_all(pool).await.expect("poll").into_iter().map(|r| r.0).collect();
    v.sort();
    v
}

/// Solana stand-in: MINT_T22 is Token-2022, MINT_SPL is SPL, MINT_GONE is unreadable.
async fn rpc() -> String {
    let app = Router::new().route(
        "/",
        post(|Json(body): Json<Value>| async move {
            let mint = body["params"][0].as_str().unwrap_or_default().to_string();
            let value = match mint.as_str() {
                MINT_T22 => json!({"owner": TOKEN_2022}),
                MINT_SPL => json!({"owner": SPL}),
                _ => Value::Null,
            };
            Json(json!({"jsonrpc":"2.0","id":1,"result":{"context":{"slot":1},"value":value}}))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

#[tokio::test]
async fn poll_throttles_unclassified_rows_and_reconcile_corrects_stored_kinds() {
    let Some(url) = std::env::var("HERCULES_TEST_DATABASE_URL").ok() else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let pool = PgPoolOptions::new().max_connections(2).connect(&url).await.expect("connect");
    setup_schema(&pool).await;
    sqlx::query("DELETE FROM rome_via.token_metadata WHERE chain_id = $1")
        .bind(CHAIN)
        .execute(&pool)
        .await
        .unwrap();

    let (wrong_spl, right_spl, wrong_t22, gone, plain) =
        (addr(1), addr(2), addr(3), addr(4), addr(5));
    let (fresh_null, stale_null) = (addr(6), addr(7));
    seed(&pool, &wrong_spl, Some("SPL"), Some(MINT_T22), 3600).await; // Token-2022 stored as SPL
    seed(&pool, &right_spl, Some("SPL"), Some(MINT_SPL), 3600).await;
    seed(&pool, &wrong_t22, Some("Token-2022"), Some(MINT_SPL), 3600).await; // SPL stored as Token-2022
    seed(&pool, &gone, Some("SPL"), Some(MINT_GONE), 3600).await; // unreadable: left alone
    seed(&pool, &plain, Some("ERC-20"), None, 3600).await; // not a wrapper: not looked at
    seed(&pool, &fresh_null, None, Some(MINT_T22), 10).await; // just tried
    seed(&pool, &stale_null, None, Some(MINT_T22), 3600).await; // due for a retry

    // Off: every NULL kind is picked on every poll. On: only the one not tried recently.
    assert_eq!(picked(&pool, false).await, vec![fresh_null.clone(), stale_null.clone()]);
    assert_eq!(picked(&pool, true).await, vec![stale_null.clone()]);

    let client = reqwest::Client::new();
    let (checked, fixed) = reconcile_kinds(&pool, CHAIN, &client, &rpc().await).await.expect("reconcile");
    assert_eq!((checked, fixed), (4, 2));
    assert_eq!(kind_of(&pool, &wrong_spl).await.as_deref(), Some("Token-2022"));
    assert_eq!(kind_of(&pool, &right_spl).await.as_deref(), Some("SPL"));
    assert_eq!(kind_of(&pool, &wrong_t22).await.as_deref(), Some("SPL"));
    assert_eq!(kind_of(&pool, &gone).await.as_deref(), Some("SPL"));
    assert_eq!(kind_of(&pool, &plain).await.as_deref(), Some("ERC-20"));
    assert_eq!(kind_of(&pool, &fresh_null).await, None);

    // A second pass has nothing left to correct.
    let (_, fixed) = reconcile_kinds(&pool, CHAIN, &client, &rpc().await).await.expect("reconcile");
    assert_eq!(fixed, 0);

    sqlx::query("DELETE FROM rome_via.token_metadata WHERE chain_id = $1")
        .bind(CHAIN)
        .execute(&pool)
        .await
        .unwrap();
}

// GET /api/v1/stats/sanity: the latest result of each check of rome-via-enrich's `sanity` worker
// (rome_via.sanity_checks, migration 0245). An empty table answers 200 with no checks; a missing
// table (enrich has not booted with the migration) answers the same, never a 500.
//
// Each test has its own database (tests/support); skips without Postgres outside CI.

mod support;

use axum::{extract::State, response::IntoResponse};
use rome_via_api::api::sanity::{compute, sanity};
use support::{state, TestDb};

const CHAIN: i64 = 991777;

async fn put(pool: &sqlx::PgPool, chain: i64, check: &str, severity: &str, status: &str, violations: i32, sample: serde_json::Value) {
    sqlx::query(
        "INSERT INTO rome_via.sanity_checks (chain_id, check_name, severity, status, violations, streak, message, sample_json, state_json)
         VALUES ($1, $2, $3, $4, $5, 2, 'm', $6, '{\"secret\": \"state\"}'::jsonb)",
    )
    .bind(chain)
    .bind(check)
    .bind(severity)
    .bind(status)
    .bind(violations)
    .bind(sample)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn an_empty_table_answers_no_checks() {
    let Some(db) = TestDb::new("sanity_api0").await else {
        return;
    };
    let v = compute(&db.pool, CHAIN).await.unwrap();
    assert_eq!(v["chainId"], CHAIN);
    assert_eq!(v["checks"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn it_returns_the_latest_status_of_this_chains_checks_only() {
    let Some(db) = TestDb::new("sanity_api1").await else {
        return;
    };
    put(&db.pool, CHAIN, "hash_multi_slot", "critical", "violation", 4, serde_json::json!({"found": [{"txHash": "0xab"}]})).await;
    put(&db.pool, CHAIN, "nonce_drift", "warning", "ok", 0, serde_json::json!({})).await;
    put(&db.pool, CHAIN + 1, "hash_multi_slot", "critical", "violation", 9, serde_json::json!({})).await;

    let resp = sanity(State(state(db.pool.clone(), CHAIN))).await.into_response();
    assert_eq!(resp.status().as_u16(), 200);
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let checks = v["checks"].as_array().unwrap();
    assert_eq!(checks.len(), 2, "the other chain's row is not shown");
    assert_eq!(checks[0]["check"], "hash_multi_slot");
    assert_eq!(checks[0]["severity"], "critical");
    assert_eq!(checks[0]["status"], "violation");
    assert_eq!(checks[0]["violations"], 4);
    assert_eq!(checks[0]["streak"], 2);
    assert_eq!(checks[0]["sample"]["found"][0]["txHash"], "0xab");
    assert!(checks[0]["lastRunAgeSecs"].as_i64().unwrap() >= 0);
    assert!(checks[0]["lastRun"].as_str().unwrap().ends_with('Z'));
    assert!(checks[0]["lastOk"].is_null());
    assert_eq!(checks[1]["check"], "nonce_drift");
    assert!(!v.to_string().contains("secret"), "the worker's own state is not exposed");
}

#[tokio::test]
async fn a_missing_table_is_an_empty_answer() {
    let Some(db) = TestDb::new("sanity_api2").await else {
        return;
    };
    sqlx::query("DROP TABLE rome_via.sanity_checks").execute(&db.pool).await.unwrap();
    let v = compute(&db.pool, CHAIN).await.unwrap();
    assert_eq!(v["checks"].as_array().unwrap().len(), 0);
}

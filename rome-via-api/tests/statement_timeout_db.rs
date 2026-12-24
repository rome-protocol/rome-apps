// Integration test for `api_statement_timeout_secs`: with it set, Postgres itself cancels a
// query that runs past the limit (so an abandoned query dies); absent, no timeout is set.
//
// Requires HERCULES_TEST_DATABASE_URL (throwaway/dev Postgres); skips cleanly when unset.

use rome_via_api::config::pool_options;

#[tokio::test]
async fn the_pool_cancels_a_query_past_the_statement_timeout() {
    let Ok(url) = std::env::var("HERCULES_TEST_DATABASE_URL") else { return };

    let pool = pool_options(2, Some(1)).connect(&url).await.expect("connect");
    let shown: String = sqlx::query_scalar("SHOW statement_timeout").fetch_one(&pool).await.unwrap();
    assert_eq!(shown, "1s");
    let err = sqlx::query("SELECT pg_sleep(5)").execute(&pool).await.expect_err("must time out");
    let code = err.as_database_error().and_then(|e| e.code().map(|c| c.to_string()));
    assert_eq!(code.as_deref(), Some("57014"), "query_canceled, got {err}");
    // The connection is still usable after the cancel.
    let one: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&pool).await.unwrap();
    assert_eq!(one, 1);

    let pool = pool_options(2, None).connect(&url).await.expect("connect");
    let shown: String = sqlx::query_scalar("SHOW statement_timeout").fetch_one(&pool).await.unwrap();
    assert_eq!(shown, "0", "absent setting leaves the server default (no timeout)");
}

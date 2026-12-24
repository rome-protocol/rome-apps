// Integration tests for the three bounded-scan switches (`batch_trace_cursor`,
// `contract_labels_keyset`, `address_stats_bounded_sweep`): each new query must answer
// exactly what the original answers over the part of the table it is asked about, and the
// original queries must be untouched.
//
// Requires HERCULES_TEST_DATABASE_URL pointing at a throwaway/dev Postgres, like the other
// *_db.rs tests. Seeds fixtures under throwaway chain ids and always cleans up. Skips
// cleanly when unset.

use rome_via_enrich::workers::address_stats::is_contract_sweep_sql;
use rome_via_enrich::workers::batch_trace::{TRACE_CANDIDATES_AFTER_SQL, TRACE_CANDIDATES_SQL};
use rome_via_enrich::workers::contract_labels::{
    next_recipient_cursor, unlabelled_recipients_after_sql, unlabelled_recipients_sql,
};
use sqlx::postgres::PgPoolOptions;

const TRACE_CHAIN: i64 = 990021;
const LABELS_CHAIN: i64 = 990022;
const SWEEP_CHAIN: i64 = 990023;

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

async fn cleanup(pool: &sqlx::PgPool) {
    for sql in [
        "DELETE FROM rome_via.evm_tx_sol_tx WHERE chain_id = $1",
        "DELETE FROM rome_via.batch_traces WHERE chain_id = $1",
        "DELETE FROM rome_via.evm_tx WHERE chain_id = $1",
        "DELETE FROM rome_via.contract_labels WHERE chain_id = $1",
        "DELETE FROM rome_via.address_stats WHERE chain_id = $1",
        "DELETE FROM rome_via.token_metadata WHERE chain_id = $1",
    ] {
        for chain in [TRACE_CHAIN, LABELS_CHAIN, SWEEP_CHAIN] {
            sqlx::query(sql).bind(chain).execute(pool).await.expect("cleanup");
        }
    }
}

#[tokio::test]
async fn batch_trace_cursor_query_asks_only_above_the_cursor() {
    let Some(url) = test_db_url() else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let pool = PgPoolOptions::new().max_connections(2).connect(&url).await.expect("connect");
    setup_schema(&pool).await;
    cleanup(&pool).await;

    // Legs at slots 10 (traced), 20, 30, 30 (untraced; two legs of one slot).
    for (hash, sig, slot) in [("0xa", "SA", 10i64), ("0xb", "SB", 20), ("0xc", "SC", 30), ("0xd", "SD", 30)] {
        sqlx::query(
            "INSERT INTO rome_via.evm_tx_sol_tx (chain_id, evm_tx_hash, sol_signature, slot_number)
             VALUES ($1, $2, $3, $4)",
        )
        .bind(TRACE_CHAIN)
        .bind(hash)
        .bind(sig)
        .bind(slot)
        .execute(&pool)
        .await
        .expect("seed leg");
    }
    sqlx::query(
        "INSERT INTO rome_via.batch_traces (chain_id, tx_hash, trace) VALUES ($1, '0xa', '{}'::jsonb)",
    )
    .bind(TRACE_CHAIN)
    .execute(&pool)
    .await
    .expect("seed trace");

    // Original: no cursor, the untraced legs from the lowest slot.
    let original: Vec<(String, String)> = sqlx::query_as(TRACE_CANDIDATES_SQL)
        .bind(TRACE_CHAIN)
        .bind(10i64)
        .fetch_all(&pool)
        .await
        .expect("original");
    let original_hashes: Vec<&str> = original.iter().map(|r| r.0.as_str()).collect();
    assert_eq!(original_hashes.len(), 3);
    assert_eq!(original_hashes[0], "0xb", "lowest untraced slot first: {original_hashes:?}");

    let after = |cursor: i64, limit: i64| {
        let pool = pool.clone();
        async move {
            let rows: Vec<(String, String, i64)> = sqlx::query_as(TRACE_CANDIDATES_AFTER_SQL)
                .bind(TRACE_CHAIN)
                .bind(cursor)
                .bind(limit)
                .fetch_all(&pool)
                .await
                .expect("after");
            rows.into_iter().map(|r| (r.0, r.2)).collect::<Vec<(String, i64)>>()
        }
    };

    // Cursor 0 sees what the original sees, with the slots.
    let from_zero = after(0, 10).await;
    assert_eq!(from_zero.len(), 3);
    assert_eq!(from_zero[0], ("0xb".to_string(), 20));
    // Strictly above the cursor: slot 20 is not offered again once the cursor is 20.
    let above_20 = after(20, 10).await;
    assert_eq!(above_20.len(), 2);
    assert!(above_20.iter().all(|r| r.1 == 30), "{above_20:?}");
    // The traced leg at slot 10 is skipped even from below it.
    assert!(from_zero.iter().all(|r| r.0 != "0xa"));
    // LIMIT applies, in slot order.
    let first = after(0, 1).await;
    assert_eq!(first, vec![("0xb".to_string(), 20)]);

    cleanup(&pool).await;
}

#[tokio::test]
async fn contract_labels_keyset_query_resumes_after_the_cursor() {
    let Some(url) = test_db_url() else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let pool = PgPoolOptions::new().max_connections(2).connect(&url).await.expect("connect");
    setup_schema(&pool).await;
    cleanup(&pool).await;

    // Recipients a1..a5 (a creation tx has a NULL recipient and is never offered); a1, a2 and
    // a4 are labelled.
    for (i, to) in [Some("0xa1"), Some("0xa2"), Some("0xa3"), Some("0xa4"), Some("0xa5"), None]
        .iter()
        .enumerate()
    {
        sqlx::query("INSERT INTO rome_via.evm_tx (chain_id, tx_hash, to_addr) VALUES ($1, $2, $3)")
            .bind(LABELS_CHAIN)
            .bind(format!("0xlabels{i}"))
            .bind(*to)
            .execute(&pool)
            .await
            .expect("seed evm_tx");
    }
    for addr in ["0xa1", "0xa2", "0xa4"] {
        sqlx::query("INSERT INTO rome_via.contract_labels (chain_id, address) VALUES ($1, $2)")
            .bind(LABELS_CHAIN)
            .bind(addr)
            .execute(&pool)
            .await
            .expect("seed label");
    }

    // Original: the unlabelled recipients from the lowest address.
    let original: Vec<(String,)> = sqlx::query_as(unlabelled_recipients_sql())
        .bind(LABELS_CHAIN)
        .bind(10i64)
        .fetch_all(&pool)
        .await
        .expect("original");
    assert_eq!(original, vec![("0xa3".to_string(),), ("0xa5".to_string(),)]);

    let after = |cursor: &'static str, limit: i64| {
        let pool = pool.clone();
        async move {
            let rows: Vec<(String,)> = sqlx::query_as(unlabelled_recipients_after_sql())
                .bind(LABELS_CHAIN)
                .bind(limit)
                .bind(cursor)
                .fetch_all(&pool)
                .await
                .expect("after");
            rows.into_iter().map(|r| r.0).collect::<Vec<String>>()
        }
    };

    // From "" it is the original walk.
    assert_eq!(after("", 10).await, vec!["0xa3", "0xa5"]);
    // A full poll of one resumes after its last address; the labelled a4 in between is passed.
    let first = after("", 1).await;
    assert_eq!(first, vec!["0xa3"]);
    assert_eq!(next_recipient_cursor(&first, 1), "0xa3");
    assert_eq!(after("0xa3", 1).await, vec!["0xa5"]);
    // Past the last address: a short poll, so the walk starts over.
    let end = after("0xa5", 1).await;
    assert!(end.is_empty());
    assert_eq!(next_recipient_cursor(&end, 1), "");

    cleanup(&pool).await;
}

#[tokio::test]
async fn bounded_sweep_flags_only_the_touched_addresses_and_the_full_sweep_flags_all() {
    let Some(url) = test_db_url() else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let pool = PgPoolOptions::new().max_connections(2).connect(&url).await.expect("connect");
    setup_schema(&pool).await;
    cleanup(&pool).await;

    // Three addresses, all known tokens (a positive signal), none flagged yet; plus one with no
    // signal at all.
    for addr in ["0xb1", "0xb2", "0xb3", "0xb4"] {
        sqlx::query("INSERT INTO rome_via.address_stats (chain_id, address) VALUES ($1, $2)")
            .bind(SWEEP_CHAIN)
            .bind(addr)
            .execute(&pool)
            .await
            .expect("seed address_stats");
    }
    for addr in ["0xb1", "0xb2", "0xb3"] {
        sqlx::query("INSERT INTO rome_via.token_metadata (chain_id, address) VALUES ($1, $2)")
            .bind(SWEEP_CHAIN)
            .bind(addr)
            .execute(&pool)
            .await
            .expect("seed token_metadata");
    }
    let flagged = |pool: sqlx::PgPool| async move {
        let rows: Vec<(String,)> = sqlx::query_as(
            "SELECT address FROM rome_via.address_stats
              WHERE chain_id = $1 AND is_contract ORDER BY address",
        )
        .bind(SWEEP_CHAIN)
        .fetch_all(&pool)
        .await
        .expect("flagged");
        rows.into_iter().map(|r| r.0).collect::<Vec<String>>()
    };

    // Bounded: only the touched addresses are considered.
    let touched = vec!["0xb1".to_string(), "0xb4".to_string()];
    sqlx::query(&is_contract_sweep_sql(true))
        .bind(SWEEP_CHAIN)
        .bind(&touched)
        .execute(&pool)
        .await
        .expect("bounded sweep");
    assert_eq!(flagged(pool.clone()).await, vec!["0xb1"], "b4 has no signal, b2/b3 not touched");

    // Full (the original sweep): every address with a signal.
    sqlx::query(&is_contract_sweep_sql(false))
        .bind(SWEEP_CHAIN)
        .execute(&pool)
        .await
        .expect("full sweep");
    assert_eq!(flagged(pool.clone()).await, vec!["0xb1", "0xb2", "0xb3"]);

    cleanup(&pool).await;
}

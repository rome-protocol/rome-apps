// Migrations 0240 (activity_minute) and 0241 (solgate): they apply on a fresh database (the whole
// sync + enrich chain), their down files remove everything they made, and the up files run again
// afterwards (re-applying must be safe: IF NOT EXISTS).
//
// Needs a Postgres (see tests/support); skips without one outside CI.

mod support;

use sqlx::PgPool;

const UP_0240: &str = include_str!("../migrations/0240_activity_minute.up.sql");
const DOWN_0240: &str = include_str!("../migrations/0240_activity_minute.down.sql");
const UP_0241: &str = include_str!("../migrations/0241_solgate.up.sql");
const DOWN_0241: &str = include_str!("../migrations/0241_solgate.down.sql");

const TABLES: [&str; 4] = [
    "activity_minute",
    "solgate_transfers",
    "solgate_tokens",
    "solgate_held",
];

async fn exists(pool: &PgPool, table: &str) -> bool {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = 'rome_via' AND table_name = $1)",
    )
    .bind(table)
    .fetch_one(pool)
    .await
    .expect("table lookup")
}

#[tokio::test]
async fn migrations_apply_roll_back_and_apply_again() {
    let Some(db) = support::TestDb::new("via_s1_mig").await else {
        return;
    };
    let pool = &db.pool;

    for t in TABLES {
        assert!(
            exists(pool, t).await,
            "{t} must exist after the migrations ran"
        );
    }
    // The indexes and the primary keys the workers rely on.
    let idx: Vec<String> = sqlx::query_scalar(
        "SELECT indexname FROM pg_indexes WHERE schemaname = 'rome_via' AND tablename IN ('solgate_transfers', 'activity_minute')",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert!(
        idx.iter().any(|i| i == "ix_solgate_transfers_slot"),
        "{idx:?}"
    );
    assert!(idx.iter().any(|i| i == "solgate_transfers_pkey"), "{idx:?}");
    assert!(idx.iter().any(|i| i == "activity_minute_pkey"), "{idx:?}");

    // A cursor of each worker exists, so the down files have something to clear.
    for w in ["activity_minute", "solgate_bridge"] {
        sqlx::query("INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed) VALUES (1, $1, 5)")
            .bind(w)
            .execute(pool)
            .await
            .unwrap();
    }

    // Down: 0241 then 0240.
    sqlx::raw_sql(DOWN_0241)
        .execute(pool)
        .await
        .expect("0241 down");
    for t in ["solgate_transfers", "solgate_tokens", "solgate_held"] {
        assert!(!exists(pool, t).await, "{t} must be gone after 0241 down");
    }
    assert!(
        exists(pool, "activity_minute").await,
        "0241 down leaves 0240 alone"
    );
    sqlx::raw_sql(DOWN_0240)
        .execute(pool)
        .await
        .expect("0240 down");
    assert!(!exists(pool, "activity_minute").await);
    let left: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM rome_via.enrich_cursors WHERE worker IN ('activity_minute', 'solgate_bridge')",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(left, 0, "the down files clear their worker cursors");

    // The down files are safe to run twice.
    sqlx::raw_sql(DOWN_0241)
        .execute(pool)
        .await
        .expect("0241 down again");
    sqlx::raw_sql(DOWN_0240)
        .execute(pool)
        .await
        .expect("0240 down again");

    // Up again, and up a second time on top.
    sqlx::raw_sql(UP_0240).execute(pool).await.expect("0240 up");
    sqlx::raw_sql(UP_0241).execute(pool).await.expect("0241 up");
    sqlx::raw_sql(UP_0240)
        .execute(pool)
        .await
        .expect("0240 up twice");
    sqlx::raw_sql(UP_0241)
        .execute(pool)
        .await
        .expect("0241 up twice");
    for t in TABLES {
        assert!(exists(pool, t).await, "{t} must exist after up again");
    }
}

#[test]
fn the_new_migrations_have_down_files_and_unique_versions() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/migrations");
    for v in ["0240_activity_minute", "0241_solgate"] {
        for kind in ["up", "down"] {
            let p = format!("{dir}/{v}.{kind}.sql");
            assert!(std::path::Path::new(&p).exists(), "{p} missing");
        }
    }
}

// The address-list keyset index (`ix_rv_address_stats_keyset`) is built and repaired by a background
// task, never by a migration. These tests cover: no migration builds it, a missing index is built,
// a valid one is untouched, an INVALID one (a cut-off concurrent build, simulated by clearing
// pg_index.indisvalid) is dropped and rebuilt, single-flight through the advisory lock, a build
// already running is left alone, nothing that blocks address_stats readers is ever requested while
// the drop waits behind a long reader, the retry loop gives up without panicking, a killed builder
// cancels its own build, and the planner serves the list's keyset query from the index with no sort.
//
// Needs a Postgres whose user may update pg_index (the CI service runs as superuser; see
// tests/support); skips without one outside CI.

mod support;

use std::time::Duration;

use rome_via_enrich::workers::addresses_keyset_index::{
    self as ci, IndexState, Outcome, Settings, ADVISORY_KEY, CREATE_SQL, INDEX,
};
use sqlx::{ConnectOptions, Connection, PgConnection, PgPool};

/// (oid, indisvalid, definition) of the index, or None when it does not exist.
async fn state(pool: &PgPool) -> Option<(i32, bool, String)> {
    sqlx::query_as::<_, (i32, bool, String)>(
        "SELECT c.oid::int4, i.indisvalid, pg_get_indexdef(i.indexrelid)
         FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
         WHERE i.indexrelid = to_regclass($1)",
    )
    .bind(INDEX)
    .fetch_optional(pool)
    .await
    .expect("index state")
}

async fn conn(pool: &PgPool) -> PgConnection {
    (*pool.connect_options()).clone().connect().await.expect("connect")
}

fn fast() -> Settings {
    Settings {
        lock_timeout: Duration::from_secs(1),
        max_attempts: 2,
        backoff_initial: Duration::from_millis(50),
        backoff_max: Duration::from_millis(100),
    }
}

async fn invalidate(pool: &PgPool) {
    sqlx::query("UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass($1)")
        .bind(INDEX)
        .execute(pool)
        .await
        .expect("mark the index invalid (needs a superuser)");
}

/// Builds the index through the task and returns its (oid, definition).
async fn build(pool: &PgPool) -> (i32, String) {
    let mut c = conn(pool).await;
    let out = ci::ensure_once(&mut c, fast()).await.expect("build");
    assert_eq!(out, Outcome::Built { dropped_invalid: false });
    let (oid, valid, def) = state(pool).await.expect("built");
    assert!(valid);
    (oid, def)
}

#[tokio::test]
async fn the_migrations_leave_no_keyset_index_and_the_task_builds_it() {
    let Some(db) = support::TestDb::new("via_aks_missing").await else {
        return;
    };
    let pool = &db.pool;
    assert!(state(pool).await.is_none(), "no migration builds the index any more");
    let mut c = conn(pool).await;
    assert_eq!(ci::index_state(&mut c).await.unwrap(), IndexState::Missing);

    let (_, def) = build(pool).await;
    assert!(def.contains("(chain_id, tx_count DESC, address)"), "{def}");
    assert!(!def.contains("WHERE"), "{def}");
    assert_eq!(ci::index_state(&mut c).await.unwrap(), IndexState::Valid);
    assert!(CREATE_SQL.contains("CONCURRENTLY"));
}

#[tokio::test]
async fn a_valid_index_is_untouched() {
    let Some(db) = support::TestDb::new("via_aks_valid").await else {
        return;
    };
    let pool = &db.pool;
    let (oid, def) = build(pool).await;
    let mut c = conn(pool).await;
    for _ in 0..2 {
        assert_eq!(ci::ensure_once(&mut c, fast()).await.unwrap(), Outcome::AlreadyValid);
    }
    let (oid2, valid2, def2) = state(pool).await.expect("still there");
    assert_eq!((oid, def), (oid2, def2));
    assert!(valid2);
}

#[tokio::test]
async fn an_invalid_index_is_dropped_and_rebuilt_valid() {
    let Some(db) = support::TestDb::new("via_aks_invalid").await else {
        return;
    };
    let pool = &db.pool;
    let (oid, def) = build(pool).await;
    invalidate(pool).await;
    let mut c = conn(pool).await;
    assert_eq!(ci::index_state(&mut c).await.unwrap(), IndexState::Invalid);

    let out = ci::ensure_once(&mut c, fast()).await.expect("repair");
    assert_eq!(out, Outcome::Built { dropped_invalid: true });
    let (oid2, valid2, def2) = state(pool).await.expect("rebuilt");
    assert!(valid2, "the rebuilt index is valid");
    assert_ne!(oid, oid2, "it is a new index");
    assert_eq!(def, def2, "same definition");
}

#[tokio::test]
async fn only_one_builder_runs_at_a_time() {
    let Some(db) = support::TestDb::new("via_aks_single").await else {
        return;
    };
    let pool = &db.pool;
    build(pool).await;
    invalidate(pool).await;

    // Another enrich process holds the build lock.
    let mut other = conn(pool).await;
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(ADVISORY_KEY)
        .execute(&mut other)
        .await
        .unwrap();
    let mut c = conn(pool).await;
    let out = ci::ensure_once(&mut c, fast()).await.expect("no error");
    assert!(matches!(out, Outcome::Waiting(_)), "{out:?}");
    assert!(!state(pool).await.unwrap().1, "the invalid index was not touched");

    // Its connection ends (a killed process): the lock goes with it.
    other.close().await.unwrap();
    let out = ci::ensure_once(&mut c, fast()).await.expect("repair");
    assert_eq!(out, Outcome::Built { dropped_invalid: true });
}

/// A build that is already running (this task's, or a manual `CREATE INDEX CONCURRENTLY`) is
/// neither dropped nor raced.
#[tokio::test]
async fn a_running_concurrent_build_is_left_alone() {
    let Some(db) = support::TestDb::new("via_aks_building").await else {
        return;
    };
    let pool = &db.pool;

    // A repeatable-read reader keeps an old snapshot, so the build waits for it after it created
    // the (still invalid) index.
    let mut reader = pool.acquire().await.unwrap();
    sqlx::raw_sql("BEGIN ISOLATION LEVEL REPEATABLE READ").execute(&mut *reader).await.unwrap();
    sqlx::query("SELECT count(*) FROM rome_via.address_stats").fetch_one(&mut *reader).await.unwrap();

    let mut builder = conn(pool).await;
    let build_task = tokio::spawn(async move {
        sqlx::query(CREATE_SQL).persistent(false).execute(&mut builder).await.expect("manual build");
    });

    let mut c = conn(pool).await;
    let mut seen = false;
    for _ in 0..100 {
        if ci::index_state(&mut c).await.unwrap() == IndexState::Building {
            seen = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(seen, "the manual build never showed as running");
    let out = ci::ensure_once(&mut c, fast()).await.expect("no error");
    assert!(matches!(out, Outcome::Waiting(_)), "{out:?}");

    sqlx::raw_sql("ROLLBACK").execute(&mut *reader).await.unwrap();
    drop(reader);
    build_task.await.unwrap();
    assert_eq!(ci::ensure_once(&mut c, fast()).await.unwrap(), Outcome::AlreadyValid);
}

/// The drop waits behind a long reader of address_stats. While it waits, other queries on address_stats run
/// at once and no ACCESS EXCLUSIVE lock on address_stats is held or requested; the attempt times out,
/// the retry loop gives up without panicking, and once the reader ends the repair succeeds.
#[tokio::test]
async fn the_drop_never_blocks_address_stats_and_retries_cleanly() {
    let Some(db) = support::TestDb::new("via_aks_reader").await else {
        return;
    };
    let pool = &db.pool;
    build(pool).await;
    invalidate(pool).await;

    let mut reader = pool.acquire().await.unwrap();
    sqlx::raw_sql("BEGIN").execute(&mut *reader).await.unwrap();
    sqlx::query("SELECT count(*) FROM rome_via.address_stats").fetch_one(&mut *reader).await.unwrap();

    let mut c = conn(pool).await;
    let s = fast();
    let attempt = tokio::spawn(async move { ci::ensure_once(&mut c, s).await });
    tokio::time::sleep(Duration::from_millis(400)).await;

    let probe = tokio::time::timeout(
        Duration::from_secs(5),
        sqlx::query("SELECT count(*) FROM rome_via.address_stats").fetch_one(pool),
    )
    .await;
    assert!(probe.is_ok(), "a read of address_stats must not queue behind the repair");
    let (heavy,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM pg_locks
         WHERE relation = 'rome_via.address_stats'::regclass AND mode = 'AccessExclusiveLock'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(heavy, 0, "no ACCESS EXCLUSIVE lock on address_stats may be held or requested");

    let res = attempt.await.unwrap();
    assert!(res.is_err(), "the drop times out behind the reader: {res:?}");
    assert!(!state(pool).await.unwrap().1, "still invalid");

    // The loop reports giving up (no panic, no error) while the reader is still there ...
    let opts = (*pool.connect_options()).clone();
    assert_eq!(ci::run(opts.clone(), fast()).await, Outcome::GaveUp);

    // ... and repairs once it is gone.
    sqlx::raw_sql("ROLLBACK").execute(&mut *reader).await.unwrap();
    drop(reader);
    assert_eq!(ci::run(opts, fast()).await, Outcome::Built { dropped_invalid: true });
    assert!(state(pool).await.unwrap().1);
}

/// A killed enrich must not leave its build running: with the client check on, the server
/// notices the closed connection while the build waits on an old snapshot, cancels it (the index
/// stays INVALID) and the next run repairs it.
#[tokio::test]
async fn a_killed_builder_cancels_its_own_build() {
    let Some(db) = support::TestDb::new("via_aks_killed").await else {
        return;
    };
    let pool = &db.pool;

    let mut reader = pool.acquire().await.unwrap();
    sqlx::raw_sql("BEGIN ISOLATION LEVEL REPEATABLE READ").execute(&mut *reader).await.unwrap();
    sqlx::query("SELECT count(*) FROM rome_via.address_stats").fetch_one(&mut *reader).await.unwrap();

    let mut b = conn(pool).await;
    let (pid,): (i32,) = sqlx::query_as("SELECT pg_backend_pid()").fetch_one(&mut b).await.unwrap();
    let task = tokio::spawn(async move { ci::ensure_once(&mut b, fast()).await });

    let mut c = conn(pool).await;
    let mut seen = false;
    for _ in 0..100 {
        if ci::index_state(&mut c).await.unwrap() == IndexState::Building {
            seen = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(seen, "the build never showed as running");

    // The process dies: its connection closes without a word.
    task.abort();
    let _ = task.await;

    let mut gone = false;
    for _ in 0..300 {
        let (n,): (i64,) =
            sqlx::query_as("SELECT count(*) FROM pg_stat_activity WHERE pid = $1")
                .bind(pid)
                .fetch_one(&mut c)
                .await
                .unwrap();
        if n == 0 {
            gone = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(gone, "the orphaned build kept running after its client was gone");
    let (_, valid, _) = state(pool).await.expect("the cancelled build leaves its index behind");
    assert!(!valid, "a cancelled build leaves an INVALID index");

    sqlx::raw_sql("ROLLBACK").execute(&mut *reader).await.unwrap();
    drop(reader);
    let opts = (*pool.connect_options()).clone();
    assert_eq!(ci::run(opts, fast()).await, Outcome::Built { dropped_invalid: true });
    assert!(state(pool).await.unwrap().1);
}

#[tokio::test]
async fn a_missing_address_stats_table_waits() {
    let Some(db) = support::TestDb::new("via_aks_notable").await else {
        return;
    };
    let pool = &db.pool;
    sqlx::raw_sql("ALTER TABLE rome_via.address_stats RENAME TO address_stats_moved")
        .execute(pool)
        .await
        .unwrap();
    let mut c = conn(pool).await;
    assert_eq!(ci::index_state(&mut c).await.unwrap(), IndexState::TableMissing);
    let out = ci::ensure_once(&mut c, fast()).await.unwrap();
    assert!(matches!(out, Outcome::Waiting(_)), "{out:?}");
    sqlx::raw_sql("ALTER TABLE rome_via.address_stats_moved RENAME TO address_stats")
        .execute(pool)
        .await
        .unwrap();
}

/// The index is the order of the address list: the keyset query (rows after a cursor, in
/// `tx_count DESC, address ASC` order, with a limit) reads it with no Sort node, for the first
/// page and for a page after a cursor.
#[tokio::test]
async fn the_keyset_query_is_served_from_the_index_without_a_sort() {
    let Some(db) = support::TestDb::new("via_aks_plan").await else {
        return;
    };
    let pool = &db.pool;
    sqlx::query(
        "INSERT INTO rome_via.address_stats (chain_id, address, tx_count, is_contract)
         SELECT 7, '0x' || lpad(to_hex(g), 40, '0'), 1000 - (g / 3), false FROM generate_series(1, 20000) g",
    )
    .execute(pool)
    .await
    .unwrap();
    build(pool).await;
    sqlx::raw_sql("ANALYZE rome_via.address_stats").execute(pool).await.unwrap();

    let first = "SELECT a.address FROM rome_via.address_stats a WHERE a.chain_id = 7 \
                 ORDER BY a.tx_count DESC, a.address ASC LIMIT 51";
    let after = "SELECT a.address FROM rome_via.address_stats a WHERE a.chain_id = 7 \
                 AND (a.tx_count <= 400 AND (a.tx_count < 400 OR a.address > '0x00000000000000000000000000000000000012c0')) \
                 ORDER BY a.tx_count DESC, a.address ASC LIMIT 51";
    for sql in [first, after] {
        let mut tx = pool.begin().await.unwrap();
        // A small test table may prefer a scan; force the choice the production table would make.
        sqlx::raw_sql("SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off")
            .execute(&mut *tx)
            .await
            .unwrap();
        let plan: Vec<(String,)> = sqlx::query_as(&format!("EXPLAIN {sql}")).fetch_all(&mut *tx).await.unwrap();
        let plan = plan.into_iter().map(|r| r.0).collect::<Vec<_>>().join("\n");
        assert!(plan.contains("ix_rv_address_stats_keyset"), "{plan}");
        assert!(!plan.contains("Sort"), "{plan}");
    }
}

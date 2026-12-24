// The creations index (`ix_rv_evm_tx_creations`) is built and repaired by a background task, not by
// a migration. These tests cover: a missing index is built, a
// valid one is untouched, an INVALID one (a cut-off concurrent build, simulated by clearing
// pg_index.indisvalid) is dropped and rebuilt, single-flight through the advisory lock, a build
// already running is left alone, nothing that blocks evm_tx readers is ever requested while the
// drop waits behind a long reader, the retry loop gives up without panicking, and a database that
// recorded the retired migrations still migrates.
//
// Needs a Postgres whose user may update pg_index (the CI service runs as superuser; see
// tests/support); skips without one outside CI.

mod support;

use std::time::Duration;

use rome_via_enrich::workers::creations_index::{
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
async fn the_migrations_leave_no_creations_index_and_the_task_builds_it() {
    let Some(db) = support::TestDb::new("via_s10b_missing").await else {
        return;
    };
    let pool = &db.pool;
    assert!(state(pool).await.is_none(), "no migration builds the index any more");
    let mut c = conn(pool).await;
    assert_eq!(ci::index_state(&mut c).await.unwrap(), IndexState::Missing);

    let (_, def) = build(pool).await;
    assert!(def.contains("WHERE ((to_addr IS NULL) AND (input_len > 0))"), "{def}");
    assert!(def.contains("(chain_id, tx_hash)"), "{def}");
    assert_eq!(ci::index_state(&mut c).await.unwrap(), IndexState::Valid);
    assert!(CREATE_SQL.contains("CONCURRENTLY"));
}

#[tokio::test]
async fn a_valid_index_is_untouched() {
    let Some(db) = support::TestDb::new("via_s10b_valid").await else {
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
    let Some(db) = support::TestDb::new("via_s10b_invalid").await else {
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
    let Some(db) = support::TestDb::new("via_s10b_single").await else {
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
    let Some(db) = support::TestDb::new("via_s10b_building").await else {
        return;
    };
    let pool = &db.pool;

    // A repeatable-read reader keeps an old snapshot, so the build waits for it after it created
    // the (still invalid) index.
    let mut reader = pool.acquire().await.unwrap();
    sqlx::raw_sql("BEGIN ISOLATION LEVEL REPEATABLE READ").execute(&mut *reader).await.unwrap();
    sqlx::query("SELECT count(*) FROM rome_via.evm_tx").fetch_one(&mut *reader).await.unwrap();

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

/// The drop waits behind a long reader of evm_tx. While it waits, other queries on evm_tx run
/// at once and no ACCESS EXCLUSIVE lock on evm_tx is held or requested; the attempt times out,
/// the retry loop gives up without panicking, and once the reader ends the repair succeeds.
#[tokio::test]
async fn the_drop_never_blocks_evm_tx_and_retries_cleanly() {
    let Some(db) = support::TestDb::new("via_s10b_reader").await else {
        return;
    };
    let pool = &db.pool;
    build(pool).await;
    invalidate(pool).await;

    let mut reader = pool.acquire().await.unwrap();
    sqlx::raw_sql("BEGIN").execute(&mut *reader).await.unwrap();
    sqlx::query("SELECT count(*) FROM rome_via.evm_tx").fetch_one(&mut *reader).await.unwrap();

    let mut c = conn(pool).await;
    let s = fast();
    let attempt = tokio::spawn(async move { ci::ensure_once(&mut c, s).await });
    tokio::time::sleep(Duration::from_millis(400)).await;

    let probe = tokio::time::timeout(
        Duration::from_secs(5),
        sqlx::query("SELECT count(*) FROM rome_via.evm_tx").fetch_one(pool),
    )
    .await;
    assert!(probe.is_ok(), "a read of evm_tx must not queue behind the repair");
    let (heavy,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM pg_locks
         WHERE relation = 'rome_via.evm_tx'::regclass AND mode = 'AccessExclusiveLock'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(heavy, 0, "no ACCESS EXCLUSIVE lock on evm_tx may be held or requested");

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
    let Some(db) = support::TestDb::new("via_s10b_killed").await else {
        return;
    };
    let pool = &db.pool;

    let mut reader = pool.acquire().await.unwrap();
    sqlx::raw_sql("BEGIN ISOLATION LEVEL REPEATABLE READ").execute(&mut *reader).await.unwrap();
    sqlx::query("SELECT count(*) FROM rome_via.evm_tx").fetch_one(&mut *reader).await.unwrap();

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
async fn a_missing_evm_tx_table_waits() {
    let Some(db) = support::TestDb::new("via_s10b_notable").await else {
        return;
    };
    let pool = &db.pool;
    sqlx::raw_sql("ALTER TABLE rome_via.evm_tx RENAME TO evm_tx_moved")
        .execute(pool)
        .await
        .unwrap();
    let mut c = conn(pool).await;
    assert_eq!(ci::index_state(&mut c).await.unwrap(), IndexState::TableMissing);
    let out = ci::ensure_once(&mut c, fast()).await.unwrap();
    assert!(matches!(out, Outcome::Waiting(_)), "{out:?}");
    sqlx::raw_sql("ALTER TABLE rome_via.evm_tx_moved RENAME TO evm_tx")
        .execute(pool)
        .await
        .unwrap();
}

/// A database that recorded 0239, 0242 and 0243 as applied. Their files are gone; booting on it
/// must still migrate cleanly (the daemon runs the migrator with `set_ignore_missing(true)`).
#[tokio::test]
async fn a_database_that_recorded_the_retired_migrations_still_migrates() {
    let Some(db) = support::TestDb::new("via_s10b_lt").await else {
        return;
    };
    let pool = &db.pool;
    for (version, description) in [
        (239_i64, "evm tx creations idx"),
        (242, "creations idx drop invalid"),
        (243, "creations idx rebuild"),
    ] {
        sqlx::query(
            "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
             VALUES ($1, $2, true, $3, 0)",
        )
        .bind(version)
        .bind(description)
        .bind(vec![7_u8; 48])
        .execute(pool)
        .await
        .expect("record a retired migration");
    }
    let mut migrator = sqlx::migrate!("./migrations");
    migrator.set_ignore_missing(true);
    migrator.run(pool).await.expect("boot with the retired rows recorded");
}

//! Builds and repairs one list index in the background, never in a migration. Two are defined
//! here, each behind its own switch:
//!
//! - `ix_rv_token_transfers_list` on `token_transfers (chain_id, token_address, block_number DESC,
//!   log_index DESC)`: a token's transfer list reads its newest rows from the index and stops
//!   (`[features] transfers_list_index`);
//! - `ix_rv_cross_chain_list` on `cross_chain_correlations (chain_id, block_number DESC)`: the
//!   unfiltered `/cross-chain` list reads its page from the index and stops
//!   (`[features] cross_chain_list_index`).
//!
//! Both tables are written continuously, so nothing here may take a lock that blocks them. The
//! task is the same one `addresses_keyset_index` runs for its index:
//!
//! - it runs after boot, on its own connection, and never delays migrations, workers or health;
//! - it is non-fatal: every failure is logged and retried with backoff, then it gives up until
//!   the next start;
//! - it is single-flight: a session-level advisory lock keeps two enrich processes from building
//!   at once, and a build already running (a manual `CREATE INDEX CONCURRENTLY`) is left alone;
//! - a valid index costs one catalog read and nothing else;
//! - an INVALID index (a cut-off concurrent build: maintained on every insert, never read) is
//!   dropped with `DROP INDEX CONCURRENTLY` and rebuilt with `CREATE INDEX CONCURRENTLY`
//!   (ShareUpdateExclusive on the table: reads and writes go on), never a plain `DROP INDEX` /
//!   `CREATE INDEX`.
//!
//! The drop runs with a small `lock_timeout` (a timed-out attempt is cheap and retried with
//! backoff); the build runs with none, since a timeout there would throw away a long build and
//! leave an invalid index. The session also sets `client_connection_check_interval`, so a killed
//! or restarted enrich does not leave an orphaned build running.

use std::time::Duration;

use anyhow::{anyhow, bail};
use sqlx::postgres::PgConnectOptions;
use sqlx::{Connection, PgConnection};
use tracing::{error, info, warn};

/// One index this module owns. The create and drop statements are constants (the concurrent
/// forms only), so a statement text never depends on input.
#[derive(Debug, Clone, Copy)]
pub struct IndexSpec {
    /// Schema-qualified index name.
    pub index: &'static str,
    /// Schema-qualified table.
    pub table: &'static str,
    pub create_sql: &'static str,
    pub drop_sql: &'static str,
    /// Session-level advisory lock key: one builder per index at a time across enrich processes.
    /// It is released when the connection ends, so a killed process never leaves it held.
    pub advisory_key: i64,
    /// For log lines.
    pub what: &'static str,
}

pub const TOKEN_TRANSFERS_LIST: IndexSpec = IndexSpec {
    index: "rome_via.ix_rv_token_transfers_list",
    table: "rome_via.token_transfers",
    create_sql: "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_rv_token_transfers_list \
        ON rome_via.token_transfers (chain_id, token_address, block_number DESC, log_index DESC)",
    drop_sql: "DROP INDEX CONCURRENTLY IF EXISTS rome_via.ix_rv_token_transfers_list",
    advisory_key: 0x7276_7478_6c73,
    what: "token transfers list index",
};

pub const CROSS_CHAIN_LIST: IndexSpec = IndexSpec {
    index: "rome_via.ix_rv_cross_chain_list",
    table: "rome_via.cross_chain_correlations",
    create_sql: "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_rv_cross_chain_list \
        ON rome_via.cross_chain_correlations (chain_id, block_number DESC)",
    drop_sql: "DROP INDEX CONCURRENTLY IF EXISTS rome_via.ix_rv_cross_chain_list",
    advisory_key: 0x7276_6363_6c73,
    what: "cross-chain list index",
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexState {
    /// The table does not exist yet (enrich booted before its migrations ran).
    TableMissing,
    Missing,
    /// A `CREATE INDEX CONCURRENTLY` is running right now (this task's, or a manual one).
    Building,
    /// Left behind by a cut-off concurrent build: maintained on every insert, never read.
    Invalid,
    Valid,
}

/// Why an attempt did nothing. An enum, not a `&'static str`: a borrowed string held across an
/// `.await` makes the spawned future fail the `Send` check ("not general enough").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitReason {
    TableMissing,
    BuildRunning,
    LockHeld,
}

impl WaitReason {
    pub fn text(self) -> &'static str {
        match self {
            WaitReason::TableMissing => "the table does not exist yet",
            WaitReason::BuildRunning => "a concurrent build is already running",
            WaitReason::LockHeld => "another rome-via-enrich holds the build lock",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    AlreadyValid,
    Built {
        dropped_invalid: bool,
    },
    /// Nothing was done and nothing is wrong: try again later.
    Waiting(WaitReason),
    GaveUp,
}

#[derive(Debug, Clone, Copy)]
pub struct Settings {
    /// `lock_timeout` of the `DROP INDEX CONCURRENTLY` attempt.
    pub lock_timeout: Duration,
    pub max_attempts: u32,
    pub backoff_initial: Duration,
    pub backoff_max: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            lock_timeout: Duration::from_secs(10),
            max_attempts: 20,
            backoff_initial: Duration::from_secs(15),
            backoff_max: Duration::from_secs(600),
        }
    }
}

/// The state of the index, read from the catalogs only.
pub async fn index_state(conn: &mut PgConnection, spec: IndexSpec) -> anyhow::Result<IndexState> {
    let (has_table, valid, building): (bool, Option<bool>, bool) = sqlx::query_as(
        "SELECT to_regclass($1) IS NOT NULL,
                (SELECT i.indisvalid FROM pg_index i WHERE i.indexrelid = to_regclass($2)),
                EXISTS (SELECT 1 FROM pg_stat_progress_create_index p
                         WHERE p.index_relid = to_regclass($2))",
    )
    .bind(spec.table)
    .bind(spec.index)
    .fetch_one(conn)
    .await?;
    Ok(match (has_table, valid) {
        (false, _) => IndexState::TableMissing,
        (true, None) => IndexState::Missing,
        (true, Some(true)) => IndexState::Valid,
        (true, Some(false)) if building => IndexState::Building,
        (true, Some(false)) => IndexState::Invalid,
    })
}

async fn no_statement_timeout(conn: &mut PgConnection) -> anyhow::Result<()> {
    sqlx::query("SELECT set_config('statement_timeout', '0', false)")
        .execute(conn)
        .await?;
    Ok(())
}

/// How often the server checks that the client is still there while a statement runs
/// (`client_connection_check_interval`, a USERSET setting since PG 14; the default 0 never
/// checks). Without it a killed enrich leaves its `CREATE INDEX CONCURRENTLY` running with no
/// client, holding ShareUpdateExclusive on the table until it finishes.
pub const CLIENT_CHECK_INTERVAL_MS: i64 = 5_000;

/// Best effort: a server without the setting (PG < 14) only logs, the build still goes on.
async fn client_connection_check(conn: &mut PgConnection) {
    let r = sqlx::query("SELECT set_config('client_connection_check_interval', $1, false)")
        .bind(CLIENT_CHECK_INTERVAL_MS.to_string())
        .execute(conn)
        .await;
    if let Err(e) = r {
        warn!(error = %e, "could not set client_connection_check_interval; a killed enrich will not cancel its build");
    }
}

async fn set_lock_timeout(conn: &mut PgConnection, ms: i64) -> anyhow::Result<()> {
    sqlx::query("SELECT set_config('lock_timeout', $1, false)")
        .bind(ms.to_string())
        .execute(conn)
        .await?;
    Ok(())
}

// One statement per helper, a constant statement text, the connection moved into the sqlx
// call: the shape the other workers use, which keeps the spawned future provably `Send`.
async fn drop_index(conn: &mut PgConnection, spec: IndexSpec) -> anyhow::Result<()> {
    sqlx::query(spec.drop_sql)
        .persistent(false)
        .execute(conn)
        .await?;
    Ok(())
}

async fn create_index(conn: &mut PgConnection, spec: IndexSpec) -> anyhow::Result<()> {
    sqlx::query(spec.create_sql)
        .persistent(false)
        .execute(conn)
        .await?;
    Ok(())
}

async fn try_lock(conn: &mut PgConnection, spec: IndexSpec) -> anyhow::Result<bool> {
    let got: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(spec.advisory_key)
        .fetch_one(conn)
        .await?;
    Ok(got)
}

async fn unlock(conn: &mut PgConnection, spec: IndexSpec) -> anyhow::Result<()> {
    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(spec.advisory_key)
        .execute(conn)
        .await?;
    Ok(())
}

/// One attempt, on the given connection: look, take the advisory lock, drop an invalid index,
/// build. `Err` is any failure (a lock timeout included); the caller retries.
pub async fn ensure_once(
    conn: &mut PgConnection,
    spec: IndexSpec,
    s: Settings,
) -> anyhow::Result<Outcome> {
    match index_state(conn, spec).await? {
        IndexState::Valid => return Ok(Outcome::AlreadyValid),
        IndexState::TableMissing => return Ok(Outcome::Waiting(WaitReason::TableMissing)),
        IndexState::Building => return Ok(Outcome::Waiting(WaitReason::BuildRunning)),
        IndexState::Missing | IndexState::Invalid => {}
    }

    if !try_lock(conn, spec).await? {
        return Ok(Outcome::Waiting(WaitReason::LockHeld));
    }
    let result = build_locked(conn, spec, s).await;
    // Released with the connection anyway; an explicit unlock keeps a reused connection clean.
    let _ = unlock(conn, spec).await;
    result
}

async fn build_locked(
    conn: &mut PgConnection,
    spec: IndexSpec,
    s: Settings,
) -> anyhow::Result<Outcome> {
    // Re-read under the lock: the holder before us may have finished.
    let state = index_state(conn, spec).await?;
    match state {
        IndexState::Valid => return Ok(Outcome::AlreadyValid),
        IndexState::TableMissing => return Ok(Outcome::Waiting(WaitReason::TableMissing)),
        IndexState::Building => return Ok(Outcome::Waiting(WaitReason::BuildRunning)),
        IndexState::Missing | IndexState::Invalid => {}
    }

    no_statement_timeout(conn).await?;
    client_connection_check(conn).await;
    let dropped_invalid = state == IndexState::Invalid;
    if dropped_invalid {
        info!(
            index = spec.index,
            what = spec.what,
            "index is INVALID; dropping it concurrently"
        );
        set_lock_timeout(conn, s.lock_timeout.as_millis() as i64).await?;
        drop_index(conn, spec).await?;
    }

    info!(
        index = spec.index,
        what = spec.what,
        "building the index concurrently (reads and writes go on)"
    );
    set_lock_timeout(conn, 0).await?;
    let started = std::time::Instant::now();
    create_index(conn, spec).await?;
    match index_state(conn, spec).await? {
        IndexState::Valid => {
            info!(
                index = spec.index,
                secs = started.elapsed().as_secs(),
                "index is valid"
            );
            Ok(Outcome::Built { dropped_invalid })
        }
        other => bail!("the build finished but the index is {other:?}"),
    }
}

/// Retry loop. Opens a fresh connection per attempt, logs everything, never panics and never
/// returns an error.
pub async fn run(opts: PgConnectOptions, spec: IndexSpec, s: Settings) -> Outcome {
    let mut delay = s.backoff_initial;
    for attempt in 1..=s.max_attempts {
        match attempt_once(opts.clone(), spec, s).await {
            Ok(o @ (Outcome::AlreadyValid | Outcome::Built { .. })) => {
                info!(attempt, outcome = ?o, what = spec.what, "index check done");
                return o;
            }
            Ok(Outcome::Waiting(why)) => {
                info!(
                    attempt,
                    why = why.text(),
                    what = spec.what,
                    "nothing to do yet, will check again"
                );
            }
            Ok(Outcome::GaveUp) => {}
            Err(e) => {
                warn!(attempt, error = %e, what = spec.what, "index repair attempt failed; will retry");
            }
        }
        if attempt < s.max_attempts {
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(s.backoff_max);
        }
    }
    error!(
        attempts = s.max_attempts,
        what = spec.what,
        "index repair gave up; it is tried again at the next start of rome-via-enrich"
    );
    Outcome::GaveUp
}

async fn attempt_once(
    opts: PgConnectOptions,
    spec: IndexSpec,
    s: Settings,
) -> anyhow::Result<Outcome> {
    let opts = opts.application_name("rome-via-enrich background-index");
    let mut conn = PgConnection::connect_with(&opts)
        .await
        .map_err(|e| anyhow!("connect: {e}"))?;
    let out = ensure_once(&mut conn, spec, s).await;
    let _ = conn.close().await;
    out
}

/// Spawns the task. Never awaited by boot; aborted with the other handles at shutdown. The
/// connection drops, and because the session sets `client_connection_check_interval` the server
/// notices within seconds, cancels a running build (leaving an INVALID index) and the next
/// start repairs it.
pub fn spawn(opts: PgConnectOptions, spec: IndexSpec, s: Settings) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let _ = run(opts, spec, s).await;
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The statements are the concurrent forms only, and each index is the list's order.
    #[test]
    fn sql_is_concurrent_only_and_is_the_list_order() {
        for spec in [TOKEN_TRANSFERS_LIST, CROSS_CHAIN_LIST] {
            assert!(spec
                .create_sql
                .starts_with("CREATE INDEX CONCURRENTLY IF NOT EXISTS"));
            assert!(spec
                .drop_sql
                .starts_with("DROP INDEX CONCURRENTLY IF EXISTS"));
            assert!(
                !spec.create_sql.contains("WHERE"),
                "a full index: the list has no predicate to match"
            );
        }
        assert!(TOKEN_TRANSFERS_LIST.create_sql.contains(
            "ON rome_via.token_transfers (chain_id, token_address, block_number DESC, log_index DESC)"
        ));
        assert!(CROSS_CHAIN_LIST
            .create_sql
            .contains("ON rome_via.cross_chain_correlations (chain_id, block_number DESC)"));
    }

    #[test]
    fn each_index_has_its_own_lock_and_name() {
        assert_ne!(
            TOKEN_TRANSFERS_LIST.advisory_key,
            CROSS_CHAIN_LIST.advisory_key
        );
        assert_ne!(TOKEN_TRANSFERS_LIST.index, CROSS_CHAIN_LIST.index);
        assert_ne!(
            TOKEN_TRANSFERS_LIST.advisory_key,
            crate::workers::addresses_keyset_index::ADVISORY_KEY
        );
    }

    #[test]
    fn defaults_retry_with_a_cap() {
        let s = Settings::default();
        assert!(s.max_attempts >= 1 && s.backoff_initial <= s.backoff_max);
        assert!(s.lock_timeout >= Duration::from_secs(1));
    }
}

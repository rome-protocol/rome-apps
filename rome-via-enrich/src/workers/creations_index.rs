//! Builds and repairs `rome_via.ix_rv_evm_tx_creations` in the background, never in a migration.
//!
//! The index is a partial index `(chain_id, tx_hash) WHERE to_addr IS NULL AND input_len > 0`
//! that holds exactly the contract-creation txs the `contract_creation` worker asks for.
//!
//! A migration runs in the boot path: an index change there that waits for a lock on `evm_tx`
//! under live traffic can time out at every boot and queue every new `evm_tx` query behind it.
//! Boot-path migrations therefore do not touch this index (0239, 0242 and 0243 are gone from
//! the folder; a database that recorded them keeps the rows, which `set_ignore_missing(true)`
//! in `main` tolerates). This task owns the index instead, and only when
//! `[features] creations_index_repair` is on:
//!
//! - it runs after boot, on its own connection, and never delays migrations, workers or health;
//! - it is non-fatal: every failure is logged and retried with backoff, then it gives up until
//!   the next start;
//! - it is single-flight: a session-level advisory lock keeps two enrich processes from building
//!   at once, and a build already running (a manual `CREATE INDEX CONCURRENTLY`) is left alone;
//! - a valid index costs one catalog read and nothing else;
//! - it only uses `DROP INDEX CONCURRENTLY` and `CREATE INDEX CONCURRENTLY` (ShareUpdateExclusive
//!   on the table: reads and writes go on, and nothing queues behind them), never a plain
//!   `DROP INDEX` / `CREATE INDEX`.
//!
//! The drop runs with a small `lock_timeout`: it waits for transactions that hold a lock on
//! `evm_tx` (a long `/txs` read can hold it for minutes), and a timed-out attempt is cheap and
//! retried with backoff. The build runs with no `lock_timeout`: it waits the same way, but a
//! timeout there would throw away a long build and leave an invalid index.
//!
//! The session also sets `client_connection_check_interval`, so a killed or restarted enrich
//! does not leave an orphaned build running: the server notices the closed connection and
//! cancels the build.

use std::time::Duration;

use anyhow::{anyhow, bail};
use sqlx::postgres::PgConnectOptions;
use sqlx::{Connection, PgConnection};
use tracing::{error, info, warn};

pub const INDEX: &str = "rome_via.ix_rv_evm_tx_creations";

/// The definition of the index; the `contract_creation` candidate query carries the same
/// predicate (a test compares them).
pub const CREATE_SQL: &str = "CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_rv_evm_tx_creations \
     ON rome_via.evm_tx (chain_id, tx_hash) WHERE to_addr IS NULL AND input_len > 0";

pub const DROP_SQL: &str = "DROP INDEX CONCURRENTLY IF EXISTS rome_via.ix_rv_evm_tx_creations";

/// Session-level advisory lock key: one builder at a time across enrich processes. It is
/// released when the connection ends, so a killed process never leaves it held.
pub const ADVISORY_KEY: i64 = 0x7276_6369_6478;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexState {
    /// `rome_via.evm_tx` does not exist yet (enrich booted before sync created it).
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
            WaitReason::TableMissing => "rome_via.evm_tx does not exist yet",
            WaitReason::BuildRunning => "a concurrent build is already running",
            WaitReason::LockHeld => "another rome-via-enrich holds the build lock",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    AlreadyValid,
    Built { dropped_invalid: bool },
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
pub async fn index_state(conn: &mut PgConnection) -> anyhow::Result<IndexState> {
    let (has_table, valid, building): (bool, Option<bool>, bool) = sqlx::query_as(
        "SELECT to_regclass('rome_via.evm_tx') IS NOT NULL,
                (SELECT i.indisvalid FROM pg_index i
                  WHERE i.indexrelid = to_regclass('rome_via.ix_rv_evm_tx_creations')),
                EXISTS (SELECT 1 FROM pg_stat_progress_create_index p
                         WHERE p.index_relid = to_regclass('rome_via.ix_rv_evm_tx_creations'))",
    )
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
/// client, holding ShareUpdateExclusive on `evm_tx` until it finishes.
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
async fn drop_index(conn: &mut PgConnection) -> anyhow::Result<()> {
    sqlx::query(DROP_SQL).persistent(false).execute(conn).await?;
    Ok(())
}

async fn create_index(conn: &mut PgConnection) -> anyhow::Result<()> {
    sqlx::query(CREATE_SQL).persistent(false).execute(conn).await?;
    Ok(())
}

async fn try_lock(conn: &mut PgConnection) -> anyhow::Result<bool> {
    let got: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(ADVISORY_KEY)
        .fetch_one(conn)
        .await?;
    Ok(got)
}

async fn unlock(conn: &mut PgConnection) -> anyhow::Result<()> {
    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(ADVISORY_KEY)
        .execute(conn)
        .await?;
    Ok(())
}

/// One attempt, on the given connection: look, take the advisory lock, drop an invalid index,
/// build. `Err` is any failure (a lock timeout included); the caller retries.
pub async fn ensure_once(conn: &mut PgConnection, s: Settings) -> anyhow::Result<Outcome> {
    match index_state(conn).await? {
        IndexState::Valid => return Ok(Outcome::AlreadyValid),
        IndexState::TableMissing => return Ok(Outcome::Waiting(WaitReason::TableMissing)),
        IndexState::Building => return Ok(Outcome::Waiting(WaitReason::BuildRunning)),
        IndexState::Missing | IndexState::Invalid => {}
    }

    if !try_lock(conn).await? {
        return Ok(Outcome::Waiting(WaitReason::LockHeld));
    }
    let result = build_locked(conn, s).await;
    // Released with the connection anyway; an explicit unlock keeps a reused connection clean.
    let _ = unlock(conn).await;
    result
}

async fn build_locked(conn: &mut PgConnection, s: Settings) -> anyhow::Result<Outcome> {
    // Re-read under the lock: the holder before us may have finished.
    let state = index_state(conn).await?;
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
        info!(index = INDEX, "creations index is INVALID; dropping it concurrently");
        set_lock_timeout(conn, s.lock_timeout.as_millis() as i64).await?;
        drop_index(conn).await?;
    }

    info!(index = INDEX, "building the creations index concurrently (reads and writes go on)");
    set_lock_timeout(conn, 0).await?;
    let started = std::time::Instant::now();
    create_index(conn).await?;
    match index_state(conn).await? {
        IndexState::Valid => {
            info!(index = INDEX, secs = started.elapsed().as_secs(), "creations index is valid");
            Ok(Outcome::Built { dropped_invalid })
        }
        other => bail!("the build finished but the index is {other:?}"),
    }
}

/// Retry loop. Opens a fresh connection per attempt, logs everything, never panics and never
/// returns an error.
pub async fn run(opts: PgConnectOptions, s: Settings) -> Outcome {
    let mut delay = s.backoff_initial;
    for attempt in 1..=s.max_attempts {
        match attempt_once(opts.clone(), s).await {
            Ok(o @ (Outcome::AlreadyValid | Outcome::Built { .. })) => {
                info!(attempt, outcome = ?o, "creations index check done");
                return o;
            }
            Ok(Outcome::Waiting(why)) => {
                info!(attempt, why = why.text(), "creations index: nothing to do yet, will check again");
            }
            Ok(Outcome::GaveUp) => {}
            Err(e) => {
                warn!(attempt, error = %e, "creations index repair attempt failed; will retry");
            }
        }
        if attempt < s.max_attempts {
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(s.backoff_max);
        }
    }
    error!(
        attempts = s.max_attempts,
        "creations index repair gave up; it is tried again at the next start of rome-via-enrich"
    );
    Outcome::GaveUp
}

async fn attempt_once(opts: PgConnectOptions, s: Settings) -> anyhow::Result<Outcome> {
    let opts = opts.application_name("rome-via-enrich creations-index");
    let mut conn = PgConnection::connect_with(&opts)
        .await
        .map_err(|e| anyhow!("connect: {e}"))?;
    let out = ensure_once(&mut conn, s).await;
    let _ = conn.close().await;
    out
}

/// Spawns the task. Never awaited by boot; aborted with the other handles at shutdown. The
/// connection drops, and because the session sets `client_connection_check_interval` the server
/// notices within seconds, cancels a running build (leaving an INVALID index) and the next
/// start repairs it.
pub fn spawn(opts: PgConnectOptions, s: Settings) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let _ = run(opts, s).await;
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The definition carries the predicate of the candidate query, and the statements are the
    /// concurrent forms only.
    #[test]
    fn sql_is_concurrent_only_and_matches_the_candidate_predicate() {
        assert!(CREATE_SQL.starts_with("CREATE INDEX CONCURRENTLY IF NOT EXISTS"));
        assert!(DROP_SQL.starts_with("DROP INDEX CONCURRENTLY IF EXISTS"));
        assert!(CREATE_SQL.contains("ON rome_via.evm_tx (chain_id, tx_hash)"));
        assert!(CREATE_SQL.contains("WHERE to_addr IS NULL AND input_len > 0"));
    }

    #[test]
    fn defaults_retry_with_a_cap() {
        let s = Settings::default();
        assert!(s.max_attempts >= 1 && s.backoff_initial <= s.backoff_max);
        assert!(s.lock_timeout >= Duration::from_secs(1));
    }
}

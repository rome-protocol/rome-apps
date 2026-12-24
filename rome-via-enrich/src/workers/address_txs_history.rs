//! The history fill of `rome_via.address_txs`: for each address, its newest `newest` (N) txs before
//! `S0`, the slot where the forward fill (`address_txs`) starts, and a cover record
//! (`rome_via.address_txs_cover`) saying from which position down the index is complete for it.
//!
//! Runs only with `[features] address_txs_index` on, after the forward fill has fixed `S0`.
//!
//! The addresses come from `address_stats`, the busiest first (`tx_count` descending, ties by
//! address), those without a cover record yet, so the pages people find slow are covered first.
//! They are processed in groups whose `tx_count` sums to about `group_rows` (one address bigger
//! than that is a group by itself), each group in ONE statement and one transaction:
//! - the address's tx hashes by the three feed matches (sender, recipient, fee recipient), every
//!   slot of each hash, the feed's own `hit`, restricted to slots before `S0` and to hashes that
//!   have an `evm_tx` row (the feed's inner join; a sender or recipient hit has one by definition);
//! - ranked newest first by `(slot_number, tx_idx)`; the newest N are inserted;
//! - the cover record is written in the same statement, so it never exists without its rows:
//!   `complete` when the address had at most N such txs, else complete from the N-th newest.
//!
//! One dedicated connection, bounded groups, a pause between groups, and nothing held between
//! them, so a restart or a crash resumes by asking for the addresses still without a cover. The
//! pre-`S0` slots are all synced (`S0` is held to via-sync's cursors), so a cover never goes stale.
//! A group of several addresses that fails (a statement timeout) is retried address by address; an
//! address that fails alone (a group of one, or its retry) is skipped and logged, and its pages keep using the original query. After a full pass the
//! task waits `resweep` and asks again, which picks up addresses that appeared since.

use std::collections::HashSet;
use std::time::Duration;

use anyhow::bail;
use sqlx::postgres::PgConnectOptions;
use sqlx::{Connection, PgConnection};
use tracing::{debug, info, warn};

use super::address_txs::START_WORKER;

pub const WORKER: &str = "address_txs_history";

#[derive(Debug, Clone, Copy)]
pub struct Settings {
    /// N: how many of the newest txs before `S0` each address keeps.
    pub newest: i64,
    /// About how many txs (by `address_stats.tx_count`) one statement reads.
    pub group_rows: i64,
    /// How many uncovered addresses are fetched at a time.
    pub page: i64,
    /// Sleep between two groups.
    pub pause: Duration,
    /// Sleep between two full passes.
    pub resweep: Duration,
    /// `statement_timeout` of the connection.
    pub statement_timeout: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            newest: 1_000,
            group_rows: 50_000,
            page: 500,
            pause: Duration::from_millis(200),
            resweep: Duration::from_secs(600),
            statement_timeout: Duration::from_secs(1_800),
        }
    }
}

/// One group: fills the rows and the cover of the addresses in `$3`. `$1` chain, `$2` S0 (the
/// slots below it are read), `$4` N.
pub const FILL_SQL: &str = "WITH addrs AS (SELECT unnest($3::text[]) AS address),
     hit AS MATERIALIZED (
         SELECT a.address, tx.tx_hash FROM addrs a
           JOIN rome_via.evm_tx tx ON tx.chain_id = $1 AND tx.from_addr = a.address
         UNION
         SELECT a.address, tx.tx_hash FROM addrs a
           JOIN rome_via.evm_tx tx ON tx.chain_id = $1 AND tx.to_addr = a.address
         UNION
         SELECT a.address, r.tx_hash FROM addrs a
           JOIN rome_via.evm_tx_result r
             ON r.chain_id = $1 AND lower((r.tx_result -> 'gas_report') ->> 'gas_recipient') = a.address
           JOIN rome_via.evm_tx x ON x.chain_id = $1 AND x.tx_hash = r.tx_hash
     ),
     ranked AS (
         SELECT h.address, t.slot_number, t.tx_idx, t.tx_hash, t.slot_block_idx,
                row_number() OVER (PARTITION BY h.address
                                   ORDER BY t.slot_number DESC, t.tx_idx DESC) AS rn
           FROM hit h
           JOIN rome_via.eth_block_txs t ON t.chain_id = $1 AND t.tx_hash = h.tx_hash
          WHERE t.slot_number < $2
     ),
     kept AS MATERIALIZED (SELECT * FROM ranked WHERE rn <= $4 + 1),
     ins AS (
         INSERT INTO rome_via.address_txs
                (chain_id, address, slot_number, tx_idx, tx_hash, slot_block_idx)
         SELECT $1, address, slot_number, tx_idx, tx_hash, slot_block_idx FROM kept WHERE rn <= $4
         ON CONFLICT DO NOTHING
     )
     INSERT INTO rome_via.address_txs_cover (chain_id, address, complete, from_slot, from_tx_idx)
     SELECT $1, a.address, count(k.rn) <= $4,
            CASE WHEN count(k.rn) > $4 THEN max(k.slot_number) FILTER (WHERE k.rn = $4) END,
            CASE WHEN count(k.rn) > $4 THEN max(k.tx_idx) FILTER (WHERE k.rn = $4) END
       FROM addrs a LEFT JOIN kept k ON k.address = a.address
      GROUP BY a.address
     ON CONFLICT (chain_id, address) DO NOTHING";

/// Where a pass stands: the `(tx_count, address)` of the last address fetched. Pages follow
/// `tx_count DESC, address ASC`; the start sorts before every address.
pub type Cursor = (i64, String);

/// The cursor before the first address.
pub fn start_cursor() -> Cursor {
    (i64::MAX, String::new())
}

/// The next uncovered addresses of `address_stats` after the cursor `($2 tx_count, $3 address)`, in
/// `tx_count DESC, address ASC`; `$1` chain, `$4` limit. Two bounded index branches (the rest of
/// the cursor's own `tx_count`, then lower counts) merged on the keyset index
/// `(chain_id, tx_count DESC, address)`, so a page never sorts `address_stats`.
pub const NEXT_SQL: &str = "(SELECT s.address::text AS address, s.tx_count
         FROM rome_via.address_stats s
        WHERE s.chain_id = $1 AND s.tx_count = $2 AND s.address > $3 AND length(s.address) <= 42
          AND NOT EXISTS (SELECT 1 FROM rome_via.address_txs_cover c
                           WHERE c.chain_id = s.chain_id AND c.address = s.address)
        ORDER BY s.address
        LIMIT $4)
     UNION ALL
     (SELECT s.address::text, s.tx_count
         FROM rome_via.address_stats s
        WHERE s.chain_id = $1 AND s.tx_count < $2 AND length(s.address) <= 42
          AND NOT EXISTS (SELECT 1 FROM rome_via.address_txs_cover c
                           WHERE c.chain_id = s.chain_id AND c.address = s.address)
        ORDER BY s.tx_count DESC, s.address
        LIMIT $4)
     ORDER BY tx_count DESC, address
     LIMIT $4";

/// One page of uncovered addresses with their `tx_count`, after `after`.
pub async fn next_page(
    conn: &mut PgConnection,
    chain_id: i64,
    after: &Cursor,
    limit: i64,
) -> Result<Vec<(String, i64)>, sqlx::Error> {
    sqlx::query_as(NEXT_SQL)
        .bind(chain_id)
        .bind(after.0)
        .bind(&after.1)
        .bind(limit.max(1))
        .fetch_all(conn)
        .await
}

/// Splits `(address, tx_count)` into groups whose counts sum to at most `budget`; one address over
/// the budget is a group by itself. Order is kept. Pure.
pub fn groups(batch: &[(String, i64)], budget: i64) -> Vec<Vec<String>> {
    let mut out: Vec<Vec<String>> = Vec::new();
    let mut sum = 0i64;
    for (addr, count) in batch {
        let count = (*count).max(1);
        match out.last_mut() {
            Some(g) if sum + count <= budget => {
                g.push(addr.clone());
                sum += count;
            }
            _ => {
                out.push(vec![addr.clone()]);
                sum = count;
            }
        }
    }
    out
}

/// What one sweep did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Sweep {
    /// Addresses that got a cover record.
    pub covered: u64,
    /// Addresses skipped after a statement failure (no cover record: the original query serves).
    pub skipped: u64,
    /// Fill statements run, the one-by-one retries included.
    pub statements: u64,
}

/// An error that says the connection is gone, not that one statement failed.
fn is_connection_error(e: &sqlx::Error) -> bool {
    !matches!(e, sqlx::Error::Database(_))
}

async fn fill_group(
    conn: &mut PgConnection,
    chain_id: i64,
    s0: i64,
    newest: i64,
    addrs: &[String],
) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(FILL_SQL)
        .bind(chain_id)
        .bind(s0)
        .bind(addrs)
        .bind(newest)
        .execute(conn)
        .await?
        .rows_affected())
}

/// One pass over every address of `address_stats` that has no cover record yet.
///
/// `skip` holds the addresses a statement failed on alone: they are left out until the next start.
pub async fn sweep(
    conn: &mut PgConnection,
    chain_id: i64,
    s0: i64,
    s: &Settings,
    skip: &mut HashSet<String>,
) -> anyhow::Result<Sweep> {
    let mut done = Sweep::default();
    let mut last = start_cursor();
    loop {
        let mut batch = next_page(conn, chain_id, &last, s.page).await?;
        let Some((last_addr, last_count)) = batch.last() else {
            return Ok(done);
        };
        last = (*last_count, last_addr.clone());
        batch.retain(|(a, _)| !skip.contains(a));
        for group in groups(&batch, s.group_rows.max(1)) {
            done.statements += 1;
            match fill_group(conn, chain_id, s0, s.newest, &group).await {
                Ok(n) => done.covered += n,
                Err(e) if is_connection_error(&e) => bail!(e),
                Err(e) if group.len() == 1 => {
                    warn!(worker = WORKER, error = %e, address = %group[0], "address skipped");
                    skip.insert(group[0].clone());
                    done.skipped += 1;
                }
                Err(e) => {
                    warn!(worker = WORKER, error = %e, addresses = group.len(), "group failed; retrying one by one");
                    for addr in &group {
                        done.statements += 1;
                        match fill_group(conn, chain_id, s0, s.newest, std::slice::from_ref(addr))
                            .await
                        {
                            Ok(n) => done.covered += n,
                            Err(e) if is_connection_error(&e) => bail!(e),
                            Err(e) => {
                                warn!(worker = WORKER, error = %e, address = %addr, "address skipped");
                                skip.insert(addr.clone());
                                done.skipped += 1;
                            }
                        }
                    }
                }
            }
            tokio::time::sleep(s.pause).await;
        }
        debug!(worker = WORKER, covered = done.covered, skipped = done.skipped, last = %last.1, "address_txs history batch");
    }
}

/// The history fill: one dedicated connection, sweeps forever.
pub async fn run(opts: PgConnectOptions, chain_id: i64, s: Settings) -> anyhow::Result<()> {
    let mut conn = PgConnection::connect_with(&opts).await?;
    sqlx::query(&format!(
        "SET statement_timeout = {}",
        s.statement_timeout.as_millis()
    ))
    .execute(&mut conn)
    .await?;
    // Look every hash up in the covering index, never hash-join it against a scan of the whole of
    // `eth_block_txs` (60M rows): that is a fixed minute per statement, whatever the group.
    sqlx::query("SET enable_hashjoin = off")
        .execute(&mut conn)
        .await?;
    sqlx::query("SET enable_mergejoin = off")
        .execute(&mut conn)
        .await?;
    info!(
        worker = WORKER,
        newest = s.newest,
        group_rows = s.group_rows,
        pause_ms = s.pause.as_millis() as u64,
        "address_txs history fill running"
    );
    let mut skip = HashSet::new();
    loop {
        let s0: Option<i64> = sqlx::query_scalar(
            "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2",
        )
        .bind(chain_id)
        .bind(START_WORKER)
        .fetch_optional(&mut conn)
        .await?;
        let Some(s0) = s0 else {
            tokio::time::sleep(Duration::from_secs(5)).await;
            continue;
        };
        let done = sweep(&mut conn, chain_id, s0, &s, &mut skip).await?;
        info!(
            worker = WORKER,
            covered = done.covered,
            skipped = done.skipped,
            "address_txs history pass done"
        );
        tokio::time::sleep(s.resweep).await;
    }
}

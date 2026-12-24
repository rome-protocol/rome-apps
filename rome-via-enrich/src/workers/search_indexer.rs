/// Search indexer worker.
///
/// Builds and maintains `search_index` from multiple base and derived tables:
/// - Tx hashes (weight 100) — from evm_tx via eth_block_txs
/// - Block numbers (weight 90) — from eth_block
/// - Token addresses + symbols (weight 80) — from token_metadata
/// - Contract labels (weight 60) — from contract_labels (an `address`-type
///   entity labeled by the protocol name, so "Uniswap V2" finds the router)
/// - Addresses (weight 50) — from address_stats
///
/// Uses the `pg_trgm` GIN index for efficient similarity search.
/// Each entity is upserted with a display_label that the search endpoint queries.
///
/// Tx/block passes each keep a real slot cursor (`enrich_cursors` rows
/// `search_indexer` / `search_indexer_blocks`) plus the shared miss valve
/// (`rpc_verdict`) and `batch_cursor::plan_batch`, so one pass's DB failure or
/// a LIMIT-cut boundary slot can no longer drag the other's cursor past
/// unexamined rows. Token/address/label passes have no slot to key off of;
/// they walk the table by primary key via an in-memory keyset (`next_keyset`)
/// that wraps to the start once a chunk comes back short, covering the whole
/// table over successive polls instead of only its first `batch_size` rows.
///
/// Two switches, both default off (off = the behaviour above, statement for statement):
/// `search_no_block_rows` skips the block pass (and a background task deletes the old block
/// rows in small batches); `search_indexer_quiet` writes only rows whose label or weight
/// changed, a page per statement, never turns a labelled contract back into its bare address,
/// and rests the keyset passes after a full wrap that changed nothing.
use sqlx::PgPool;
use std::time::Duration;
use tracing::{debug, warn};

/// Weight for a labeled contract indexed as an `address`-type search entity.
/// Sits between token (80) and the bare-address pass (50): a contract with a
/// real protocol label should outrank the plain-address entry it upserts over
/// (both share `entity_type='address'`, `entity_id=address`), while still
/// ranking below named tokens.
const CONTRACT_LABEL_WEIGHT: i32 = 60;

/// Shape a `contract_labels` row into an `address`-type search entity:
/// `(entity_id, display_label, weight)`. Returns `None` when the row has no
/// `display_label` (an EOA cached as seen-but-unlabeled, or a
/// reachable-but-unidentified contract) — there's nothing searchable, and
/// indexing it would clobber the richer address_stats entry with an empty
/// label.
///
/// Pure function — fully unit-testable, no I/O.
fn contract_label_entity(address: &str, display_label: Option<String>) -> Option<(String, String, i32)> {
    let label = display_label?;
    if label.trim().is_empty() {
        return None;
    }
    Some((address.to_string(), label, CONTRACT_LABEL_WEIGHT))
}

/// Wrapping keyset advance for a full-table refresh pass (tokens / addresses /
/// labels). `returned` rows came back for `WHERE key > prev ORDER BY key LIMIT
/// chunk`. Fewer than `chunk` ⇒ the end of the table was reached → wrap (return
/// empty, restart from the beginning next poll); otherwise continue from
/// `last_key`. This paces full coverage of tables larger than one chunk across
/// polls (grounding: address_stats/contract_labels ≫ the per-poll chunk, so the
/// old un-paged `LIMIT` left most rows never indexed). Pure — unit-testable.
fn next_keyset(returned: usize, chunk: usize, last_key: &str) -> String {
    if returned < chunk {
        String::new()
    } else {
        last_key.to_string()
    }
}

/// Row shape for the tokens keyset pass: `(address, symbol, name)`.
type TokenRow = (String, Option<String>, Option<String>);

/// The switches of this worker; `Options::default()` is today's behaviour.
#[derive(Debug, Clone, Copy)]
pub struct Options {
    /// `[features] search_no_block_rows`: the block pass is skipped.
    pub no_block_rows: bool,
    /// `[features] search_indexer_quiet`: write only changed rows, a page per statement, and
    /// leave the keyset passes alone for `idle` after a wrap that changed nothing.
    pub quiet: bool,
    pub idle: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Options { no_block_rows: false, quiet: false, idle: Duration::from_secs(300) }
    }
}

/// One `search_index` row to write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub entity_type: &'static str,
    pub entity_id: String,
    pub label: String,
    pub weight: i32,
}

/// Keeps the last row of each `(entity_type, entity_id)`: one statement cannot upsert a key
/// twice, and the last row is what a row-by-row upsert leaves (one tx hash can sit in several
/// slots). Order of first appearance is kept. Pure.
pub fn dedupe_last(rows: Vec<Entry>) -> Vec<Entry> {
    let mut last: std::collections::HashMap<(&'static str, String), usize> = Default::default();
    for (i, r) in rows.iter().enumerate() {
        last.insert((r.entity_type, r.entity_id.clone()), i);
    }
    rows.into_iter()
        .enumerate()
        .filter(|(i, r)| last[&(r.entity_type, r.entity_id.clone())] == *i)
        .map(|(_, r)| r)
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pass {
    Tokens,
    Addresses,
    Labels,
}

/// One wrap of the token, address and label passes. It holds the number of rows changed and
/// which of the three have reached the end of their table.
#[derive(Debug, Default)]
pub struct WrapTracker {
    changed: u64,
    wrapped: [bool; 3],
}

impl WrapTracker {
    pub fn record(&mut self, pass: Pass, changed: u64, wrapped: bool) {
        self.changed += changed;
        if wrapped {
            self.wrapped[pass as usize] = true;
        }
    }

    /// Once every pass has wrapped: `Some(true)` when nothing changed in the whole wrap, and a
    /// new wrap starts. `None` while a pass is still part-way.
    pub fn wrap_done(&mut self) -> Option<bool> {
        if !self.wrapped.iter().all(|w| *w) {
            return None;
        }
        let idle = self.changed == 0;
        *self = WrapTracker::default();
        Some(idle)
    }
}

/// What the loop carries between two polls.
pub struct State {
    tx_hold: super::rpc_verdict::HoldState,
    block_hold: super::rpc_verdict::HoldState,
    // Keyset cursors of the token / address / label passes. In memory only: every write is an
    // upsert, so a restart just wraps from the start.
    token_key: String,
    addr_key: String,
    label_key: String,
    wrap: WrapTracker,
    idle_until: Option<std::time::Instant>,
}

impl State {
    pub fn new() -> Self {
        State {
            tx_hold: super::rpc_verdict::HoldState::clear(),
            block_hold: super::rpc_verdict::HoldState::clear(),
            token_key: String::new(),
            addr_key: String::new(),
            label_key: String::new(),
            wrap: WrapTracker::default(),
            idle_until: None,
        }
    }
}

impl Default for State {
    fn default() -> Self {
        State::new()
    }
}

pub async fn run(
    pool: PgPool,
    chain_id: i64,
    poll_interval: Duration,
    batch_size: i64,
    opts: Options,
) -> anyhow::Result<()> {
    let mut state = State::new();
    loop {
        poll_once(&pool, chain_id, batch_size, opts, &mut state).await?;
        tokio::time::sleep(poll_interval).await;
    }
}

/// One poll of every pass.
pub async fn poll_once(
    pool: &PgPool,
    chain_id: i64,
    batch_size: i64,
    opts: Options,
    st: &mut State,
) -> anyhow::Result<()> {
    const MAX_HOLD: u32 = 30;
    let quiet = opts.quiet;
    // Quiet mode: the keyset passes rest after a wrap that changed nothing.
    let keyset_active = st.idle_until.is_none_or(|t| std::time::Instant::now() >= t);
    let pool = pool.clone();

    // ── Tx hashes (own cursor 'search_indexer') ─────────────────────────
    let tx_cursor: i64 = sqlx::query_scalar(
        "SELECT COALESCE(last_processed, 0)
             FROM rome_via.enrich_cursors
             WHERE chain_id = $1 AND worker = 'search_indexer'",
    )
    .bind(chain_id)
    .fetch_optional(&pool)
    .await?
    .unwrap_or(0);

    let tx_fetch: Result<Vec<(String, i64)>, sqlx::Error> = sqlx::query_as(
        "SELECT t.tx_hash, t.slot_number
             FROM rome_via.eth_block_txs t
             WHERE t.chain_id = $1 AND t.slot_number > $2
             ORDER BY t.slot_number ASC, t.tx_idx ASC
             LIMIT $3",
    )
    .bind(chain_id)
    .bind(tx_cursor)
    .bind(batch_size)
    .fetch_all(&pool)
    .await;

    let mut tx_count = 0usize;
    match tx_fetch {
        Err(e) => {
            warn!(worker = "search_indexer:tx", error = %e,
                  "fetch failed — skipping tx pass this iteration");
        }
        Ok(tx_rows) if !tx_rows.is_empty() => {
            tx_count = tx_rows.len();
            let slots: Vec<i64> = tx_rows.iter().map(|r| r.1).collect();
            let plan = super::batch_cursor::plan_batch(&slots, batch_size as usize);
            if plan.giant_slot {
                warn!(worker = "search_indexer:tx", slot = slots[0],
                      "single slot fills an entire batch; tail beyond batch_size cannot be deferred (unexpected on one-block-per-slot chains)");
            }

            let mut earliest_miss: Option<(i64, super::rpc_verdict::MissKind)> = None;
            if quiet {
                let page = tx_rows[..plan.process_count]
                    .iter()
                    .map(|(h, _)| Entry { entity_type: "tx", entity_id: h.clone(), label: h.clone(), weight: 100 })
                    .collect();
                // One statement per page: a failure holds the cursor at the page's first slot.
                if let Err(e) = write_changed(&pool, chain_id, dedupe_last(page)).await {
                    earliest_miss = Some((slots[0], super::rpc_verdict::db_miss_kind(&e)));
                }
            } else {
                for (tx_hash, slot_number) in &tx_rows[..plan.process_count] {
                    if let Err(e) = upsert_entry(&pool, chain_id, "tx", tx_hash, tx_hash, 100).await {
                        if earliest_miss.is_none() {
                            earliest_miss = Some((*slot_number, super::rpc_verdict::db_miss_kind(&e)));
                        }
                    }
                }
            }

            let outcome = super::rpc_verdict::valve_persist_cursor(
                plan.new_cursor,
                earliest_miss,
                st.tx_hold,
                MAX_HOLD,
            );
            st.tx_hold = outcome.hold;
            if outcome.gave_up {
                warn!(worker = "search_indexer:tx",
                    "terminal miss unresolved for MAX_HOLD polls; advancing past stuck slot [F6]");
            }

            let _ = sqlx::query(
                "INSERT INTO rome_via.enrich_cursors
                         (chain_id, worker, last_processed, last_processed_at)
                     VALUES ($1, 'search_indexer', $2, NOW())
                     ON CONFLICT (chain_id, worker) DO UPDATE
                         SET last_processed    = EXCLUDED.last_processed,
                             last_processed_at = NOW()",
            )
            .bind(chain_id)
            .bind(outcome.persist)
            .execute(&pool)
            .await;
        }
        Ok(_) => {}
    }

    // ── Blocks (own cursor 'search_indexer_blocks' — a new worker key,
    // no migration needed; starts at 0, so the first run after this
    // change is a one-time re-index of every block, which is idempotent
    // via the upsert). `search_no_block_rows` skips this block pass; block
    // numbers and hashes are resolved by the UI header. ───────────────────────────
    let mut block_count = 0usize;
    if !opts.no_block_rows {
        let block_cursor: i64 = sqlx::query_scalar(
            "SELECT COALESCE(last_processed, 0)
             FROM rome_via.enrich_cursors
             WHERE chain_id = $1 AND worker = 'search_indexer_blocks'",
        )
        .bind(chain_id)
        .fetch_optional(&pool)
        .await?
        .unwrap_or(0);

        let block_fetch: Result<Vec<(Option<i64>, i64)>, sqlx::Error> = sqlx::query_as(
            "SELECT params_number, slot_number
             FROM rome_via.eth_block
             WHERE chain_id = $1 AND slot_number > $2 AND params_number IS NOT NULL
             ORDER BY slot_number ASC, slot_block_idx ASC
             LIMIT $3",
        )
        .bind(chain_id)
        .bind(block_cursor)
        .bind(batch_size)
        .fetch_all(&pool)
        .await;

        match block_fetch {
            Err(e) => {
                warn!(worker = "search_indexer:block", error = %e,
                      "fetch failed — skipping block pass this iteration");
            }
            Ok(block_rows) if !block_rows.is_empty() => {
                block_count = block_rows.len();
                let slots: Vec<i64> = block_rows.iter().map(|r| r.1).collect();
                let plan = super::batch_cursor::plan_batch(&slots, batch_size as usize);
                if plan.giant_slot {
                    warn!(worker = "search_indexer:block", slot = slots[0],
                          "single slot fills an entire batch; tail beyond batch_size cannot be deferred (unexpected on one-block-per-slot chains)");
                }

                let mut earliest_miss: Option<(i64, super::rpc_verdict::MissKind)> = None;
                if quiet {
                    let page = block_rows[..plan.process_count]
                        .iter()
                        .filter_map(|(n, _)| *n)
                        .map(|n| Entry { entity_type: "block", entity_id: n.to_string(), label: format!("Block #{n}"), weight: 90 })
                        .collect();
                    if let Err(e) = write_changed(&pool, chain_id, dedupe_last(page)).await {
                        earliest_miss = Some((slots[0], super::rpc_verdict::db_miss_kind(&e)));
                    }
                } else {
                    for (block_number, slot_number) in &block_rows[..plan.process_count] {
                        if let Some(n) = block_number {
                            let label = format!("Block #{n}");
                            let entity_id = n.to_string();
                            if let Err(e) =
                                upsert_entry(&pool, chain_id, "block", &entity_id, &label, 90).await
                            {
                                if earliest_miss.is_none() {
                                    earliest_miss =
                                        Some((*slot_number, super::rpc_verdict::db_miss_kind(&e)));
                                }
                            }
                        }
                    }
                }

                let outcome = super::rpc_verdict::valve_persist_cursor(
                    plan.new_cursor,
                    earliest_miss,
                    st.block_hold,
                    MAX_HOLD,
                );
                st.block_hold = outcome.hold;
                if outcome.gave_up {
                    warn!(worker = "search_indexer:block",
                        "terminal miss unresolved for MAX_HOLD polls; advancing past stuck slot [F6]");
                }

                let _ = sqlx::query(
                    "INSERT INTO rome_via.enrich_cursors
                         (chain_id, worker, last_processed, last_processed_at)
                     VALUES ($1, 'search_indexer_blocks', $2, NOW())
                     ON CONFLICT (chain_id, worker) DO UPDATE
                         SET last_processed    = EXCLUDED.last_processed,
                             last_processed_at = NOW()",
                )
                .bind(chain_id)
                .bind(outcome.persist)
                .execute(&pool)
                .await;
            }
            Ok(_) => {}
        }
    }

    if keyset_active {
        // ── Tokens (keyset wrap — replaces the old un-paged LIMIT, which
        // indexed only an arbitrary ~batch_size subset of the table forever)
        let token_fetch: Result<Vec<TokenRow>, sqlx::Error> =
            sqlx::query_as(
                "SELECT address, symbol, name
                 FROM rome_via.token_metadata
                 WHERE chain_id = $1
                   AND symbol IS NOT NULL
                   AND address > $2
                 ORDER BY address ASC
                 LIMIT $3",
            )
            .bind(chain_id)
            .bind(&st.token_key)
            .bind(batch_size)
            .fetch_all(&pool)
            .await;

        match token_fetch {
            Err(e) => {
                warn!(worker = "search_indexer:tokens", error = %e,
                      "fetch failed — skipping tokens pass this iteration");
            }
            Ok(token_rows) => {
                let mut changed = 0u64;
                if quiet {
                    let page = token_rows
                        .iter()
                        .map(|(address, symbol, name)| {
                            let sym = symbol.as_deref().unwrap_or("");
                            let nm = name.as_deref().unwrap_or("");
                            Entry { entity_type: "token", entity_id: address.clone(), label: format!("{sym} {nm} {address}"), weight: 80 }
                        })
                        .collect();
                    changed = write_page(&pool, chain_id, "tokens", dedupe_last(page), UPSERT_CHANGED_SQL).await;
                } else {
                    for (address, symbol, name) in &token_rows {
                        let sym = symbol.as_deref().unwrap_or("");
                        let nm = name.as_deref().unwrap_or("");
                        let label = format!("{sym} {nm} {address}");
                        if let Err(e) =
                            upsert_entry(&pool, chain_id, "token", address, &label, 80).await
                        {
                            // No slot cursor to hold here — a failed upsert
                            // self-heals on the next wrap through this address.
                            warn!(worker = "search_indexer:tokens", %address, error = %e,
                                  "upsert failed — self-heals next wrap");
                        }
                    }
                }
                let last = token_rows.last().map(|r| r.0.as_str()).unwrap_or("");
                st.token_key = next_keyset(token_rows.len(), batch_size as usize, last);
                st.wrap.record(Pass::Tokens, changed, st.token_key.is_empty());
            }
        }

        // ── Addresses (keyset wrap) ──────────────────────────────────────────
        let addr_fetch: Result<Vec<(String,)>, sqlx::Error> = sqlx::query_as(
            "SELECT address
             FROM rome_via.address_stats
             WHERE chain_id = $1
               AND address > $2
             ORDER BY address ASC
             LIMIT $3",
        )
        .bind(chain_id)
        .bind(&st.addr_key)
        .bind(batch_size)
        .fetch_all(&pool)
        .await;

        match addr_fetch {
            Err(e) => {
                warn!(worker = "search_indexer:addresses", error = %e,
                      "fetch failed — skipping addresses pass this iteration");
            }
            Ok(addr_rows) => {
                let mut changed = 0u64;
                if quiet {
                    // Only an address with no row yet: a labelled contract's row (written by the
                    // label pass below) must not be turned back into the bare address.
                    let page = addr_rows
                        .iter()
                        .map(|(a,)| Entry { entity_type: "address", entity_id: a.clone(), label: a.clone(), weight: 50 })
                        .collect();
                    changed = write_page(&pool, chain_id, "addresses", dedupe_last(page), INSERT_MISSING_SQL).await;
                } else {
                    for (address,) in &addr_rows {
                        if let Err(e) =
                            upsert_entry(&pool, chain_id, "address", address, address, 50).await
                        {
                            warn!(worker = "search_indexer:addresses", %address, error = %e,
                                  "upsert failed — self-heals next wrap");
                        }
                    }
                }
                let last = addr_rows.last().map(|r| r.0.as_str()).unwrap_or("");
                st.addr_key = next_keyset(addr_rows.len(), batch_size as usize, last);
                st.wrap.record(Pass::Addresses, changed, st.addr_key.is_empty());
            }
        }

        // ── Contract labels (keyset wrap) ────────────────────────────────────
        // Index each labeled contract as an `address`-type entity using its
        // protocol display_label (so "Uniswap V2" / "Compound" / a router name
        // is searchable). Runs AFTER the bare-address pass above so a labeled
        // contract's richer entry (weight 60, protocol label) wins the UPSERT
        // over the plain-address entry (weight 50, label = address) on the same
        // (chain_id, 'address', address) key. NULL-label rows (EOAs / unnamed
        // contracts) are filtered out in SQL and by `contract_label_entity`.
        let label_fetch: Result<Vec<(String, Option<String>)>, sqlx::Error> = sqlx::query_as(
            "SELECT address, display_label
             FROM rome_via.contract_labels
             WHERE chain_id = $1
               AND display_label IS NOT NULL
               AND address > $2
             ORDER BY address ASC
             LIMIT $3",
        )
        .bind(chain_id)
        .bind(&st.label_key)
        .bind(batch_size)
        .fetch_all(&pool)
        .await;

        match label_fetch {
            Err(e) => {
                warn!(worker = "search_indexer:labels", error = %e,
                      "fetch failed — skipping labels pass this iteration");
            }
            Ok(label_rows) => {
                let mut changed = 0u64;
                if quiet {
                    let page = label_rows
                        .iter()
                        .filter_map(|(address, display_label)| contract_label_entity(address, display_label.clone()))
                        .map(|(entity_id, label, weight)| Entry { entity_type: "address", entity_id, label, weight })
                        .collect();
                    changed = write_page(&pool, chain_id, "labels", dedupe_last(page), UPSERT_CHANGED_SQL).await;
                } else {
                    for (address, display_label) in &label_rows {
                        if let Some((entity_id, label, weight)) =
                            contract_label_entity(address, display_label.clone())
                        {
                            if let Err(e) = upsert_entry(
                                &pool, chain_id, "address", &entity_id, &label, weight,
                            )
                            .await
                            {
                                warn!(worker = "search_indexer:labels", %address, error = %e,
                                      "upsert failed — self-heals next wrap");
                            }
                        }
                    }
                }
                // Keyset advances by the row's address regardless of whether
                // contract_label_entity returned Some — an empty/whitespace
                // label (filtered out above) still consumes a keyset slot
                // that must be advanced past, or the wrap would stall on it.
                let last = label_rows.last().map(|r| r.0.as_str()).unwrap_or("");
                st.label_key = next_keyset(label_rows.len(), batch_size as usize, last);
                st.wrap.record(Pass::Labels, changed, st.label_key.is_empty());
            }
        }

        if quiet && st.wrap.wrap_done() == Some(true) {
            debug!(chain_id, idle_secs = opts.idle.as_secs(), "full wrap changed nothing; resting the keyset passes");
            st.idle_until = Some(std::time::Instant::now() + opts.idle);
            st.token_key.clear();
            st.addr_key.clear();
            st.label_key.clear();
        }
    }

    debug!(
        chain_id,
        txs = tx_count,
        blocks = block_count,
        "search_indexer batch complete"
    );
    Ok(())
}

/// Writes one keyset page; returns how many rows changed. A failed write counts as one change (a
/// wrap that failed is not idle) and self-heals on the next wrap.
async fn write_page(pool: &PgPool, chain_id: i64, pass: &str, rows: Vec<Entry>, sql: &'static str) -> u64 {
    match write_rows(sql, pool.clone(), chain_id, rows).await {
        Ok(n) => n,
        Err(e) => {
            warn!(worker = "search_indexer", pass, error = %e, "page write failed — self-heals next wrap");
            1
        }
    }
}

/// One statement per page: inserts the rows that are new and updates those whose label or weight
/// differ. Rows already equal are neither locked nor written (the join filters them before the
/// upsert); the `WHERE` on the update keeps a concurrent writer from being rewritten with the
/// same values. Returns the number of rows written.
pub const UPSERT_CHANGED_SQL: &str = "WITH incoming AS (
        SELECT $1::bigint AS chain_id, t.entity_type, t.entity_id, t.display_label, t.weight
        FROM unnest($2::text[], $3::text[], $4::text[], $5::int4[])
             AS t(entity_type, entity_id, display_label, weight)
     ), changed AS (
        SELECT i.* FROM incoming i
        LEFT JOIN rome_via.search_index s
               ON s.chain_id = i.chain_id AND s.entity_type = i.entity_type AND s.entity_id = i.entity_id
        WHERE s.entity_id IS NULL
           OR (s.display_label, s.weight) IS DISTINCT FROM (i.display_label, i.weight)
     )
     INSERT INTO rome_via.search_index (chain_id, entity_type, entity_id, display_label, weight)
     SELECT chain_id, entity_type, entity_id, display_label, weight FROM changed
     ON CONFLICT (chain_id, entity_type, entity_id) DO UPDATE
         SET display_label = EXCLUDED.display_label,
             weight        = EXCLUDED.weight
         WHERE (rome_via.search_index.display_label, rome_via.search_index.weight)
               IS DISTINCT FROM (EXCLUDED.display_label, EXCLUDED.weight)";

/// Inserts only the rows that have no entry yet; an existing row is left as it is.
pub const INSERT_MISSING_SQL: &str = "INSERT INTO rome_via.search_index (chain_id, entity_type, entity_id, display_label, weight)
     SELECT $1::bigint, t.entity_type, t.entity_id, t.display_label, t.weight
     FROM unnest($2::text[], $3::text[], $4::text[], $5::int4[])
          AS t(entity_type, entity_id, display_label, weight)
     WHERE NOT EXISTS (SELECT 1 FROM rome_via.search_index s
                        WHERE s.chain_id = $1 AND s.entity_type = t.entity_type AND s.entity_id = t.entity_id)
     ON CONFLICT (chain_id, entity_type, entity_id) DO NOTHING";

async fn write_rows(sql: &'static str, pool: PgPool, chain_id: i64, rows: Vec<Entry>) -> Result<u64, sqlx::Error> {
    if rows.is_empty() {
        return Ok(0);
    }
    let types: Vec<&str> = rows.iter().map(|r| r.entity_type).collect();
    let ids: Vec<&str> = rows.iter().map(|r| r.entity_id.as_str()).collect();
    let labels: Vec<&str> = rows.iter().map(|r| r.label.as_str()).collect();
    let weights: Vec<i32> = rows.iter().map(|r| r.weight).collect();
    sqlx::query(sql)
        .bind(chain_id)
        .bind(&types)
        .bind(&ids)
        .bind(&labels)
        .bind(&weights)
        .execute(&pool)
        .await
        .map(|r| r.rows_affected())
}

/// See [`UPSERT_CHANGED_SQL`]. `rows` must hold each key once ([`dedupe_last`]).
pub async fn write_changed(pool: &PgPool, chain_id: i64, rows: Vec<Entry>) -> Result<u64, sqlx::Error> {
    write_rows(UPSERT_CHANGED_SQL, pool.clone(), chain_id, rows).await
}

/// Deletes up to `limit` block rows of this chain whose id is above `after`, in id order; returns
/// how many went and the last id. The inner select is a range read of the primary key, so a
/// batch costs its own size and resuming after `last` never rereads what was deleted.
pub async fn delete_block_rows_batch(
    pool: &PgPool,
    chain_id: i64,
    limit: i64,
    after: &str,
) -> Result<(u64, String), sqlx::Error> {
    let (n, last): (i64, Option<String>) = sqlx::query_as(
        "WITH d AS (
             DELETE FROM rome_via.search_index
             WHERE ctid = ANY(ARRAY(
                 SELECT ctid FROM rome_via.search_index
                 WHERE chain_id = $1 AND entity_type = 'block' AND entity_id > $3
                 ORDER BY entity_id LIMIT $2))
             RETURNING entity_id)
         SELECT count(*), max(entity_id) FROM d",
    )
    .bind(chain_id)
    .bind(limit)
    .bind(after)
    .fetch_one(pool)
    .await?;
    Ok((n as u64, last.unwrap_or_default()))
}

/// `[features] search_no_block_rows`: removes the existing block rows, `batch` at a time with
/// `pause` between batches, until none are left; returns the total deleted. Stateless across
/// restarts (it reads what is left). A failed batch is retried after `retry`.
pub async fn cleanup_block_rows(pool: &PgPool, chain_id: i64, batch: i64, pause: Duration, retry: Duration) -> u64 {
    let mut total = 0u64;
    let mut after = String::new();
    loop {
        match delete_block_rows_batch(pool, chain_id, batch, &after).await {
            // Nothing above the cursor: one more pass from the start, then done.
            Ok((0, _)) if after.is_empty() => return total,
            Ok((0, _)) => after.clear(),
            Ok((n, last)) => {
                total += n;
                after = last;
                tokio::time::sleep(pause).await;
            }
            Err(e) => {
                warn!(worker = "search_indexer:block_cleanup", error = %e, "batch failed; retrying");
                tokio::time::sleep(retry).await;
            }
        }
    }
}

/// Spawns the cleanup; it ends when no block row is left.
pub fn spawn_block_cleanup(pool: PgPool, chain_id: i64, batch: i64, pause: Duration) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let total = cleanup_block_rows(&pool, chain_id, batch, pause, Duration::from_secs(60)).await;
        tracing::info!(total, "search_index block rows removed");
    })
}

/// The row-by-row upsert used with `search_indexer_quiet` off.
pub const UPSERT_ENTRY_SQL: &str = "INSERT INTO rome_via.search_index
             (chain_id, entity_type, entity_id, display_label, weight)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (chain_id, entity_type, entity_id) DO UPDATE
             SET display_label = EXCLUDED.display_label,
                 weight        = EXCLUDED.weight";

async fn upsert_entry(
    pool: &PgPool,
    chain_id: i64,
    entity_type: &str,
    entity_id: &str,
    display_label: &str,
    weight: i32,
) -> Result<(), sqlx::Error> {
    sqlx::query(UPSERT_ENTRY_SQL)
    .bind(chain_id)
    .bind(entity_type)
    .bind(entity_id)
    .bind(display_label)
    .bind(weight)
    .execute(pool)
    .await
    .map(|_| ())
}

// ─────────────────────────────────────────────────────────────
// Unit tests
// ─────────────────────────────────────────────────────────────
#[cfg(test)]
mod tests {
    use super::*;

    // ── next_keyset: wrapping full-table coverage ──
    #[test]
    fn keyset_continues_on_full_chunk() {
        // A full chunk means more rows remain → continue from the last key.
        assert_eq!(next_keyset(500, 500, "0xabc"), "0xabc");
    }
    #[test]
    fn keyset_wraps_on_short_chunk() {
        // Fewer than a chunk means end reached → wrap to the start.
        assert_eq!(next_keyset(200, 500, "0xabc"), "");
    }
    #[test]
    fn keyset_wraps_on_empty() {
        // No rows (empty table / past the end) → wrap.
        assert_eq!(next_keyset(0, 500, "0xdef"), "");
    }

    #[test]
    fn block_label_format() {
        let n: i64 = 12_401_118;
        let label = format!("Block #{n}");
        assert_eq!(label, "Block #12401118");
    }

    #[test]
    fn token_label_format() {
        let sym = "USDC";
        let nm = "USD Coin";
        let addr = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48";
        let label = format!("{sym} {nm} {addr}");
        assert!(label.contains("USDC"));
        assert!(label.contains(addr));
    }

    /// A contract-label row with a non-null display_label maps to an
    /// `address`-type search entity keyed by the address, labeled by the
    /// protocol name (so "Uniswap V2" finds the router). Weight sits between
    /// token (80) and the bare-address pass (50) so a labeled contract
    /// outranks the plain-address entry it upserts over.
    #[test]
    fn contract_label_search_entity_maps_label_and_weight() {
        let addr = "0xb342f70d56855f11b0721fcbe2804a200d0f0533";
        let entity = contract_label_entity(addr, Some("Uniswap V2".to_string()));
        let (entity_id, label, weight) = entity.expect("labeled row must index");
        assert_eq!(entity_id, addr);
        assert_eq!(label, "Uniswap V2");
        assert_eq!(weight, CONTRACT_LABEL_WEIGHT);
        assert!(weight > 50 && weight < 80, "weight between address and token");
    }

    /// A contract-label row whose display_label is NULL (an EOA cached as
    /// seen-but-unlabeled, or a reachable-but-unidentified contract) is NOT
    /// indexed — there's nothing searchable. It would also clobber the richer
    /// address_stats entry. Returns None → the pass skips it.
    #[test]
    fn contract_label_search_entity_skips_null_label() {
        let addr = "0x0000000000000000000000000000000000000001";
        assert!(contract_label_entity(addr, None).is_none());
    }

    // ── quiet mode: pure parts ──
    fn e(t: &'static str, id: &str, label: &str) -> Entry {
        Entry { entity_type: t, entity_id: id.to_string(), label: label.to_string(), weight: 1 }
    }

    #[test]
    fn dedupe_keeps_the_last_row_of_a_key_in_first_seen_order() {
        let rows = vec![e("tx", "a", "1"), e("tx", "b", "2"), e("tx", "a", "3"), e("block", "a", "4")];
        let out = dedupe_last(rows);
        let got: Vec<_> = out.iter().map(|r| (r.entity_type, r.entity_id.as_str(), r.label.as_str())).collect();
        assert_eq!(got, vec![("tx", "b", "2"), ("tx", "a", "3"), ("block", "a", "4")]);
    }

    #[test]
    fn a_wrap_is_idle_only_when_every_pass_wrapped_and_nothing_changed() {
        let mut w = WrapTracker::default();
        w.record(Pass::Tokens, 0, true);
        w.record(Pass::Addresses, 0, false);
        assert_eq!(w.wrap_done(), None, "a pass is still part-way");
        w.record(Pass::Addresses, 0, true);
        w.record(Pass::Labels, 0, true);
        assert_eq!(w.wrap_done(), Some(true));
        // The next wrap starts clean, and one changed row makes it busy.
        w.record(Pass::Tokens, 0, true);
        w.record(Pass::Addresses, 1, true);
        w.record(Pass::Labels, 0, true);
        assert_eq!(w.wrap_done(), Some(false));
        assert_eq!(w.wrap_done(), None);
    }

    #[test]
    fn options_default_to_todays_behaviour() {
        let o = Options::default();
        assert!(!o.no_block_rows && !o.quiet);
    }

    /// With the switch off the row-by-row upsert is the statement the worker always ran.
    #[test]
    fn the_legacy_upsert_text_is_unchanged() {
        assert_eq!(
            UPSERT_ENTRY_SQL,
            "INSERT INTO rome_via.search_index
             (chain_id, entity_type, entity_id, display_label, weight)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (chain_id, entity_type, entity_id) DO UPDATE
             SET display_label = EXCLUDED.display_label,
                 weight        = EXCLUDED.weight"
        );
    }
}

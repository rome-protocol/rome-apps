//! DoTxBatch trace enrichment worker.
//!
//! Polls indexed Solana txs (`evm_tx_sol_tx`), fetches each one's
//! `meta.log_messages` directly from Solana RPC, calls
//! `rome_evm_client::indexer::parsers::parse_batch_trace`, and persists
//! the structured per-sub-call + per-CPI breakdown as JSONB.
//!
//! Non-batch txs are skipped (parse_batch_trace returns None when the
//! logs don't contain the "Atomic batch transaction" start marker).
//!
//! Surfaced via rome-via-api at `GET /api/v1/txs/{hash}/batch-trace`.
//!
//! ## Candidate query and `[features] batch_trace_cursor`
//! The candidate query is an anti-join of `evm_tx_sol_tx` against `batch_traces`
//! ordered by slot. Without a cursor it starts at the lowest slot on every poll:
//! the `(chain_id, slot_number, sol_signature)` index (sync migration 0021) hands
//! it every leg in order and each one is probed against `batch_traces` until
//! `LIMIT` untraced legs are found. Every traced leg is passed again on every
//! poll, so one poll costs as many probes as there are traced legs, and the cost
//! of the whole catch-up grows with the square of the table.
//!
//! With the switch on, the worker keeps a slot cursor in `enrich_cursors`
//! (worker `batch_trace`) and asks only for legs above it. The cursor never
//! passes the slot `via-sync` has copied `evm_tx_sol_tx` to, so a leg that sync
//! has not written yet is never skipped, and it stays below the first leg that
//! could not be resolved (RPC error, indeterminate logs, failed write), so that
//! leg is asked for again on the next poll exactly as before. A full batch
//! defers its top slot (`batch_cursor::plan_batch`) so a slot cut by `LIMIT` is
//! read whole next time. Off: the original query, no cursor.
//!
//! With the cursor on, each poll also reads the RPC node's `getFirstAvailableBlock` and starts
//! above it (`batch_cursor::start_above`): a leg below it can never be fetched from this RPC
//! (it answers `null`), so without the jump every poll asks for the same unfetchable legs, which
//! hold the cursor for 30 polls each. The jumped-over legs get no row (the API keeps answering
//! "not yet indexed" for them, as today). If the floor cannot be read the cursor is used as is.

use {
    rome_sdk::rome_evm_client::indexer::parsers::parse_batch_trace,
    serde::Deserialize,
    serde_json::json,
    sqlx::PgPool,
    std::time::Duration,
    tracing::{debug, warn},
};

/// The original candidate query: no cursor, every poll starts at the lowest slot.
pub const TRACE_CANDIDATES_SQL: &str = r#"
            SELECT ets.evm_tx_hash, ets.sol_signature
            FROM rome_via.evm_tx_sol_tx ets
            LEFT JOIN rome_via.batch_traces bt
                ON bt.chain_id = ets.chain_id AND bt.tx_hash = ets.evm_tx_hash
            WHERE ets.chain_id = $1 AND bt.tx_hash IS NULL
            ORDER BY ets.slot_number ASC
            LIMIT $2
            "#;

/// `[features] batch_trace_cursor`: the same query, asked only for legs above the cursor
/// (`$2`); the leg's slot comes back so the cursor can follow the batch.
pub const TRACE_CANDIDATES_AFTER_SQL: &str = r#"
            SELECT ets.evm_tx_hash, ets.sol_signature, ets.slot_number
            FROM rome_via.evm_tx_sol_tx ets
            LEFT JOIN rome_via.batch_traces bt
                ON bt.chain_id = ets.chain_id AND bt.tx_hash = ets.evm_tx_hash
            WHERE ets.chain_id = $1 AND ets.slot_number > $2 AND bt.tx_hash IS NULL
            ORDER BY ets.slot_number ASC
            LIMIT $3
            "#;

/// The slot via-sync has copied `evm_tx_sol_tx` up to, or `None` when it has recorded none.
async fn load_legs_synced_to(pool: &PgPool, chain_id: i64) -> Result<Option<i64>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT last_synced_slot FROM rome_via.sync_cursors
         WHERE chain_id = $1 AND table_name = 'evm_tx_sol_tx'",
    )
    .bind(chain_id)
    .fetch_optional(pool)
    .await
}

pub async fn run(
    pool: PgPool,
    chain_id: i64,
    solana_rpc_url: String,
    poll_interval: Duration,
    batch_size: i64,
    cursor_enabled: bool,
) -> anyhow::Result<()> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;

    // F1: bounded retry for unretrievable txs. Without this, a tx pruned beyond
    // RPC retention stays a candidate forever (anti-join has no cursor), hot-spins
    // the loop, and if enough pile up, blocks newer txs from ever being traced.
    let mut trace_attempts: std::collections::HashMap<String, u32> = std::collections::HashMap::new();
    const MAX_TRACE_ATTEMPTS: u32 = 30;

    loop {
        // Pull the next batch of indexed Solana txs that we haven't traced yet.
        // Order by slot ascending so the indexed_at timestamps reflect arrival
        // order (useful for "recent batches" queries).
        //
        // With `batch_trace_cursor` the synced slot is read BEFORE the query, so every leg at
        // or below it is already in the table the query sees.
        let mut stored_cursor: i64 = 0;
        let mut synced: Option<i64> = None;
        let rows: Vec<(String, String, i64)> = if cursor_enabled {
            synced = load_legs_synced_to(&pool, chain_id).await?;
            stored_cursor = sqlx::query_scalar(
                "SELECT COALESCE(last_processed, 0)
                 FROM rome_via.enrich_cursors
                 WHERE chain_id = $1 AND worker = 'batch_trace'",
            )
            .bind(chain_id)
            .fetch_optional(&pool)
            .await?
            .unwrap_or(0);
            // Legs below the RPC's first available block cannot be fetched: start above them.
            // A failed floor read is today's behaviour (the capped cursor).
            let rpc_first = match super::rpc_verdict::fetch_first_available_block(&http, &solana_rpc_url).await {
                Ok(first) => Some(first),
                Err(e) => {
                    warn!(worker = "batch_trace", error = %e,
                          "getFirstAvailableBlock failed — starting at the stored cursor");
                    None
                }
            };
            sqlx::query_as(TRACE_CANDIDATES_AFTER_SQL)
                .bind(chain_id)
                .bind(super::batch_cursor::start_above(stored_cursor, synced, rpc_first))
                .bind(batch_size)
                .fetch_all(&pool)
                .await?
        } else {
            let plain: Vec<(String, String)> = sqlx::query_as(TRACE_CANDIDATES_SQL)
                .bind(chain_id)
                .bind(batch_size)
                .fetch_all(&pool)
                .await?;
            plain.into_iter().map(|(h, sig)| (h, sig, 0)).collect()
        };

        if rows.is_empty() {
            if cursor_enabled {
                // Nothing untraced above the cursor: everything up to the synced slot is traced.
                let next = super::batch_cursor::trace_cursor_after(
                    &[],
                    batch_size as usize,
                    synced,
                    None,
                );
                persist_cursor(&pool, chain_id, stored_cursor, next).await;
            }
            tokio::time::sleep(poll_interval).await;
            continue;
        }

        // A full batch defers its top slot (it may have been cut by LIMIT): only the rows
        // below it are processed and the cursor stops before it. Without the cursor the whole
        // batch is processed, as before.
        let slots: Vec<i64> = rows.iter().map(|r| r.2).collect();
        let process_count = if cursor_enabled {
            let plan = super::batch_cursor::plan_batch(&slots, batch_size as usize);
            if plan.giant_slot {
                warn!(worker = "batch_trace", slot = slots[0],
                      "single slot fills an entire batch; its tail is read on the next polls (the cursor holds below the slot)");
            }
            plan.process_count
        } else {
            rows.len()
        };

        // First (lowest-slot) leg that was not resolved this poll; the cursor stays below it.
        let mut earliest_miss: Option<i64> = None;
        let mut had_indeterminate = false;
        for (evm_tx_hash, sol_sig, slot) in rows.into_iter().take(process_count) {
            match fetch_log_messages(&http, &solana_rpc_url, &sol_sig).await {
                Ok(fetched) => {
                    let logs_for_parse: &[String] = fetched.as_deref().unwrap_or(&[]);
                    if let Some(trace) = parse_batch_trace(logs_for_parse) {
                        // Persist. Use INSERT … ON CONFLICT DO NOTHING so a
                        // racy concurrent insert (e.g., manual backfill) is
                        // idempotent.
                        let json_trace = match serde_json::to_value(&trace) {
                            Ok(v) => v,
                            Err(e) => {
                                warn!(tx = %evm_tx_hash, error = %e,
                                    "failed to serialize BatchTrace");
                                earliest_miss.get_or_insert(slot);
                                continue;
                            }
                        };
                        if let Err(e) = sqlx::query(
                            r#"
                            INSERT INTO rome_via.batch_traces
                                (chain_id, tx_hash, trace)
                            VALUES ($1, $2, $3)
                            ON CONFLICT (chain_id, tx_hash) DO NOTHING
                            "#,
                        )
                        .bind(chain_id)
                        .bind(&evm_tx_hash)
                        .bind(&json_trace)
                        .execute(&pool)
                        .await
                        {
                            warn!(tx = %evm_tx_hash, error = %e,
                                "failed to persist batch trace");
                            earliest_miss.get_or_insert(slot);
                        } else {
                            debug!(tx = %evm_tx_hash,
                                sub_calls = trace.sub_calls.len(),
                                "indexed batch trace");
                            trace_attempts.remove(&evm_tx_hash);
                        }
                    } else if super::rpc_verdict::may_sentinel_not_a_batch(&fetched) {
                        // Non-batch tx — record a sentinel so we don't re-poll
                        // it forever. JSONB `null` doesn't match the table
                        // schema (trace is NOT NULL), so persist an empty
                        // marker object with a discriminator.
                        if let Err(e) = sqlx::query(
                            r#"
                            INSERT INTO rome_via.batch_traces
                                (chain_id, tx_hash, trace)
                            VALUES ($1, $2, $3)
                            ON CONFLICT (chain_id, tx_hash) DO NOTHING
                            "#,
                        )
                        .bind(chain_id)
                        .bind(&evm_tx_hash)
                        .bind(json!({"not_a_batch": true}))
                        .execute(&pool)
                        .await
                        {
                            warn!(tx = %evm_tx_hash, error = %e,
                                "failed to record non-batch sentinel");
                            earliest_miss.get_or_insert(slot);
                        }
                        trace_attempts.remove(&evm_tx_hash);
                    } else {
                        // Terminal indeterminate (pruned/null/meta-absent/truncated):
                        // retry, but after MAX_TRACE_ATTEMPTS record a bounded
                        // unretrievable sentinel so the anti-join stops returning it
                        // forever (prevents the pruned-backlog wedge). Keeps
                        // not_a_batch:true so existing consumers treat it as "no trace".
                        had_indeterminate = true;
                        let n = trace_attempts.entry(evm_tx_hash.clone()).or_insert(0);
                        *n += 1;
                        let reached = *n;
                        if super::rpc_verdict::should_force_advance(reached, MAX_TRACE_ATTEMPTS) {
                            if let Err(e) = sqlx::query(
                                r#"
                                INSERT INTO rome_via.batch_traces
                                    (chain_id, tx_hash, trace)
                                VALUES ($1, $2, $3)
                                ON CONFLICT (chain_id, tx_hash) DO NOTHING
                                "#,
                            )
                            .bind(chain_id)
                            .bind(&evm_tx_hash)
                            .bind(json!({"not_a_batch": true, "unretrievable": true}))
                            .execute(&pool)
                            .await
                            {
                                warn!(tx = %evm_tx_hash, error = %e,
                                    "failed to record unretrievable sentinel");
                                earliest_miss.get_or_insert(slot);
                            } else {
                                warn!(tx = %evm_tx_hash, attempts = reached,
                                    "batch trace unretrievable after MAX_TRACE_ATTEMPTS — recorded bounded sentinel [F1]");
                            }
                            trace_attempts.remove(&evm_tx_hash);
                        } else {
                            debug!(tx = %evm_tx_hash, attempts = reached,
                                "indeterminate Solana logs — will retry [E-N1/F1]");
                            earliest_miss.get_or_insert(slot);
                        }
                    }
                }
                Err(e) => {
                    // Transient transport error — retry indefinitely (never sentinel;
                    // a recovered fetch may still yield a real trace). [F1]
                    had_indeterminate = true;
                    warn!(tx = %evm_tx_hash, sig = %sol_sig, error = %e,
                        "failed to fetch Solana tx logs — will retry [F1]");
                    earliest_miss.get_or_insert(slot);
                }
            }
        }

        if cursor_enabled {
            let next = super::batch_cursor::trace_cursor_after(
                &slots,
                batch_size as usize,
                synced,
                earliest_miss,
            );
            persist_cursor(&pool, chain_id, stored_cursor, next).await;
        }

        // F1: pace retries in real time (the anti-join has no cursor, so without
        // this the loop hot-spins the same failing batch under an RPC outage).
        if had_indeterminate {
            tokio::time::sleep(poll_interval).await;
        }
    }
}

/// Store the cursor when it moved. A failed write only means the next poll starts from the old
/// cursor (the anti-join skips what is traced), so it is logged and not retried.
async fn persist_cursor(pool: &PgPool, chain_id: i64, stored: i64, next: i64) {
    if next == stored {
        return;
    }
    if let Err(e) = sqlx::query(
        "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed, last_processed_at)
         VALUES ($1, 'batch_trace', $2, NOW())
         ON CONFLICT (chain_id, worker) DO UPDATE
             SET last_processed    = EXCLUDED.last_processed,
                 last_processed_at = NOW()",
    )
    .bind(chain_id)
    .bind(next)
    .execute(pool)
    .await
    {
        warn!(worker = "batch_trace", error = %e, "failed to persist batch_trace cursor");
    }
}

#[derive(Deserialize)]
struct GetTxResponse {
    result: Option<GetTxResult>,
}

#[derive(Deserialize)]
struct GetTxResult {
    meta: Option<GetTxMeta>,
}

#[derive(Deserialize)]
struct GetTxMeta {
    #[serde(rename = "logMessages")]
    log_messages: Option<Vec<String>>,
}

async fn fetch_log_messages(
    http: &reqwest::Client,
    url: &str,
    sig: &str,
) -> anyhow::Result<Option<Vec<String>>> {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTransaction",
        "params": [sig, {
            "encoding": "json",
            "commitment": "confirmed",
            "maxSupportedTransactionVersion": 1
        }]
    });

    let res: GetTxResponse = http
        .post(url)
        .json(&body)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    // result null/absent (pruned/unretrievable, or a JSON-RPC error body) → None,
    // so the caller never sentinels it. meta null → None (incomplete). Present →
    // Some(logs) (logMessages null → Some(empty), which the sentinel gate rejects). [E-N1]
    Ok(res
        .result
        .and_then(|r| r.meta)
        .map(|m| m.log_messages.unwrap_or_default()))
}

#[cfg(test)]
mod tests {
    use super::{TRACE_CANDIDATES_AFTER_SQL, TRACE_CANDIDATES_SQL};

    /// The query the worker ran before `batch_trace_cursor` existed: no cursor bind.
    #[test]
    fn original_candidate_query_is_unchanged_and_has_no_cursor() {
        let q = TRACE_CANDIDATES_SQL;
        assert!(q.contains("WHERE ets.chain_id = $1 AND bt.tx_hash IS NULL"), "{q}");
        assert!(q.contains("ORDER BY ets.slot_number ASC"), "{q}");
        assert!(q.contains("LIMIT $2"), "{q}");
        assert!(!q.contains("$3") && !q.contains("slot_number >"), "{q}");
    }

    /// The cursor query is the same anti-join, asked only for legs above the cursor, and it
    /// returns the slot the cursor follows.
    #[test]
    fn cursor_candidate_query_keysets_above_the_cursor_and_keeps_the_anti_join() {
        let q = TRACE_CANDIDATES_AFTER_SQL;
        assert!(q.contains("ets.slot_number > $2"), "must start above the cursor: {q}");
        assert!(q.contains("bt.tx_hash IS NULL"), "must still skip traced txs: {q}");
        assert!(q.contains("ORDER BY ets.slot_number ASC"), "{q}");
        assert!(q.contains("LIMIT $3"), "{q}");
        assert!(q.contains("SELECT ets.evm_tx_hash, ets.sol_signature, ets.slot_number"), "{q}");
    }
}

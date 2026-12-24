/// Cross-chain classification worker.
///
/// Classifies each EVM tx as Rhea | Remus | Romulus and writes to
/// `cross_chain_correlations`. Runs on an infinite poll loop advancing
/// the `enrich_cursors` row for worker='cross_chain'.
///
/// # Terminology
/// "CPI" / "invoke" here = a **real** Solana program invocation, i.e., a log
/// line of the form `Program <ID> invoke [<depth>]` produced by the Solana
/// runtime when `solana_program::invoke` / `invoke_signed` fires. Precompile
/// read shortcuts on Rome's `CpiProgram` precompile at `0xff..08`
/// (`account_info`, `account_data_at`, `account_u64_at`, `account_lamports`,
/// `pdas_batch_derive`) dispatch as `NonEvmCall::CrossStateEthCall` — they
/// make no Solana syscall and produce no `Program X invoke [N]` line, so they
/// have **no effect on classification**. Only `Invoke` / `Composed` paths
/// (`invoke`, `invoke_signed`, HelperProgram mutation methods, Withdraw)
/// influence the verdict here (`CrossStateEthCall` is NOT a Solana CPI; see the
/// precompile dispatch in `rome-evm` for the full table).
///
/// # Classification (depth-aware — Rhea / Remus / Romulus)
/// For every `sol_signature` linked to an EVM tx we fetch the Solana tx and
/// inspect **only the top-level (depth-1) programs** — the programs invoked
/// directly by the transaction's own instructions, parsed from the
/// `Program <ID> invoke [<N>]` log lines where `N` is the CPI depth. Inner CPIs
/// (depth ≥ 2) are deliberately ignored.
///
/// - **Rhea** — the default: 1 EVM RLP → 1 chain. Three routes in: (a) the
///   unsigned/synthetic lane (`solana_unsigned`) — a regular EVM tx, never
///   Romulus; (b) a proxy-relayed tx — its top-level set is just the rome-evm
///   program (the EVM leg) plus infra (`DEFAULT_INFRA` ∪ per-cluster rome-evm +
///   meta-hook IDs ∪ `extra_infra_programs`); (c) a signed SDK tx that composed
///   nothing beyond the execution prelude. **A cached wrapper's inner SPL
///   `transfer` CPI fires at depth ≥ 2 under rome-evm, so it does NOT flip the
///   tx to Romulus** — the key correctness property. (Before the depth-aware
///   fix this worker inspected *any* CPI depth and mislabeled single-chain DeFi
///   — Comet supply/withdraw, Uniswap swaps — as Romulus.)
/// - **Romulus** — a *signed* EVM RLP (`origination != solana_unsigned`)
///   self-submitted via the SDK, plus ≥ 1 additional *native* Solana
///   instruction: a top-level (depth-1) program that is neither infra nor the
///   rome-evm program — a genuinely-composed native leg the submitter added
///   beyond what the RLP needs to execute. (The ATA-create prelude is infra and
///   does not count.)
/// - **Remus** — ≥ 2 EVM RLP legs across ≥ 2 chains. **NOT produced here:** the
///   sister-chain legs live in other rollups' DBs and cannot be observed in
///   this single-chain enrich pass, so Remus stays structurally unproduced.
///   That is correct and expected (the UI hides the Remus tile). Detecting
///   Remus requires cross-chain / sister-rollup indexing — a separate concern.
///
/// # Auditability
/// When a tx is classified Romulus we log the exact set of top-level non-infra,
/// non-rome-evm programs that drove the decision (`flipping_programs`). Tune the
/// `extra_infra_programs` config key to suppress false positives specific to
/// your cluster.
use serde_json::json;
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use std::time::Duration;
use tracing::{debug, info, warn};

use super::hercules_source::{
    cap_plan_to_slots, cut_plan_to_held_slot, permanently_unavailable, stop_after_held_miss, HerculesBatch,
    HerculesSource, MissedSig,
};

const COMPUTE_BUDGET: &str = "ComputeBudget111111111111111111111111111111";
const SYSTEM_PROGRAM: &str = "11111111111111111111111111111111";
/// Associated Token Account program. A top-level `create` / `createIdempotent`
/// is the SDK/proxy **execution prelude** — it ensures a token account exists so
/// the RLP's SPL operation can land — NOT a composed native leg. The ATA program
/// only creates/manages token accounts (it never moves value), so it is
/// unambiguously prelude and belongs in the infra set. (SPL Token / Token-2022
/// are deliberately NOT infra: a top-level token *transfer* the submitter
/// composed is a plausible Romulus signal and must stay a flip.)
const ATA_PROGRAM: &str = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL";

/// Programs that are always rome infrastructure regardless of cluster. These
/// never represent user-intent cross-chain work:
/// * ComputeBudget, System — Solana runtime fixtures every tx sets up
/// * ATA — the token-account-setup prelude that accompanies SPL execution
/// * BPF / Native loaders — only involved in program deployment
/// * Sysvar — read-only runtime accounts (rarely shown as an invocation, but
///   including for safety).
const DEFAULT_INFRA: &[&str] = &[
    COMPUTE_BUDGET,
    SYSTEM_PROGRAM,
    ATA_PROGRAM,
    "BPFLoader1111111111111111111111111111111111",
    "BPFLoader2111111111111111111111111111111111",
    "BPFLoaderUpgradeab1e11111111111111111111111",
    "NativeLoader1111111111111111111111111111111",
    "Sysvar1111111111111111111111111111111111111",
];

/// Whether a correlation row carries anything a reader cannot already derive.
///
/// `Rhea` is the `COALESCE` default, an empty `solana_legs` is the default, and
/// no CPI target means there is nothing to label — such a row restates only
/// defaults plus data already held in `evm_tx` / `eth_block`. Both consumers
/// (`rome-via-api`'s `TX_SELECT` and the `cross_vm_seams` worker) read the table
/// through `COALESCE(ccc.rome_tx_type, 'Rhea')` and
/// `COALESCE(jsonb_array_length(ccc.solana_legs), 0)`, so for them an absent row
/// and a default row are the same value. (`cpi_detail_every_cpi` adds rows that are all defaults
/// but for the detail; `GET /cross-chain` lists them and `typeCounts.rhea` counts them.)
fn is_informative(rome_tx_type: &str, solana_legs_empty: bool, has_cpi_target: bool) -> bool {
    rome_tx_type != "Rhea" || !solana_legs_empty || has_cpi_target
}

const SOL_SIGS_PLAIN: &str = "SELECT sol_signature, instr_idx, FALSE FROM rome_via.evm_tx_sol_tx
     WHERE chain_id = $1 AND evm_tx_hash = $2";
const SOL_SIGS_SCOPED: &str = "SELECT ets.sol_signature, ets.instr_idx, EXISTS (
         SELECT 1 FROM rome_via.evm_tx_sol_tx o
         WHERE o.chain_id = ets.chain_id AND o.slot_number = ets.slot_number
           AND o.sol_signature = ets.sol_signature AND o.evm_tx_hash <> ets.evm_tx_hash)
     FROM rome_via.evm_tx_sol_tx ets WHERE ets.chain_id = $1 AND ets.evm_tx_hash = $2";

pub async fn run(
    pool: PgPool,
    chain_id: i64,
    solana_rpc_url: String,
    solana_cluster: String,
    rome_evm_program_id: String,
    meta_hook_program_id: String,
    extra_infra_programs: Vec<String>,
    program_labels: Vec<(String, String)>,
    cpi_plumbing_programs: Vec<String>,
    cpi_detail_enabled: bool,
    cpi_detail_every_cpi: bool,
    hercules: Option<HerculesSource>,
    skip_legless: bool,
    scope_shared_sol_tx: bool,
    poll_interval: Duration,
    batch_size: i64,
) -> anyhow::Result<()> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;

    let mut infra: HashSet<String> = DEFAULT_INFRA.iter().map(|s| s.to_string()).collect();
    // Keep a copy of the rome-evm program id: it is folded into `infra` (so a
    // top-level rome-evm instruction never counts as a native leg) AND passed
    // explicitly to `classify` so the rome-evm leg is excluded even if infra
    // tuning ever drops it. The rome-evm program at top level is the EVM leg,
    // not a composed native leg.
    let rome_evm_program_id = rome_evm_program_id;
    infra.insert(rome_evm_program_id.clone());
    infra.insert(meta_hook_program_id);
    infra.extend(extra_infra_programs);
    info!(
        worker = "cross_chain",
        infra_count = infra.len(),
        "infra program set built"
    );

    // Registry-projected CPI-target NAME map (program_id → label), built once.
    // NAME-ONLY: it supplies the human label for a captured target; it does NOT
    // gate capture — an uncurated target is still indexed (with a None label;
    // the frontend truncates the id). See `extract_cpi_target`.
    let program_labels: HashMap<String, String> = program_labels.into_iter().collect();
    // CPI-target plumbing skip-set: the universal token/system/compute/loader
    // programs that are never a meaningful CPI target. `infra` already carries
    // compute/system/ATA/loaders/rome-evm; `cpi_plumbing_programs` (registry-
    // projected: splToken/splToken2022/associatedToken/system/memo) adds the
    // token programs deliberately kept OUT of `infra` (a top-level SPL transfer
    // is a Romulus signal, but at depth ≥ 2 it is plumbing).
    let cpi_plumbing: HashSet<String> =
        infra.iter().cloned().chain(cpi_plumbing_programs).collect();
    info!(
        worker = "cross_chain",
        program_label_count = program_labels.len(),
        cpi_plumbing_count = cpi_plumbing.len(),
        "CPI program-label name map + plumbing skip-set built"
    );

    // F6/E-N7: bounded cursor hold-back across polls when an RPC read or DB
    // write misses.
    let mut hold = super::rpc_verdict::HoldState::clear();
    const MAX_HOLD: u32 = 30;

    loop {
        let cursor: i64 = sqlx::query_scalar(
            "SELECT COALESCE(last_processed, 0)
             FROM rome_via.enrich_cursors
             WHERE chain_id = $1 AND worker = 'cross_chain'",
        )
        .bind(chain_id)
        .fetch_optional(&pool)
        .await?
        .unwrap_or(0);

        // origination drives the Rhea/Romulus gate (see `classify`): the
        // unsigned/synthetic lane is never Romulus. LEFT JOIN evm_tx +
        // COALESCE('ecdsa') mirrors the API's derivation (txs.rs) — a missing
        // evm_tx row defaults to 'ecdsa' (Romulus-capable), the conservative
        // non-masking default.
        let rows: Vec<(String, i64, Option<i64>, Option<f64>, String)> = sqlx::query_as(
            r#"
            SELECT ebt.tx_hash, ebt.slot_number, eb.params_number, eb.params_block_timestamp::FLOAT8,
                   COALESCE(et.origination, 'ecdsa') AS origination
            FROM rome_via.eth_block_txs ebt
            JOIN rome_via.eth_block eb
                ON eb.slot_number = ebt.slot_number
                AND eb.slot_block_idx = ebt.slot_block_idx
                AND eb.chain_id = ebt.chain_id
            LEFT JOIN rome_via.evm_tx et
                ON et.tx_hash = ebt.tx_hash
                AND et.chain_id = ebt.chain_id
            WHERE ebt.chain_id = $1 AND ebt.slot_number > $2
            ORDER BY ebt.slot_number ASC, ebt.tx_idx ASC
            LIMIT $3
            "#,
        )
        .bind(chain_id)
        .bind(cursor)
        .bind(batch_size)
        .fetch_all(&pool)
        .await
        .unwrap_or_default();

        if rows.is_empty() {
            tokio::time::sleep(poll_interval).await;
            continue;
        }

        // E-C1: defer the (possibly LIMIT-cut) top slot so a full batch never
        // skips a boundary slot's tail. Fetch query unchanged; only what we
        // process + persist changes.
        let slots: Vec<i64> = rows.iter().map(|r| r.1).collect();
        let mut plan = super::batch_cursor::plan_batch(&slots, batch_size as usize);
        if plan.giant_slot {
            warn!(worker = "cross_chain", slot = slots[0],
                  "single slot fills an entire batch; tail beyond batch_size cannot be deferred (unexpected on one-block-per-slot chains)");
        }

        // `[features] cross_chain_tx_from_hercules`: read this batch's Solana txs from
        // the stored blocks in the Hercules database. One Via query gives the Solana
        // slot of every signature, the batch is cut so it needs at most
        // `max_slots` distinct slots, and ONE Hercules query reads them. Off: this
        // block does nothing and every tx comes from the RPC.
        let mut herc: Option<HerculesBatch> = None;
        let mut sig_slots: HashMap<String, i64> = HashMap::new();
        if let Some(source) = &hercules {
            // A poll restarting at a held cursor reads only the held slot's blocks.
            plan = cut_plan_to_held_slot(plan, &slots, hold.streak > 0 && cursor == hold.cursor);
            let tx_hashes: Vec<String> = rows[..plan.process_count].iter().map(|r| r.0.clone()).collect();
            match load_sig_slots(&pool, chain_id, tx_hashes).await {
                Ok(by_tx) => {
                    let needs: Vec<Vec<i64>> = rows[..plan.process_count]
                        .iter()
                        .map(|r| by_tx.get(&r.0).map(|v| v.iter().map(|(_, s)| *s).collect()).unwrap_or_default())
                        .collect();
                    plan = cap_plan_to_slots(plan, &slots, &needs, source.max_slots());
                    for row in &rows[..plan.process_count] {
                        for (sig, slot) in by_tx.get(&row.0).into_iter().flatten() {
                            sig_slots.insert(sig.clone(), *slot);
                        }
                    }
                    herc = source.read_batch(&sig_slots).await;
                }
                Err(e) => warn!(worker = "cross_chain", error = %e,
                                "signature slot lookup failed — reading this batch from the RPC"),
            }
        }
        // `[features] cross_chain_skip_legless`: how far via-sync has copied
        // `evm_tx_sol_tx`, read once per poll. Off: never read, no query is added.
        // A failed read is "unknown", which defers like today.
        let legs_synced_to: Option<i64> = if skip_legless {
            load_legs_synced_to(&pool, chain_id)
                .await
                .map_err(|e| warn!(worker = "cross_chain", error = %e,
                                   "evm_tx_sol_tx sync cursor read failed — deferring leg-less txs"))
                .ok()
                .flatten()
        } else {
            None
        };
        let mut skipped_legless = 0u32;
        let mut every_cpi_rows = 0u32;
        let mut every_cpi_bytes = 0usize;
        // Lazily read once per poll, only for a row whose misses might be permanent.
        let mut first_available: Option<i64> = None;
        let mut first_available_read = false;
        let mut skipped_unavailable = 0u32;

        let mut earliest_miss: Option<(i64, super::rpc_verdict::MissKind)> = None;

        for (tx_hash, slot_number, block_number, ts_epoch, origination) in &rows[..plan.process_count] {
            // Hercules on: a miss is held, so later slots come back next poll anyway.
            // Stop at the first held miss instead of reading the rest of the batch
            // again. Rows of the miss's own slot are still processed.
            if stop_after_held_miss(hercules.is_some(), earliest_miss.map(|(slot, _)| slot), *slot_number) {
                break;
            }
            // `[features] scope_shared_sol_tx`: also the row's `instr_idx` and whether
            // another EVM tx has a row for the same Solana tx. Off: no extra column work.
            let sol_sigs: Vec<(String, i32, bool)> = match sqlx::query_as(
                if scope_shared_sol_tx { SOL_SIGS_SCOPED } else { SOL_SIGS_PLAIN },
            )
            .bind(chain_id)
            .bind(tx_hash)
            .fetch_all(&pool)
            .await
            {
                Ok(v) => v,
                Err(e) => {
                    warn!(%tx_hash, error = %e, "evm_tx_sol_tx lookup failed — deferring tx");
                    if earliest_miss.is_none() {
                        earliest_miss = Some((*slot_number, super::rpc_verdict::db_miss_kind(&e)));
                    }
                    continue;
                }
            };
            // F6/SEV-1: sol_sigs legitimately empty means the settlement leg
            // hasn't been mirrored into evm_tx_sol_tx yet (sync lag), NOT "no
            // Solana legs exist" — grounding confirmed 0 permanent zero-leg
            // txs. Defer as transient rather than classifying (and persisting)
            // from data known to be incomplete.
            //
            // `cross_chain_skip_legless`: since Hercules keeps ONE leg per Solana tx
            // (UNIQUE(slot_number, sol_signature)), a second EVM tx of the same
            // Solana tx has none, ever. Once via-sync has copied this tx's slot the
            // lag explanation no longer holds, so the tx is skipped with no verdict
            // and the cursor moves on. Above the sync cursor, or switch off: defer.
            if sol_sigs.is_empty() {
                if legless_is_permanent(skip_legless, legs_synced_to, *slot_number) {
                    skipped_legless += 1;
                    debug!(tx_hash, slot = *slot_number, legs_synced_to = ?legs_synced_to,
                           "no Solana leg and its slot is synced — skipped, cursor not held");
                    continue;
                }
                if earliest_miss.is_none() {
                    earliest_miss = Some((*slot_number, super::rpc_verdict::MissKind::Transient));
                }
                continue;
            }

            // Union the TOP-LEVEL (depth-1) program sets across every sol_sig.
            // Multi-sig txs (DoTxIterative / Holder / Batch) span several
            // sol_signatures; a native leg composed in any of them counts.
            // Inner CPIs (depth ≥ 2 — e.g. a cached wrapper's SPL transfer
            // under rome-evm) are excluded by `fetch_tx_programs`.
            let mut top_level: HashSet<String> = HashSet::new();
            let mut cpi_target: Option<CpiTarget> = None;
            // `[features] cpi_detail_enabled`: the call tree + token movements of the
            // same sol_sig the CPI target came from. Always None when the switch is off.
            let mut cpi_detail: Option<serde_json::Value> = None;
            let mut row_missed = false;
            let mut row_transient = false;
            let mut terminal_misses: Vec<MissedSig> = Vec::new();
            for (sig, instr_idx, shared) in &sol_sigs {
                // A shared Solana tx is read through this row's own instruction only.
                let scope = super::cpi_detail::row_scope(scope_shared_sol_tx, *shared, *instr_idx);
                // The stored Hercules block first (switch on); the RPC for whatever it
                // did not give. With the switch off `herc` is None: the RPC only.
                let from_hercules = analyze_from_hercules_with(
                    herc.as_ref(),
                    sig,
                    &program_labels,
                    &cpi_plumbing,
                    cpi_detail_enabled,
                    cpi_detail_every_cpi,
                    scope,
                );
                let fetched = match from_hercules {
                    Some(found) => Ok(Some(found)),
                    None => {
                        fetch_tx_programs(
                            &http,
                            &solana_rpc_url,
                            &program_labels,
                            &cpi_plumbing,
                            cpi_detail_enabled,
                            cpi_detail_every_cpi,
                            scope,
                            sig,
                        )
                        .await
                    }
                };
                match fetched {
                    Ok(Some((progs, target, detail))) => {
                        top_level.extend(progs);
                        // First CPI target across the tx's sol_sigs wins (a
                        // multi-sig iterative tx CPIs from one of its legs).
                        // A target-less detail (`cpi_detail_every_cpi`) is kept until a leg has a target.
                        if cpi_target.is_none() && (target.is_some() || cpi_detail.is_none()) {
                            cpi_target = target;
                            cpi_detail = detail;
                        }
                    }
                    // E-N7/F4: Ok(None) = pruned / null / meta-absent / truncated =
                    // a TERMINAL miss (won't resolve) — defer, no verdict written.
                    Ok(None) => {
                        debug!(sig, "sol tx not retrievable/truncated — deferring tx");
                        row_missed = true;
                        terminal_misses.push(MissedSig {
                            slot: sig_slots.get(sig).copied(),
                            absent_in_hercules: herc.as_ref().is_some_and(|h| h.absent.contains(sig)),
                        });
                    }
                    // E-N7/F2: transport Err = TRANSIENT miss (recovers) — hold the
                    // row indefinitely; a recovered leg may reveal a native instr.
                    Err(e) => {
                        warn!(sig, error = %e, "RPC getTransaction failed — deferring tx");
                        row_missed = true;
                        row_transient = true;
                    }
                }
            }
            // Hercules on: a tx that no source can ever return (not in Hercules, below
            // the RPC node's first available block) is skipped with no verdict, as the
            // MAX_HOLD give-up does, instead of holding the cursor 30 polls for it. A
            // transient error, an unreadable Hercules block, or a slot the RPC still
            // has keeps today's hold.
            if row_missed && !row_transient && hercules.is_some() {
                if !first_available_read {
                    first_available_read = true;
                    first_available = super::rpc_verdict::fetch_first_available_block(&http, &solana_rpc_url)
                        .await
                        .map_err(|e| warn!(worker = "cross_chain", error = %e, "getFirstAvailableBlock failed — holding"))
                        .ok();
                }
                if permanently_unavailable(&terminal_misses, first_available) {
                    skipped_unavailable += 1;
                    debug!(tx_hash, slot = *slot_number, "no source can return this tx — skipped, cursor not held");
                    continue;
                }
            }
            if row_missed {
                // rows are slot-ascending, so the first miss is the earliest. A row
                // with ANY transient component is held indefinitely; a purely
                // terminal row is given up on after MAX_HOLD.
                if earliest_miss.is_none() {
                    let kind = if row_transient {
                        super::rpc_verdict::MissKind::Transient
                    } else {
                        super::rpc_verdict::MissKind::Terminal
                    };
                    earliest_miss = Some((*slot_number, kind));
                }
                continue;
            }

            let (rome_tx_type, flipping) =
                classify(&top_level, &infra, &rome_evm_program_id, origination);
            if rome_tx_type == "Romulus" {
                info!(
                    tx_hash,
                    flipping_programs = ?flipping,
                    "classified as Romulus (top-level native instruction)"
                );
            }

            // F2 — real leg counts.
            //
            // `solana_legs` = the composed *native* Solana legs. By the model
            // contract these are empty for Rhea/Remus and present only for
            // Romulus (a Solana tx carrying a top-level native instruction next
            // to the EVM leg). We emit the carrying sol_signatures only when a
            // native leg was actually observed; a Rhea wrapper's settlement
            // sigs are NOT composed native legs and are left out.
            let solana_legs: Vec<serde_json::Value> = if rome_tx_type == "Romulus" {
                sol_sigs
                    .iter()
                    .map(|(sig, ..)| json!({ "solChain": solana_cluster, "solSignature": sig }))
                    .collect()
            } else {
                Vec::new()
            };
            let solana_legs_is_empty = solana_legs.is_empty();
            // `evm_legs` = the EVM DoTx leg we observe for this tx on THIS
            // chain. We deliberately do NOT fabricate cross-chain Remus legs:
            // sister-rollup legs live in other rollups' DBs and are not visible
            // in this single-chain pass. One honest leg is the right answer.
            let evm_legs = json!([{
                "chainId": chain_id,
                "blockNumber": block_number,
                "txHash": tx_hash,
            }]);
            let ts: Option<chrono::DateTime<chrono::Utc>> =
                ts_epoch.and_then(|e| chrono::DateTime::from_timestamp(e as i64, 0));
            let block_number_val = block_number.unwrap_or(0);

            // Only persist a row that says something. An ordinary EVM tx yields
            // `rome_tx_type = 'Rhea'` (the COALESCE default), empty `solana_legs`,
            // and no CPI target — a row whose every field restates either the
            // default or data already in `evm_tx` / `eth_block`. Both consumers
            // read it as `COALESCE(ccc.rome_tx_type, 'Rhea')` +
            // `COALESCE(jsonb_array_length(ccc.solana_legs), 0)`, so an absent row
            // and a default row are already indistinguishable to them.
            //
            // Forward-only: existing rows are left alone. The informative case is
            // still UPSERTed, and the uninformative case runs as a bare UPDATE so
            // a reclassify pass can still downgrade a stale label — an UPDATE that
            // matches nothing is an index probe, not a write.
            // A detail without a labelled target (`cpi_detail_every_cpi`) needs its row too.
            let detail_only = cpi_detail_every_cpi && cpi_target.is_none() && cpi_detail.is_some();
            if detail_only {
                every_cpi_rows += 1;
                every_cpi_bytes += cpi_detail.as_ref().map_or(0, |d| d.to_string().len());
            }
            let informative = is_informative(
                rome_tx_type,
                solana_legs_is_empty,
                cpi_target.is_some() || detail_only,
            );

            let result = if informative {
                sqlx::query(
                    r#"
                INSERT INTO rome_via.cross_chain_correlations
                    (chain_id, tx_hash, rome_tx_type, evm_legs, solana_legs, block_number, timestamp,
                     cpi_program, cpi_program_label, cpi_instruction)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                ON CONFLICT (chain_id, tx_hash)
                DO UPDATE SET
                    rome_tx_type      = EXCLUDED.rome_tx_type,
                    evm_legs          = EXCLUDED.evm_legs,
                    solana_legs       = EXCLUDED.solana_legs,
                    block_number      = EXCLUDED.block_number,
                    timestamp         = EXCLUDED.timestamp,
                    cpi_program       = EXCLUDED.cpi_program,
                    cpi_program_label = EXCLUDED.cpi_program_label,
                    cpi_instruction   = EXCLUDED.cpi_instruction
                "#,
                )
            } else {
                sqlx::query(
                    r#"
                UPDATE rome_via.cross_chain_correlations SET
                    rome_tx_type      = $3,
                    evm_legs          = $4,
                    solana_legs       = $5,
                    block_number      = $6,
                    timestamp         = $7,
                    cpi_program       = $8,
                    cpi_program_label = $9,
                    cpi_instruction   = $10
                WHERE chain_id = $1 AND tx_hash = $2
                "#,
                )
            }
            .bind(chain_id)
            .bind(tx_hash)
            .bind(rome_tx_type)
            .bind(&evm_legs)
            .bind(serde_json::Value::Array(solana_legs))
            .bind(block_number_val)
            .bind(ts)
            .bind(cpi_target.as_ref().map(|t| t.program.clone()))
            .bind(cpi_target.as_ref().and_then(|t| t.label.clone()))
            .bind(cpi_target.as_ref().and_then(|t| t.instruction.clone()))
            .execute(&pool)
            .await;

            // The detail goes in its own UPDATE after the row write so the existing
            // statements stay as they are; it runs only with the switch on and a
            // detail to store, and a failed write holds the cursor like any other.
            let result = match (result, cpi_detail.as_ref()) {
                (Ok(_), Some(detail)) if cpi_detail_enabled => sqlx::query(
                    "UPDATE rome_via.cross_chain_correlations SET cpi_detail = $3
                     WHERE chain_id = $1 AND tx_hash = $2",
                )
                .bind(chain_id)
                .bind(tx_hash)
                .bind(detail)
                .execute(&pool)
                .await,
                (result, _) => result,
            };

            match result {
                Ok(_) => debug!(tx_hash, rome_tx_type, "classified tx"),
                Err(e) => {
                    warn!(tx_hash, error = %e, "cross_chain write failed");
                    if earliest_miss.is_none() {
                        earliest_miss = Some((*slot_number, super::rpc_verdict::db_miss_kind(&e)));
                    }
                }
            }
        }

        if every_cpi_rows > 0 {
            info!(worker = "cross_chain", every_cpi_rows, every_cpi_bytes,
                  "cpi_detail_every_cpi: rows stored for txs with no labelled CPI target (rows, JSON bytes)");
        }
        if skipped_legless > 0 {
            info!(worker = "cross_chain", skipped_legless, legs_synced_to = ?legs_synced_to,
                  "skipped txs with no Solana leg in a slot via-sync has already copied; cursor not held");
        }
        if skipped_unavailable > 0 {
            info!(worker = "cross_chain", skipped_unavailable, first_available = ?first_available,
                  "skipped txs below the RPC history that Hercules does not hold; cursor not held");
        }

        // F6/E-N7: don't commit past an RPC miss OR a swallowed DB write. Hold
        // the cursor just below the earliest miss so that slot re-processes
        // next poll. A TERMINAL miss (pruned tx / constraint violation) is
        // given up on after MAX_HOLD polls — advance past ONLY that stuck slot
        // so one dead row can't wedge the worker; a TRANSIENT miss (transport
        // Err / non-constraint DB error) is held indefinitely (a total outage
        // stalls, visible as a stale cursor, rather than force-bleeding lost
        // rows).
        let outcome =
            super::rpc_verdict::valve_persist_cursor(plan.new_cursor, earliest_miss, hold, MAX_HOLD);
        hold = outcome.hold;
        if outcome.gave_up {
            warn!(worker = "cross_chain",
                "terminal miss unresolved for MAX_HOLD polls; advancing past stuck slot [F6]");
        }
        let persist_cursor = outcome.persist;

        sqlx::query(
            r#"
            INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed, last_processed_at)
            VALUES ($1, 'cross_chain', $2, NOW())
            ON CONFLICT (chain_id, worker)
            DO UPDATE SET last_processed = EXCLUDED.last_processed,
                          last_processed_at = EXCLUDED.last_processed_at
            "#,
        )
        .bind(chain_id)
        .bind(persist_cursor)
        .execute(&pool)
        .await?;

        tracing::debug!(
            worker = "cross_chain",
            processed = rows.len(),
            new_cursor = persist_cursor,
            "batch done"
        );

        // E-N7: pace retries in real time on any miss (loop otherwise only sleeps
        // when the batch is empty; without this a fast-failing RPC hot-spins and
        // burns MAX_HOLD in seconds). [E-N7 F2]
        if earliest_miss.is_some() {
            tokio::time::sleep(poll_interval).await;
        }
    }
}

/// The stored-block half of reading one signature: the Hercules result for `sig`
/// run through the same `analyze_response` as an RPC result. `None` when there is
/// no Hercules batch (switch off, or the read failed), the signature was not
/// found, or the stored copy is not usable (no logs, truncated logs); the caller
/// then asks the RPC.
#[cfg(test)]
fn analyze_from_hercules(
    herc: Option<&HerculesBatch>,
    sig: &str,
    program_labels: &HashMap<String, String>,
    plumbing: &HashSet<String>,
    cpi_detail_enabled: bool,
    scope: Option<i32>,
) -> Option<FetchedTx> {
    analyze_from_hercules_with(herc, sig, program_labels, plumbing, cpi_detail_enabled, false, scope)
}

fn analyze_from_hercules_with(
    herc: Option<&HerculesBatch>,
    sig: &str,
    program_labels: &HashMap<String, String>,
    plumbing: &HashSet<String>,
    cpi_detail_enabled: bool,
    every_cpi: bool,
    scope: Option<i32>,
) -> Option<FetchedTx> {
    let result = herc?.results.get(sig)?;
    analyze_response_with(Some(result), sig, program_labels, plumbing, cpi_detail_enabled, every_cpi, scope)
}

/// The Solana slot of every signature of `tx_hashes`, grouped by EVM tx. One
/// query for the whole batch (Via database only).
async fn load_sig_slots(
    pool: &PgPool,
    chain_id: i64,
    tx_hashes: Vec<String>,
) -> Result<HashMap<String, Vec<(String, i64)>>, sqlx::Error> {
    let found: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT evm_tx_hash, sol_signature, slot_number FROM rome_via.evm_tx_sol_tx
         WHERE chain_id = $1 AND evm_tx_hash = ANY($2)",
    )
    .bind(chain_id)
    .bind(tx_hashes)
    .fetch_all(pool)
    .await?;
    let mut by_tx: HashMap<String, Vec<(String, i64)>> = HashMap::new();
    for (tx_hash, sig, slot) in found {
        by_tx.entry(tx_hash).or_default().push((sig, slot));
    }
    Ok(by_tx)
}

/// The slot via-sync has copied `evm_tx_sol_tx` up to (`sync_cursors`), or `None`
/// when it has recorded none. One cheap primary-key read.
async fn load_legs_synced_to(pool: &PgPool, chain_id: i64) -> Result<Option<i64>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT last_synced_slot FROM rome_via.sync_cursors
         WHERE chain_id = $1 AND table_name = 'evm_tx_sol_tx'",
    )
    .bind(chain_id)
    .fetch_optional(pool)
    .await
}

/// `[features] cross_chain_skip_legless`: whether a tx with no `evm_tx_sol_tx`
/// row will never get one. True only with the switch on, a known sync cursor,
/// and the tx's slot at or below it (via-sync copies whole slots, so a leg that
/// exists for that slot is already there). Everything else is sync lag: defer.
fn legless_is_permanent(enabled: bool, legs_synced_to: Option<i64>, slot: i64) -> bool {
    enabled && legs_synced_to.is_some_and(|synced| slot <= synced)
}

/// Parse a single Solana log line of the form `Program <ID> invoke [<N>]`,
/// returning `(program_id, depth)`. The Solana runtime prints this line every
/// time `solana_program::invoke` / `invoke_signed` fires; `N` is the CPI
/// invocation depth (1 = a top-level instruction in the tx, ≥ 2 = an inner
/// CPI under a parent program). Returns `None` for any other log line
/// (`Program <ID> success`, `Program log: …`, `Program data: …`, etc.).
fn parse_invoke_line(line: &str) -> Option<(String, u32)> {
    let rest = line.strip_prefix("Program ")?;
    let idx = rest.find(" invoke [")?;
    let program = rest[..idx].to_string();
    let after = &rest[idx + " invoke [".len()..];
    let close = after.find(']')?;
    let depth: u32 = after[..close].parse().ok()?;
    Some((program, depth))
}

/// From a Solana tx's log lines, return the set of **top-level (depth-1)**
/// program IDs — the programs invoked directly by the transaction's own
/// instructions, NOT inner CPIs.
///
/// This is the classification-relevant distinction: a cached-wrapper
/// `.transfer` CPIs to SPL Token / ATA / System *inside* EVM execution, i.e.
/// at depth ≥ 2 under the rome-evm program. Those inner programs appear in the
/// log stream but are NOT top-level, so they must not flip a single-chain DeFi
/// tx to Romulus. Only a genuinely-composed *native* instruction shows up at
/// depth 1 next to the rome-evm leg.
fn top_level_programs(log_lines: &[&str]) -> HashSet<String> {
    let mut top = HashSet::new();
    for line in log_lines {
        if let Some((program, depth)) = parse_invoke_line(line) {
            if depth == 1 {
                top.insert(program);
            }
        }
    }
    top
}

/// A CPI target captured from a settling Solana tx's logs: the depth ≥ 2 program
/// a Rome tx invoked via the `CpiProgram` precompile (`0xff..08`), plus its
/// human label (registry-curated, when available) and instruction name.
#[derive(Debug, Clone, PartialEq)]
struct CpiTarget {
    /// base58 program id of the depth ≥ 2 inner program (always set).
    program: String,
    /// registry-curated label (e.g. "mangoV4") when the program is curated;
    /// `None` for an uncurated target — the frontend then renders a truncated
    /// id. The registry only NAMES the target; it does not gate capture.
    label: Option<String>,
    /// the program's Anchor `Program log: Instruction: <Name>` line, when emitted.
    instruction: Option<String>,
}

/// Extract the CPI target from a Solana tx's ordered log lines: the FIRST
/// depth ≥ 2 program that is NOT universal plumbing. `plumbing` is the runtime
/// skip-set (token / system / ATA / memo / compute / loaders — sourced from the
/// registry, not hardcoded). That program is the CPI target **regardless of
/// whether it is named**: an uncurated target is still captured with
/// `label: None` and the frontend renders a truncated id, so a real CPI is
/// always indexed straight from the tx. `program_labels` only supplies the human
/// name. A cached wrapper's inner SPL transfer (depth-2 = SPL Token) is plumbing
/// → skipped, so there is no per-token-transfer noise.
///
/// The instruction name (if any) is the program's own Anchor `Program log:
/// Instruction: <Name>` line, emitted before the program makes any deeper CPI.
/// We stop scanning at the next `invoke [`/`success` line so a child program's
/// instruction is never mis-attributed (a non-Anchor target yields `None`).
///
/// Returns `None` when no non-plumbing depth ≥ 2 program is present.
fn extract_cpi_target(
    log_lines: &[&str],
    program_labels: &HashMap<String, String>,
    plumbing: &HashSet<String>,
) -> Option<CpiTarget> {
    for (i, line) in log_lines.iter().enumerate() {
        let Some((program, depth)) = parse_invoke_line(line) else {
            continue;
        };
        if depth < 2 || plumbing.contains(&program) {
            continue;
        }
        // First real (non-plumbing) depth ≥ 2 program = the CPI target. Capture
        // it whether or not it is named — the registry name is optional.
        let mut instruction = None;
        for next in &log_lines[i + 1..] {
            if next.contains(" invoke [") || next.ends_with(" success") {
                break;
            }
            if let Some(name) = next.strip_prefix("Program log: Instruction: ") {
                instruction = Some(name.to_string());
                break;
            }
        }
        return Some(CpiTarget {
            program: program.clone(),
            label: program_labels.get(&program).cloned(),
            instruction,
        });
    }
    None
}

/// What `fetch_tx_programs` returns for one settling Solana tx: the depth-1
/// program set, the CPI target, and (switch on) the stored CPI detail JSON.
type FetchedTx = (HashSet<String>, Option<CpiTarget>, Option<serde_json::Value>);

/// Fetch a Solana tx and return the set of **top-level (depth-1)** program IDs
/// invoked by the tx's own instructions. Inner CPIs (depth ≥ 2 — e.g. a
/// cached wrapper's SPL `transfer` under rome-evm) are intentionally excluded;
/// see `top_level_programs`. Read-shortcut selectors that dispatch as
/// `CrossStateEthCall` produce no invoke line at all and are therefore never
/// returned; see the module-level terminology note.
async fn fetch_tx_programs(
    http: &reqwest::Client,
    rpc_url: &str,
    program_labels: &HashMap<String, String>,
    plumbing: &HashSet<String>,
    cpi_detail_enabled: bool,
    every_cpi: bool,
    scope: Option<i32>,
    sig: &str,
) -> anyhow::Result<Option<FetchedTx>> {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTransaction",
        "params": [sig, {
            "commitment": "confirmed",
            "maxSupportedTransactionVersion": 1,
        }],
    });
    let resp: serde_json::Value = http
        .post(rpc_url)
        .json(&body)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok(analyze_response_with(
        resp.get("result"),
        sig,
        program_labels,
        plumbing,
        cpi_detail_enabled,
        every_cpi,
        scope,
    ))
}

/// Pure half of `fetch_tx_programs`: read one `getTransaction` `result` into the
/// depth-1 program set, the CPI target and (switch on) the CPI detail. `None` =
/// not reliably retrievable (null / meta-absent / truncated logs).
///
/// `scope` = `Some(instr_idx)` for a row of a Solana tx other EVM txs share
/// (`[features] scope_shared_sol_tx`): the CPI target and detail come from that
/// instruction's own lines only, with no token movements; the depth-1 program set stays
/// the whole tx's. When the lines do not line up there is no target and no detail.
#[cfg(test)]
fn analyze_response(
    result: Option<&serde_json::Value>,
    sig: &str,
    program_labels: &HashMap<String, String>,
    plumbing: &HashSet<String>,
    cpi_detail_enabled: bool,
    scope: Option<i32>,
) -> Option<FetchedTx> {
    analyze_response_with(result, sig, program_labels, plumbing, cpi_detail_enabled, false, scope)
}

/// `analyze_response`, and with `every_cpi` (`[features] cpi_detail_every_cpi`) a detail for a tx
/// that has no labelled CPI target but still calls another program: the tree is then rooted at
/// the first depth >= 2 call of any program (plumbing included). With a target, or `every_cpi`
/// off, the result is exactly `analyze_response`'s.
#[allow(clippy::too_many_arguments)]
fn analyze_response_with(
    result: Option<&serde_json::Value>,
    sig: &str,
    program_labels: &HashMap<String, String>,
    plumbing: &HashSet<String>,
    cpi_detail_enabled: bool,
    every_cpi: bool,
    scope: Option<i32>,
) -> Option<FetchedTx> {
    let result = result?;
    if result.is_null() {
        return None;
    }
    let empty = Vec::new();
    let logs = result
        .get("meta")
        .and_then(|m| m.get("logMessages"))
        .and_then(|l| l.as_array())
        .unwrap_or(&empty);
    let lines: Vec<&str> = logs.iter().filter_map(|e| e.as_str()).collect();
    // E-N7/F4: no log lines means `meta` was absent (meta:null) — we cannot
    // classify. Treat as not-reliably-retrievable (None) so the caller
    // defers, matching batch_trace's fetch and the E-N1 sentinel gate.
    if lines.is_empty() {
        return None;
    }
    // E-N7: truncated logs are incomplete — a depth-1 native program could sit
    // beyond the cut. Treat truncation as "not reliably retrievable" (None)
    // so the caller defers the tx rather than misclassifying from partial logs.
    if lines.iter().any(|l| l.contains("Log truncated")) {
        return None;
    }
    let own = match scope {
        None => None,
        Some(instr_idx) => match super::cpi_detail::own_log_range(result, &lines, instr_idx) {
            Some(range) => Some(range),
            None => {
                warn!(sig, instr_idx, "shared Solana tx: instruction log lines do not line up — no CPI target or detail");
                return Some((top_level_programs(&lines), None, None));
            }
        },
    };
    let target = extract_cpi_target(own.as_ref().map_or(&lines[..], |r| &lines[r.clone()]), program_labels, plumbing);
    // Built from the response already in hand: no extra RPC call.
    let detail = if cpi_detail_enabled && target.is_some() {
        super::cpi_detail::build_cpi_detail_in(sig, result, &lines, program_labels, plumbing, own)
            .and_then(|d| serde_json::to_value(d).ok())
    } else if cpi_detail_enabled && every_cpi {
        super::cpi_detail::build_cpi_detail_in(sig, result, &lines, program_labels, &HashSet::new(), own)
            .and_then(|d| serde_json::to_value(d).ok())
    } else {
        None
    };
    Some((top_level_programs(&lines), target, detail))
}

/// Classify a tx from its set of **top-level (depth-1)** invoked programs.
///
/// Rule (operator's canonical taxonomy — submission-path driven):
/// * **Romulus** IFF `origination != "solana_unsigned"` AND ≥ 1 top-level
///   program is neither infra nor the rome-evm program — a genuinely-composed
///   *native* Solana leg the submitter added beyond what the RLP needs to
///   execute (the signed-RLP, SDK-self-submitted path).
/// * otherwise → **Rhea** (the default — 1 EVM RLP → 1 chain). Routes in:
///   the unsigned/synthetic lane (gated to Rhea up front); proxy-relayed (no
///   instruction beyond the execution prelude → no flip, by construction); and
///   a cached wrapper's inner SPL CPI at depth ≥ 2, absent from `top_level`
///   (the depth-aware fix for the prior any-depth bug).
///
/// **Remus is NOT produced here.** Remus = ≥ 2 EVM RLP legs across ≥ 2 chains;
/// the sister-chain legs live in *other* rollups' DBs and cannot be observed in
/// this single-chain enrich pass, so Remus stays structurally unproduced. That
/// is correct and expected (the UI hides the Remus tile). Detecting Remus
/// requires cross-chain / sister-rollup indexing — a separate concern.
///
/// `origination` IS an input (operator's rule): the unsigned/synthetic lane
/// (`solana_unsigned`) is a regular EVM tx, gated to Rhea up front — never
/// Romulus. The token-account-setup prelude (ATA `createIdempotent`) lives in
/// `infra` (see `ATA_PROGRAM`), so it is not mistaken for a composed native leg.
///
/// Returns the classification plus the sorted list of non-infra, non-rome-evm
/// top-level programs that drove a Romulus verdict (empty for Rhea). The list
/// lets operators audit false-positive Romulus calls and tune
/// `extra_infra_programs`.
pub fn classify(
    top_level: &HashSet<String>,
    infra: &HashSet<String>,
    rome_evm_program_id: &str,
    origination: &str,
) -> (&'static str, Vec<String>) {
    // Origination gate (operator's taxonomy): the unsigned/synthetic lane
    // (`solana_unsigned` — DoTxUnsigned, `from` is a synthetic address) is a
    // *regular* single-chain EVM tx and is NEVER Romulus, regardless of any
    // top-level program. Romulus is exclusively the signed-RLP, SDK-self-
    // submitted path (`ecdsa` today; the signed `solana_ed25519` lane later —
    // both stay Romulus-capable). Proxy-relayed txs also can't be Romulus, but
    // that holds *by construction*: the proxy composes nothing beyond the
    // execution prelude, so they never carry a flip.
    if origination == "solana_unsigned" {
        return ("Rhea", Vec::new());
    }
    let mut flipping: Vec<String> = top_level
        .iter()
        .filter(|p| !infra.contains(*p) && p.as_str() != rome_evm_program_id)
        .cloned()
        .collect();
    if flipping.is_empty() {
        ("Rhea", Vec::new())
    } else {
        flipping.sort();
        ("Romulus", flipping)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── Test fixtures ────────────────────────────────────────────────────────
    // Stand-in canonical program ids (real-looking base58, not load-bearing).
    const ROME_EVM: &str = "RPTWwELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf";
    const META_HOOK: &str = "MetaHk1111111111111111111111111111111111111";
    const SPL_TOKEN: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
    // ATA_PROGRAM is now a module-level const (folded into DEFAULT_INFRA) and is
    // in scope here via `use super::*`.

    /// Infra set as `run` builds it: DEFAULT_INFRA ∪ {rome-evm, meta-hook}.
    fn infra_set() -> HashSet<String> {
        let mut s: HashSet<String> = DEFAULT_INFRA.iter().map(|x| x.to_string()).collect();
        s.insert(ROME_EVM.to_string());
        s.insert(META_HOOK.to_string());
        s
    }

    fn set(items: &[&str]) -> HashSet<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    // ── classify(): depth-aware top-level rule ───────────────────────────────

    /// A plain single-chain EVM tx: top-level is just rome-evm + ComputeBudget
    /// (both infra) → Rhea. Origination is irrelevant.
    #[test]
    fn classify_rhea_single_evm_leg() {
        let top_level = set(&[ROME_EVM, COMPUTE_BUDGET]);
        let (kind, flipping) = classify(&top_level, &infra_set(), ROME_EVM, "ecdsa");
        assert_eq!(kind, "Rhea");
        assert!(flipping.is_empty());
    }

    /// THE BUG / REGRESSION LOCK: a cached-wrapper `.transfer` CPIs to SPL
    /// Token + ATA + System *inside* EVM execution (depth ≥ 2 under rome-evm).
    /// Those inner programs must NOT appear in the TOP-LEVEL set, so the tx is
    /// Rhea — NOT Romulus. We model the input the way the depth-aware
    /// `fetch_tx_programs` produces it: only the depth-1 program(s) are present.
    #[test]
    fn classify_rhea_wrapper_inner_spl_is_not_romulus() {
        // top-level = {rome-evm} only. SPL/ATA/System were invoked at depth ≥ 2
        // and are therefore absent from this set by construction.
        let top_level = set(&[ROME_EVM, COMPUTE_BUDGET]);
        let (kind, flipping) = classify(&top_level, &infra_set(), ROME_EVM, "ecdsa");
        assert_eq!(
            kind, "Rhea",
            "wrapper inner-CPI to SPL Token must stay Rhea — inner programs are not top-level"
        );
        assert!(flipping.is_empty());
    }

    /// A genuinely-composed native leg: SPL Token invoked at TOP LEVEL (depth 1)
    /// alongside the rome-evm leg → Romulus.
    #[test]
    fn classify_romulus_composed_native_toplevel() {
        let top_level = set(&[ROME_EVM, COMPUTE_BUDGET, SPL_TOKEN]);
        let (kind, flipping) = classify(&top_level, &infra_set(), ROME_EVM, "ecdsa");
        assert_eq!(kind, "Romulus");
        assert_eq!(flipping, vec![SPL_TOKEN.to_string()]);
    }

    /// REGRESSION LOCK (ATA prelude): a top-level ATA `createIdempotent` is the
    /// SDK/proxy execution *prelude* — it ensures the `transfer_spl` destination
    /// ATA exists so the RLP can execute — NOT a composed native leg. It must
    /// stay Rhea. Before this fix the ATA program was absent from DEFAULT_INFRA,
    /// so a top-level ATA-create flipped single-chain SPL flows to Romulus (the
    /// lone false-positive on Hadrian). The ATA program only creates/manages
    /// token accounts (never moves value), so it is unambiguously prelude.
    #[test]
    fn classify_ata_prelude_is_rhea() {
        let top_level = set(&[ROME_EVM, COMPUTE_BUDGET, ATA_PROGRAM]);
        let (kind, flipping) = classify(&top_level, &infra_set(), ROME_EVM, "ecdsa");
        assert_eq!(
            kind, "Rhea",
            "top-level ATA createIdempotent is execution prelude, not a composed native leg"
        );
        assert!(flipping.is_empty());
    }

    /// ORIGINATION GATE — the unsigned/synthetic lane (`solana_unsigned`,
    /// DoTxUnsigned) is a *regular* EVM tx and is NEVER Romulus, even with a
    /// non-infra program at the top level. Operator's rule: Romulus is
    /// exclusively the signed-RLP, SDK-self-submitted path. The same top-level
    /// set on the ecdsa lane IS Romulus — proving the gate, not the program set,
    /// is what suppresses it.
    #[test]
    fn classify_solana_unsigned_is_never_romulus() {
        let top_level = set(&[ROME_EVM, COMPUTE_BUDGET, SPL_TOKEN]);
        let (kind, flipping) = classify(&top_level, &infra_set(), ROME_EVM, "solana_unsigned");
        assert_eq!(
            kind, "Rhea",
            "solana_unsigned (synthetic lane) is a regular EVM tx — never Romulus"
        );
        assert!(flipping.is_empty());
        let (kind_ecdsa, _) = classify(&top_level, &infra_set(), ROME_EVM, "ecdsa");
        assert_eq!(kind_ecdsa, "Romulus", "same set on the ecdsa lane → Romulus");
    }

    /// The signed `solana_ed25519` lane (future) stays Romulus-capable — the
    /// gate excludes only `solana_unsigned`, not every Solana-origin tx.
    #[test]
    fn classify_solana_ed25519_stays_romulus_capable() {
        let top_level = set(&[ROME_EVM, COMPUTE_BUDGET, SPL_TOKEN]);
        let (kind, _) = classify(&top_level, &infra_set(), ROME_EVM, "solana_ed25519");
        assert_eq!(kind, "Romulus", "signed ed25519 lane + composed leg → Romulus");
    }

    /// rome-evm at top level is excluded even if it is NOT in the infra set —
    /// the explicit `rome_evm_program_id` arg guards against that.
    #[test]
    fn classify_rome_evm_excluded_even_if_not_in_infra() {
        let infra: HashSet<String> = DEFAULT_INFRA.iter().map(|x| x.to_string()).collect();
        let top_level = set(&[ROME_EVM, COMPUTE_BUDGET]);
        let (kind, flipping) = classify(&top_level, &infra, ROME_EVM, "ecdsa");
        assert_eq!(kind, "Rhea");
        assert!(flipping.is_empty());
    }

    #[test]
    fn classify_rhea_for_empty_program_set() {
        let top_level: HashSet<String> = HashSet::new();
        let (kind, flipping) = classify(&top_level, &infra_set(), ROME_EVM, "ecdsa");
        assert_eq!(kind, "Rhea");
        assert!(flipping.is_empty());
    }

    #[test]
    fn classify_romulus_reports_sorted_flipping_programs() {
        let top_level = set(&[
            "Zprogram1111111111111111111111111111111111",
            "Aprogram1111111111111111111111111111111111",
            ROME_EVM,
        ]);
        let (kind, flipping) = classify(&top_level, &infra_set(), ROME_EVM, "ecdsa");
        assert_eq!(kind, "Romulus");
        assert_eq!(flipping[0], "Aprogram1111111111111111111111111111111111");
        assert_eq!(flipping[1], "Zprogram1111111111111111111111111111111111");
    }

    // ── parse_invoke_line(): depth parsing ───────────────────────────────────

    #[test]
    fn parse_invoke_line_extracts_program_and_depth() {
        assert_eq!(
            parse_invoke_line(&format!("Program {ROME_EVM} invoke [1]")),
            Some((ROME_EVM.to_string(), 1))
        );
        assert_eq!(
            parse_invoke_line(&format!("Program {SPL_TOKEN} invoke [2]")),
            Some((SPL_TOKEN.to_string(), 2))
        );
    }

    #[test]
    fn parse_invoke_line_ignores_non_invoke_lines() {
        assert_eq!(parse_invoke_line("Program log: hello"), None);
        assert_eq!(
            parse_invoke_line(&format!("Program {ROME_EVM} success")),
            None
        );
        assert_eq!(parse_invoke_line("Program data: AbCd"), None);
    }

    // ── top_level_programs(): depth-1 bucketing ──────────────────────────────

    /// The wrapper transfer log shape: rome-evm at depth 1, SPL Token + ATA at
    /// depth 2 (inner CPIs). Only rome-evm (depth 1) is returned.
    #[test]
    fn top_level_programs_keeps_only_depth_one() {
        let logs = vec![
            format!("Program {COMPUTE_BUDGET} invoke [1]"),
            format!("Program {COMPUTE_BUDGET} success"),
            format!("Program {ROME_EVM} invoke [1]"),
            format!("Program {SPL_TOKEN} invoke [2]"),
            "Program log: Instruction: Transfer".to_string(),
            format!("Program {SPL_TOKEN} success"),
            format!("Program {ATA_PROGRAM} invoke [2]"),
            format!("Program {ATA_PROGRAM} success"),
            format!("Program {ROME_EVM} success"),
        ];
        let lines: Vec<&str> = logs.iter().map(|s| s.as_str()).collect();
        let top = top_level_programs(&lines);
        assert!(top.contains(ROME_EVM), "rome-evm is depth 1");
        assert!(top.contains(COMPUTE_BUDGET), "ComputeBudget is depth 1");
        assert!(
            !top.contains(SPL_TOKEN),
            "SPL Token is depth 2 (inner CPI under rome-evm) — must be excluded"
        );
        assert!(
            !top.contains(ATA_PROGRAM),
            "ATA program is depth 2 — must be excluded"
        );
        assert_eq!(top.len(), 2);
    }

    /// A composed native leg: SPL Token invoked at depth 1 directly → kept.
    #[test]
    fn top_level_programs_keeps_composed_native_depth_one() {
        let logs = vec![
            format!("Program {ROME_EVM} invoke [1]"),
            format!("Program {ROME_EVM} success"),
            format!("Program {SPL_TOKEN} invoke [1]"),
            format!("Program {SPL_TOKEN} success"),
        ];
        let lines: Vec<&str> = logs.iter().map(|s| s.as_str()).collect();
        let top = top_level_programs(&lines);
        assert!(top.contains(ROME_EVM));
        assert!(top.contains(SPL_TOKEN), "SPL Token at depth 1 is a composed native leg");
        assert_eq!(top.len(), 2);
    }

    /// End-to-end on the structural facts: wrapper-transfer log → top-level set
    /// → classify → Rhea. The inner SPL CPI never flips the verdict.
    #[test]
    fn wrapper_transfer_logs_classify_as_rhea() {
        let logs = vec![
            format!("Program {COMPUTE_BUDGET} invoke [1]"),
            format!("Program {COMPUTE_BUDGET} success"),
            format!("Program {ROME_EVM} invoke [1]"),
            format!("Program {SPL_TOKEN} invoke [2]"),
            format!("Program {SPL_TOKEN} success"),
            format!("Program {ROME_EVM} success"),
        ];
        let lines: Vec<&str> = logs.iter().map(|s| s.as_str()).collect();
        let top = top_level_programs(&lines);
        let (kind, flipping) = classify(&top, &infra_set(), ROME_EVM, "ecdsa");
        assert_eq!(kind, "Rhea");
        assert!(flipping.is_empty());
    }

    // ── extract_cpi_target(): always index the depth≥2 CPI target from the tx ──
    // The CPI target is the FIRST depth≥2 program that is NOT universal plumbing
    // (SPL Token / Token-2022 / ATA / System / Memo / compute / loaders — the
    // runtime skip-set, sourced from the registry, NOT the name map). The
    // registry name map only supplies the human LABEL: an uncurated target is
    // STILL captured (label None → the frontend truncates the id). A cached
    // wrapper's inner SPL transfer (depth-2 = SPL Token) is plumbing → skipped,
    // so there's no per-token-transfer noise. Synthetic ids; none are real.
    const MANGO: &str = "MangoTestProg11111111111111111111111111111111";
    const UNCURATED: &str = "UncuratedDexTestPrg11111111111111111111111111";

    fn labels(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }
    /// The universal-plumbing skip-set the worker builds at runtime — the
    /// token/system/compute programs that are never a meaningful CPI target.
    fn plumbing() -> HashSet<String> {
        [SPL_TOKEN, COMPUTE_BUDGET, SYSTEM_PROGRAM, ATA_PROGRAM]
            .iter()
            .map(|s| s.to_string())
            .collect()
    }

    /// THE FALLBACK (regression lock): an UNCURATED, non-plumbing depth-2 program
    /// is STILL captured — the registry only NAMES it, it does not gate capture.
    /// label None → the frontend renders a truncated id ("CPI → Eo7W…UaB · Swap").
    #[test]
    fn cpi_target_captures_uncurated_target_with_no_label() {
        let logs = vec![
            format!("Program {ROME_EVM} invoke [1]"),
            format!("Program {UNCURATED} invoke [2]"),
            "Program log: Instruction: Swap".to_string(),
            format!("Program {SPL_TOKEN} invoke [3]"),
            format!("Program {SPL_TOKEN} success"),
            format!("Program {UNCURATED} success"),
            format!("Program {ROME_EVM} success"),
        ];
        let lines: Vec<&str> = logs.iter().map(|s| s.as_str()).collect();
        // EMPTY name map — nothing curated. Must STILL capture the target.
        let t = extract_cpi_target(&lines, &HashMap::new(), &plumbing())
            .expect("uncurated target must STILL be captured — registry only names it");
        assert_eq!(t.program, UNCURATED);
        assert_eq!(t.label, None, "no registry name → None; the frontend truncates the id");
        assert_eq!(t.instruction.as_deref(), Some("Swap"));
    }

    #[test]
    fn cpi_target_uses_registry_label_when_curated() {
        let logs = vec![
            format!("Program {COMPUTE_BUDGET} invoke [1]"),
            format!("Program {ROME_EVM} invoke [1]"),
            format!("Program {MANGO} invoke [2]"),
            "Program log: Instruction: PlaceOrder".to_string(),
            format!("Program {SPL_TOKEN} invoke [3]"),
            format!("Program {SPL_TOKEN} success"),
            format!("Program {MANGO} success"),
            format!("Program {ROME_EVM} success"),
        ];
        let lines: Vec<&str> = logs.iter().map(|s| s.as_str()).collect();
        let t = extract_cpi_target(&lines, &labels(&[(MANGO, "mangoV4")]), &plumbing())
            .expect("mango target");
        assert_eq!(t.program, MANGO);
        assert_eq!(t.label.as_deref(), Some("mangoV4"));
        assert_eq!(t.instruction.as_deref(), Some("PlaceOrder"));
    }

    #[test]
    fn cpi_target_skips_plumbing_then_picks_real_target() {
        // A token approve (SPL Token = plumbing) at depth-2 BEFORE the real
        // target is skipped; the real (even uncurated) program wins.
        let logs = vec![
            format!("Program {ROME_EVM} invoke [1]"),
            format!("Program {SPL_TOKEN} invoke [2]"),
            "Program log: Instruction: Approve".to_string(),
            format!("Program {SPL_TOKEN} success"),
            format!("Program {UNCURATED} invoke [2]"),
            "Program log: Instruction: Swap".to_string(),
            format!("Program {UNCURATED} success"),
            format!("Program {ROME_EVM} success"),
        ];
        let lines: Vec<&str> = logs.iter().map(|s| s.as_str()).collect();
        let t = extract_cpi_target(&lines, &HashMap::new(), &plumbing()).expect("real target");
        assert_eq!(t.program, UNCURATED);
        assert_eq!(t.instruction.as_deref(), Some("Swap"));
    }

    #[test]
    fn cpi_target_none_for_plumbing_only_transfer() {
        // Pure cached-wrapper SPL transfer: SPL Token at depth-2 = plumbing → no row.
        let logs = vec![
            format!("Program {ROME_EVM} invoke [1]"),
            format!("Program {SPL_TOKEN} invoke [2]"),
            "Program log: Instruction: Transfer".to_string(),
            format!("Program {SPL_TOKEN} success"),
            format!("Program {ROME_EVM} success"),
        ];
        let lines: Vec<&str> = logs.iter().map(|s| s.as_str()).collect();
        assert!(extract_cpi_target(&lines, &HashMap::new(), &plumbing()).is_none());
    }

    #[test]
    fn cpi_target_instruction_none_when_no_anchor_log() {
        // Non-Anchor target (no "Instruction:" line) → captured, instruction None.
        // Must NOT borrow a child program's instruction.
        let logs = vec![
            format!("Program {ROME_EVM} invoke [1]"),
            format!("Program {UNCURATED} invoke [2]"),
            format!("Program {SPL_TOKEN} invoke [3]"),
            "Program log: Instruction: Transfer".to_string(),
            format!("Program {SPL_TOKEN} success"),
            format!("Program {UNCURATED} success"),
            format!("Program {ROME_EVM} success"),
        ];
        let lines: Vec<&str> = logs.iter().map(|s| s.as_str()).collect();
        let t = extract_cpi_target(&lines, &HashMap::new(), &plumbing()).expect("target");
        assert_eq!(t.program, UNCURATED);
        assert_eq!(t.instruction, None, "must not borrow the inner SPL Transfer log");
    }

    #[test]
    fn cpi_target_none_when_depth1_only() {
        let logs = vec![
            format!("Program {ROME_EVM} invoke [1]"),
            format!("Program {ROME_EVM} success"),
        ];
        let lines: Vec<&str> = logs.iter().map(|s| s.as_str()).collect();
        assert!(
            extract_cpi_target(&lines, &HashMap::new(), &plumbing()).is_none(),
            "no depth≥2 → none"
        );
    }

    const KLEND: &str = "KLend2g3cP87fffoy8q1mQqGKjrxjC8boSyAYavgmjD";

    // ── analyze_response(): the cpi_detail switch ────────────────────────────

    fn kamino_fixture() -> (String, serde_json::Value) {
        let v: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/cpi_detail/kamino_deposit.json"
        ))
        .unwrap();
        (v["signature"].as_str().unwrap().to_string(), v["response"]["result"].clone())
    }

    #[test]
    fn switch_off_changes_nothing_and_stores_no_detail() {
        let (sig, result) = kamino_fixture();
        let pl = plumbing();
        let labels = labels(&[(KLEND, "kaminoLend")]);
        let off = analyze_response(Some(&result), &sig, &labels, &pl, false, None).expect("off");
        let on = analyze_response(Some(&result), &sig, &labels, &pl, true, None).expect("on");
        assert!(off.2.is_none());
        // The program set and the CPI target are identical either way.
        assert_eq!(off.0, on.0);
        assert_eq!(off.1, on.1);
        assert_eq!(off.1.as_ref().unwrap().instruction.as_deref(), Some("DepositReserveLiquidity"));
    }

    #[test]
    fn switch_on_stores_detail_only_with_a_cpi_target() {
        let (sig, result) = kamino_fixture();
        let on = analyze_response(Some(&result), &sig, &HashMap::new(), &plumbing(), true, None).unwrap();
        let detail = on.2.expect("detail for a CPI tx");
        assert_eq!(detail["solSignature"], sig);
        assert_eq!(detail["version"], 1);
        // A tx whose only depth >= 2 calls are plumbing has no target → no detail.
        let plain = serde_json::json!({
            "meta": {"logMessages": [
                "Program RPTWwELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf invoke [1]",
                "Program TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb invoke [2]",
                "Program TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb success",
                "Program RPTWwELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf success"
            ]}
        });
        let r = analyze_response(Some(&plain), "s", &HashMap::new(), &plumbing(), true, None).unwrap();
        assert!(r.1.is_none() && r.2.is_none());
    }

    /// `cpi_detail_every_cpi`: a tx whose only calls are plumbing gets a detail, a tx with a
    /// labelled target gets exactly today's, a tx with no CPI at all gets none, and off is today's.
    #[test]
    fn every_cpi_stores_a_detail_for_plumbing_only_txs_and_changes_nothing_else() {
        let rome = "RPTWwELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf";
        let plain = serde_json::json!({"meta": {"logMessages": [
            format!("Program {rome} invoke [1]"),
            format!("Program {SPL_TOKEN} invoke [2]"),
            "Program log: Instruction: TransferChecked",
            format!("Program {SPL_TOKEN} success"),
            format!("Program {SPL_TOKEN} invoke [2]"),
            format!("Program {SPL_TOKEN} success"),
            format!("Program {rome} success"),
        ]}});
        let pl = plumbing();
        let none = HashMap::new();
        let off = analyze_response_with(Some(&plain), "s", &none, &pl, true, false, None).unwrap();
        assert!(off.1.is_none() && off.2.is_none(), "off: as today");
        assert_eq!(off, analyze_response(Some(&plain), "s", &none, &pl, true, None).unwrap());
        let on = analyze_response_with(Some(&plain), "s", &none, &pl, true, true, None).unwrap();
        assert!(on.1.is_none(), "still no labelled target");
        let detail = on.2.expect("a detail for a plumbing-only CPI tx");
        assert_eq!(detail["calls"].as_array().unwrap().len(), 3, "the Rome call and its two SPL calls");
        assert_eq!(detail["calls"][1]["label"], "Token-2022");
        assert_eq!(detail["calls"][1]["instruction"], "TransferChecked");
        // The switch needs cpi_detail_enabled.
        let gated = analyze_response_with(Some(&plain), "s", &none, &pl, false, true, None).unwrap();
        assert!(gated.2.is_none());
        // No CPI at all: nothing to show.
        let flat = serde_json::json!({"meta": {"logMessages": [format!("Program {rome} invoke [1]"), format!("Program {rome} success")]}});
        assert!(analyze_response_with(Some(&flat), "s", &none, &pl, true, true, None).unwrap().2.is_none());
        // A tx with a labelled target: the same result with the switch on or off.
        let (sig, result) = kamino_fixture();
        let a = analyze_response_with(Some(&result), &sig, &none, &pl, true, false, None).unwrap();
        let b = analyze_response_with(Some(&result), &sig, &none, &pl, true, true, None).unwrap();
        assert_eq!(a, b);
    }

    #[test]
    fn unretrievable_responses_still_defer() {
        let pl = plumbing();
        let none = HashMap::new();
        assert!(analyze_response(None, "s", &none, &pl, true, None).is_none());
        assert!(analyze_response(Some(&serde_json::Value::Null), "s", &none, &pl, true, None).is_none());
        let truncated = serde_json::json!({"meta": {"logMessages": ["Log truncated"]}});
        assert!(analyze_response(Some(&truncated), "s", &none, &pl, true, None).is_none());
    }

    #[test]
    fn ordinary_evm_tx_is_not_worth_a_row() {
        // The 99% case: default type, no legs, no CPI target. Every field would
        // restate a default, and both readers COALESCE an absent row to exactly
        // these values.
        assert!(!is_informative("Rhea", true, false));
    }

    #[test]
    fn anything_beyond_the_defaults_earns_a_row() {
        assert!(is_informative("Romulus", true, false), "non-default type");
        assert!(is_informative("Rhea", false, false), "carries solana legs");
        assert!(is_informative("Rhea", true, true), "carries a CPI target");
        assert!(
            is_informative("Romulus", false, true),
            "all three signals at once"
        );
    }

    // ── Hercules stored blocks (`cross_chain_tx_from_hercules`) ──────────────
    //
    // A real Hadrian block (slot 521562437) as stored by Hercules, and the
    // `getTransaction` result the RPC gave for each of its 14 signatures.

    const STORED_BLOCK: &str = include_str!("../../tests/fixtures/hercules/block_521562437.json");
    const RPC_RESULTS: &str = include_str!("../../tests/fixtures/hercules/rpc_results_521562437.json");
    const CPI_SIG: &str =
        "4wnjqPnji4gwqgQKMGedCKJsh5ZPfYMuQh7C2eFgJx3Ndeymv6WrD5uL3FsQBXmazwVS7fio4wW1HX6nGdAzHJo5";
    const STORED_SLOT: i64 = 521562437;

    fn rpc_results() -> HashMap<String, serde_json::Value> {
        serde_json::from_str(RPC_RESULTS).unwrap()
    }

    /// What `read_batch` builds from the row Hercules returns for the block.
    fn hercules_batch() -> HerculesBatch {
        let wanted: HashMap<String, i64> = rpc_results().keys().map(|s| (s.clone(), STORED_SLOT)).collect();
        super::super::hercules_source::classify_rows(
            &wanted,
            &[STORED_SLOT],
            vec![(STORED_SLOT, Some(STORED_BLOCK.as_bytes().to_vec()))],
        )
    }

    /// THE equality: for every signature of the block, the verdict inputs the
    /// worker derives from the stored block (depth-1 programs, CPI target, CPI
    /// detail) equal what it derives from the RPC result of the same signature,
    /// with the CPI-detail switch off and on.
    #[test]
    fn a_stored_block_gives_the_same_result_as_the_rpc() {
        let pl = plumbing();
        let labels: HashMap<String, String> = HashMap::new();
        let batch = hercules_batch();
        assert_eq!(batch.results.len(), 14);
        let mut with_logs = 0;
        let mut with_target = 0;
        for cpi_detail in [false, true] {
            for (sig, rpc) in rpc_results() {
                let from_rpc = analyze_response(Some(&rpc), &sig, &labels, &pl, cpi_detail, None);
                let from_stored = analyze_from_hercules(Some(&batch), &sig, &labels, &pl, cpi_detail, None);
                assert_eq!(from_stored, from_rpc, "{sig} (cpi_detail={cpi_detail})");
                if cpi_detail {
                    with_logs += from_rpc.is_some() as u32;
                    with_target += from_rpc.as_ref().is_some_and(|f| f.1.is_some()) as u32;
                }
            }
        }
        assert!(with_logs >= 10, "the fixture must exercise real logs, got {with_logs}");
        assert!(with_target >= 1, "the fixture must include a CPI target");
    }

    /// The CPI-detail transaction of that block: the call tree and the token
    /// movements come out of the stored block exactly as from the RPC.
    #[test]
    fn the_cpi_detail_tx_matches_in_full() {
        let pl = plumbing();
        let labels: HashMap<String, String> = HashMap::new();
        let batch = hercules_batch();
        let rpc = rpc_results();
        let want = analyze_response(Some(&rpc[CPI_SIG]), CPI_SIG, &labels, &pl, true, None).expect("rpc result");
        let got = analyze_from_hercules(Some(&batch), CPI_SIG, &labels, &pl, true, None).expect("stored result");
        assert!(want.1.is_some(), "the tx carries a CPI target");
        let detail = want.2.clone().expect("the tx carries CPI detail");
        assert!(!detail["calls"].as_array().unwrap().is_empty());
        assert!(!detail["tokenMovements"].as_array().unwrap().is_empty());
        assert_eq!(got, want);
    }

    /// Hercules off, read failed, signature not found or stored copy unusable:
    /// nothing comes from Hercules and the caller asks the RPC.
    #[test]
    fn without_a_usable_stored_copy_the_rpc_is_asked() {
        let pl = plumbing();
        let labels: HashMap<String, String> = HashMap::new();
        // Switch off / read failed: no batch at all.
        assert!(analyze_from_hercules(None, CPI_SIG, &labels, &pl, true, None).is_none());
        // Read ok, signature absent or never judged.
        let mut batch = hercules_batch();
        batch.results.remove(CPI_SIG);
        batch.absent.insert(CPI_SIG.to_string());
        assert!(analyze_from_hercules(Some(&batch), CPI_SIG, &labels, &pl, true, None).is_none());
        assert!(analyze_from_hercules(Some(&HerculesBatch::default()), CPI_SIG, &labels, &pl, true, None).is_none());
        // A stored copy with truncated logs is not trusted: ask the RPC, as today.
        let mut batch = hercules_batch();
        let stored = batch.results.get_mut(CPI_SIG).unwrap();
        stored["meta"]["logMessages"] = serde_json::json!(["Program x invoke [1]", "Log truncated"]);
        assert!(analyze_from_hercules(Some(&batch), CPI_SIG, &labels, &pl, true, None).is_none());
        // A stored copy with no meta is not trusted either.
        let mut batch = hercules_batch();
        batch.results.get_mut(CPI_SIG).unwrap()["meta"] = serde_json::Value::Null;
        assert!(analyze_from_hercules(Some(&batch), CPI_SIG, &labels, &pl, true, None).is_none());
    }

    // ── cross_chain_skip_legless ─────────────────────────────────────────────

    /// The cursor `run` persists for one leg-less tx at `slot` in a batch whose
    /// plan cursor is `plan_cursor`, mirroring the loop: a permanent leg-less tx
    /// sets no miss, any other zero-leg tx sets a Transient miss at its slot.
    fn persisted_cursor_for_legless_tx(
        enabled: bool,
        legs_synced_to: Option<i64>,
        slot: i64,
        plan_cursor: i64,
    ) -> i64 {
        let miss = (!legless_is_permanent(enabled, legs_synced_to, slot))
            .then_some((slot, super::super::rpc_verdict::MissKind::Transient));
        super::super::rpc_verdict::valve_persist_cursor(
            plan_cursor,
            miss,
            super::super::rpc_verdict::HoldState::clear(),
            30,
        )
        .persist
    }

    /// Switch on, tx's slot at or below the sync cursor: permanent, the cursor
    /// advances to the plan cursor (it must not be held forever).
    #[test]
    fn legless_tx_below_the_sync_cursor_advances_the_cursor_with_the_switch_on() {
        assert!(legless_is_permanent(true, Some(521_575_700), 521_575_579));
        assert!(legless_is_permanent(true, Some(521_575_579), 521_575_579), "at the cursor counts");
        assert_eq!(
            persisted_cursor_for_legless_tx(true, Some(521_575_700), 521_575_579, 521_575_600),
            521_575_600
        );
    }

    /// Switch off: today's behaviour exactly, whatever the sync cursor says.
    #[test]
    fn legless_tx_is_deferred_with_the_switch_off() {
        assert!(!legless_is_permanent(false, Some(521_575_700), 521_575_579));
        assert!(!legless_is_permanent(false, None, 521_575_579));
        assert_eq!(
            persisted_cursor_for_legless_tx(false, Some(521_575_700), 521_575_579, 521_575_600),
            521_575_578,
            "cursor held just below the leg-less tx's slot"
        );
    }

    /// Switch on, but the tx's slot is above the sync cursor (real sync lag), or
    /// the cursor is unknown: still deferred.
    #[test]
    fn legless_tx_above_the_sync_cursor_or_with_no_cursor_is_deferred_with_the_switch_on() {
        assert!(!legless_is_permanent(true, Some(521_575_578), 521_575_579));
        assert!(!legless_is_permanent(true, None, 521_575_579));
        assert_eq!(
            persisted_cursor_for_legless_tx(true, Some(521_575_578), 521_575_579, 521_575_600),
            521_575_578
        );
        assert_eq!(persisted_cursor_for_legless_tx(true, None, 521_575_579, 521_575_600), 521_575_578);
    }

    // ── scope_shared_sol_tx ──────────────────────────────────────────────────

    /// Solana tx S: EVM tx A (top-level instruction 0) CPIs to X, EVM tx B (instruction 1) to Y.
    const SHARED_LOGS: [&str; 10] = [
        "Program Rome1 invoke [1]",
        "Program X1 invoke [2]",
        "Program log: Instruction: SwapA",
        "Program X1 success",
        "Program Rome1 success",
        "Program Rome1 invoke [1]",
        "Program Y1 invoke [2]",
        "Program log: Instruction: SwapB",
        "Program Y1 success",
        "Program Rome1 success",
    ];

    fn scope_plumbing() -> HashSet<String> {
        ["Rome1".to_string()].into()
    }

    fn shared_tx(logs: &[&str]) -> serde_json::Value {
        let mut tx = super::super::cpi_detail::test_tx(
            &["Rome1", "X1", "Y1"],
            &[0, 0],
            &[(0, &[(1, 2)]), (1, &[(2, 2)])],
            logs,
        );
        let bal = |amount: &str| json!([{"accountIndex": 1, "mint": "M", "owner": "o", "uiTokenAmount": {"amount": amount, "decimals": 6}}]);
        tx["meta"]["preTokenBalances"] = bal("5");
        tx["meta"]["postTokenBalances"] = bal("9");
        tx
    }

    fn analyzed(tx: &serde_json::Value, scope: Option<i32>) -> Option<FetchedTx> {
        analyze_response(Some(tx), "S", &HashMap::new(), &scope_plumbing(), true, scope)
    }

    fn target_of(r: &FetchedTx) -> Option<(&str, Option<&str>)> {
        r.1.as_ref().map(|t| (t.program.as_str(), t.instruction.as_deref()))
    }

    #[test]
    fn shared_rows_get_their_own_target_and_detail() {
        let tx = shared_tx(&SHARED_LOGS);
        let a = analyzed(&tx, Some(0)).unwrap();
        let b = analyzed(&tx, Some(1)).unwrap();
        assert_eq!(target_of(&a), Some(("X1", Some("SwapA"))));
        assert_eq!(target_of(&b), Some(("Y1", Some("SwapB"))));
        for (r, program) in [(&a, "X1"), (&b, "Y1")] {
            let detail = r.2.as_ref().expect("detail");
            let calls: Vec<&str> = detail["calls"].as_array().unwrap().iter().map(|c| c["program"].as_str().unwrap()).collect();
            assert_eq!(calls, vec!["Rome1", program]);
            assert_eq!(detail["tokenMovements"], json!([]), "balances cover the whole tx");
            // The Rhea/Romulus input stays the whole tx's.
            assert_eq!(r.0, set(&["Rome1"]));
        }
    }

    #[test]
    fn unscoped_is_todays_output() {
        // Switch off, or a Solana tx nobody shares: no scope, the whole tx for every row.
        let tx = shared_tx(&SHARED_LOGS);
        let whole = analyzed(&tx, None).unwrap();
        assert_eq!(target_of(&whole), Some(("X1", Some("SwapA"))));
        assert_eq!(whole.2.as_ref().unwrap()["tokenMovements"].as_array().unwrap().len(), 1);
        assert_eq!(whole.2.as_ref().unwrap()["calls"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn misaligned_log_gives_no_target_and_no_detail() {
        // The log's first top-level invoke names another program than instruction 0.
        let mut logs = SHARED_LOGS.to_vec();
        logs[0] = "Program Z9 invoke [1]";
        let tx = shared_tx(&logs);
        let r = analyzed(&tx, Some(0)).unwrap();
        assert!(r.1.is_none() && r.2.is_none());
        assert!(r.0.contains("Rome1"), "the whole-tx program set is unchanged");
    }

    #[test]
    fn a_cpid_call_is_scoped_by_its_inner_position() {
        let logs = [
            "Program R invoke [1]",
            "Program Rome1 invoke [2]",
            "Program X1 invoke [3]",
            "Program X1 success",
            "Program Rome1 success",
            "Program Rome1 invoke [2]",
            "Program Y1 invoke [3]",
            "Program Y1 success",
            "Program Rome1 success",
            "Program R success",
        ];
        let inner: &[(usize, u32)] = &[(1, 2), (2, 3), (1, 2), (3, 3)];
        let tx = super::super::cpi_detail::test_tx(&["R", "Rome1", "X1", "Y1"], &[0], &[(0, inner)], &logs);
        let base = 1 << 20;
        let b = analyzed(&tx, Some(base + 2)).unwrap();
        assert_eq!(target_of(&b), Some(("Y1", None)));
        assert_eq!(target_of(&analyzed(&tx, Some(base)).unwrap()), Some(("X1", None)));
        assert_eq!(target_of(&analyzed(&tx, None).unwrap()), Some(("X1", None)));
        let calls = b.2.unwrap()["calls"].as_array().unwrap().len();
        assert_eq!(calls, 2);
    }
}

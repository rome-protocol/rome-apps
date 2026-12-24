use anyhow::anyhow;
use clap::Parser;
use rome_obs::Otel;
use rome_via_classify::redact::redact_text;
use sqlx::postgres::PgPoolOptions;
use std::time::Duration;
use tokio::signal::unix::{signal, SignalKind};
use tokio_util::sync::CancellationToken;

use rome_via_enrich::cli::Cli;
use rome_via_enrich::config::ViaEnrichConfig;
use rome_via_enrich::server::start_health_server;
use rome_via_enrich::supervisor::supervise;
use rome_via_enrich::workers::{background_index, address_stats, address_txs, address_txs_history, arena_apps, proxy_names, batch_trace, contract_creation, contract_labels, contract_verification, creations_index, addresses_keyset_index, cross_chain, event_decoder, cross_vm_seams, factory_creations, factory_tokens, gate_events, holders, hook_executions, hercules_source::HerculesSource, hook_metadata, hooks_registry, meta_hook_indexer, metadata, method_decoder, search_indexer, sanity, solgate_bridge, solgate_pair_detail, throughput_record, verified_labels};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenv::dotenv().ok();

    Otel::init_from_env("rome-via-enrich").map_err(|e| anyhow!(e.to_string()))?;

    let cli = Cli::parse();
    let config_path = cli.get_config_path()?;
    let cfg = ViaEnrichConfig::load(&config_path).await?;

    // ── One-shot maintenance subcommand ────────────────────────────────────────
    //
    // `rome-via-enrich maintenance <op>` runs a bounded offline op then exits.
    // It must short-circuit here — BEFORE migrations, the health server, or any
    // worker spawn below — so it never behaves like (or interferes with) the
    // daemon. It opens its own small pool rather than reusing the daemon's,
    // since it needs no supervision and exits as soon as the op completes. The
    // no-subcommand path (`cli.command == None`) falls through unchanged.
    if let Some(rome_via_enrich::cli::Command::Maintenance { op }) = &cli.command {
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(10))
            .connect(&cfg.db_url)
            .await
            .map_err(|e| anyhow!("failed to connect to DB {}: {}", cfg.db_url, redact_text(&e.to_string())))?;
        match op {
            rome_via_enrich::cli::MaintenanceOp::ReextractTransfers { apply } => {
                rome_via_enrich::maintenance::reextract_transfers(
                    &pool,
                    cfg.chain_id as i64,
                    *apply,
                )
                .await?
            }
            rome_via_enrich::cli::MaintenanceOp::BackfillBalances {
                apply,
                token,
                concurrency,
            } => {
                rome_via_enrich::maintenance::backfill_balances(
                    &pool,
                    cfg.chain_id as i64,
                    &cfg.proxy_url,
                    *apply,
                    token.clone(),
                    *concurrency,
                )
                .await?
            }
            rome_via_enrich::cli::MaintenanceOp::BackfillOracleFlag { apply } => {
                rome_via_enrich::maintenance::backfill_oracle_flag(
                    &pool,
                    cfg.chain_id as i64,
                    *apply,
                    cfg.features.atlas_book_oracle,
                )
                .await?
            }
        }
        return Ok(());
    }

    tracing::info!(
        chain_id = cfg.chain_id,
        health_addr = %cfg.health_addr,
        "starting rome-via-enrich"
    );

    // ── Database pool ──────────────────────────────────────────────────────────
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&cfg.db_url)
        .await
        .map_err(|e| anyhow!("failed to connect to DB {}: {}", cfg.db_url, redact_text(&e.to_string())))?;

    // Run migrations (enrich-specific tables on top of rome_via schema from sync).
    // ignore_missing=true because the shared _sqlx_migrations table tracks
    // rome-via-sync's versions (1..=10) which aren't present in enrich's
    // migrations folder. Same rationale as sync-side.
    let mut migrator = sqlx::migrate!("./migrations");
    migrator.set_ignore_missing(true);
    migrator
        .run(&pool)
        .await
        .map_err(|e| anyhow!("migration failed: {e}"))?;

    tracing::info!("enrich migrations applied");

    // ── Cancellation token ─────────────────────────────────────────────────────
    let cancel = CancellationToken::new();

    // ── Health server ──────────────────────────────────────────────────────────
    let health_addr_str = cfg.health_addr.to_string();
    let (addr, shutdown_tx) = start_health_server(&health_addr_str).await?;
    tracing::info!(?addr, "rome-via-enrich health endpoint listening");

    let chain_id = cfg.chain_id as i64;
    let poll_interval = Duration::from_secs(cfg.poll_interval_seconds);
    let batch_size = cfg.batch_size;

    // ── Seed static method signatures ─────────────────────────────────────────
    tracing::info!(
        extended_method_seed = cfg.features.extended_method_seed,
        cpi_detail_enabled = cfg.features.cpi_detail_enabled,
        cross_chain_tx_from_hercules = cfg.features.cross_chain_tx_from_hercules,
        cross_chain_skip_legless = cfg.features.cross_chain_skip_legless,
        scope_shared_sol_tx = cfg.features.scope_shared_sol_tx,
        proxy_name_resolution = cfg.features.proxy_name_resolution,
        arena_app_names = cfg.features.arena_app_names,
        symbol_over_generic = cfg.features.token_symbol_over_generic,
        batch_trace_cursor = cfg.features.batch_trace_cursor,
        contract_labels_keyset = cfg.features.contract_labels_keyset,
        address_stats_bounded_sweep = cfg.features.address_stats_bounded_sweep,
        wrapper_kind_no_guess = cfg.features.wrapper_kind_no_guess,
        activity_rollup = cfg.features.activity_rollup,
        throughput_sync_cap = cfg.features.throughput_sync_cap,
        solgate_stats = cfg.features.solgate_stats,
        solgate_solana = cfg.features.solgate_solana,
        solgate_pair_detail = cfg.features.solgate_pair_detail,
        creations_index_repair = cfg.features.creations_index_repair,
        address_txs_index = cfg.features.address_txs_index,
        addresses_keyset_index = cfg.features.addresses_keyset_index,
        address_txs_join_by_slot = cfg.features.address_txs_join_by_slot,
        sanity_checks = cfg.features.sanity_checks,
        method_openchain_fallback = cfg.features.method_openchain_fallback,
        contract_verification = cfg.features.contract_verification,
        method_abi_lookup = cfg.features.method_abi_lookup,
        method_abi_override = cfg.features.method_abi_override,
        search_no_block_rows = cfg.features.search_no_block_rows,
        search_indexer_quiet = cfg.features.search_indexer_quiet,
        transfers_list_index = cfg.features.transfers_list_index,
        cross_chain_list_index = cfg.features.cross_chain_list_index,
        contract_labels_backfill_idle = cfg.features.contract_labels_backfill_idle,
        event_abi_sync = cfg.features.event_abi_sync,
        event_decoder = cfg.features.event_decoder,
        cpi_detail_every_cpi = cfg.features.cpi_detail_every_cpi,
        factory_creations = cfg.features.factory_creations,
        creation_details = cfg.features.creation_details,
        atlas_book_oracle = cfg.features.atlas_book_oracle,
        "feature switches"
    );
    method_decoder::seed_static_with(&pool, cfg.features.extended_method_seed, cfg.features.atlas_book_oracle).await?;

    // ── Spawn supervised worker tasks ─────────────────────────────────────────
    //
    // Each worker is wrapped by `supervise(name, factory)` so a transient
    // failure (DB blip, RPC timeout, panic) triggers an exponential-backoff
    // restart (1s → 60s, reset after a 60s healthy run) instead of silently
    // halting the enrichment job. See `supervisor.rs` for the policy.
    let mut handles = vec![
        {
            let pool = pool.clone();
            let fourbyte = cfg.fourbyte_enabled;
            let openchain = cfg.features.method_openchain_fallback;
            supervise("method_decoder", move || {
                let pool = pool.clone();
                async move {
                    method_decoder::run(
                        pool,
                        chain_id,
                        fourbyte,
                        openchain,
                        poll_interval,
                        batch_size,
                    )
                    .await
                }
            })
        },
        {
            let pool = pool.clone();
            supervise("holders", move || {
                let pool = pool.clone();
                async move { holders::run(pool, chain_id, poll_interval, batch_size).await }
            })
        },
        {
            // F7 — factory-token discovery. Sibling to holders: tails the same
            // evm_tx_result.tx_result logs but matches the ERC20SPLFactory
            // `TokenCreated` topic0 and inserts the new wrapper address (from
            // topics[3]) into token_metadata with kind NULL, so the metadata
            // worker enriches name/symbol/decimals/kind. Catches zero-Transfer
            // factory tokens that Transfer-log-only discovery never sees.
            let pool = pool.clone();
            supervise("factory_tokens", move || {
                let pool = pool.clone();
                async move {
                    factory_tokens::run(pool, chain_id, poll_interval, batch_size).await
                }
            })
        },
        {
            // Gate-events — freshness + history for gated (Arc-style) tokens.
            // Tails the same evm_tx_result logs for SpecificRestrictionModuleSet
            // (TRANSFER_RESTRICTION) + TransfersRestrictionToggled, records them in
            // token_gate_events, and NULLs the affected token's `gated` so the
            // metadata worker re-derives it — fixing the metadata worker's
            // read-once staleness for gates wired/toggled after first enrichment.
            let pool = pool.clone();
            supervise("gate_events", move || {
                let pool = pool.clone();
                async move { gate_events::run(pool, chain_id, poll_interval, batch_size).await }
            })
        },
        {
            let pool = pool.clone();
            let proxy_url = cfg.proxy_url.clone();
            let successful_only = cfg.features.creation_details;
            supervise("contract_creation", move || {
                let pool = pool.clone();
                let proxy_url = proxy_url.clone();
                async move {
                    contract_creation::run(
                        pool,
                        chain_id,
                        proxy_url,
                        poll_interval,
                        batch_size,
                        successful_only,
                    )
                    .await
                }
            })
        },
        {
            let pool = pool.clone();
            let proxy_url = cfg.proxy_url.clone();
            let solana_rpc = cfg.solana_rpc_url.clone();
            let kind_no_guess = cfg.features.wrapper_kind_no_guess;
            supervise("metadata", move || {
                let pool = pool.clone();
                let proxy_url = proxy_url.clone();
                let solana_rpc = solana_rpc.clone();
                async move {
                    metadata::run(
                        pool,
                        chain_id,
                        proxy_url,
                        solana_rpc,
                        poll_interval,
                        batch_size,
                        kind_no_guess,
                    )
                    .await
                }
            })
        },
        {
            let pool = pool.clone();
            let proxy_url = cfg.proxy_url.clone();
            let labels = cfg.contract_labels.clone();
            let keyset = cfg.features.contract_labels_keyset;
            let walk_secs = cfg.contract_labels_walk_secs;
            let backfill_idle = cfg
                .features
                .contract_labels_backfill_idle
                .then(|| Duration::from_secs(cfg.contract_labels_backfill_idle_secs));
            supervise("contract_labels", move || {
                let pool = pool.clone();
                let proxy_url = proxy_url.clone();
                let labels = labels.clone();
                async move {
                    contract_labels::run(
                        pool,
                        chain_id,
                        proxy_url,
                        labels,
                        poll_interval,
                        batch_size,
                        keyset,
                        walk_secs,
                        backfill_idle,
                    )
                    .await
                }
            })
        },
        {
            // Sourcify-verified label promotion (disabled unless
            // `verifier_url` is configured — see config.rs / verified_labels.rs).
            let pool = pool.clone();
            let verifier_url = cfg.verifier_url.clone();
            let symbol_first = cfg.features.token_symbol_over_generic;
            supervise("verified_labels", move || {
                let pool = pool.clone();
                let verifier_url = verifier_url.clone();
                async move {
                    verified_labels::run(
                        pool,
                        chain_id,
                        verifier_url,
                        poll_interval,
                        batch_size,
                        symbol_first,
                    )
                    .await
                }
            })
        },
        {
            // EIP-1967 proxies named after their implementation (a no-op unless
            // `[features] proxy_name_resolution` is on — see proxy_names.rs).
            let pool = pool.clone();
            let enabled = cfg.features.proxy_name_resolution;
            let proxy_url = cfg.proxy_url.clone();
            let verifier_url = cfg.verifier_url.clone();
            supervise("proxy_names", move || {
                let pool = pool.clone();
                let proxy_url = proxy_url.clone();
                let verifier_url = verifier_url.clone();
                async move {
                    proxy_names::run(
                        pool,
                        chain_id,
                        enabled,
                        proxy_url,
                        verifier_url,
                        poll_interval,
                        batch_size,
                    )
                    .await
                }
            })
        },
        {
            // Arena app names (a no-op unless `[features] arena_app_names` is on — see
            // arena_apps.rs).
            let pool = pool.clone();
            let enabled = cfg.features.arena_app_names;
            let url = cfg.arena_apps_url.clone();
            let slug = cfg.arena_chain_slug.clone();
            let poll = Duration::from_secs(cfg.arena_apps_poll_secs);
            supervise("arena_apps", move || {
                let pool = pool.clone();
                let url = url.clone();
                let slug = slug.clone();
                async move { arena_apps::run(pool, chain_id, enabled, url, slug, poll).await }
            })
        },
        {
            let pool = pool.clone();
            let bounded_sweep = cfg.features.address_stats_bounded_sweep;
            let join_by_slot = cfg.features.address_txs_join_by_slot;
            let full_sweep = Duration::from_secs(cfg.address_stats_full_sweep_secs);
            supervise("address_stats", move || {
                let pool = pool.clone();
                async move {
                    address_stats::run(
                        pool,
                        chain_id,
                        poll_interval,
                        batch_size,
                        bounded_sweep,
                        full_sweep,
                        join_by_slot,
                    )
                    .await
                }
            })
        },
        {
            let pool = pool.clone();
            let opts = search_indexer::Options {
                no_block_rows: cfg.features.search_no_block_rows,
                quiet: cfg.features.search_indexer_quiet,
                idle: Duration::from_secs(cfg.search_indexer_idle_secs),
            };
            supervise("search_indexer", move || {
                let pool = pool.clone();
                async move {
                    search_indexer::run(pool, chain_id, poll_interval, batch_size, opts).await
                }
            })
        },
        // Phase 4 workers
        {
            let pool = pool.clone();
            let solana_rpc = cfg.solana_rpc_url.clone();
            let solana_cluster = cfg.solana_cluster.clone();
            let rome_evm_id = cfg.rome_evm_program_id.clone();
            let mh_id = cfg.meta_hook_program_id.clone();
            let extra_infra = cfg.extra_infra_programs.clone();
            let program_labels: Vec<(String, String)> = cfg
                .program_labels
                .iter()
                .map(|p| (p.program_id.clone(), p.label.clone()))
                .collect();
            let cpi_plumbing_programs = cfg.cpi_plumbing_programs.clone();
            let cpi_detail_enabled = cfg.features.cpi_detail_enabled;
            let cpi_detail_every_cpi = cfg.features.cpi_detail_enabled && cfg.features.cpi_detail_every_cpi;
            let skip_legless = cfg.features.cross_chain_skip_legless;
            let scope_shared_sol_tx = cfg.features.scope_shared_sol_tx;
            // Switch off: no source is built and no Hercules connection exists. On:
            // a one-connection read-only pool, opened lazily on the first read.
            let hercules = if cfg.features.cross_chain_tx_from_hercules {
                let url = cfg.source_db_url.as_deref().unwrap_or_default();
                let source = HerculesSource::connect_lazy(
                    url,
                    cfg.hercules_statement_timeout_ms,
                    cfg.hercules_max_slots_per_query,
                )
                .map_err(|e| anyhow!("invalid source_db_url for the Hercules read: {}", redact_text(&e.to_string())))?;
                tracing::info!(
                    max_slots_per_query = cfg.hercules_max_slots_per_query,
                    statement_timeout_ms = cfg.hercules_statement_timeout_ms,
                    "cross_chain reads Solana txs from Hercules (read-only, 1 connection, 1 query per poll)"
                );
                Some(source)
            } else {
                None
            };
            supervise("cross_chain", move || {
                let pool = pool.clone();
                let solana_rpc = solana_rpc.clone();
                let solana_cluster = solana_cluster.clone();
                let rome_evm_id = rome_evm_id.clone();
                let mh_id = mh_id.clone();
                let extra_infra = extra_infra.clone();
                let program_labels = program_labels.clone();
                let cpi_plumbing_programs = cpi_plumbing_programs.clone();
                let hercules = hercules.clone();
                async move {
                    cross_chain::run(
                        pool,
                        chain_id,
                        solana_rpc,
                        solana_cluster,
                        rome_evm_id,
                        mh_id,
                        extra_infra,
                        program_labels,
                        cpi_plumbing_programs,
                        cpi_detail_enabled,
                        cpi_detail_every_cpi,
                        hercules,
                        skip_legless,
                        scope_shared_sol_tx,
                        poll_interval,
                        batch_size,
                    )
                    .await
                }
            })
        },
        {
            let pool = pool.clone();
            supervise("hooks_registry", move || {
                let pool = pool.clone();
                async move { hooks_registry::run(pool, chain_id).await }
            })
        },
        {
            let pool = pool.clone();
            let solana_rpc = cfg.solana_rpc_url.clone();
            let trace_cursor = cfg.features.batch_trace_cursor;
            supervise("batch_trace", move || {
                let pool = pool.clone();
                let solana_rpc = solana_rpc.clone();
                async move {
                    batch_trace::run(
                        pool,
                        chain_id,
                        solana_rpc,
                        poll_interval,
                        batch_size,
                        trace_cursor,
                    )
                    .await
                }
            })
        },
        {
            let pool = pool.clone();
            let solana_rpc = cfg.solana_rpc_url.clone();
            let mh_id = cfg.meta_hook_program_id.clone();
            let scope_shared_sol_tx = cfg.features.scope_shared_sol_tx;
            supervise("hook_executions", move || {
                let pool = pool.clone();
                let solana_rpc = solana_rpc.clone();
                let mh_id = mh_id.clone();
                async move {
                    hook_executions::run(
                        pool,
                        chain_id,
                        solana_rpc,
                        mh_id,
                        scope_shared_sol_tx,
                        poll_interval,
                        batch_size,
                    )
                    .await
                }
            })
        },
        {
            let pool = pool.clone();
            let solana_rpc = cfg.solana_rpc_url.clone();
            let mh_id = cfg.meta_hook_program_id.clone();
            supervise("meta_hook_indexer", move || {
                let pool = pool.clone();
                let solana_rpc = solana_rpc.clone();
                let mh_id = mh_id.clone();
                async move {
                    meta_hook_indexer::run(
                        pool,
                        chain_id,
                        solana_rpc,
                        mh_id,
                        poll_interval,
                        batch_size,
                    )
                    .await
                }
            })
        },
        {
            let pool = pool.clone();
            let proxy_url = cfg.proxy_url.clone();
            supervise("hook_metadata", move || {
                let pool = pool.clone();
                let proxy_url = proxy_url.clone();
                async move {
                    hook_metadata::run(pool, chain_id, proxy_url, poll_interval, batch_size).await
                }
            })
        },
        {
            let pool = pool.clone();
            let poll = cfg.throughput_record_poll_interval();
            let activity_rollup = cfg.features.activity_rollup;
            let sync_cap = cfg.features.throughput_sync_cap;
            let atlas_oracle = cfg.features.atlas_book_oracle;
            supervise("throughput_record", move || {
                let pool = pool.clone();
                async move {
                    throughput_record::run(pool, chain_id, poll, activity_rollup, sync_cap, atlas_oracle).await
                }
            })
        },
        {
            let pool = pool.clone();
            let poll = cfg.cross_vm_seams_poll_interval();
            let atlas_oracle = cfg.features.atlas_book_oracle;
            supervise("cross_vm_seams", move || {
                let pool = pool.clone();
                async move {
                    cross_vm_seams::run(pool, chain_id, poll, batch_size, atlas_oracle).await
                }
            })
        },
    ];

    // Solgate bridge stats (nothing is spawned unless `[features] solgate_stats` is on and a
    // `[solgate]` bridge is configured — see solgate_bridge.rs).
    handles.extend(solgate_bridge::spawn(&pool, &cfg));
    // Pair detail figures and issuer-path tokens (nothing is spawned unless
    // `[features] solgate_pair_detail` is on).
    handles.extend(solgate_pair_detail::spawn(&pool, &cfg));

    // Factory creations (nothing is spawned unless `[features] factory_creations` is on and
    // `[[creation_factories]]` lists a factory — see workers/factory_creations.rs).
    handles.extend(factory_creations::spawn(&pool, &cfg));

    // Data-correctness checks (nothing is spawned unless `[features] sanity_checks` is on — see
    // workers/sanity.rs).
    handles.extend(sanity::spawn(&pool, &cfg));

    // Verified-contract sync (nothing is spawned unless `[features] contract_verification` is on
    // and `verifier_url` is set — see workers/contract_verification.rs).
    handles.extend(contract_verification::spawn(&pool, &cfg));
    // Event signature lookups (nothing is spawned unless `[features] event_decoder` is on).
    handles.extend(event_decoder::spawn(&pool, &cfg));

    // Creations index: built / repaired in the background, on its own connection, only with
    // `[features] creations_index_repair` on. Never awaited here: it cannot delay boot or health,
    // and a failure is logged and retried inside the task (see workers/creations_index.rs).
    if cfg.features.creations_index_repair {
        let opts = (*pool.connect_options()).clone();
        handles.push(creations_index::spawn(opts, creations_index::Settings::default()));
    }

    // Address txs index: filled in the background, only with `[features] address_txs_index` on
    // (see workers/address_txs.rs). Supervised like the other workers; never delays boot or health.
    if cfg.features.address_txs_index {
        let opts = (*pool.connect_options()).clone();
        let pool = pool.clone();
        let settings = address_txs::Settings {
            batch_rows: cfg.address_txs_batch_rows,
            overlap_slots: cfg.address_txs_overlap_slots,
            pause: Duration::from_millis(cfg.address_txs_pause_ms),
            poll: poll_interval,
        };
        handles.push(supervise("address_txs", move || {
            let pool = pool.clone();
            async move { address_txs::run(pool, chain_id, settings).await }
        }));
        // The history fill: the newest N txs per address before the forward fill's start slot,
        // with their cover records, on its own connection.
        let history = address_txs_history::Settings {
            newest: cfg.address_txs_newest_per_address,
            group_rows: cfg.address_txs_history_group_rows,
            pause: Duration::from_millis(cfg.address_txs_history_pause_ms),
            resweep: Duration::from_secs(cfg.address_txs_history_resweep_secs),
            statement_timeout: Duration::from_secs(cfg.address_txs_history_statement_timeout_secs),
            ..address_txs_history::Settings::default()
        };
        handles.push(supervise("address_txs_history", move || {
            let opts = opts.clone();
            async move { address_txs_history::run(opts, chain_id, history).await }
        }));
    }

    // Address-list keyset index: the same kind of task, only with `[features]
    // addresses_keyset_index` on (see workers/addresses_keyset_index.rs).
    if cfg.features.addresses_keyset_index {
        let opts = (*pool.connect_options()).clone();
        handles.push(addresses_keyset_index::spawn(opts, addresses_keyset_index::Settings::default()));
    }

    // Block rows of the search index: removed in small batches in the background, only with
    // `[features] search_no_block_rows` on (see workers/search_indexer.rs).
    if cfg.features.search_no_block_rows {
        handles.push(search_indexer::spawn_block_cleanup(
            pool.clone(),
            chain_id,
            cfg.search_block_cleanup_batch,
            Duration::from_millis(cfg.search_block_cleanup_pause_ms),
        ));
    }

    // List indexes: built in the background on their own connection, never in a migration, each
    // behind its own switch (see workers/background_index.rs).
    for (on, spec) in [
        (cfg.features.transfers_list_index, background_index::TOKEN_TRANSFERS_LIST),
        (cfg.features.cross_chain_list_index, background_index::CROSS_CHAIN_LIST),
    ] {
        if on {
            let opts = (*pool.connect_options()).clone();
            handles.push(background_index::spawn(opts, spec, background_index::Settings::default()));
        }
    }

    // ── Signal handling ────────────────────────────────────────────────────────
    let mut sigterm = signal(SignalKind::terminate())
        .map_err(|e| anyhow!("failed to install SIGTERM handler: {e}"))?;
    let mut sigint = signal(SignalKind::interrupt())
        .map_err(|e| anyhow!("failed to install SIGINT handler: {e}"))?;

    tokio::select! {
        _ = sigterm.recv() => {
            tracing::info!("SIGTERM received, shutting down rome-via-enrich...");
        }
        _ = sigint.recv() => {
            tracing::info!("SIGINT received, shutting down rome-via-enrich...");
        }
    }

    // Signal cancellation and stop health server.
    cancel.cancel();
    let _ = shutdown_tx.send(());

    // Abort worker tasks (they poll in infinite loops — no graceful drain needed).
    for handle in handles {
        handle.abort();
    }

    Ok(())
}

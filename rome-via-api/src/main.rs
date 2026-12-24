use anyhow::{anyhow, Context};
use clap::Parser;
use governor::{Quota, RateLimiter};
use rome_obs::Otel;
use rome_via_classify::redact::redact_text;
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::Arc;
use tokio::signal::unix::{signal, SignalKind};

use rome_via_api::{
    api::{self, apps, stats},
    cli::Cli,
    config::ViaApiConfig,
    sse::SseHub,
    state::{AppState, ChainRateLimiter},
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenv::dotenv().ok();

    Otel::init_from_env("rome-via-api").map_err(|e| anyhow!(e.to_string()))?;

    let cli = Cli::parse();
    let config_path = cli.get_config_path()?;

    let config = ViaApiConfig::load(&config_path)
        .await
        .with_context(|| format!("Failed to load config from {config_path:?}"))?;

    config
        .validate()
        .with_context(|| format!("Invalid config in {config_path:?}"))?;

    tracing::info!(
        chain_id = config.chain_id,
        bind_addr = %config.bind_addr,
        redis_enabled = config.redis_url.is_some(),
        "rome-via-api starting"
    );
    tracing::info!(
        address_kind_from_code = config.features.address_kind_from_code,
        cpi_detail_enabled = config.features.cpi_detail_enabled,
        arena_app_names = config.features.arena_app_names,
        proxy_name_resolution = config.features.proxy_name_resolution,
        atlas_book_oracle = config.features.atlas_book_oracle,
        "feature switches"
    );
    tracing::info!(
        evm_blocks_list = config.features.evm_blocks_list,
        stats_live_head = config.features.stats_live_head,
        activity_stats = config.features.activity_stats,
        app_pools = config.features.app_pools,
        solgate_stats = config.features.solgate_stats,
        solgate_solana = config.features.solgate_solana,
        sse_shared_listener = config.features.sse_shared_listener,
        address_balance_cache = config.features.address_balance_cache,
        addresses_list_cache = config.features.addresses_list_cache,
        address_txs_bounded = config.features.address_txs_bounded,
        addresses_keyset = config.features.addresses_keyset,
        address_txs_join_by_slot = config.features.address_txs_join_by_slot,
        contracts_list = config.features.contracts_list,
        search_contains = config.features.search_contains,
        tx_decoded_logs = config.features.tx_decoded_logs,
        tx_decoded_input = config.features.tx_decoded_input,
        tx_balance_changes = config.features.tx_balance_changes,
        tx_nonce_position = config.features.tx_nonce_position,
        search_exact_ids = config.features.search_exact_ids,
        address_code_probe = config.features.address_code_probe,
        minimal_proxy_detect = config.features.minimal_proxy_detect,
        head_poll_secs = config.head_poll_secs,
        apps_poll_secs = config.apps_poll_secs,
        stats_aggregates_ttl_secs = config.stats_aggregates_ttl_secs,
        api_statement_timeout_secs = ?config.api_statement_timeout_secs,
        "redesign switches"
    );

    // Build connection pool.
    let pool = rome_via_api::config::pool_options(
        config.pool_max_connections,
        config.api_statement_timeout_secs,
    )
        .connect(&config.db_url)
        .await
        .map_err(|e| {
            anyhow!(
                "Failed to connect to DB {}: {}",
                config.db_url,
                redact_text(&e.to_string())
            )
        })?;

    // Optional Redis connection manager.
    let redis = if let Some(ref url) = config.redis_url {
        let client = redis::Client::open(&**url).map_err(|e| {
            anyhow!("Failed to create Redis client for {url}: {}", redact_text(&e.to_string()))
        })?;
        let mgr = redis::aio::ConnectionManager::new(client).await.map_err(|e| {
            anyhow!("Failed to connect to Redis at {url}: {}", redact_text(&e.to_string()))
        })?;
        tracing::info!("Redis cache connected");
        Some(mgr)
    } else {
        tracing::info!("No redis_url configured — RPC fallback cache disabled");
        None
    };

    // Build per-chain rate limiters (10 rps per foreign chain).
    let quota = Quota::per_second(NonZeroU32::new(10).unwrap());
    let mut rate_limiters: HashMap<i64, ChainRateLimiter> = HashMap::new();
    let mut foreign_proxies: HashMap<i64, String> = HashMap::new();
    for (chain_id_str, proxy_url) in &config.foreign_proxies {
        if let Ok(cid) = chain_id_str.parse::<i64>() {
            foreign_proxies.insert(cid, proxy_url.clone());
            rate_limiters.insert(cid, Arc::new(RateLimiter::direct(quota)));
        }
    }

    let listener_pool = pool.clone();
    let state = AppState::new(
        pool,
        config.chain_id as i64,
        config.cursor_secret.into_bytes(),
        config.proxy_url.clone(),
        redis,
        Arc::new(foreign_proxies),
        Arc::new(rate_limiters),
    )
    .with_address_kind_from_code(config.features.address_kind_from_code)
    .with_cpi_detail_enabled(config.features.cpi_detail_enabled)
    .with_arena_app_names(config.features.arena_app_names)
    .with_proxy_name_resolution(config.features.proxy_name_resolution)
    .with_verified_tokens(&config.verified_tokens)
    .with_features(config.features)
    .with_stats_aggregates_ttl_secs(config.stats_aggregates_ttl_secs)
    .with_address_txs_max_lag_slots(config.address_txs_max_lag_slots)
    .with_sse_limits(rome_via_api::sse::SseLimits {
        per_ip: config.sse_max_per_ip,
        total: config.sse_max_total,
    })
    .with_apps(config.apps.pools.clone(), config.solgate.clone());

    // One Postgres listener for every SSE client, when the switch is on.
    let state = if config.features.sse_shared_listener {
        tracing::info!("sse_shared_listener on: one Postgres listener for all SSE clients");
        state.with_sse_hub(SseHub::spawn(listener_pool))
    } else {
        state
    };

    // Background pollers, one task each per process, only with their switch on.
    if config.features.stats_live_head {
        stats::spawn_head_poller(
            state.clone(),
            std::time::Duration::from_secs(config.head_poll_secs),
        );
    }
    if config.features.app_pools && config.apps.pools.is_some() {
        apps::spawn_pools_poller(
            state.clone(),
            std::time::Duration::from_secs(config.apps_poll_secs),
        );
    }

    // Build axum router.
    let app = api::router(state);

    // Bind and serve.
    let listener = tokio::net::TcpListener::bind(config.bind_addr)
        .await
        .with_context(|| format!("Failed to bind to {}: port may already be in use", config.bind_addr))?;

    tracing::info!(addr = %config.bind_addr, "rome-via-api listening");

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    let server_handle = tokio::spawn(async move {
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(async {
            let _ = shutdown_rx.await;
        })
        .await
        .map_err(|e| anyhow!("server error: {e}"))
    });

    // Wait for shutdown signal.
    let mut sigterm = signal(SignalKind::terminate())
        .map_err(|e| anyhow!("failed to install SIGTERM handler: {e}"))?;
    let mut sigint = signal(SignalKind::interrupt())
        .map_err(|e| anyhow!("failed to install SIGINT handler: {e}"))?;

    tokio::select! {
        _ = sigterm.recv() => {
            tracing::info!("SIGTERM received, shutting down rome-via-api...");
        }
        _ = sigint.recv() => {
            tracing::info!("SIGINT received, shutting down rome-via-api...");
        }
        result = server_handle => {
            tracing::error!(?result, "rome-via-api server exited unexpectedly");
        }
    }

    // Trigger graceful shutdown and drain in-flight requests.
    let _ = shutdown_tx.send(());

    Ok(())
}

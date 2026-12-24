use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::api::models::PoolsResponse;
use crate::config::{Features, SolgateApiConfig};
use crate::sse::{IpConnections, SseHub};

/// Type alias for the governor rate limiter used per foreign chain.
pub type ChainRateLimiter = Arc<governor::RateLimiter<
    governor::state::NotKeyed,
    governor::state::InMemoryState,
    governor::clock::DefaultClock,
>>;

/// What the head poller last read (`[features] stats_live_head`). Each value carries the unix time
/// it was read, so `/stats/overview` can leave out a value that is too old.
#[derive(Debug, Clone, Default)]
pub struct LiveHead {
    /// `eth_gasPrice` in wei, a decimal string.
    pub gas_price_wei: Option<String>,
    pub gas_price_at: Option<i64>,
    /// Mean block time over the last 60 s, in milliseconds.
    pub block_time_ms: Option<i64>,
    pub block_time_at: Option<i64>,
}

/// The app sources of this Via (`[apps.pools]`, `[solgate]`).
#[derive(Debug, Clone, Default)]
pub struct AppsRuntime {
    pub pools: Option<crate::config::PoolsConfig>,
    pub solgate: Option<SolgateApiConfig>,
}

/// Shared application state injected into all axum handlers via `State<AppState>`.
#[derive(Clone)]
pub struct AppState {
    /// Database connection pool for rome_via Postgres.
    pub db: PgPool,

    /// Chain ID served by this instance (i64 for sqlx BIGINT binding).
    pub chain_id: i64,

    /// HMAC secret for signing/verifying cursor tokens (raw bytes).
    pub cursor_secret: Vec<u8>,

    /// Proxy JSON-RPC URL for live balance / code lookups.
    pub proxy_url: String,

    /// Optional Redis connection manager for RPC fallback cache (Phase 4).
    pub redis: Option<redis::aio::ConnectionManager>,

    /// Map of chain_id → foreign Proxy URL for RPC fallback (Phase 4).
    /// Key is i64 chain_id; value is the Proxy base URL.
    pub foreign_proxies: Arc<HashMap<i64, String>>,

    /// Per-chain outbound rate limiters (10 rps per chain) for RPC fallback.
    /// Key is i64 chain_id.
    pub rate_limiters: Arc<HashMap<i64, ChainRateLimiter>>,

    /// Per-IP SSE connection counter (`sse_max_per_ip`).
    pub sse_connections: IpConnections,

    /// `[features] address_kind_from_code`. When true, a contract the label
    /// worker has confirmed has code is reported as a contract even without an
    /// `address_stats` row. Off unless `with_address_kind_from_code(true)` is
    /// called, so every existing caller of `new` keeps today's behaviour.
    pub address_kind_from_code: bool,

    /// `[features] cpi_detail_enabled`. When true, the tx detail response carries
    /// `cpiDetail` (call tree + token movements) for a tx that has it stored.
    /// Off unless `with_cpi_detail_enabled(true)` is called.
    pub cpi_detail_enabled: bool,

    /// `[features] arena_app_names`. When true, a tx carries `toAppName`, and an address
    /// `appName`, for a contract that has an Arena app name stored. Off unless
    /// `with_arena_app_names(true)` is called.
    pub arena_app_names: bool,

    /// `[features] proxy_name_resolution`. When true, an address detail carries `proxyImpl`
    /// for an EIP-1967 proxy that rome-via-enrich has read. Off unless
    /// `with_proxy_name_resolution(true)` is called.
    pub proxy_name_resolution: bool,

    /// Lowercase addresses of the chain's registry-verified tokens (config `verified_tokens`).
    /// `cpi_detail` prefers these wrappers when several share a Solana mint. Empty unless
    /// `with_verified_tokens` is called.
    pub verified_tokens: Arc<HashSet<String>>,

    /// The switches of the redesign (`evm_blocks_list`, `stats_live_head`, ...). All off unless
    /// `with_features` is called, so every existing caller of `new` keeps today's behaviour.
    pub features: Features,

    /// Freshness in seconds of the `/stats/overview` aggregates (config
    /// `stats_aggregates_ttl_secs`, 5 = the value from before the setting).
    pub stats_aggregates_ttl_secs: u64,

    /// How far in slots the `address_txs` index may trail the head before `address_txs_bounded`
    /// falls back to the original query (config `address_txs_max_lag_slots`).
    pub address_txs_max_lag_slots: i64,

    /// Written by the head poller, read by `/stats/overview`.
    pub live_head: Arc<RwLock<LiveHead>>,

    /// The pools snapshot, written by the apps poller, read by `/apps/pools`.
    pub pools: Arc<RwLock<PoolsResponse>>,

    /// The `[apps.pools]` and `[solgate]` tables.
    pub apps: Arc<AppsRuntime>,

    /// The shared SSE listener (`sse_shared_listener`); `None` keeps one Postgres connection
    /// per SSE client.
    pub sse_hub: Option<Arc<SseHub>>,

    /// The `sse_max_per_ip` and `sse_max_total` settings.
    pub sse_limits: crate::sse::SseLimits,

    /// One permit per `eth_getCode` read in flight for the address detail (`code_probe`). A
    /// read that finds none free is skipped, never queued.
    pub code_probe_permits: Arc<tokio::sync::Semaphore>,

    /// One HTTP client for the head poller, the balance cache and the apps poller.
    pub http: reqwest::Client,
}

impl AppState {
    /// Create a new AppState with initialized SSE connection tracker.
    pub fn new(
        db: PgPool,
        chain_id: i64,
        cursor_secret: Vec<u8>,
        proxy_url: String,
        redis: Option<redis::aio::ConnectionManager>,
        foreign_proxies: Arc<HashMap<i64, String>>,
        rate_limiters: Arc<HashMap<i64, ChainRateLimiter>>,
    ) -> Self {
        Self {
            db,
            chain_id,
            cursor_secret,
            proxy_url,
            redis,
            foreign_proxies,
            rate_limiters,
            sse_connections: Arc::new(RwLock::new(HashMap::new())),
            address_kind_from_code: false,
            cpi_detail_enabled: false,
            arena_app_names: false,
            proxy_name_resolution: false,
            verified_tokens: Arc::new(HashSet::new()),
            features: Features::default(),
            stats_aggregates_ttl_secs: 5,
            address_txs_max_lag_slots: 600,
            live_head: Arc::new(RwLock::new(LiveHead::default())),
            pools: Arc::new(RwLock::new(PoolsResponse::default())),
            apps: Arc::new(AppsRuntime::default()),
            sse_hub: None,
            sse_limits: crate::sse::SseLimits::default(),
            code_probe_permits: Arc::new(tokio::sync::Semaphore::new(
                crate::api::code_probe::CODE_PROBE_MAX_IN_FLIGHT,
            )),
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(5))
                .build()
                .unwrap_or_default(),
        }
    }

    /// Set the switches of the redesign.
    pub fn with_features(mut self, features: Features) -> Self {
        self.features = features;
        self
    }

    /// Set the freshness of the `/stats/overview` aggregates.
    pub fn with_stats_aggregates_ttl_secs(mut self, secs: u64) -> Self {
        self.stats_aggregates_ttl_secs = secs;
        self
    }

    /// Set how far the `address_txs` index may trail the head.
    pub fn with_address_txs_max_lag_slots(mut self, slots: i64) -> Self {
        self.address_txs_max_lag_slots = slots;
        self
    }

    /// Set the `[apps.pools]` and `[solgate]` tables.
    pub fn with_apps(mut self, pools: Option<crate::config::PoolsConfig>, solgate: Option<SolgateApiConfig>) -> Self {
        self.apps = Arc::new(AppsRuntime { pools, solgate });
        self
    }

    /// Set the SSE connection limits.
    pub fn with_sse_limits(mut self, limits: crate::sse::SseLimits) -> Self {
        self.sse_limits = limits;
        self
    }

    /// Use one shared Postgres listener for every SSE client.
    pub fn with_sse_hub(mut self, hub: Arc<SseHub>) -> Self {
        self.sse_hub = Some(hub);
        self
    }

    /// Turn the `address_kind_from_code` switch on or off.
    pub fn with_address_kind_from_code(mut self, on: bool) -> Self {
        self.address_kind_from_code = on;
        self
    }

    /// Turn the `arena_app_names` switch on or off.
    pub fn with_arena_app_names(mut self, on: bool) -> Self {
        self.arena_app_names = on;
        self
    }

    /// Turn the `proxy_name_resolution` switch on or off.
    pub fn with_proxy_name_resolution(mut self, on: bool) -> Self {
        self.proxy_name_resolution = on;
        self
    }

    /// Set the registry-verified token addresses (any case; stored lowercase).
    pub fn with_verified_tokens<I, S>(mut self, tokens: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.verified_tokens =
            Arc::new(tokens.into_iter().map(|t| t.as_ref().to_ascii_lowercase()).collect());
        self
    }

    /// Turn the `cpi_detail_enabled` switch on or off.
    pub fn with_cpi_detail_enabled(mut self, on: bool) -> Self {
        self.cpi_detail_enabled = on;
        self
    }
}

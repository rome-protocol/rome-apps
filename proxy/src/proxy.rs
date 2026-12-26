use crate::api::{EthServer, RomeServer};
use crate::batcher::Batcher;
use crate::guards::{FailureGuardConfig, FailureGuards, GuardTarget};
use crate::metrics::MetricsMiddleware;
use anyhow::Context;
use ethers::types::{Address, H256};
use jsonrpsee::server::{
    middleware::rpc::RpcServiceBuilder, BatchRequestConfig, ServerBuilder, ServerHandle,
};
use jsonrpsee::RpcModule;
use rome_jito_bundler::{BundlerConfig, JitoBundleClient};
use rome_sdk::rome_evm_client::RomeEVMClient;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

/// Composite handle pairing a primed [`JitoBundleClient`] with the
/// operator-supplied [`BundlerConfig`]. Stored on [`Proxy`] as
/// `Option<ProxyBundler>` so the dispatch path in
/// `eth_sendRawTransaction` (JB6.2) can consult both atomically: client for
/// HTTP submission, config for the `evm_priority_fee_threshold_wei` gate
/// and the `default_tip_strategy` consumed by
/// [`RomeEVMClient::send_transaction_via_bundle`].
#[derive(Clone)]
pub struct ProxyBundler {
    pub client: Arc<JitoBundleClient>,
    pub config: BundlerConfig,
}

/// State for a single installed filter (eth_newFilter / eth_newBlockFilter).
#[derive(Clone)]
pub(crate) enum FilterState {
    /// Log filter — tracks the block at which it was installed and the last polled block.
    Logs {
        from_block: u64,
        /// The filter's `toBlock`. Read only with `strict_filters` on.
        to_bound: crate::filters::LogBound,
        last_block: u64,
        addresses: Vec<Address>,
        topics: Vec<Option<Vec<H256>>>,
    },
    /// Block filter — tracks the last polled block number.
    NewBlocks { last_block: u64 },
    /// Pending-transaction filter stub — always returns empty (no mempool).
    PendingTransactions,
}

/// Max concurrent installed filters before `eth_newFilter` is refused. Bounds
/// the in-memory registry against a client that loops `eth_newFilter` without
/// ever calling `eth_uninstallFilter` — the map is process memory, so an
/// unbounded registry is an OOM DoS. op-geth (retired) used to front the RPC
/// and bound this; the proxy is now the sole ingress and must bound it itself.
pub(crate) const MAX_FILTERS: usize = 8192;
/// Idle TTL: a filter not polled within this window is evicted. Mirrors the
/// standard node behavior (geth auto-uninstalls idle filters) — covers the
/// common case of a client that polls then disconnects without uninstalling.
pub(crate) const FILTER_TTL: Duration = Duration::from_secs(300);

/// An installed filter plus the last time it was created or polled (for TTL
/// eviction). Wraps [`FilterState`] so the registry can be bounded by age.
#[derive(Clone)]
pub(crate) struct Filter {
    pub(crate) state: FilterState,
    pub(crate) last_touched: Instant,
    /// Held for the whole of one poll (`strict_filters`), so two polls of one
    /// filter never read the same range.
    pub(crate) poll: Arc<tokio::sync::Mutex<()>>,
}

/// Evict filters idle past `ttl`. Pure over the map so it is unit-testable
/// without a live `Proxy`.
pub(crate) fn evict_expired_filters(map: &mut HashMap<u64, Filter>, now: Instant, ttl: Duration) {
    map.retain(|_, f| now.duration_since(f.last_touched) < ttl);
}

/// Evict expired, then insert `state` iff under `max`. Returns the new filter
/// id, or `None` when at capacity (caller maps to an RPC error). Fail-closed:
/// a full registry refuses new filters rather than growing without bound.
pub(crate) fn insert_bounded_filter(
    map: &mut HashMap<u64, Filter>,
    counter: &AtomicU64,
    state: FilterState,
    now: Instant,
    max: usize,
    ttl: Duration,
) -> Option<u64> {
    // Reclaim idle slots first so a full-but-stale registry still admits.
    evict_expired_filters(map, now, ttl);
    if map.len() >= max {
        return None; // fail-closed: refuse rather than grow past the cap
    }
    let id = counter.fetch_add(1, Ordering::Relaxed);
    map.insert(
        id,
        Filter {
            state,
            last_touched: now,
            poll: Arc::new(tokio::sync::Mutex::new(())),
        },
    );
    Some(id)
}

#[derive(Clone)]
pub struct Proxy {
    pub rome_evm_client: Arc<RomeEVMClient>,
    /// In-memory filter store for eth_newFilter / eth_getFilterChanges / etc.
    /// Bounded by [`MAX_FILTERS`] + [`FILTER_TTL`] (see [`insert_bounded_filter`]).
    pub(crate) filters: Arc<RwLock<HashMap<u64, Filter>>>,
    /// Monotonically increasing counter used to generate filter IDs.
    pub(crate) filter_counter: Arc<AtomicU64>,
    /// Optional Jito bundle plumbing.
    ///
    /// **Default-off invariant**: when the proxy config omits the
    /// `jito_bundler` section, this is `None` — no `JitoBundleClient` is
    /// constructed at startup, no HTTP calls are made, and no bundle code
    /// path is reachable.
    ///
    /// When `Some`, [`ProxyBundler`] carries both the primed client and the
    /// operator-supplied [`BundlerConfig`] together — `eth_sendRawTransaction`
    /// reads the config for the `evm_priority_fee_threshold_wei` gate and
    /// the `default_tip_strategy` (passed through to
    /// [`RomeEVMClient::send_transaction_via_bundle`]) when promotion fires.
    pub(crate) bundler: Option<ProxyBundler>,
    /// Optional dedicated low-priority pool for read-path emulation. `None` =
    /// run emulation inline on the async workers (today's behavior); `Some` =
    /// offload to the pool so a read burst can't starve the write/confirm path.
    pub(crate) read_pool: Option<Arc<crate::read_pool::ReadPool>>,
    /// Optional multi-`DoTx` batch coalescer. **Default-off**: `None` when the
    /// `batching` config section is omitted ⇒ `eth_sendRawTransaction` takes the
    /// original per-tx path. When `Some`, concurrent submits are coalesced via
    /// the [`Batcher`] (whose backend calls `RomeEVMClient::send_pack`).
    pub(crate) batcher: Option<Batcher>,
    /// eth_getLogs guardrail: max block span one query may request. **Default
    /// -off**: `None` when `get_logs_max_block_range` is omitted from the
    /// proxy config ⇒ any span is accepted (today's behavior). When `Some`,
    /// over-span queries get the standard -32005 paginate-please error
    /// instead of fanning a chain-history scan into the storage layer.
    pub(crate) get_logs_max_block_range: Option<u64>,
    /// Failed-on-chain guards (see [`crate::guards`]). **Default-off**: with
    /// both switches off every call is a no-op and nothing is decoded or stored.
    pub(crate) guards: FailureGuards,
    /// `redact_upstream_errors`: **default-off** (`None`). When `Some`, the RPC
    /// middleware rewrites every error response (see [`crate::redact`]).
    pub(crate) redactor: Option<crate::redact::Redactor>,
    /// `finalized_safe_tags`: **default-off**. When true, `eth_getLogs` and
    /// `eth_newFilter` resolve `finalized` / `safe` through the SDK; when false
    /// they are treated as `latest`, as before.
    pub(crate) finalized_safe_tags: bool,
    /// `get_logs_max_block_range_with_address`: **default-off** (`None`). When
    /// `Some`, a query that names an address uses this span cap instead of
    /// `get_logs_max_block_range`; queries with no address keep the old cap.
    pub(crate) get_logs_max_block_range_with_address: Option<u64>,
    /// `send_waits_for_receipt_ms`: **default-off** (`0`). When > 0, a successful
    /// `eth_sendRawTransaction` waits up to this many milliseconds for the
    /// receipt to be readable before it returns the hash (see
    /// [`wait_for_receipt`]). 0 = no wait and no extra read.
    pub(crate) send_waits_for_receipt_ms: u64,
    /// `get_logs_max_concurrent`: **default-off** (`None`). When `Some`, at most
    /// that many log queries run at once; one more is refused at once with
    /// -32005 `too many concurrent log queries, retry`.
    pub(crate) get_logs_limiter: Option<Arc<tokio::sync::Semaphore>>,
    /// `strict_filters`: **default-off**. When true, filters keep `toBlock`,
    /// polls commit their cursor only after a good read, and polled spans are
    /// capped (see [`crate::filters`]).
    pub(crate) strict_filters: bool,
    /// `emulate_pre_instructions`: **default-off** (`None`). `Some` only when the
    /// switch is on; built once at start-up: the built-in default profile and the
    /// configured named profiles (their allowlists share one program cache).
    /// `None` refuses any non-empty `opts.preInstructions`.
    pub(crate) pre_ix: Option<crate::api::PreIxSet>,
    /// `refuse_historical_state`: **default-off** (`None`). `Some` only when the
    /// switch is on; state reads naming a block older than the window are refused.
    pub(crate) historical_state: Option<Arc<crate::historical::HistoricalState>>,
    /// `logs_by_block_hash`: **default-off**. When true, `eth_getLogs` with a `blockHash`
    /// answers with the logs of that block; when false the key is ignored, as before.
    pub(crate) logs_by_block_hash: bool,
    /// `shutdown_drain_ms`: **default-off** (`None`). `Some` when the proxy drains on
    /// shutdown: sends then run in their own task and are counted (see [`crate::shutdown`]).
    pub(crate) drain: Option<crate::shutdown::Drain>,
}

impl Proxy {
    /// Create a new instance of the [Proxy] without bundle plumbing.
    /// Equivalent to [`Self::new_with_bundler(client, None)`]; preserved as a
    /// public constructor for any external caller (e.g., test harnesses) so
    /// adding the bundler parameter doesn't break source compatibility.
    /// Internal startup wires through [`Self::new_with_bundler`] directly.
    #[allow(dead_code)] // public API; no in-crate callers post JB6 wiring
    pub fn new(rome_evm_client: Arc<RomeEVMClient>) -> Self {
        Self::new_with_bundler(rome_evm_client, None, None, None, None, FailureGuardConfig::default())
    }

    /// Create a new instance of the [Proxy] with optional Jito bundle
    /// plumbing. When `bundler` is `None`, behavior is byte-identical to
    /// [`Self::new`]. When `Some`, the [`ProxyBundler`] is stored on the
    /// proxy and consulted by `eth_sendRawTransaction` (JB6.2 dispatch).
    pub fn new_with_bundler(
        rome_evm_client: Arc<RomeEVMClient>,
        bundler: Option<ProxyBundler>,
        read_pool: Option<Arc<crate::read_pool::ReadPool>>,
        batcher: Option<Batcher>,
        get_logs_max_block_range: Option<u64>,
        guard_cfg: FailureGuardConfig,
    ) -> Self {
        Self {
            rome_evm_client,
            filters: Arc::new(RwLock::new(HashMap::new())),
            filter_counter: Arc::new(AtomicU64::new(1)),
            bundler,
            read_pool,
            batcher,
            get_logs_max_block_range,
            guards: FailureGuards::new(guard_cfg),
            redactor: None,
            finalized_safe_tags: false,
            get_logs_max_block_range_with_address: None,
            send_waits_for_receipt_ms: 0,
            get_logs_limiter: None,
            strict_filters: false,
            pre_ix: None,
            historical_state: None,
            logs_by_block_hash: false,
            drain: None,
        }
    }

    /// `logs_by_block_hash`: `false` keeps today's `eth_getLogs`.
    pub fn with_logs_by_block_hash(mut self, on: bool) -> Self {
        self.logs_by_block_hash = on;
        self
    }

    /// `shutdown_drain_ms`: `None` keeps today's behavior.
    pub fn with_drain(mut self, drain: Option<crate::shutdown::Drain>) -> Self {
        self.drain = drain;
        self
    }

    /// A send that a shutdown drain waits for. With `shutdown_drain_ms` on it runs in
    /// its own task, so it ends even if the client disconnects; off, it is `send` itself.
    pub(crate) fn drainable<T: Send + 'static>(
        &self,
        send: impl std::future::Future<Output = crate::error::Result<T>> + Send + 'static,
    ) -> impl std::future::Future<Output = crate::error::Result<T>> + Send + 'static {
        let drain = self.drain.clone();
        async move {
            match drain {
                None => send.await,
                Some(drain) => drain.run_send(send).await.unwrap_or_else(|| {
                    Err(crate::error::ApiError::custom("send task failed"))
                }),
            }
        }
    }

    /// `refuse_historical_state`: `Some(window)` refuses state reads of blocks more
    /// than `window` behind the head. `None` keeps today's behavior.
    pub fn with_historical_state_window(mut self, window: Option<u64>) -> Self {
        self.historical_state = window.map(|w| Arc::new(crate::historical::HistoricalState::new(w)));
        self
    }

    /// Refuse a state read (`eth_getBalance` / `eth_call` / `eth_getCode` /
    /// `eth_getTransactionCount` / `eth_getStorageAt`) that names an old block,
    /// before any emulation or Solana read. No-op when the switch is off.
    pub(crate) async fn check_historical_state(
        &self,
        method: &'static str,
        block: &str,
    ) -> crate::error::Result<()> {
        let client = &self.rome_evm_client;
        crate::historical::HistoricalState::check_if_on(
            self.historical_state.as_deref(),
            method,
            block,
            || async {
                match client.block_number().await {
                    Ok(n) => Some(n.as_u64()),
                    Err(e) => {
                        tracing::warn!("historical state check: head read failed: {e}");
                        None
                    }
                }
            },
            |hash| async move {
                client
                    .resolve_block_number(ethers::types::BlockId::Hash(hash))
                    .await
                    .map(|n| n.map(|n| n.as_u64()))
                    .map_err(|e| tracing::warn!("historical state check: hash lookup failed: {e}"))
            },
        )
        .await
    }

    /// `emulate_pre_instructions`: `Some(set)` turns on `opts.preInstructions`
    /// with the set's profiles. `None` keeps today's behavior.
    pub fn with_pre_ix(mut self, set: Option<crate::api::PreIxSet>) -> Self {
        self.pre_ix = set;
        self
    }

    /// `get_logs_max_concurrent`: most log queries that may run at once. `None`
    /// or `Some(0)` keeps today's behavior (no limit).
    pub fn with_get_logs_max_concurrent(mut self, max: Option<u32>) -> Self {
        self.get_logs_limiter = crate::filters::limiter_from(max);
        self
    }

    /// `strict_filters`: `false` keeps today's filter behavior.
    pub fn with_strict_filters(mut self, on: bool) -> Self {
        self.strict_filters = on;
        self
    }

    /// `send_waits_for_receipt_ms`: how long a successful send waits for its
    /// receipt to be readable. `0` keeps today's behavior.
    pub fn with_send_waits_for_receipt_ms(mut self, ms: u64) -> Self {
        self.send_waits_for_receipt_ms = ms;
        self
    }

    /// `finalized_safe_tags`: resolve `finalized` / `safe` in `eth_getLogs` and
    /// `eth_newFilter` through the SDK. `false` keeps today's behavior.
    pub fn with_finalized_safe_tags(mut self, on: bool) -> Self {
        self.finalized_safe_tags = on;
        self
    }

    /// `get_logs_max_block_range_with_address`: span cap for queries that name an
    /// address. `None` keeps today's behavior.
    pub fn with_get_logs_max_block_range_with_address(mut self, cap: Option<u64>) -> Self {
        self.get_logs_max_block_range_with_address = cap;
        self
    }

    /// Turn on error redaction (`redact_upstream_errors`). `None` keeps every
    /// error byte-identical to today.
    pub fn with_redactor(mut self, redactor: Option<crate::redact::Redactor>) -> Self {
        self.redactor = redactor;
        self
    }

    /// Refuse a submission BEFORE any Solana transaction is built or sent when
    /// a failed-on-chain guard blocks it. No-op when both switches are off.
    pub(crate) fn guard_check(
        &self,
        target: &GuardTarget,
    ) -> crate::error::Result<Option<crate::guards::InFlight>> {
        self.guards.refuse_if_blocked(target)
    }

    /// The span cap one eth_getLogs query is held to: the address cap when it is
    /// set and the query names an address, otherwise the general cap.
    pub(crate) fn effective_get_logs_cap(
        general: Option<u64>,
        with_address: Option<u64>,
        names_address: bool,
    ) -> Option<u64> {
        if names_address {
            with_address.or(general)
        } else {
            general
        }
    }

    /// Pure guard for the eth_getLogs block span. `None` cap = uncapped
    /// (default-off). An inverted range (`from > to`) is zero blocks, not a
    /// violation — it falls through and returns empty like today. On
    /// violation returns the message for the -32005 response.
    pub(crate) fn validate_get_logs_range(
        cap: Option<u64>,
        from: u64,
        to: u64,
    ) -> std::result::Result<(), String> {
        let Some(cap) = cap else { return Ok(()) };
        let span = to.saturating_sub(from).saturating_add(1);
        if from <= to && span > cap {
            return Err(format!(
                "eth_getLogs block range too wide: {span} blocks requested, max {cap} — paginate the query"
            ));
        }
        Ok(())
    }

    /// Run a synchronous read-path emulation closure on the dedicated read pool
    /// if one is configured, else inline on the async worker (today's behavior).
    /// When offloaded, a panic or pool error surfaces as an `ApiError`; the
    /// write/confirm path (separate threads) is never affected.
    pub(crate) async fn offload<F, R, E>(&self, f: F) -> crate::error::Result<R>
    where
        F: FnOnce() -> std::result::Result<R, E> + Send + 'static,
        R: Send + 'static,
        E: Into<crate::error::ApiError> + Send + 'static,
    {
        match &self.read_pool {
            Some(pool) => pool
                .run(f)
                .await
                .map_err(|e| crate::error::ApiError::custom(format!("read pool: {e}")))?
                .map_err(Into::into),
            None => f().map_err(Into::into),
        }
    }

    /// [`Self::offload`] for work that calls `Handle::block_on` (the bounded
    /// account reader of the pre-instruction emulation). With a read pool it is
    /// identical to `offload`: a pool worker is not a runtime thread. Without
    /// one, `blocking` work runs under `spawn_blocking`, because `block_on` on a
    /// runtime worker panics; `!blocking` work runs inline, exactly as `offload`.
    pub(crate) async fn offload_blocking_without_pool<F, R, E>(
        &self,
        blocking: bool,
        f: F,
    ) -> crate::error::Result<R>
    where
        F: FnOnce() -> std::result::Result<R, E> + Send + 'static,
        R: Send + 'static,
        E: Into<crate::error::ApiError> + Send + 'static,
    {
        if blocking && self.read_pool.is_none() {
            return run_in_spawn_blocking(f).await;
        }
        self.offload(f).await
    }

    /// [`Self::offload`] for a future: with a read pool, the future is driven to
    /// completion on one read-pool worker (so at most as many run at once as the
    /// pool has workers, and a full queue sheds with `read pool at capacity`);
    /// without one, it is awaited here, as before. Used by
    /// `rome_composeExternalDepositV1` with pre-instructions, whose SDK call
    /// runs its own blocking work: that work now starts only from a pool worker.
    pub(crate) async fn offload_future<Fut, R, E>(&self, fut: Fut) -> crate::error::Result<R>
    where
        Fut: std::future::Future<Output = std::result::Result<R, E>> + Send + 'static,
        R: Send + 'static,
        E: Into<crate::error::ApiError> + Send + 'static,
    {
        match &self.read_pool {
            Some(pool) => pool
                .run_future(fut)
                .await
                .map_err(|e| crate::error::ApiError::custom(format!("read pool: {e}")))?
                .map_err(Into::into),
            None => fut.await.map_err(Into::into),
        }
    }

    /// Pure routing predicate: `true` iff a single-rollup `RheaTx` arriving
    /// via `eth_sendRawTransaction` SHOULD be auto-promoted to the bundle
    /// path because (a) the bundler is configured and (b) the operator has
    /// set an `evm_priority_fee_threshold_wei` AND (c) the EVM tx's
    /// `maxPriorityFeePerGas` is at or above that threshold.
    ///
    /// JB6.2 plugs this predicate into `eth_sendRawTransaction`. Default-off
    /// invariant: returns `false` whenever any of the three conditions
    /// fails — most importantly, when `bundler.is_none()`.
    pub(crate) fn should_auto_promote(
        bundler: Option<&ProxyBundler>,
        tx_priority_fee_wei: u128,
    ) -> bool {
        match bundler.and_then(|b| b.config.evm_priority_fee_threshold_wei) {
            Some(threshold) => tx_priority_fee_wei >= threshold,
            None => false,
        }
    }

    /// Pure routing predicate: `true` iff `eth_sendRawTransaction` should route
    /// through the batch coalescer (the operator wired a `batching` config and a
    /// [`Batcher`] was constructed at startup). Default-off: `None` ⇒ `false` ⇒
    /// the original per-tx submit path, byte-identical to today.
    pub(crate) fn should_batch(batcher: Option<&Batcher>) -> bool {
        batcher.is_some()
    }

    /// Start the RPC server.
    pub async fn start_rpc_server(
        self,
        host: SocketAddr,
        max_connections: Option<u32>,
        max_batch_size: Option<u32>,
    ) -> anyhow::Result<ServerHandle> {
        let max_conn = max_connections.unwrap_or_else(default_max_connections);
        let max_batch = max_batch_size.unwrap_or(DEFAULT_MAX_BATCH_SIZE);
        tracing::info!(
            "Starting the RPC server at {host} (max_connections: {max_conn}, max_batch_size: {max_batch})"
        );

        let redactor = self.redactor.clone();
        if let Some(drain) = self.drain.clone() {
            let (handle, _) = crate::shutdown::serve(
                host,
                max_conn,
                max_batch,
                redactor,
                drain,
                self.into_rpc_module(),
            )
            .await?;
            return Ok(handle);
        }
        let metrics_layer = RpcServiceBuilder::new()
            .layer_fn(|service| MetricsMiddleware { service })
            .layer_fn(move |service| crate::redact::RedactMiddleware {
                service,
                redactor: redactor.clone(),
            })
            .layer_fn(|service| crate::node_panic::NodePanicMiddleware { service });

        // `max_connections` is a global connection cap and `max_batch_size`
        // bounds the calls one request can fan out to. Per-IP rate limiting
        // is expected at the reverse proxy in front of this server.
        let rpc = ServerBuilder::default()
            .max_connections(max_conn)
            .set_batch_request_config(BatchRequestConfig::Limit(max_batch))
            .set_rpc_middleware(metrics_layer)
            .build(host)
            .await
            .context("Unable to start the RPC server")?;

        Ok(rpc.start(self.into_rpc_module()))
    }

    /// Every method the proxy serves.
    fn into_rpc_module(self) -> RpcModule<()> {
        let mut module = RpcModule::new(());
        module.merge(EthServer::into_rpc(self.clone())).unwrap();
        module.merge(RomeServer::into_rpc(self)).unwrap();
        module
    }
}

/// Batch-size cap when the operator hasn't set `max_batch_size`. High enough
/// for indexers (e.g. Blockscout) and client-side batching (viem defaults to
/// 1000) while still bounding a single request's emulation fan-out.
pub(crate) const DEFAULT_MAX_BATCH_SIZE: u32 = 1000;

/// Inbound connection cap when the operator hasn't set `max_connections`:
/// half the process fd limit (leaving headroom for outbound RPC / DB /
/// fresh-per-call read connections), floored at 100. Derived from the actual
/// limit — no machine-specific magic number.
fn derive_max_connections(fd_soft_limit: u64) -> u32 {
    let half = (fd_soft_limit / 2).min(u32::MAX as u64) as u32;
    half.max(100)
}

/// Read the process `RLIMIT_NOFILE` soft limit and derive the inbound cap.
/// Falls back to the floor (100) if the limit can't be read.
fn default_max_connections() -> u32 {
    let mut rlim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: valid resource id and a fully-initialized rlimit out-param.
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rlim) };
    if rc != 0 {
        return 100;
    }
    derive_max_connections(rlim.rlim_cur as u64)
}

/// How often [`wait_for_receipt`] re-reads the receipt.
const RECEIPT_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Wait until `fetch` yields a receipt, or `budget_ms` runs out, so a wallet's
/// first receipt check right after a send finds it. Returns `true` when a
/// receipt was seen. It never fails the send: a fetch error or a fetch that
/// outlives the budget is logged at debug with the hash and the elapsed time,
/// and the wait ends. `budget_ms == 0` returns at once without calling `fetch`.
/// With `pg_reads_off_workers` off the read runs inline on the worker and cannot
/// be cut short, so the wait can overrun the budget by one receipt read.
pub(crate) async fn wait_for_receipt<T, E, Fut>(
    budget_ms: u64,
    tx_hash: &H256,
    mut fetch: impl FnMut() -> Fut,
) -> bool
where
    E: std::fmt::Debug,
    Fut: std::future::Future<Output = Result<Option<T>, E>>,
{
    if budget_ms == 0 {
        return false;
    }
    let start = tokio::time::Instant::now();
    let budget = Duration::from_millis(budget_ms);
    loop {
        let remaining = budget.saturating_sub(start.elapsed());
        match tokio::time::timeout(remaining, fetch()).await {
            Ok(Ok(Some(_))) => return true,
            Ok(Ok(None)) => {}
            Ok(Err(e)) => {
                tracing::debug!(
                    "eth_send_raw_transaction: receipt wait for {:?} ended on a read error after {:?}: {:?}",
                    tx_hash,
                    start.elapsed(),
                    e
                );
                return false;
            }
            Err(_) => break,
        }
        let remaining = budget.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            break;
        }
        tokio::time::sleep(RECEIPT_POLL_INTERVAL.min(remaining)).await;
    }
    tracing::debug!(
        "eth_send_raw_transaction: receipt wait for {:?} ran out after {:?}; returning the hash",
        tx_hash,
        start.elapsed()
    );
    false
}

/// Run `f` on tokio's blocking pool, where `Handle::block_on` is allowed.
/// A panic or cancellation becomes an `ApiError`, not a dropped connection.
async fn run_in_spawn_blocking<F, R, E>(f: F) -> crate::error::Result<R>
where
    F: FnOnce() -> std::result::Result<R, E> + Send + 'static,
    R: Send + 'static,
    E: Into<crate::error::ApiError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| crate::error::ApiError::custom(format!("blocking task: {e}")))?
        .map_err(Into::into)
}

#[cfg(test)]
mod tests {
    //! Tests cover the **default-off invariant** at the predicate level:
    //! `Proxy::should_auto_promote` returns `false` whenever the bundler is
    //! absent, the threshold is absent, or the tx's `maxPriorityFeePerGas`
    //! falls below the threshold. JB6.2 plugs this predicate into
    //! `eth_sendRawTransaction`; pinning the boolean logic here means the
    //! handler-side wiring is mechanical on top of an already-tested
    //! decision function.
    //!
    //! We construct a [`ProxyBundler`] via a hidden test seam
    //! (`build_wiremock_backed_bundler`) when needed, but most tests
    //! exercise the `None`-bundler branches and don't require a live client.
    use super::*;

    /// With no read pool, work that calls `Handle::block_on` (the bounded
    /// account reader of the pre-instruction emulation) must run under
    /// `spawn_blocking`: inline on a runtime worker it panics with "Cannot start
    /// a runtime from within a runtime". This is the exact call the SDK reader
    /// makes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn block_on_work_without_a_pool_runs_under_spawn_blocking() {
        let handle = tokio::runtime::Handle::current();
        let out: crate::error::Result<u32> = run_in_spawn_blocking(move || {
            Ok::<u32, crate::error::ApiError>(handle.block_on(async { 7 }))
        })
        .await;
        assert_eq!(out.unwrap(), 7);

        // And a panic in the work is an error answer, not a crash.
        let out: crate::error::Result<u32> = run_in_spawn_blocking(
            || -> std::result::Result<u32, crate::error::ApiError> { panic!("boom") },
        )
        .await;
        assert!(out.is_err());
    }

    /// Default-off: with no bundler configured, no tx (regardless of its
    /// priority fee) is auto-promoted. This is the load-bearing invariant
    /// for proxy configs that omit the `jito_bundler` section entirely.
    #[test]
    fn no_bundler_means_no_auto_promotion() {
        // Even with a sky-high priority fee, no bundler => no promotion.
        assert!(!Proxy::should_auto_promote(None, u128::MAX));
        assert!(!Proxy::should_auto_promote(None, 0));
    }

    /// Default-off: with no batcher configured, no tx is coalesced — the
    /// load-bearing invariant for configs that omit the `batching` section.
    #[test]
    fn no_batcher_means_no_batching() {
        assert!(!Proxy::should_batch(None));
    }

    /// Default-off: with no `get_logs_max_block_range` configured, any span —
    /// including genesis-to-tip — passes. Deploy-order safety: this code can
    /// ship before the genesis-scanning clients are redeployed, and the cap
    /// flips on later via config alone.
    #[test]
    fn get_logs_range_uncapped_when_config_omitted() {
        assert!(Proxy::validate_get_logs_range(None, 0, u64::MAX).is_ok());
    }

    /// Capped: spans at the cap pass, one block past it errors with a message
    /// naming the span, the cap, and asking the caller to paginate.
    #[test]
    fn get_logs_range_cap_boundary() {
        // 10_000-block cap: [0, 9999] is exactly 10_000 blocks -> ok.
        assert!(Proxy::validate_get_logs_range(Some(10_000), 0, 9_999).is_ok());
        // [0, 10_000] is 10_001 blocks -> err.
        let err = Proxy::validate_get_logs_range(Some(10_000), 0, 10_000)
            .expect_err("span over cap must error");
        assert!(err.contains("10001"), "message must name the span: {err}");
        assert!(err.contains("10000"), "message must name the cap: {err}");
    }

    /// Inverted range (from > to) is not a cap violation — it yields zero
    /// blocks and falls through to the storage layer (which returns empty),
    /// matching today's behavior.
    #[test]
    fn get_logs_range_inverted_is_not_a_violation() {
        assert!(Proxy::validate_get_logs_range(Some(10), 50, 40).is_ok());
    }

    /// Default-off: with the address cap unset every query is held to the general
    /// cap, address or not.
    #[test]
    fn address_cap_unset_changes_nothing() {
        for names_address in [false, true] {
            assert_eq!(Proxy::effective_get_logs_cap(Some(100), None, names_address), Some(100));
            assert_eq!(Proxy::effective_get_logs_cap(None, None, names_address), None);
        }
    }

    /// Set: a query naming an address gets the wider cap; one with no address
    /// keeps the general cap.
    #[test]
    fn address_cap_applies_only_to_address_queries() {
        let with = Proxy::effective_get_logs_cap(Some(100), Some(1_000), true);
        assert_eq!(with, Some(1_000));
        assert!(Proxy::validate_get_logs_range(with, 0, 500).is_ok());
        assert!(Proxy::validate_get_logs_range(with, 0, 1_000).is_err());

        let without = Proxy::effective_get_logs_cap(Some(100), Some(1_000), false);
        assert_eq!(without, Some(100));
        assert!(Proxy::validate_get_logs_range(without, 0, 500).is_err());
    }

    /// `bundler.is_some()` but `threshold.is_none()` is the
    /// "instantiated-but-not-routed" production-safety case (operator opts
    /// into bundle plumbing without enabling per-tx auto-promotion). MUST
    /// return `false` for every priority-fee value.
    #[tokio::test]
    async fn bundler_without_threshold_means_no_auto_promotion() {
        let bundler = build_wiremock_backed_bundler(None).await;
        // No threshold => no promotion regardless of fee.
        assert!(!Proxy::should_auto_promote(Some(&bundler), 0));
        assert!(!Proxy::should_auto_promote(Some(&bundler), u128::MAX));
    }

    /// When both bundler + threshold are configured, promotion is gated on
    /// `tx_priority_fee_wei >= threshold`.
    #[tokio::test]
    async fn bundler_with_threshold_promotes_at_or_above_threshold() {
        let threshold = 1_000_000_000u128; // 1 gwei
        let bundler = build_wiremock_backed_bundler(Some(threshold)).await;

        // Below threshold: no promotion.
        assert!(!Proxy::should_auto_promote(Some(&bundler), threshold - 1));
        // At threshold: promote.
        assert!(Proxy::should_auto_promote(Some(&bundler), threshold));
        // Above threshold: promote.
        assert!(Proxy::should_auto_promote(Some(&bundler), threshold + 1));
    }

    /// Smoke-build a `JitoBundleClient` against an unreachable URL. We
    /// deliberately use a URL that won't respond — the test asserts the
    /// constructor fails fast (no panic, no hang) so the predicate-level
    /// tests above don't accidentally exercise live HTTP. If
    /// `JitoBundleClient::new` ever changes to lazy-init, this test pins
    /// that contract change for review.
    #[tokio::test]
    async fn jito_bundle_client_new_fails_fast_on_unreachable_url() {
        use rome_jito_bundler::{
            BundlerConfig, Cluster, FallbackPolicy, LandingTarget, TipStrategy,
        };
        let cfg = BundlerConfig {
            cluster: Cluster::Devnet,
            block_engine_url: Some(
                "http://127.0.0.1:1/api/v1/bundles".to_string(),
            ),
            enable_for_cross_rollup: true,
            default_tip_strategy: TipStrategy::Fixed { lamports: 50_000 },
            default_landing_target: LandingTarget::BySlots { slots: 5 },
            default_fallback_policy: FallbackPolicy::FallbackToSequential,
            min_tip_lamports: 1_000,
            max_tip_lamports: 10_000_000,
            poll_interval_ms: 5_000,
            http_timeout_ms: 100, // fast-fail
            evm_priority_fee_threshold_wei: None,
            ..Default::default()
        };
        // Expect Err: `getTipAccounts` priming call against unreachable URL.
        let res = JitoBundleClient::new(&cfg).await;
        assert!(res.is_err(), "expected unreachable URL to surface as Err");
    }

    /// Build a [`ProxyBundler`] for predicate-level tests.
    ///
    /// `JitoBundleClient::new` makes one HTTP call (`getTipAccounts`) to
    /// prime the tip-account cache. We back it with a `wiremock` server
    /// that immediately returns a valid `getTipAccounts` response so the
    /// constructor succeeds without hitting any real Block Engine. The
    /// resulting [`ProxyBundler`] is used purely as a `Some(_)` placeholder
    /// for `should_auto_promote`; no further HTTP traffic flows during
    /// these tests.
    ///
    /// JB7 will exercise the full submit/await cycle against a real
    /// Block Engine (a dedicated test Block Engine). For JB6.2,
    /// wiremock is sufficient.
    async fn build_wiremock_backed_bundler(threshold_wei: Option<u128>) -> ProxyBundler {
        use rome_jito_bundler::{Cluster, FallbackPolicy, LandingTarget, TipStrategy};
        // Spin up a tiny wiremock server. Mounting `getTipAccounts` is
        // sufficient — `JitoBundleClient::new` only primes the tip-account
        // cache during construction; the predicate tests above don't make
        // any further HTTP calls.
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::body_partial_json(serde_json::json!({
                "method": "getTipAccounts"
            })))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": [
                        // Solana System Program — placeholder; tests don't actually submit bundles.
                        "11111111111111111111111111111111"
                    ],
                }),
            ))
            .mount(&server)
            .await;

        let cfg = BundlerConfig {
            cluster: Cluster::Devnet,
            block_engine_url: Some(format!("{}/api/v1/bundles", server.uri())),
            enable_for_cross_rollup: true,
            default_tip_strategy: TipStrategy::Fixed { lamports: 50_000 },
            default_landing_target: LandingTarget::BySlots { slots: 5 },
            default_fallback_policy: FallbackPolicy::FallbackToSequential,
            min_tip_lamports: 1_000,
            max_tip_lamports: 10_000_000,
            poll_interval_ms: 5_000,
            http_timeout_ms: 1_000,
            evm_priority_fee_threshold_wei: threshold_wei,
            ..Default::default()
        };
        let client = JitoBundleClient::new(&cfg)
            .await
            .expect("wiremock-backed JitoBundleClient::new should succeed");
        ProxyBundler { client, config: cfg }
    }

    #[test]
    fn derive_max_connections_floors_at_100() {
        // Never below the historical floor, even on a tiny fd limit.
        assert_eq!(derive_max_connections(0), 100);
        assert_eq!(derive_max_connections(50), 100);
        assert_eq!(derive_max_connections(200), 100);
    }

    #[test]
    fn derive_max_connections_scales_with_fd_limit() {
        // Half the fd limit (leaving headroom for outbound RPC/DB), derived —
        // not a machine-specific magic number.
        assert_eq!(derive_max_connections(1024), 512);
        assert_eq!(derive_max_connections(65536), 32768);
    }

    #[test]
    fn derive_max_connections_is_not_a_fixed_number() {
        assert!(derive_max_connections(100_000) > derive_max_connections(10_000));
    }

    // ── Filter-registry bounds (DoS: unbounded eth_newFilter map) ───────────
    // Instant math uses ADDITION only (base + age) so it never underflows the
    // monotonic clock on a freshly-booted CI host.

    fn dummy_state() -> FilterState {
        FilterState::NewBlocks { last_block: 0 }
    }

    #[test]
    fn evict_expired_filters_drops_only_stale_entries() {
        let base = Instant::now();
        let ttl = Duration::from_secs(300);
        let mut map: HashMap<u64, Filter> = HashMap::new();
        let filter = |last_touched| Filter {
            state: dummy_state(),
            last_touched,
            poll: Arc::new(tokio::sync::Mutex::new(())),
        };
        map.insert(1, filter(base)); // will be 400s old
        map.insert(2, filter(base + Duration::from_secs(390))); // 10s old

        // Sweep "now" = base + 400s: entry 1 is 400s idle (>= ttl) → gone; entry 2 is 10s → kept.
        evict_expired_filters(&mut map, base + Duration::from_secs(400), ttl);
        assert!(!map.contains_key(&1), "stale filter (400s idle) must be evicted");
        assert!(map.contains_key(&2), "fresh filter (10s idle) must survive");
    }

    #[test]
    fn insert_bounded_filter_refuses_at_capacity_then_ttl_makes_room() {
        let counter = AtomicU64::new(0);
        let ttl = Duration::from_secs(300);
        let max = 2usize;
        let now = Instant::now();
        let mut map: HashMap<u64, Filter> = HashMap::new();

        // Fill to capacity with fresh entries.
        assert!(insert_bounded_filter(&mut map, &counter, dummy_state(), now, max, ttl).is_some());
        assert!(insert_bounded_filter(&mut map, &counter, dummy_state(), now, max, ttl).is_some());
        assert_eq!(map.len(), max);

        // Full of FRESH entries → next insert is refused (fail-closed), map unchanged.
        assert!(
            insert_bounded_filter(&mut map, &counter, dummy_state(), now, max, ttl).is_none(),
            "a full registry of fresh filters must refuse new filters"
        );
        assert_eq!(map.len(), max, "a refused insert must not grow the map");

        // Advance past the TTL: the fresh entries are now stale → eviction frees
        // room and the insert succeeds, but the map still never exceeds `max`.
        let later = now + ttl + Duration::from_secs(1);
        assert!(
            insert_bounded_filter(&mut map, &counter, dummy_state(), later, max, ttl).is_some(),
            "expired entries must be evicted to admit a new filter"
        );
        assert!(map.len() <= max, "registry must never exceed max after insert");
    }

    // ── wait_for_receipt (send_waits_for_receipt_ms) ──────────────────────────

    use std::sync::atomic::{AtomicU32, Ordering as AtomicOrdering};

    /// Off (0): the fetch is never called.
    #[tokio::test(start_paused = true)]
    async fn receipt_wait_off_does_no_read() {
        let calls = AtomicU32::new(0);
        let seen = wait_for_receipt(0, &H256::zero(), || {
            calls.fetch_add(1, AtomicOrdering::SeqCst);
            async { Ok::<_, String>(Some(1u8)) }
        })
        .await;
        assert!(!seen);
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 0);
    }

    /// On: returns as soon as the fetch yields a receipt, polling every 50 ms.
    #[tokio::test(start_paused = true)]
    async fn receipt_wait_returns_when_receipt_appears() {
        let calls = AtomicU32::new(0);
        let start = tokio::time::Instant::now();
        let seen = wait_for_receipt(2000, &H256::zero(), || {
            let n = calls.fetch_add(1, AtomicOrdering::SeqCst) + 1;
            async move { Ok::<_, String>((n >= 3).then_some(1u8)) }
        })
        .await;
        assert!(seen);
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 3);
        assert_eq!(start.elapsed(), Duration::from_millis(100));
    }

    /// On, no receipt ever: the wait ends at the budget (hash is returned by the caller).
    #[tokio::test(start_paused = true)]
    async fn receipt_wait_gives_up_at_budget() {
        let start = tokio::time::Instant::now();
        let seen = wait_for_receipt(200, &H256::zero(), || async { Ok::<Option<u8>, String>(None) }).await;
        assert!(!seen);
        assert_eq!(start.elapsed(), Duration::from_millis(200));
    }

    /// A fetch that never answers cannot hold the send past the budget.
    #[tokio::test(start_paused = true)]
    async fn receipt_wait_hung_fetch_stops_at_budget() {
        let start = tokio::time::Instant::now();
        let seen = wait_for_receipt(200, &H256::zero(), || async {
            std::future::pending::<Result<Option<u8>, String>>().await
        })
        .await;
        assert!(!seen);
        assert_eq!(start.elapsed(), Duration::from_millis(200));
    }

    /// A fetch error ends the wait without failing anything.
    #[tokio::test(start_paused = true)]
    async fn receipt_wait_fetch_error_does_not_fail_the_send() {
        let calls = AtomicU32::new(0);
        let seen = wait_for_receipt(2000, &H256::zero(), || {
            calls.fetch_add(1, AtomicOrdering::SeqCst);
            async { Err::<Option<u8>, _>("storage down".to_string()) }
        })
        .await;
        assert!(!seen);
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);
    }
}

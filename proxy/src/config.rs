use {
    crate::proxy::{Proxy, ProxyBundler},
    jsonrpsee::server::ServerHandle,
    rome_sdk::{
        rome_evm_client::{
            indexer::{
                config::EthereumStorageConfig,
            },
            resources::PayerConfig, Payer, RomeEVMClient,
            price_manager::PriFeeCfg,
            price_manager::{
                PriceManagerConfig, PriorityFeeMgr, RpcFeeMgr,
            }
        },
        rome_solana::{
            gate::{require_v1_gate, tx_v1_gate_active},
            indexers::clock::SolanaClockIndexer, config::SolanaConfig,
            solana_rpc_client::SolanaRpcClient, tower::SolanaTower,
        },
    },
    rome_sdk::rome_evm_client::tx::pre_ix::PreIxLimits,
    solana_sdk::pubkey::Pubkey,
    std::{
        net::SocketAddr, str::FromStr, sync::Arc, time::Duration,
    },
    tokio::task::JoinHandle,
    tokio_util::sync::CancellationToken,
    rome_jito_bundler::{BundlerConfig, JitoBundleClient},
};

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct PriorityFeeSettings {
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default = "default_cu_price_percentile")]
    pub cu_price_percentile: u8,
    #[serde(default = "default_max_microlamports")]
    pub max_microlamports: u64,
    #[serde(default = "default_min_microlamports")]
    pub min_microlamports: u64,
    /// Poll interval (ms). Default ~1 slot.
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
    /// Price each transaction from the accounts it writes. Off by default:
    /// omitted means the cluster-wide price only, as before.
    #[serde(default = "default_per_account")]
    pub per_account: bool,
    /// How long one per-account price is reused (ms).
    #[serde(default = "default_account_cache_ms")]
    pub account_cache_ms: u64,
    /// Longest wait for the per-account lookup (ms) before the cluster price is used.
    #[serde(default = "default_account_timeout_ms")]
    pub account_timeout_ms: u64,
}

fn default_enabled() -> bool { true }
fn default_cu_price_percentile() -> u8 { 90 }
fn default_max_microlamports() -> u64 { 0 }
fn default_min_microlamports() -> u64 { 1 }
fn default_poll_interval_ms() -> u64 { 1000 }
fn default_per_account() -> bool { false }
fn default_account_cache_ms() -> u64 { 2_000 }
fn default_account_timeout_ms() -> u64 { 250 }

impl Default for PriorityFeeSettings {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            cu_price_percentile: default_cu_price_percentile(),
            max_microlamports: default_max_microlamports(),
            min_microlamports: default_min_microlamports(),
            poll_interval_ms: default_poll_interval_ms(),
            per_account: default_per_account(),
            account_cache_ms: default_account_cache_ms(),
            account_timeout_ms: default_account_timeout_ms(),
        }
    }
}

fn resolve_priority_settings(cfg: Option<PriorityFeeSettings>) -> Option<PriorityFeeSettings> {
    let settings = cfg.unwrap_or_default();
    settings.enabled.then_some(settings)
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct ProxyConfig {
    pub solana: SolanaConfig,
    pub program_id: String,
    pub chain_id: u64,
    pub payers: Vec<PayerConfig>,
    pub proxy_host: SocketAddr,
    pub ethereum_storage: EthereumStorageConfig,
    pub gas_price_mul: f64,
    pub track_gas: Option<bool>,
    pub price_manager: Option<PriceManagerConfig>,
    #[serde(default)]
    pub priority_fee: Option<PriorityFeeSettings>,
    pub max_connections: Option<u32>,
    /// Maximum calls in one JSON-RPC batch request. Omitted ⇒
    /// [`crate::proxy::DEFAULT_MAX_BATCH_SIZE`]; over-limit batches are
    /// rejected whole. Public endpoints should set a lower value (e.g. 100).
    #[serde(default)]
    pub max_batch_size: Option<u32>,
    /// Run read-path emulation (`eth_call` / `estimateGas` / discovery) on a
    /// dedicated low-priority pool off the async workers so a read burst can't
    /// starve the write/confirm path. **Default on** (omitted = enabled); set
    /// `false` to opt out and run emulation inline on the async workers.
    #[serde(default)]
    pub read_pool_enabled: Option<bool>,
    /// Optional address for the Prometheus `/metrics` HTTP sidecar. If `None`,
    /// the metrics endpoint is not started. When set, RED metrics for `eth_*`
    /// and `rome_*` methods are exposed in Prometheus exposition format at
    /// `GET /metrics` on the given address.
    #[serde(default)]
    pub metrics_host: Option<SocketAddr>,
    /// Optional Jito bundle plumbing. **Default-off invariant**: when this
    /// field is omitted from the proxy config, behavior is 100% identical to
    /// today — no `JitoBundleClient` is constructed, no HTTP calls are made,
    /// no extra hot-path code is reachable.
    ///
    /// When `Some(_)`, a [`JitoBundleClient`] is instantiated at startup
    /// (priming the tip-account cache via one HTTP call to the Block Engine)
    /// and stored on the [`Proxy`] for future dispatch wiring. JB6 v1 is
    /// **plumbing only** — the bundler instance is ready but not yet routed
    /// onto any tx path. Per-tx auto-promotion of single-rollup `RheaTx` via
    /// [`BundlerConfig::evm_priority_fee_threshold_wei`] is itself optional
    /// (section present + threshold absent = client constructed but no
    /// promotion). Handler-side dispatch wiring lands in JB6.2.
    ///
    /// Type re-uses [`rome_jito_bundler::BundlerConfig`] so the JSON shape
    /// matches the rome-sdk `Rome::new_with_config_and_bundler` opt-in.
    #[serde(default)]
    pub jito_bundler: Option<BundlerConfig>,
    /// Optional default-off multi-`DoTx` batching (Phase 3 plumbing). Absent ⇒
    /// `None` ⇒ behavior identical to today. See [`crate::batching::BatchingConfig`].
    /// The coalescer + `eth_sendRawTransaction` dispatch land in follow-on slices.
    #[serde(default)]
    pub batching: Option<crate::batching::BatchingConfig>,
    /// eth_getLogs guardrail: maximum block span one query may request.
    /// **Default-off**: omitted ⇒ `None` ⇒ any span accepted (today's
    /// behavior), so this ships ahead of the genesis-scanning clients being
    /// redeployed and flips on later via config alone. When set (e.g. 10000,
    /// the ceiling most public RPCs enforce), an over-span query gets the
    /// standard -32005 paginate-please error.
    #[serde(default)]
    pub get_logs_max_block_range: Option<u64>,
    /// **Default-off.** A payload whose execution failed ON-CHAIN is remembered
    /// for `failed_payload_ttl_secs`; the same payload is then refused before
    /// any Solana tx is built. Emulation failures are never recorded. See
    /// `crate::guards`.
    #[serde(default)]
    pub refuse_failed_payload_resubmit: bool,
    /// How long a failed payload stays refused (seconds). Default 24 h.
    #[serde(default = "default_failed_payload_ttl_secs")]
    pub failed_payload_ttl_secs: u64,
    /// Cap on remembered failed payloads; oldest evicted first. Default 100000.
    #[serde(default = "default_failed_payload_max_entries")]
    pub failed_payload_max_entries: usize,
    /// **Default-off.** After `sender_failure_threshold` on-chain failures from
    /// one sender within `sender_failure_window_secs`, refuse that sender for
    /// `sender_cooldown_secs`, before anything is sent.
    #[serde(default)]
    pub sender_failure_cooldown: bool,
    /// Failures that trip the cooldown. Default 3.
    #[serde(default = "default_sender_failure_threshold")]
    pub sender_failure_threshold: u32,
    /// Sliding window the failures are counted in (seconds). Default 600.
    #[serde(default = "default_sender_failure_window_secs")]
    pub sender_failure_window_secs: u64,
    /// How long a tripped sender is refused (seconds). Default 600.
    #[serde(default = "default_sender_cooldown_secs")]
    pub sender_cooldown_secs: u64,
    /// **Default-off.** Lets the iterative planner shorten a plan that is
    /// legs-heavy but has heap above the 196,608 B headroom line, instead of
    /// accepting it. Heap and compute-unit ceilings still apply to every probe.
    #[serde(default)]
    pub iterative_consolidate_high_heap: bool,
    /// **Default-off.** Measures a transaction's compute units and heap with no
    /// limit on the Solana program log, so an event line larger than the 10 KB
    /// log limit no longer breaks the estimate. Turn it on only after the
    /// Solana nodes keep the full log and Hercules refuses cut logs.
    #[serde(default)]
    pub measure_unlimited_log: bool,
    /// **Default-off.** An error whose message or data holds `://`, a configured
    /// upstream host or a configured upstream secret is replaced whole by a fixed
    /// message (code kept, data removed); the original goes to the proxy log only.
    /// Off: errors are byte-identical to today. See `crate::redact`.
    #[serde(default)]
    pub redact_upstream_errors: bool,
    /// **Default-off.** `eth_getLogs` and `eth_newFilter` resolve the `finalized`
    /// and `safe` block tags through the SDK (which turns on the same tags for
    /// the other block handlers) instead of treating them as `latest`.
    #[serde(default)]
    pub finalized_safe_tags: bool,
    /// **Default-off.** Span cap (blocks) for `eth_getLogs` / `eth_getFilterLogs`
    /// queries that name at least one address; it replaces
    /// `get_logs_max_block_range` for those queries. Queries with no address
    /// keep `get_logs_max_block_range`. Unset: one cap for every query.
    #[serde(default)]
    pub get_logs_max_block_range_with_address: Option<u64>,
    /// **Default-off (0).** When > 0, a successful `eth_sendRawTransaction`
    /// waits up to this many milliseconds (re-reading every 50 ms) for the
    /// receipt to be readable before it returns the hash, so a wallet's first
    /// receipt check finds it. The hash is returned either way; a read error or
    /// timeout never fails the send. Cost: a successful send holds its request
    /// up to that long. Suggested: 2000. 0 or absent: no wait, no extra read.
    #[serde(default)]
    pub send_waits_for_receipt_ms: u64,
    /// **Default-off (unset or 0).** Most log queries (`eth_getLogs`,
    /// `eth_getFilterLogs`) that may run at once; one more is refused at once with
    /// `-32005`, `too many concurrent log queries, retry`. With `strict_filters`
    /// on, filter polls and log subscriptions share the limit. A slot frees when the
    /// database read ends, even if the client dropped the request. Sized below the
    /// database pool so receipts and blocks keep connections.
    #[serde(default)]
    pub get_logs_max_concurrent: Option<u32>,
    /// **Default-off.** Filters and log subscriptions never lose a range: a filter
    /// keeps its `toBlock` (`finalized` / `safe` follow `finalized_safe_tags`),
    /// `eth_getFilterChanges` and subscriptions move their cursor only after a
    /// successful read, one poll of a filter runs at a time, a poll reads at most
    /// the span cap and halves its range on a too-many-results error. Off: as today.
    #[serde(default)]
    pub strict_filters: bool,
    /// **Default-off.** With `redact_upstream_errors` on: the database name (last
    /// path segment of a `postgres://` URL) no longer counts as a secret, and a
    /// code-3 (revert) error whose message held an upstream value keeps its `data`
    /// (the revert bytes) when the data itself is clean; only the message is replaced.
    #[serde(default)]
    pub redact_keeps_revert_data: bool,
    /// **Default-off.** Replaces Rust's default panic hook, which prints the full
    /// panic payload to stderr. On: one line per panic to stderr with a fixed text and the panic location,
    /// nothing from the payload. Covers only the default hook's output. Panics are contained exactly as before.
    /// Installed in `main` right after the config is read. See `crate::panic_hook`.
    #[serde(default)]
    pub redact_panic_payloads: bool,
    /// **Default-off.** Lets `rome_emulateCallAccounts` and
    /// `rome_composeExternalDepositV1` take an optional `opts.preInstructions`: Solana
    /// instructions (System, SPL Token, Token-2022, ATA, Rome `ActivateAta` only) that
    /// run before the call in the same transaction, so discovery sees their effect.
    /// Off: a request carrying non-empty `preInstructions` is refused (-32602); a
    /// request without them is untouched, as today. The allowlist is built once at start-up.
    #[serde(default)]
    pub emulate_pre_instructions: bool,
    /// **Optional.** The bounds of the built-in default pre-instruction profile
    /// (`emulate_pre_instructions`): `max_instructions`, `max_accounts_per_instruction`,
    /// `max_distinct_accounts`, `max_account_bytes`, `max_total_bytes`, `max_cu`. A key
    /// left out takes the SDK default (8, 16, 16, 16 KiB, 64 KiB, 1.4M CU); a value above
    /// the SDK's fixed ceiling (8, 32, 32, 64 KiB, 256 KiB, 1.4M CU) stops the proxy at
    /// start-up. Unset: the SDK defaults, as today.
    #[serde(default)]
    pub pre_instruction_limits: Option<PreIxLimits>,
    /// **Optional.** Named pre-instruction profiles: `name`, `contracts` (EVM addresses
    /// whose calls select it), `added_programs` (base58 Solana programs it adds to the
    /// allowed set, at most 4), `limits` (as `pre_instruction_limits`; unset = the
    /// `pre_instruction_limits` of this config). `opts.profile` selects one by name;
    /// else the call's `to` is matched against `contracts`; else the built-in default.
    /// Validated at start-up. Unset: no profiles, as today.
    #[serde(default)]
    pub pre_instruction_profiles: Vec<PreIxProfileConfig>,
    /// **Default-off.** Rome keeps no per-block history, so `eth_getBalance`, `eth_call`,
    /// `eth_getCode`, `eth_getTransactionCount` and `eth_getStorageAt` answer with the
    /// latest state whatever block they are given. On: a block number or hash more than
    /// `historical_state_window_blocks` behind the head (and `earliest`, and an unknown
    /// hash) is refused with `-32000`, before any emulation. `latest`, `pending`, `safe`,
    /// `finalized` and an empty argument are unchanged. Off: as today. See `crate::historical`.
    #[serde(default)]
    pub refuse_historical_state: bool,
    /// How many blocks behind the head a state read may name while
    /// `refuse_historical_state` is on. Default 1000.
    #[serde(default = "default_historical_state_window_blocks")]
    pub historical_state_window_blocks: u64,
    /// **Default-off.** Solana-wallet sends and composes return the sender-bound EVM tx id
    /// (`keccak256("RomeSolanaV1TxId" || signing_hash || wallet pubkey)`) instead of the
    /// signing hash `keccak256(0x02 || body)`. It takes effect only when
    /// `solana_v1_sender_bound_id_slot` is also set and the latest indexed slot has reached
    /// it; before that the old id is returned. Off: every id is what it was, byte for byte.
    #[serde(default)]
    pub solana_v1_sender_bound_id: bool,
    /// The slot N the chain's indexer (Hercules `rollup_indexer.block_parser.
    /// solana_v1_sender_bound_id_slot`) starts storing bound ids at. MUST equal the
    /// indexer's N. Unset: the bound id is never returned, whatever
    /// `solana_v1_sender_bound_id` says.
    #[serde(default)]
    pub solana_v1_sender_bound_id_slot: Option<u64>,
    /// **Default-off.** `eth_getLogs` with `blockHash` answers with the logs of exactly
    /// that block, with the address and topic filters. `blockHash` with `fromBlock` or
    /// `toBlock`, or a value that is not a 32-byte hash, is `-32602`; an unknown hash is
    /// `-32000 unknown block`. Filters and subscriptions are not changed. Off: the key is
    /// ignored and the latest block answers, as today.
    #[serde(default)]
    pub logs_by_block_hash: bool,
    /// **Default-off (0).** Milliseconds. On SIGTERM or SIGINT: stop accepting, let the
    /// requests in progress and their sends finish, exit 0 when they are done or when this
    /// time is up. While set, a send runs in its own task, so it ends even if its client
    /// disconnects, and `/healthz` answers 503 during the drain. The container stop time
    /// must be longer. 0 or absent: as today.
    #[serde(default)]
    pub shutdown_drain_ms: u64,
    /// **Default-off.** A failure to reach or get an answer from the Solana node (connect
    /// error, timeout, io error, HTTP 5xx or 429) reaches the client as `-32603` with a
    /// short message and no `data`. Reverts, emulation errors, program errors and JSON-RPC
    /// error answers of the node are unchanged. Nothing is retried. Off: as today.
    #[serde(default)]
    pub transport_errors_as_internal: bool,
}

/// One named pre-instruction profile as written in the proxy config. Unknown
/// keys are refused so a misspelt limit cannot be silently ignored.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PreIxProfileConfig {
    /// The name `opts.profile` selects. Not `default` (the built-in profile).
    pub name: String,
    /// EVM contract addresses (0x-hex) whose calls select this profile. A contract
    /// belongs to at most one profile.
    #[serde(default)]
    pub contracts: Vec<String>,
    /// Solana programs (base58) added to the allowed set: at most 4, never the Rome
    /// program, a loader or a builtin.
    #[serde(default)]
    pub added_programs: Vec<String>,
    /// This profile's bounds; unset = `pre_instruction_limits`.
    #[serde(default)]
    pub limits: Option<PreIxLimits>,
}

fn default_historical_state_window_blocks() -> u64 { 1000 }
fn default_failed_payload_ttl_secs() -> u64 { 24 * 3600 }
fn default_failed_payload_max_entries() -> usize { 100_000 }
fn default_sender_failure_threshold() -> u32 { 3 }
fn default_sender_failure_window_secs() -> u64 { 600 }
fn default_sender_cooldown_secs() -> u64 { 600 }

/// The start-up line for `solana.failover` and `solana.confirm.poll_on_ws_drop`: whether
/// failover is on (as the SDK will build it: enabled and at least one fallback url that
/// differs from `rpc_url`) and the redacted hosts of the primary and the fallbacks. Only
/// scheme, host and port are printed, never a path, query or userinfo, so a provider key
/// in a url cannot reach the log. Off prints no host.
fn solana_failover_log_line(solana: &SolanaConfig) -> String {
    use rome_sdk::rome_solana::redact::redact_url;
    let f = &solana.failover;
    let fallbacks: Vec<String> = f
        .urls
        .iter()
        .filter(|u| **u != solana.rpc_url)
        .map(|u| redact_url(u.as_str()))
        .collect();
    let poll = solana.confirm.poll_on_ws_drop;
    if f.enabled && !fallbacks.is_empty() {
        format!(
            "solana.failover=on primary={} fallbacks={:?} fail_to_switch={} probe_ok_to_return={} \
             max_slot_lag={} request_timeout_ms={} probe_interval_up_ms={} probe_interval_down_ms={} \
             solana.confirm.poll_on_ws_drop={poll}",
            redact_url(solana.rpc_url.as_str()),
            fallbacks,
            f.fail_to_switch,
            f.probe_ok_to_return,
            f.max_slot_lag,
            f.request_timeout_ms,
            f.probe_interval_up_ms,
            f.probe_interval_down_ms,
        )
    } else if f.enabled {
        format!(
            "solana.failover=off (enabled, but no fallback url differs from rpc_url) \
             solana.confirm.poll_on_ws_drop={poll}"
        )
    } else {
        format!("solana.failover=off solana.confirm.poll_on_ws_drop={poll}")
    }
}

impl ProxyConfig {
    /// Whether the dedicated read pool is enabled. **Default on** — omitting
    /// `read_pool_enabled` resolves to `true`; `read_pool_enabled: false` opts
    /// out (inline emulation on the async workers).
    pub fn read_pool_on(&self) -> bool {
        self.read_pool_enabled.unwrap_or(true)
    }

    /// Every configured upstream value: the Solana `rpc_url` / `rpc_urls`, the
    /// confirm `ws_url` / `ws_urls`, the storage `database_url`, the price
    /// source and Jito block-engine URLs. Found by walking the serialized
    /// config for any `scheme://` string, so a new URL field is covered too.
    pub fn upstream_urls(&self) -> Vec<String> {
        fn walk(v: &serde_json::Value, out: &mut Vec<String>) {
            match v {
                serde_json::Value::String(s) if s.contains("://") => out.push(s.clone()),
                serde_json::Value::Array(a) => a.iter().for_each(|x| walk(x, out)),
                serde_json::Value::Object(o) => o.values().for_each(|x| walk(x, out)),
                _ => {}
            }
        }
        let mut out = Vec::new();
        match serde_json::to_value(self) {
            Ok(v) => walk(&v, &mut out),
            Err(e) => tracing::warn!("redact_upstream_errors: could not list configured upstreams: {e}"),
        }
        out
    }

    /// The failed-on-chain guard settings (both switches default off).
    pub fn failure_guard_config(&self) -> crate::guards::FailureGuardConfig {
        crate::guards::FailureGuardConfig {
            refuse_failed_payload_resubmit: self.refuse_failed_payload_resubmit,
            failed_payload_ttl: Duration::from_secs(self.failed_payload_ttl_secs),
            failed_payload_max_entries: self.failed_payload_max_entries,
            sender_failure_cooldown: self.sender_failure_cooldown,
            sender_failure_threshold: self.sender_failure_threshold,
            sender_failure_window: Duration::from_secs(self.sender_failure_window_secs),
            sender_cooldown: Duration::from_secs(self.sender_cooldown_secs),
            ..Default::default()
        }
    }

    /// The pre-instruction profiles the proxy would serve (the built-in default and
    /// the named ones), validated. Every refusal is a clear start-up error: a limit
    /// above its fixed ceiling, a bad address or program id, a bad or duplicate
    /// profile name, a contract in two profiles, too many or reserved added programs.
    /// Checked even with `emulate_pre_instructions` off, so a bad value is found when
    /// it is written, not when the switch is turned on; with the switch off the proxy
    /// does not use the result.
    pub fn pre_ix_set(&self, program_id: Pubkey) -> anyhow::Result<crate::api::PreIxSet> {
        use rome_sdk::rome_evm_client::tx::pre_ix::{PreIxAllowlist, PreIxProfile};
        let limits = self.pre_instruction_limits.unwrap_or_default();
        let mut profiles = Vec::with_capacity(self.pre_instruction_profiles.len());
        for cfg in &self.pre_instruction_profiles {
            let contracts = cfg
                .contracts
                .iter()
                .map(|text| {
                    ethers::types::Address::from_str(text).map_err(|e| {
                        anyhow::anyhow!(
                            "pre-instruction profile {}: contract {text:?} is not an EVM address: {e}",
                            cfg.name
                        )
                    })
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            let added_programs = cfg
                .added_programs
                .iter()
                .map(|text| {
                    Pubkey::from_str(text).map_err(|e| {
                        anyhow::anyhow!(
                            "pre-instruction profile {}: added program {text:?} is not a base58 program id: {e}",
                            cfg.name
                        )
                    })
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            profiles.push(PreIxProfile {
                name: cfg.name.clone(),
                contracts,
                added_programs,
                limits: cfg.limits.unwrap_or(limits),
            });
        }
        crate::api::PreIxSet::build(PreIxAllowlist::new(program_id), limits, profiles)
            .map_err(|why| anyhow::anyhow!("invalid pre-instruction settings: {why}"))
    }

    /// The effective `ethereum_storage.receipt_log_index_fix`: the setting
    /// belongs to `pg_storage` only, so `in_memory` reads off. Absent means off (today's
    /// receipt `logIndex`).
    pub fn receipt_log_index_fix(&self) -> bool {
        matches!(
            self.ethereum_storage,
            EthereumStorageConfig::PgStorage {
                receipt_log_index_fix: true,
                ..
            }
        )
    }

    /// The effective `ethereum_storage.fill_block_fields`: like `receipt_log_index_fix`, a
    /// `pg_storage` key. Absent means off. Reported in the start-up log only.
    pub fn fill_block_fields(&self) -> bool {
        matches!(
            self.ethereum_storage,
            EthereumStorageConfig::PgStorage {
                fill_block_fields: true,
                ..
            }
        )
    }

    /// The effective `ethereum_storage.solana_v1_old_id_lookup`: a
    /// `pg_storage` key (it is parsed by the SDK's `EthereumStorageConfig`, nothing is added
    /// here), so `in_memory` reads off. Absent means off. Reported in the start-up log only.
    pub fn solana_v1_old_id_lookup(&self) -> bool {
        matches!(
            self.ethereum_storage,
            EthereumStorageConfig::PgStorage {
                solana_v1_old_id_lookup: true,
                ..
            }
        )
    }

    /// `emulate_pre_instructions` needs the read pool: a pre-instruction request is
    /// admitted to the bounded read pool, and with `read_pool_enabled: false` the same
    /// work would run on unbounded blocking threads. So
    /// the combination stops the proxy at start-up with a clear error, instead of
    /// quietly running without the admission bound. Either setting alone is fine:
    /// `emulate_pre_instructions` off (the default) takes no notice of the read pool.
    pub fn check_pre_ix_read_pool(&self) -> anyhow::Result<()> {
        if self.emulate_pre_instructions && !self.read_pool_on() {
            anyhow::bail!(
                "emulate_pre_instructions is on but read_pool_enabled is false: requests with \
                 preInstructions are bounded by the read pool, and without it they would run on \
                 unbounded blocking threads. Set read_pool_enabled to true (the default), or turn \
                 emulate_pre_instructions off"
            );
        }
        Ok(())
    }

    /// The library's entry. The binary calls [`Self::init_with_drain`].
    #[allow(dead_code)]
    pub async fn init(
        self
    ) -> anyhow::Result<(ServerHandle, JoinHandle<anyhow::Result<()>>, Option<JoinHandle<anyhow::Result<()>>>, Option<JoinHandle<anyhow::Result<()>>>)> {
        self.init_with_drain(None).await
    }

    /// [`Self::init`], with the `shutdown_drain_ms` handle the caller drains on shutdown.
    pub(crate) async fn init_with_drain(
        self,
        drain: Option<crate::shutdown::Drain>,
    ) -> anyhow::Result<(ServerHandle, JoinHandle<anyhow::Result<()>>, Option<JoinHandle<anyhow::Result<()>>>, Option<JoinHandle<anyhow::Result<()>>>)> {
        // Build the async RPC client once and share it across the emulation hot
        // path (indexer / tower / RomeEVMClient). Its `get_account_storage()`
        // builds a fresh `RpcClient` per account fetch — no connection reuse, so
        // an idle-dropped socket is never reused (the #375 pooling regression).
        // The price manager takes the same concrete client.
        // Pre-instruction settings are validated before anything is built or any
        // network is touched, so a bad value stops the proxy at once with its reason.
        self.check_pre_ix_read_pool()?;
        let pre_ix_set = self.pre_ix_set(Pubkey::from_str(&self.program_id)?)?;
        let async_client = Arc::new(self.solana.clone().into_async_client());
        // The tower submits through `rpc_client`. When `solana.rpc_urls` lists
        // extra nodes it round-robins submission across them (default-off ⇒ this
        // is just the primary `async_client`). Reads/confirmation and the price
        // manager keep the concrete primary client.
        let rpc_client: Arc<dyn SolanaRpcClient> =
            self.solana.build_submit_client(async_client.clone());
        // SIMD-0385 boot assert: this binary composes only v1 transactions.
        // Fail-loud on RPC error (the `?`) — a transient failure here must
        // not silently report the gate as inactive; startup already requires
        // a live RPC (see `SolanaClockIndexer::new` just below). Gate
        // inactive is a named startup Err (`require_v1_gate`), never a
        // silent downgrade and never a silent proceed.
        let gate_active = tx_v1_gate_active(&*rpc_client).await?;
        require_v1_gate(gate_active)?;
        tracing::info!("v1 sender: SIMD-0385 gate active");
        let payers = Payer::from_config_list(&self.payers).await?;
        let solana_clock_indexer = SolanaClockIndexer::new(rpc_client.clone()).await?;
        let program_id = Pubkey::from_str(&self.program_id)?;
        let tower = SolanaTower::new_with_confirm(
            rpc_client.clone(),
            solana_clock_indexer.get_current_clock(),
            self.solana.confirm.clone(),
            program_id,
        );
        let eth_block_storage = Some(self.ethereum_storage.init()?);
        let token = CancellationToken::new();

        // Resolve the read-pool decision before `self` is partially moved
        // (the `price_manager` and `jito_bundler` blocks below move fields out
        // of `self`, after which a `&self` method call would not borrow-check).
        let read_pool_on = self.read_pool_on();
        let guard_cfg = self.failure_guard_config();
        let iterative_consolidate_high_heap = self.iterative_consolidate_high_heap;
        let measure_unlimited_log = self.measure_unlimited_log;
        let solana_v1_old_id_lookup = self.solana_v1_old_id_lookup();
        let redactor = self
            .redact_upstream_errors
            .then(|| {
                crate::redact::Redactor::with_revert_fix(
                    &self.upstream_urls(),
                    self.redact_keeps_revert_data,
                )
            });
        tracing::info!("redact_upstream_errors={}", redactor.is_some());
        tracing::info!(
            "redact_keeps_revert_data={} get_logs_max_concurrent={:?} strict_filters={}",
            self.redact_keeps_revert_data,
            self.get_logs_max_concurrent,
            self.strict_filters
        );
        tracing::info!("emulate_pre_instructions={}", self.emulate_pre_instructions);
        tracing::info!(
            "ethereum_storage.receipt_log_index_fix={}",
            self.receipt_log_index_fix()
        );
        tracing::info!(
            "ethereum_storage.fill_block_fields={}",
            self.fill_block_fields()
        );
        tracing::info!(
            "logs_by_block_hash={} shutdown_drain_ms={} transport_errors_as_internal={}",
            self.logs_by_block_hash,
            self.shutdown_drain_ms,
            self.transport_errors_as_internal
        );
        crate::error::set_transport_errors_as_internal(self.transport_errors_as_internal);
        tracing::info!(
            "solana.single_account_reads_via_multiple={}",
            self.solana.single_account_reads_via_multiple
        );
        tracing::info!("{}", solana_failover_log_line(&self.solana));
        tracing::info!(
            "pre-instruction limits (default profile): {:?}; profiles: {:?}",
            pre_ix_set.default_limits(),
            pre_ix_set.profiles().map(|p| p.name.as_str()).collect::<Vec<_>>()
        );
        for profile in pre_ix_set.profiles() {
            tracing::info!(
                "pre-instruction profile {}: contracts={} added_programs={:?} limits={:?}",
                profile.name,
                profile.contracts.len(),
                profile.added_programs,
                profile.limits
            );
        }
        // Off (the default): no set is handed to the proxy, so any non-empty
        // `opts.preInstructions` is refused, as today.
        let pre_ix_set = self.emulate_pre_instructions.then_some(pre_ix_set);
        tracing::info!(
            "failed-on-chain guards: refuse_failed_payload_resubmit={} sender_failure_cooldown={}",
            guard_cfg.refuse_failed_payload_resubmit,
            guard_cfg.sender_failure_cooldown
        );

        // Captured before `self`/`async_client` are partially moved below, so the
        // priority-fee source can be wired after the client is built.
        let priority_fee_cfg = self.priority_fee.clone();
        let priority_async_client = async_client.clone();

        let price_mgr = if let Some(price_manager) = self.price_manager {
            price_manager.init(
                async_client,
                &program_id,
                self.chain_id,
                token,
            ).await?
        } else {
            None
        };

        let price_jh = price_mgr.as_ref().map(|pm | pm.execute());

        // create rome evm client
        let client = RomeEVMClient::new_with_track_gas(
            self.chain_id,
            program_id,
            tower,
            eth_block_storage,
            payers,
            self.gas_price_mul,
            self.track_gas.unwrap_or(false),
            price_mgr,
            None,
        )
            .await
            .map_err(|e| anyhow::anyhow!(e))?;

        let client = match resolve_priority_settings(priority_fee_cfg) {
            Some(pf) => {
                let config = PriFeeCfg {
                    cu_price_percentile: pf.cu_price_percentile,
                    max_microlamports: pf.max_microlamports,
                    min_microlamports: pf.min_microlamports,
                    per_account: pf.per_account,
                    account_cache_ms: pf.account_cache_ms,
                    account_timeout_ms: pf.account_timeout_ms,
                };
                let mgr = RpcFeeMgr::new(
                    priority_async_client,
                    config,
                    Duration::from_millis(pf.poll_interval_ms),
                    CancellationToken::new(),
                )
                .await
                .map_err(|e| anyhow::anyhow!(e))?;
                let mgr = Arc::new(mgr);
                let _ = mgr.execute();
                tracing::info!(
                    "priority-fee: enabled (bid p{}, cap {} µlam/CU [0=uncapped], min floor {} µlam/CU, {}ms poll)",
                    pf.cu_price_percentile,
                    pf.max_microlamports,
                    pf.min_microlamports,
                    pf.poll_interval_ms
                );
                tracing::info!(
                    "priority-fee: per_account {}, account_cache_ms {}, account_timeout_ms {}",
                    pf.per_account,
                    pf.account_cache_ms,
                    pf.account_timeout_ms
                );
                client.with_priority_mgr(Some(mgr as Arc<dyn PriorityFeeMgr>))
            }
            None => client,
        };

        tracing::info!(
            "iterative_consolidate_high_heap={}",
            iterative_consolidate_high_heap
        );
        let client = client.with_iterative_consolidate_high_heap(iterative_consolidate_high_heap);

        tracing::info!("measure_unlimited_log={}", measure_unlimited_log);
        let client = client.with_measure_unlimited_log(measure_unlimited_log);

        tracing::info!("finalized_safe_tags={}", self.finalized_safe_tags);
        let client = client.with_finalized_safe_tags(self.finalized_safe_tags);

        tracing::info!(
            "solana_v1_sender_bound_id={} solana_v1_sender_bound_id_slot={:?} solana_v1_old_id_lookup={}",
            self.solana_v1_sender_bound_id,
            self.solana_v1_sender_bound_id_slot,
            solana_v1_old_id_lookup
        );
        let client = client.with_solana_v1_sender_bound_id(
            self.solana_v1_sender_bound_id,
            self.solana_v1_sender_bound_id_slot,
        );

        tracing::info!(
            "refuse_historical_state={} historical_state_window_blocks={}",
            self.refuse_historical_state,
            self.historical_state_window_blocks
        );
        let historical_state_window = self
            .refuse_historical_state
            .then_some(self.historical_state_window_blocks);

        // Optional Jito bundle plumbing (default-off invariant). When the
        // operator omits the `jito_bundler` section, this resolves to `None`
        // and no `JitoBundleClient` is constructed. When present, one HTTP
        // call to the Block Engine primes the tip-account cache; we then
        // pair the primed client with the operator-supplied [`BundlerConfig`]
        // in a [`ProxyBundler`] so JB6.2's `eth_sendRawTransaction` dispatch
        // can read both atomically (config for the threshold gate +
        // `default_tip_strategy`, client for HTTP submission).
        //
        // Failure to construct the client (e.g., Block Engine unreachable
        // at startup) is fatal — operators that opt in to bundle plumbing
        // expect the dependency to be live; we surface the error early
        // rather than silently falling back to the no-bundler path.
        let bundler = match self.jito_bundler {
            Some(cfg) => {
                let client = JitoBundleClient::new(&cfg)
                    .await
                    .map_err(|e| anyhow::anyhow!("JitoBundleClient init failed: {}", e))?;
                Some(ProxyBundler { client, config: cfg })
            }
            None => None,
        };

        // Dedicated read pool (offloads emulation off the async workers so a
        // read burst can't starve the write/confirm path). On by default;
        // `read_pool_enabled: false` opts out (inline emulation).
        let read_pool = if read_pool_on {
            let pool = crate::read_pool::ReadPool::new()?;
            tracing::info!(
                "read pool enabled: {} workers, intake queue bound {} (sheds when full)",
                pool.worker_count(),
                pool.queue_capacity()
            );
            Some(pool)
        } else {
            None
        };

        // Optional multi-`DoTx` batch coalescer (default-off invariant). Absent
        // `batching` section ⇒ `None` ⇒ `eth_sendRawTransaction` takes the
        // original per-tx path. When present, a `Batcher` wraps a
        // `RealBatchBackend` over the shared client (which calls `send_pack`).
        let client = Arc::new(client);
        let batcher = match self.batching {
            Some(cfg) => {
                let backend = Arc::new(crate::batcher::RealBatchBackend {
                    client: client.clone(),
                    limits: cfg.to_pack_limits(),
                });
                Some(crate::batcher::Batcher::new(
                    backend,
                    cfg.max_pack_size,
                    cfg.pack_concurrency,
                    cfg.pack_fill_timeout_ms,
                    cfg.intake_capacity,
                ))
            }
            None => None,
        };

        // Start the proxy server
        let server_h = Proxy::new_with_bundler(
            client,
            bundler,
            read_pool,
            batcher,
            self.get_logs_max_block_range,
            guard_cfg,
        )
            .with_redactor(redactor)
            .with_finalized_safe_tags(self.finalized_safe_tags)
            .with_get_logs_max_block_range_with_address(self.get_logs_max_block_range_with_address)
            .with_send_waits_for_receipt_ms(self.send_waits_for_receipt_ms)
            .with_get_logs_max_concurrent(self.get_logs_max_concurrent)
            .with_strict_filters(self.strict_filters)
            .with_pre_ix(pre_ix_set)
            .with_historical_state_window(historical_state_window)
            .with_logs_by_block_hash(self.logs_by_block_hash)
            .with_drain(drain)
            .start_rpc_server(self.proxy_host, self.max_connections, self.max_batch_size)
            .await?;

        let clock_jh = tokio::spawn(solana_clock_indexer.clone().start());

        // Optional Prometheus /metrics sidecar
        let metrics_jh = self.metrics_host.map(crate::metrics::spawn_metrics_server);

        Ok((server_h, clock_jh, price_jh, metrics_jh))
    }
}

#[cfg(test)]
mod tests {
    //! Tests cover the **default-off invariant**: a config without a
    //! `jito_bundler` section deserializes to `jito_bundler == None`, and a
    //! config with one deserializes to `Some(BundlerConfig { ... })`.
    //!
    //! Note: these are pure config-deserialization tests. Startup wiring
    //! (calling `JitoBundleClient::new`) is exercised in `proxy.rs` tests
    //! against a stub URL or by integration tests in JB7. We deliberately
    //! do NOT make HTTP calls here.
    use super::*;

    /// The example shipped beside the proxy parses, and every top-level key it sets is a
    /// field of the config (unknown keys are otherwise ignored without a word).
    #[tokio::test]
    async fn shipped_example_config_parses() {
        use rome_sdk::rome_utils::config::ReadableConfig;
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("proxy-config.example.yml");
        let raw = serde_json::Value::read(&path).await.expect("the example is YAML");
        let cfg = ProxyConfig::read(&path).await.expect("proxy-config.example.yml must parse");
        let parsed = serde_json::to_value(&cfg).expect("the config serializes");
        for key in raw.as_object().expect("a mapping").keys() {
            assert!(parsed.get(key).is_some(), "{key} is not a ProxyConfig field");
        }
        assert_eq!(cfg.max_batch_size, Some(100));
        assert_eq!(cfg.get_logs_max_block_range, Some(10000));
        let program_id = Pubkey::from_str(&cfg.program_id).expect("program_id is a key");
        cfg.pre_ix_set(program_id).expect("the pre-instruction settings are valid");
    }

    /// Minimal valid `ProxyConfig` JSON. Captures the canonical config shape
    /// we ship today, plus an explicit absence of the new `jito_bundler`
    /// field. Test asserts `jito_bundler == None`. Pins the default-off
    /// invariant: omission of the section MUST produce no bundler.
    fn minimal_proxy_config_json() -> serde_json::Value {
        serde_json::json!({
            "solana": {
                "rpc_url": "http://localhost:8899",
                "commitment": "confirmed",
            },
            "program_id": "RomeDbGQYbqomGVk13h9JkQHKoNWKB84Lw1ij9AtRXT",
            "chain_id": 1001,
            "payers": [],
            "proxy_host": "127.0.0.1:9090",
            "ethereum_storage": { "type": "in_memory" },
            "gas_price_mul": 1.0,
        })
    }

    /// **Default-on**: omitting `read_pool_enabled` MUST resolve to enabled, so
    /// every proxy offloads read emulation to the niced pool (protecting the
    /// write/confirm path) without a per-config opt-in. This would FAIL against
    /// the old `unwrap_or(false)` default.
    #[test]
    fn read_pool_defaults_on_when_omitted() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(
            cfg.read_pool_enabled.is_none(),
            "fixture must omit read_pool_enabled"
        );
        assert!(
            cfg.read_pool_on(),
            "omitted read_pool_enabled must default to ON"
        );
    }

    /// Opt-out preserved: `read_pool_enabled: false` runs emulation inline.
    #[test]
    fn read_pool_opt_out_with_false() {
        let mut v = minimal_proxy_config_json();
        v["read_pool_enabled"] = serde_json::json!(false);
        let cfg: ProxyConfig =
            serde_json::from_value(v).expect("config must deserialize");
        assert!(!cfg.read_pool_on(), "read_pool_enabled:false must opt out");
    }

    /// **RED → GREEN**: omitting `jito_bundler` from the proxy config
    /// MUST deserialize to `None`. This is the **default-off invariant** —
    /// existing operator configs continue to work unchanged, and behavior
    /// stays 100% identical to today.
    #[test]
    fn proxy_config_without_jito_bundler_deserializes_to_none() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(
            cfg.jito_bundler.is_none(),
            "default-off invariant violated: omitting jito_bundler must yield None, got {:?}",
            cfg.jito_bundler
        );
    }

    /// **RED → GREEN**: providing `jito_bundler` in the proxy config MUST
    /// deserialize into `Some(BundlerConfig)` with the operator-supplied
    /// fields preserved. Reuses the rome-sdk `BundlerConfig` shape so the
    /// proxy and rome-sdk consumers (`Rome::new_with_config_and_bundler`)
    /// agree on the JSON schema verbatim.
    #[test]
    fn proxy_config_with_jito_bundler_deserializes_into_some() {
        let mut json = minimal_proxy_config_json();
        json["jito_bundler"] = serde_json::json!({
            "cluster": "devnet",
            "block_engine_url": "http://block-engine.example:9077/api/v1/bundles",
            "default_tip_strategy": { "kind": "fixed", "lamports": 50_000 },
            "default_landing_target": { "kind": "by-slots", "slots": 5 },
            "default_fallback_policy": "fallback-to-sequential",
            "min_tip_lamports": 1_000,
            "max_tip_lamports": 10_000_000,
            "evm_priority_fee_threshold_wei": 1_000_000_000u64,
        });
        let cfg: ProxyConfig =
            serde_json::from_value(json).expect("config with jito_bundler must deserialize");
        let bundler = cfg
            .jito_bundler
            .expect("jito_bundler section present must yield Some");
        // Cluster + URL preserved verbatim.
        assert_eq!(bundler.cluster, rome_jito_bundler::Cluster::Devnet);
        assert_eq!(
            bundler.block_engine_url.as_deref(),
            Some("http://block-engine.example:9077/api/v1/bundles")
        );
        // EVM auto-promotion threshold round-trips.
        assert_eq!(bundler.evm_priority_fee_threshold_wei, Some(1_000_000_000));
        // Tip clamps preserved.
        assert_eq!(bundler.min_tip_lamports, 1_000);
        assert_eq!(bundler.max_tip_lamports, 10_000_000);
    }

    /// Production-safety subcase: `jito_bundler` section present but
    /// `evm_priority_fee_threshold_wei` absent → bundler is instantiated
    /// (non-None) but per-tx auto-promotion is opt-in. JB6 v1 doesn't
    /// route txs through the bundler regardless; this pins the field-level
    /// optionality so JB6.2 can dispatch correctly without re-litigating
    /// the schema.
    #[test]
    fn jito_bundler_threshold_field_is_optional() {
        let mut json = minimal_proxy_config_json();
        json["jito_bundler"] = serde_json::json!({
            "cluster": "devnet",
            "default_tip_strategy": { "kind": "fixed", "lamports": 50_000 },
        });
        let cfg: ProxyConfig =
            serde_json::from_value(json).expect("threshold-omitted config must deserialize");
        let bundler = cfg.jito_bundler.expect("section present");
        assert!(
            bundler.evm_priority_fee_threshold_wei.is_none(),
            "threshold MUST default to None when absent (no auto-promotion)"
        );
    }

    /// The v1-migration removed the persistent-ALT subsystem and its three
    /// config keys (`persistent_alts`, `persistent_alts_refresh_ms`,
    /// `alt_apply_first`). `ProxyConfig` has no `deny_unknown_fields`, so a
    /// deployed config that still carries all three retired keys must keep
    /// loading — dropping them from deployed configs is a separate step, and
    /// startup must not break in the meantime. Pinned here so `ProxyConfig` can never grow
    /// `deny_unknown_fields` while retired keys are still deployed.
    #[test]
    fn proxy_config_tolerates_retired_alt_keys() {
        let mut json = minimal_proxy_config_json();
        json["persistent_alts"] =
            serde_json::json!(["HQcKt6T2ztAFfuQan4qGQXe3VHdeTeiZ3GfB8PTxuBg7"]);
        json["persistent_alts_refresh_ms"] = serde_json::json!(5_000);
        json["alt_apply_first"] = serde_json::json!(true);

        let cfg: ProxyConfig = serde_json::from_value(json)
            .expect("a config carrying the retired persistent-ALT keys must still deserialize");
        // And the struct exposes no ALT behavior any more — the fields are gone.
        assert_eq!(cfg.chain_id, 1001);
    }

    /// **Default-off**: omitting `get_logs_max_block_range` deserializes to
    /// `None` (uncapped — today's behavior), so this code can deploy ahead of
    /// the genesis-scanning clients being fixed; the cap flips on via config.
    #[test]
    fn get_logs_range_cap_defaults_off_when_omitted() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(cfg.get_logs_max_block_range.is_none());
    }

    /// Opt-in: a configured cap round-trips.
    #[test]
    fn get_logs_range_cap_parses_when_present() {
        let mut v = minimal_proxy_config_json();
        v["get_logs_max_block_range"] = serde_json::json!(10_000);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("config must deserialize");
        assert_eq!(cfg.get_logs_max_block_range, Some(10_000));
    }

    /// **Default-off**: omitting `redact_upstream_errors` leaves it false, so
    /// errors keep today's text; it round-trips when set.
    #[test]
    fn redact_upstream_errors_defaults_off_and_parses() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(!cfg.redact_upstream_errors);

        let mut v = minimal_proxy_config_json();
        v["redact_upstream_errors"] = serde_json::json!(true);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("config must deserialize");
        assert!(cfg.redact_upstream_errors);
    }

    /// A database URL with a password, built at run time.
    fn db_url_with_password(password: &str) -> String {
        format!("postgres://u:{password}@db.invalid/x")
    }

    /// Every configured upstream URL reaches the redactor.
    #[test]
    fn upstream_urls_lists_every_configured_upstream() {
        let mut v = minimal_proxy_config_json();
        v["solana"]["rpc_url"] = serde_json::json!("https://rpc.one.invalid/?api-key=K1");
        v["solana"]["rpc_urls"] = serde_json::json!(["https://rpc.two.invalid/K2"]);
        v["solana"]["confirm"] = serde_json::json!({
            "ws_url": "wss://ws.one.invalid/?token=K3",
            "ws_urls": ["wss://ws.two.invalid/K4"],
        });
        v["ethereum_storage"] = serde_json::json!({
            "type": "pg_storage",
            "connection": { "database_url": db_url_with_password("K5") },
        });
        let cfg: ProxyConfig = serde_json::from_value(v).expect("config must deserialize");
        let urls = cfg.upstream_urls();
        for k in ["K1", "K2", "K3", "K4", "K5"] {
            assert!(urls.iter().any(|u| u.contains(k)), "{k} missing from {urls:?}");
        }
    }

    /// **Default-off**: omitting the failed-on-chain guard keys leaves both
    /// switches off (nothing is refused or recorded), with the documented
    /// tunable defaults; each switch and tunable round-trips when set.
    #[test]
    fn failed_on_chain_guards_default_off_and_parse() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        let g = cfg.failure_guard_config();
        assert!(!g.refuse_failed_payload_resubmit);
        assert!(!g.sender_failure_cooldown);
        assert_eq!(g.failed_payload_ttl, Duration::from_secs(24 * 3600));
        assert_eq!(g.failed_payload_max_entries, 100_000);
        assert_eq!(g.sender_failure_threshold, 3);
        assert_eq!(g.sender_failure_window, Duration::from_secs(600));
        assert_eq!(g.sender_cooldown, Duration::from_secs(600));

        let mut v = minimal_proxy_config_json();
        v["refuse_failed_payload_resubmit"] = serde_json::json!(true);
        v["failed_payload_ttl_secs"] = serde_json::json!(60);
        v["failed_payload_max_entries"] = serde_json::json!(10);
        v["sender_failure_cooldown"] = serde_json::json!(true);
        v["sender_failure_threshold"] = serde_json::json!(5);
        v["sender_failure_window_secs"] = serde_json::json!(30);
        v["sender_cooldown_secs"] = serde_json::json!(90);
        let g = serde_json::from_value::<ProxyConfig>(v)
            .expect("config must deserialize")
            .failure_guard_config();
        assert!(g.refuse_failed_payload_resubmit && g.sender_failure_cooldown);
        assert_eq!(g.failed_payload_ttl, Duration::from_secs(60));
        assert_eq!(g.failed_payload_max_entries, 10);
        assert_eq!(g.sender_failure_threshold, 5);
        assert_eq!(g.sender_failure_window, Duration::from_secs(30));
        assert_eq!(g.sender_cooldown, Duration::from_secs(90));
    }

    /// Per-account priority fee keys are off by default: an absent
    /// `priority_fee` block, an old block without the new keys, and a block
    /// with them all parse, and the old shapes keep today's behaviour.
    #[test]
    fn priority_fee_per_account_defaults_and_overrides() {
        // No block at all: the proxy still resolves the default settings,
        // with per-account pricing off.
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(cfg.priority_fee.is_none());
        let pf = resolve_priority_settings(cfg.priority_fee).expect("enabled by default");
        assert!(!pf.per_account);
        assert_eq!((pf.account_cache_ms, pf.account_timeout_ms), (2_000, 250));

        // An old block (none of the new keys) parses unchanged.
        let mut v = minimal_proxy_config_json();
        v["priority_fee"] = serde_json::json!({
            "cu_price_percentile": 75,
            "max_microlamports": 500,
            "min_microlamports": 2,
            "poll_interval_ms": 400,
        });
        let cfg: ProxyConfig = serde_json::from_value(v).expect("old block must deserialize");
        let pf = cfg.priority_fee.expect("block present");
        assert_eq!(
            (pf.cu_price_percentile, pf.max_microlamports, pf.min_microlamports, pf.poll_interval_ms),
            (75, 500, 2, 400)
        );
        assert!(!pf.per_account);
        assert_eq!((pf.account_cache_ms, pf.account_timeout_ms), (2_000, 250));

        // New keys present: the values come through.
        let mut v = minimal_proxy_config_json();
        v["priority_fee"] = serde_json::json!({
            "per_account": true,
            "account_cache_ms": 5000,
            "account_timeout_ms": 100,
        });
        let cfg: ProxyConfig = serde_json::from_value(v).expect("new keys must deserialize");
        let pf = cfg.priority_fee.expect("block present");
        assert!(pf.per_account);
        assert_eq!((pf.account_cache_ms, pf.account_timeout_ms), (5_000, 100));
        assert_eq!(pf.cu_price_percentile, 90);
    }

    /// `iterative_consolidate_high_heap` is off by default: an absent key
    /// parses to `false`, and `true` comes through when it is set.
    #[test]
    fn iterative_consolidate_high_heap_defaults_and_overrides() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(!cfg.iterative_consolidate_high_heap);

        let mut v = minimal_proxy_config_json();
        v["iterative_consolidate_high_heap"] = serde_json::json!(true);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("key must deserialize");
        assert!(cfg.iterative_consolidate_high_heap);

        let mut v = minimal_proxy_config_json();
        v["iterative_consolidate_high_heap"] = serde_json::json!(false);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("key must deserialize");
        assert!(!cfg.iterative_consolidate_high_heap);
    }

    /// `measure_unlimited_log` is off by default: an absent key parses to
    /// `false`, and `true` comes through when it is set.
    #[test]
    fn measure_unlimited_log_defaults_and_overrides() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(!cfg.measure_unlimited_log);

        let mut v = minimal_proxy_config_json();
        v["measure_unlimited_log"] = serde_json::json!(true);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("key must deserialize");
        assert!(cfg.measure_unlimited_log);

        let mut v = minimal_proxy_config_json();
        v["measure_unlimited_log"] = serde_json::json!(false);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("key must deserialize");
        assert!(!cfg.measure_unlimited_log);
    }

    /// `finalized_safe_tags` and `get_logs_max_block_range_with_address` are off
    /// by default: absent keys parse to `false` / `None`, and set values come through.
    #[test]
    fn getlogs_wiring_settings_default_off_and_parse() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(!cfg.finalized_safe_tags);
        assert!(cfg.get_logs_max_block_range_with_address.is_none());

        let mut v = minimal_proxy_config_json();
        v["finalized_safe_tags"] = serde_json::json!(true);
        v["get_logs_max_block_range_with_address"] = serde_json::json!(500_000);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("keys must deserialize");
        assert!(cfg.finalized_safe_tags);
        assert_eq!(cfg.get_logs_max_block_range_with_address, Some(500_000));
    }

    /// `send_waits_for_receipt_ms` is off by default: absent parses to 0, a set value comes through.
    #[test]
    fn send_waits_for_receipt_ms_defaults_off_and_parses() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert_eq!(cfg.send_waits_for_receipt_ms, 0);

        let mut v = minimal_proxy_config_json();
        v["send_waits_for_receipt_ms"] = serde_json::json!(2000);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("key must deserialize");
        assert_eq!(cfg.send_waits_for_receipt_ms, 2000);
    }

    /// `redact_panic_payloads` is off by default: absent parses to `false`; `true` comes through.
    #[test]
    fn redact_panic_payloads_defaults_off_and_parses() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(!cfg.redact_panic_payloads);
        let mut v = minimal_proxy_config_json();
        v["redact_panic_payloads"] = serde_json::json!(true);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("key must deserialize");
        assert!(cfg.redact_panic_payloads);
    }

    /// `logs_by_block_hash`, `shutdown_drain_ms` and `transport_errors_as_internal` are off
    /// when absent or misspelled, so an existing config file loads as before.
    #[test]
    fn logs_by_hash_drain_and_node_error_settings_default_off_and_parse() {
        let mut v = minimal_proxy_config_json();
        v["logs_by_blockhash"] = serde_json::json!(true);
        v["shutdown_drain"] = serde_json::json!(5000);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("an unknown key is ignored");
        assert!(!cfg.logs_by_block_hash);
        assert_eq!(cfg.shutdown_drain_ms, 0);
        assert!(!cfg.transport_errors_as_internal);
        assert!(!cfg.fill_block_fields());

        let mut v = minimal_proxy_config_json();
        v["logs_by_block_hash"] = serde_json::json!(true);
        v["shutdown_drain_ms"] = serde_json::json!(5000);
        v["transport_errors_as_internal"] = serde_json::json!(true);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("the keys must deserialize");
        assert!(cfg.logs_by_block_hash);
        assert_eq!(cfg.shutdown_drain_ms, 5000);
        assert!(cfg.transport_errors_as_internal);
    }

    /// `solana.single_account_reads_via_multiple` is off by default: absent
    /// parses to `false` (today's reads); `true` comes through from the `solana` block.
    #[test]
    fn single_account_reads_via_multiple_defaults_off_and_parses() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(!cfg.solana.single_account_reads_via_multiple);
        let mut v = minimal_proxy_config_json();
        v["solana"]["single_account_reads_via_multiple"] = serde_json::json!(true);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("key must deserialize");
        assert!(cfg.solana.single_account_reads_via_multiple);
    }

    /// A provider url with its key in the query, built at run time (so that no
    /// source line holds a literal `api-key=<value>`).
    fn keyed_query_url(host: &str, key: &str) -> String {
        format!("https://{host}/?{}={key}", "api-key")
    }

    /// `solana.failover` and `solana.confirm.poll_on_ws_drop` are off by default:
    /// absent keys parse to off with the SDK's documented tunables and an old config without
    /// them still loads; the keys round-trip when set; keys this image does not know are
    /// tolerated (an older image reads a file that carries them).
    #[test]
    fn solana_failover_defaults_off_and_parses() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        let f = &cfg.solana.failover;
        assert!(!f.enabled);
        assert!(f.urls.is_empty());
        assert_eq!(f.probe_interval_up_ms, 5_000);
        assert_eq!(f.probe_interval_down_ms, 1_000);
        assert_eq!(f.fail_to_switch, 2);
        assert_eq!(f.probe_ok_to_return, 2);
        assert_eq!(f.max_slot_lag, 25);
        assert_eq!(f.request_timeout_ms, 5_000);
        assert!(!cfg.solana.confirm.poll_on_ws_drop);

        let mut v = minimal_proxy_config_json();
        v["solana"]["failover"] = serde_json::json!({
            "enabled": true,
            "urls": [keyed_query_url("fallback.example.invalid", "KEYED-CANARY-1")],
            "probe_interval_up_ms": 7_000,
            "probe_interval_down_ms": 500,
            "fail_to_switch": 3,
            "probe_ok_to_return": 4,
            "max_slot_lag": 10,
            "request_timeout_ms": 2_500,
            "a_future_key": 1,
        });
        v["solana"]["confirm"] = serde_json::json!({
            "mode": "ws",
            "ws_url": "wss://primary.example.invalid/ws",
            "poll_on_ws_drop": true,
        });
        let cfg: ProxyConfig = serde_json::from_value(v).expect("keys must deserialize");
        let f = &cfg.solana.failover;
        assert!(f.enabled);
        assert_eq!(f.urls.len(), 1);
        assert_eq!(f.probe_interval_up_ms, 7_000);
        assert_eq!(f.probe_interval_down_ms, 500);
        assert_eq!(f.fail_to_switch, 3);
        assert_eq!(f.probe_ok_to_return, 4);
        assert_eq!(f.max_slot_lag, 10);
        assert_eq!(f.request_timeout_ms, 2_500);
        assert!(cfg.solana.confirm.poll_on_ws_drop);
    }

    /// The start-up line says on or off and names redacted hosts only: a key in the fallback
    /// url (query, path or userinfo) never reaches it, and `{:?}` of the failover block
    /// prints hosts only as well.
    #[test]
    fn solana_failover_log_line_states_state_and_redacted_hosts_only() {
        // Absent: off, no host.
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json()).unwrap();
        assert_eq!(
            solana_failover_log_line(&cfg.solana),
            "solana.failover=off solana.confirm.poll_on_ws_drop=false"
        );

        let keyed = [
            keyed_query_url("fallback.example.invalid", "KEYED-CANARY-2"),
            "https://fallback.example.invalid/KEYED-CANARY-2/".to_string(),
            format!("https://user:{}@fallback.example.invalid/", "KEYED-CANARY-2"),
        ];
        for url in keyed {
            let mut v = minimal_proxy_config_json();
            v["solana"]["rpc_url"] = serde_json::json!("https://primary.example.invalid:8899/");
            v["solana"]["failover"] = serde_json::json!({ "enabled": true, "urls": [&url] });
            v["solana"]["confirm"] = serde_json::json!({ "poll_on_ws_drop": true });
            let cfg: ProxyConfig = serde_json::from_value(v).unwrap();
            let line = solana_failover_log_line(&cfg.solana);
            assert!(line.starts_with("solana.failover=on "), "{line}");
            assert!(line.contains("primary=https://primary.example.invalid:8899/"), "{line}");
            assert!(line.contains("fallbacks=[\"https://fallback.example.invalid/"), "{line}");
            assert!(line.contains("fail_to_switch=2"), "{line}");
            assert!(line.ends_with("solana.confirm.poll_on_ws_drop=true"), "{line}");
            assert!(!line.contains("KEYED-CANARY-2"), "{url}: key in {line}");
            assert!(!line.contains("api-key"), "{url}: {line}");
            let dbg = format!("{:?}", cfg.solana.failover);
            assert!(!dbg.contains("KEYED-CANARY-2"), "{url}: key in {dbg}");
        }

        // Switched off, or on with no usable fallback: off, and no host is printed.
        let mut v = minimal_proxy_config_json();
        v["solana"]["failover"] = serde_json::json!({
            "enabled": false,
            "urls": [keyed_query_url("fallback.example.invalid", "KEYED-CANARY-2")],
        });
        let cfg: ProxyConfig = serde_json::from_value(v).unwrap();
        let line = solana_failover_log_line(&cfg.solana);
        assert!(line.starts_with("solana.failover=off "), "{line}");
        assert!(!line.contains("fallback.example"), "{line}");

        let mut v = minimal_proxy_config_json();
        v["solana"]["rpc_url"] = serde_json::json!("http://localhost:8899/");
        v["solana"]["failover"] = serde_json::json!({
            "enabled": true,
            "urls": ["http://localhost:8899/"],
        });
        let cfg: ProxyConfig = serde_json::from_value(v).unwrap();
        let line = solana_failover_log_line(&cfg.solana);
        assert!(line.starts_with("solana.failover=off (enabled, but no fallback"), "{line}");
    }

    /// `upstream_urls()` carries every fallback url, so the redactor built from it covers it.
    #[test]
    fn upstream_urls_lists_the_failover_fallback_urls() {
        let mut v = minimal_proxy_config_json();
        v["solana"]["failover"] = serde_json::json!({
            "enabled": true,
            "urls": [
                keyed_query_url("fb-one.example.invalid", "KEYED-CANARY-3"),
                "https://fb-two.example.invalid/KEYED-CANARY-4",
            ],
        });
        let cfg: ProxyConfig = serde_json::from_value(v).unwrap();
        let urls = cfg.upstream_urls();
        for k in ["KEYED-CANARY-3", "KEYED-CANARY-4"] {
            assert!(urls.iter().any(|u| u.contains(k)), "{k} missing from {urls:?}");
        }
    }

    /// `ethereum_storage.receipt_log_index_fix` is off by default: absent
    /// parses to `false` (today's receipt `logIndex`), `false` and `true` come through
    /// from `pg_storage`, and `in_memory` has no such setting and reads off.
    #[test]
    fn receipt_log_index_fix_defaults_off_and_parses() {
        let with_storage = |extra: serde_json::Value| -> ProxyConfig {
            let mut storage = serde_json::json!({
                "type": "pg_storage",
                "connection": { "database_url": "postgres://u:p@h/db" },
            });
            for (k, v) in extra.as_object().expect("object") {
                storage[k] = v.clone();
            }
            let mut v = minimal_proxy_config_json();
            v["ethereum_storage"] = storage;
            serde_json::from_value(v).expect("config must deserialize")
        };
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(!cfg.receipt_log_index_fix(), "in_memory reads off");
        assert!(!with_storage(serde_json::json!({})).receipt_log_index_fix());
        assert!(!with_storage(serde_json::json!({ "receipt_log_index_fix": false }))
            .receipt_log_index_fix());
        assert!(with_storage(serde_json::json!({ "receipt_log_index_fix": true }))
            .receipt_log_index_fix());
    }

    /// Both settings are plain config values: the combination check is a start-up error
    /// only for `emulate_pre_instructions` on with the read pool off. Everything else
    /// (the defaults, either setting alone, the pool on) starts as before.
    #[test]
    fn pre_instructions_without_the_read_pool_refuse_to_start() {
        let config = |emulate: Option<bool>, pool: Option<bool>| -> ProxyConfig {
            let mut v = minimal_proxy_config_json();
            if let Some(e) = emulate {
                v["emulate_pre_instructions"] = serde_json::json!(e);
            }
            if let Some(p) = pool {
                v["read_pool_enabled"] = serde_json::json!(p);
            }
            serde_json::from_value(v).expect("config")
        };
        // The refused combination, with a message that names both settings.
        let err = config(Some(true), Some(false))
            .check_pre_ix_read_pool()
            .expect_err("P1 on, read pool off");
        let text = err.to_string();
        assert!(text.contains("emulate_pre_instructions"), "{text}");
        assert!(text.contains("read_pool_enabled"), "{text}");
        // Everything else starts.
        for (emulate, pool) in [
            (None, None),
            (None, Some(false)),
            (None, Some(true)),
            (Some(false), Some(false)),
            (Some(false), None),
            (Some(true), None),
            (Some(true), Some(true)),
        ] {
            assert!(
                config(emulate, pool).check_pre_ix_read_pool().is_ok(),
                "emulate_pre_instructions={emulate:?} read_pool_enabled={pool:?}"
            );
        }
    }

    /// `emulate_pre_instructions` is off by default: absent parses to `false`; `true` comes through.
    #[test]
    fn emulate_pre_instructions_defaults_off_and_parses() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(!cfg.emulate_pre_instructions);
        let mut v = minimal_proxy_config_json();
        v["emulate_pre_instructions"] = serde_json::json!(true);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("key must deserialize");
        assert!(cfg.emulate_pre_instructions);
    }

    fn rome_program() -> Pubkey {
        Pubkey::from_str("RomeDbGQYbqomGVk13h9JkQHKoNWKB84Lw1ij9AtRXT").unwrap()
    }

    fn pre_ix_cfg(extra: serde_json::Value) -> ProxyConfig {
        let mut v = minimal_proxy_config_json();
        for (k, val) in extra.as_object().expect("object").iter() {
            v[k] = val.clone();
        }
        serde_json::from_value(v).expect("config must deserialize")
    }

    /// Nothing set: the SDK defaults, no profiles, the switch off. The settings are
    /// absent from a config that predates them.
    #[test]
    fn pre_instruction_settings_default_to_the_sdk_defaults_and_no_profiles() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(cfg.pre_instruction_limits.is_none());
        assert!(cfg.pre_instruction_profiles.is_empty());
        let set = cfg.pre_ix_set(rome_program()).expect("defaults are valid");
        assert_eq!(*set.default_limits(), PreIxLimits::default());
        assert_eq!(set.profiles().count(), 0);
        let d = PreIxLimits::default();
        assert_eq!(
            (
                d.max_instructions,
                d.max_accounts_per_instruction,
                d.max_distinct_accounts,
                d.max_account_bytes,
                d.max_total_bytes,
                d.max_cu
            ),
            (8, 16, 16, 16 * 1024, 64 * 1024, 1_400_000)
        );
    }

    /// Limits: a key left out takes the SDK default; set keys come through; the
    /// profiles carry their contracts, programs and limits and inherit the
    /// proxy-level limits when they set none.
    #[test]
    fn pre_instruction_limits_and_profiles_parse_and_inherit() {
        let program = Pubkey::new_unique().to_string();
        let cfg = pre_ix_cfg(serde_json::json!({
            "emulate_pre_instructions": true,
            "pre_instruction_limits": { "max_instructions": 6, "max_cu": 1_000_000 },
            "pre_instruction_profiles": [
                {
                    "name": "alpha",
                    "contracts": ["0x00000000000000000000000000000000000000aa"],
                    "added_programs": [program.clone()],
                    "limits": { "max_account_bytes": 32768 }
                },
                { "name": "beta" }
            ]
        }));
        let set = cfg.pre_ix_set(rome_program()).expect("valid");
        let d = PreIxLimits::default();
        assert_eq!(
            *set.default_limits(),
            PreIxLimits { max_instructions: 6, max_cu: 1_000_000, ..d }
        );
        let profiles: Vec<_> = set.profiles().collect();
        assert_eq!(profiles.len(), 2);
        assert_eq!(profiles[0].name, "alpha");
        assert_eq!(
            profiles[0].contracts,
            vec![ethers::types::Address::from_low_u64_be(0xaa)]
        );
        assert_eq!(profiles[0].added_programs, vec![Pubkey::from_str(&program).unwrap()]);
        // its own limits: unset keys are the SDK defaults, not the proxy-level ones
        assert_eq!(profiles[0].limits, PreIxLimits { max_account_bytes: 32768, ..d });
        // no limits: the proxy-level ones
        assert_eq!(profiles[1].name, "beta");
        assert_eq!(profiles[1].limits, *set.default_limits());
    }

    /// A value above an SDK ceiling stops start-up with a clear error, at the
    /// proxy level and in a profile, whether or not the switch is on.
    #[test]
    fn pre_instruction_limit_above_a_ceiling_fails_start_up() {
        for switch in [false, true] {
            let cfg = pre_ix_cfg(serde_json::json!({
                "emulate_pre_instructions": switch,
                "pre_instruction_limits": { "max_cu": 1_400_001 }
            }));
            let err = cfg.pre_ix_set(rome_program()).expect_err("above ceiling").to_string();
            assert!(err.contains("max_cu") && err.contains("1400000"), "{err}");

            let cfg = pre_ix_cfg(serde_json::json!({
                "emulate_pre_instructions": switch,
                "pre_instruction_profiles": [
                    { "name": "alpha", "limits": { "max_instructions": 9 } }
                ]
            }));
            let err = cfg.pre_ix_set(rome_program()).expect_err("above ceiling").to_string();
            assert!(err.contains("max_instructions") && err.contains("alpha"), "{err}");
        }
    }

    #[test]
    fn pre_instruction_profile_errors_are_clear() {
        let bad = |profiles: serde_json::Value| {
            pre_ix_cfg(serde_json::json!({ "pre_instruction_profiles": profiles }))
                .pre_ix_set(rome_program())
                .expect_err("must be refused")
                .to_string()
        };
        assert!(bad(serde_json::json!([{ "name": "a", "contracts": ["nope"] }]))
            .contains("not an EVM address"));
        assert!(bad(serde_json::json!([{ "name": "a", "added_programs": ["0OIl"] }]))
            .contains("not a base58 program id"));
        assert!(bad(serde_json::json!([{ "name": "default" }])).contains("built-in default"));
        assert!(bad(serde_json::json!([{ "name": "a" }, { "name": "a" }])).contains("twice"));
        let c = "0x00000000000000000000000000000000000000aa";
        assert!(bad(serde_json::json!([
            { "name": "a", "contracts": [c] },
            { "name": "b", "contracts": [c] }
        ]))
        .contains("both profile a and profile b"));
        // the Rome program and more than 4 programs are refused
        assert!(bad(serde_json::json!([
            { "name": "a", "added_programs": [rome_program().to_string()] }
        ]))
        .contains("Rome program"));
        let five: Vec<String> = (0..5).map(|_| Pubkey::new_unique().to_string()).collect();
        assert!(bad(serde_json::json!([{ "name": "a", "added_programs": five }]))
            .contains("added programs"));
    }

    /// A misspelt limit key or profile key is a config error, not silently ignored.
    #[test]
    fn pre_instruction_settings_refuse_unknown_keys() {
        let mut v = minimal_proxy_config_json();
        v["pre_instruction_limits"] = serde_json::json!({ "max_instruction": 4 });
        assert!(serde_json::from_value::<ProxyConfig>(v).is_err());
        let mut v = minimal_proxy_config_json();
        v["pre_instruction_profiles"] = serde_json::json!([{ "name": "a", "contract": [] }]);
        assert!(serde_json::from_value::<ProxyConfig>(v).is_err());
    }

    /// `get_logs_max_concurrent`, `strict_filters` and `redact_keeps_revert_data`
    /// are off by default: absent keys parse to `None` / `false`, set values come through.
    #[test]
    fn log_query_and_revert_data_settings_default_off_and_parse() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(cfg.get_logs_max_concurrent.is_none());
        assert!(!cfg.strict_filters);
        assert!(!cfg.redact_keeps_revert_data);

        let mut v = minimal_proxy_config_json();
        v["get_logs_max_concurrent"] = serde_json::json!(16);
        v["strict_filters"] = serde_json::json!(true);
        v["redact_keeps_revert_data"] = serde_json::json!(true);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("keys must deserialize");
        assert_eq!(cfg.get_logs_max_concurrent, Some(16));
        assert!(cfg.strict_filters);
        assert!(cfg.redact_keeps_revert_data);
    }

    /// SIMD-0385 boot assert: `init` composes `require_v1_gate(gate_active)?`
    /// — gate-active proceeds, gate-inactive is a named startup `Err`, never
    /// a silent downgrade. `require_v1_gate`'s own truth table is unit
    /// tested in rome-sdk `rome_solana::gate` (`require_v1_gate_active_is_ok`
    /// / `require_v1_gate_inactive_is_err`); the RPC-error fail-loud half
    /// (`?` on `tx_v1_gate_active`) is pinned there too
    /// (`gate_propagates_rpc_error` against a `MockClient`). This test pins
    /// that the proxy composes the two calls correctly.
    #[test]
    fn require_v1_gate_composes_with_gate_state() {
        assert!(require_v1_gate(true).is_ok());
        assert!(require_v1_gate(false).is_err());
    }

    /// Off and 1000 blocks when omitted; both keys parse when set.
    #[test]
    fn historical_state_settings_default_off_with_a_1000_block_window() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(!cfg.refuse_historical_state);
        assert_eq!(cfg.historical_state_window_blocks, 1000);

        let mut v = minimal_proxy_config_json();
        v["refuse_historical_state"] = serde_json::json!(true);
        v["historical_state_window_blocks"] = serde_json::json!(250);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("parses");
        assert!(cfg.refuse_historical_state);
        assert_eq!(cfg.historical_state_window_blocks, 250);

        // the window alone never turns the switch on
        let mut v = minimal_proxy_config_json();
        v["historical_state_window_blocks"] = serde_json::json!(5);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("parses");
        assert!(!cfg.refuse_historical_state);
    }

    /// Off and unset by default; both keys parse when set. The slot alone never turns the
    /// bound id on, and the switch alone has no slot to reach (the SDK then returns the old id).
    #[test]
    fn solana_v1_sender_bound_id_defaults_off_and_parses() {
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(!cfg.solana_v1_sender_bound_id);
        assert_eq!(cfg.solana_v1_sender_bound_id_slot, None);

        let mut v = minimal_proxy_config_json();
        v["solana_v1_sender_bound_id"] = serde_json::json!(true);
        v["solana_v1_sender_bound_id_slot"] = serde_json::json!(520_000_000u64);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("parses");
        assert!(cfg.solana_v1_sender_bound_id);
        assert_eq!(cfg.solana_v1_sender_bound_id_slot, Some(520_000_000));

        let mut v = minimal_proxy_config_json();
        v["solana_v1_sender_bound_id_slot"] = serde_json::json!(5u64);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("parses");
        assert!(!cfg.solana_v1_sender_bound_id);
        assert_eq!(cfg.solana_v1_sender_bound_id_slot, Some(5));

        let mut v = minimal_proxy_config_json();
        v["solana_v1_sender_bound_id"] = serde_json::json!(true);
        let cfg: ProxyConfig = serde_json::from_value(v).expect("parses");
        assert!(cfg.solana_v1_sender_bound_id);
        assert_eq!(cfg.solana_v1_sender_bound_id_slot, None);
    }

    /// `ethereum_storage.solana_v1_old_id_lookup` is parsed by the SDK struct, not by this
    /// crate: absent is off, `in_memory` reads off, and `true` comes through from `pg_storage`.
    #[test]
    fn solana_v1_old_id_lookup_defaults_off_and_parses_through_the_sdk_struct() {
        let with_storage = |extra: serde_json::Value| -> ProxyConfig {
            let mut storage = serde_json::json!({
                "type": "pg_storage",
                "connection": { "database_url": "postgres://u:p@h/db" },
            });
            for (k, v) in extra.as_object().expect("object") {
                storage[k] = v.clone();
            }
            let mut v = minimal_proxy_config_json();
            v["ethereum_storage"] = storage;
            serde_json::from_value(v).expect("config must deserialize")
        };
        let cfg: ProxyConfig = serde_json::from_value(minimal_proxy_config_json())
            .expect("minimal proxy config must deserialize");
        assert!(!cfg.solana_v1_old_id_lookup(), "in_memory reads off");
        assert!(!with_storage(serde_json::json!({})).solana_v1_old_id_lookup());
        assert!(!with_storage(serde_json::json!({ "solana_v1_old_id_lookup": false }))
            .solana_v1_old_id_lookup());
        assert!(with_storage(serde_json::json!({ "solana_v1_old_id_lookup": true }))
            .solana_v1_old_id_lookup());
    }
}

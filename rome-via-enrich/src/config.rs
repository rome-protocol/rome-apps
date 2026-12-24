use std::{net::SocketAddr, path::PathBuf, time::Duration};

/// Configuration for rome-via-enrich enrichment workers.
///
/// Loaded from a TOML file pointed to by `ROME_VIA_ENRICH_CONFIG` env var or `-c` CLI flag.
///
/// # Required fields (no defaults)
/// Per-cluster identity values that must come from `rome-protocol/registry`
/// (projected into the deployment template) are required at config-load time —
/// no built-in defaults. A missing or empty value fails the load loudly at
/// service startup, which is preferable to silently running with a localnet
/// vanity ID against a production chain (the previous behavior misclassified
/// every rome-evm tx as cross-chain on every live chain).
///
/// **Terminology note.** Throughout this file and the `cross_chain` worker,
/// "CPI" means a **real** Solana program invocation — i.e., a log line of the
/// form `Program <ID> invoke [<depth>]` produced by `solana_program::invoke`
/// or `invoke_signed`. Precompile read shortcuts on Rome's `CpiProgram`
/// precompile at `0xff..08` (`account_info`, `account_data_at`,
/// `account_u64_at`, `account_lamports`, `pdas_batch_derive`) dispatch as
/// `NonEvmCall::CrossStateEthCall` — they make **no Solana syscall**, emit
/// **no `Program X invoke [N]` line**, and therefore do **not** affect this
/// worker's classification. Only the `Invoke` / `Composed`-dispatching paths
/// (`invoke`, `invoke_signed`, HelperProgram mutation methods, Withdraw)
/// show up as CPIs here (`CrossStateEthCall` is NOT a Solana CPI; see the
/// precompile dispatch in `rome-evm`).
///
/// * `chain_id` — Rome EVM chain id, per `registry/chains/<id>-<slug>/chain.json`
/// * `db_url` — rome_via Postgres connection URL
/// * `rome_evm_program_id` — Solana program id of the rollup's rome-evm program,
///   per `registry/chains/<id>-<slug>/chain.json#romeEvmProgramId`
/// One registry-backed contract label: a per-chain `address → label` mapping,
/// projected into the deployment config from `rome-protocol/registry`. Rendered
/// by the deployment's enrich-config template as an array-of-tables block:
///
/// ```toml
/// [[contract_labels]]
/// address = "0xb342f70d56855f11b0721fcbe2804a200d0f0533"
/// label = "UniswapV2Router02"
/// ```
///
/// Consumed by the `contract_labels` worker as the FIRST label tier — protocol
/// infra that reverts `name()`/`symbol()` (routers, pools, factories, the
/// faucet, Multicall3, all of V3/V4) gets a clean label here without any
/// on-chain read. Plain serde (NOT `deny_unknown_fields`) so adding/removing
/// fields stays backward compatible with deployed configs.
#[derive(serde::Deserialize, Debug, Clone)]
pub struct ContractLabel {
    /// EVM contract address (already lowercased by the registry projector;
    /// the worker lowercases again on read for safety).
    pub address: String,
    /// Human display label, e.g. "UniswapV2Router02".
    pub label: String,
}

/// A registry-projected Solana program label:
/// ```toml
/// [[program_labels]]
/// program_id = "4MangoMjqJ2firMokCjjGgoK8d4MXcrgL7XJaL3w6fVg"
/// label = "mangoV4"
/// ```
///
/// Consumed by the `cross_chain` worker to label the depth ≥ 2 CPI target a tx
/// invokes via the `CpiProgram` precompile ("CPI → <label>" on the explorer).
/// The deployment-config projector **excludes** the
/// universal plumbing programs (splToken / splToken2022 / associatedToken /
/// system / memo), so a cached wrapper's inner SPL transfer is absent from the
/// map and skipped — only a genuine DeFi CPI target is labeled. base58 program
/// ids are case-significant and are NOT lowercased (unlike EVM addresses).
#[derive(serde::Deserialize, Debug, Clone)]
pub struct ProgramLabel {
    /// base58 Solana program id (case-significant).
    pub program_id: String,
    /// Human display label — the registry key, verbatim (e.g. "mangoV4").
    pub label: String,
}

/// The `[solgate]` table: the Solgate (AggLayer) bridge whose logs the `solgate_bridge` worker reads.
/// The deployment takes it from the registry and renders the same table into
/// rome-via-api (which also reads `app_url` and `networks`; enrich ignores keys it does not use).
/// Read only when `[features] solgate_stats` is on, where `bridge_address` and `network_id` are
/// required.
///
/// ```toml
/// [solgate]
/// bridge_address = "0x5366...61af"   # the only emitter whose logs count
/// network_id = 74                    # this chain's AggLayer network id
/// start_block = 518265935            # first block to read (an EVM block number)
/// weth_token = "0x..."               # the initial WETH: ETH until the first SetSovereignWETHAddress
/// relayers = ["0x..."]               # senders whose outbound txs act for another user
/// factories = ["0x..."]              # SPL Adapter Factories, current and legacy (solgate_solana)
/// asset_books = ["0x..."]            # Asset Books; the first is the current one (solgate_solana)
/// ```
#[derive(serde::Deserialize, Debug, Clone, Default)]
pub struct SolgateConfig {
    /// The bridge contract. Only logs emitted by this address are read.
    #[serde(default)]
    pub bridge_address: String,

    /// This chain's network id in the AggLayer (`originNetwork` of a Rome-origin token).
    #[serde(default)]
    pub network_id: Option<u64>,

    /// First EVM block number to read logs from.
    #[serde(default)]
    pub start_block: u64,

    /// The initial Rome token for ETH (a transfer whose origin token is the zero address); the
    /// bridge's `SetSovereignWETHAddress` events replace it.
    #[serde(default)]
    pub weth_token: Option<String>,

    /// Addresses that submit outbound bridge txs for users (Solgate's relay). A relayer is never
    /// counted as the user: a transfer sent by one of them is stored with no user.
    #[serde(default)]
    pub relayers: Vec<String>,

    /// Solgate SPL Adapter Factories (the registry's `splAdapterFactory` and
    /// `legacySplAdapterFactories`): the emitters whose `SetUp` logs are read. Read only while
    /// `[features] solgate_solana` is on, where the list must not be empty.
    #[serde(default)]
    pub factories: Vec<String>,

    /// Solgate Asset Books (the registry's `assetBook`): the emitters whose `EvmBornMint` and
    /// `MintRecorded` logs are read. The first entry is the current book, the only one asked
    /// whether an asset can move. Read only while `[features] solgate_solana` is on.
    #[serde(default)]
    pub asset_books: Vec<String>,

    /// `[[solgate.remotes]]`, the chains `solgate_pair_detail` reads; parsed by
    /// [`SolgateConfig::parsed_remotes`], so with that switch off nothing in it is looked at.
    #[serde(default)]
    pub remotes: RawRemotes,
}

/// The `[[solgate.remotes]]` value as written. It holds RPC URLs, so it never prints.
#[derive(serde::Deserialize, Clone, Default)]
#[serde(transparent)]
pub struct RawRemotes(Option<toml::Value>);

impl std::fmt::Debug for RawRemotes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

/// One connected chain whose figures `solgate_pair_detail` reads.
#[derive(Clone)]
pub struct SolgateRemote {
    /// The chain's AggLayer network id.
    pub network_id: u32,
    pub name: String,
    /// Keyed, so never logged and never part of an error.
    pub rpc_url: String,
    /// The AggLayer bridge on that chain.
    pub bridge_address: String,
}

impl std::fmt::Debug for SolgateRemote {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SolgateRemote")
            .field("network_id", &self.network_id)
            .field("name", &self.name)
            .field("rpc_url", &"<redacted>")
            .field("bridge_address", &self.bridge_address)
            .finish()
    }
}

impl SolgateConfig {
    /// The remotes, checked. An error names the entry and the key, never a value: a value may be
    /// a keyed URL.
    pub fn parsed_remotes(&self) -> anyhow::Result<Vec<SolgateRemote>> {
        let Some(raw) = &self.remotes.0 else {
            return Ok(Vec::new());
        };
        let bad = |i: usize, what: &str| {
            anyhow::anyhow!("[[solgate.remotes]] entry {}: {what}", i + 1)
        };
        let list = raw
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("[solgate] remotes must be [[solgate.remotes]] tables"))?;
        let mut out: Vec<SolgateRemote> = Vec::with_capacity(list.len());
        for (i, entry) in list.iter().enumerate() {
            let text = |key: &str| {
                entry
                    .get(key)
                    .and_then(toml::Value::as_str)
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| bad(i, &format!("{key} must be a non-empty string")))
            };
            let network_id = entry
                .get("network_id")
                .and_then(toml::Value::as_integer)
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(|| bad(i, "network_id must be a uint32"))?;
            let rpc_url = text("rpc_url")?;
            if !(rpc_url.starts_with("https://") || rpc_url.starts_with("http://")) {
                return Err(bad(i, "rpc_url must be an http(s) URL"));
            }
            let bridge_address = text("bridge_address")?.to_lowercase();
            if !is_address(&bridge_address) {
                return Err(bad(i, "bridge_address must be a 0x-prefixed 20-byte address"));
            }
            if self.network_id == Some(u64::from(network_id)) {
                return Err(bad(i, "network_id is this chain's own"));
            }
            if out.iter().any(|r| r.network_id == network_id) {
                return Err(bad(i, "network_id is listed twice"));
            }
            out.push(SolgateRemote {
                network_id,
                name: text("name")?.to_string(),
                rpc_url: rpc_url.to_string(),
                bridge_address,
            });
        }
        Ok(out)
    }
}

/// One `[[creation_factories]]` entry: a registry factory (or the Create2Deployer) whose
/// creations the `factory_creations` worker records. `kind` is one of `safe`, `uniswap_v2`,
/// `uniswap_v3`, `spl_factory`, `erc20_factory`, `oracle_adapter`, `solgate_adapter`,
/// `create2_deployer`; an unknown kind is ignored with a WARN.
#[derive(serde::Deserialize, Debug, Clone)]
pub struct CreationFactory {
    pub address: String,
    pub kind: String,
}

#[derive(serde::Deserialize, Debug, Clone)]
pub struct ViaEnrichConfig {
    /// Chain ID being indexed. REQUIRED — sourced from
    /// `registry/chains/<id>-<slug>/chain.json#chainId`.
    pub chain_id: u64,

    /// Connection URL for the rome_via Postgres database (read + write derived tables).
    pub db_url: rome_via_classify::redact::SecretUrl,

    /// How often each worker polls for new data (seconds).
    #[serde(default = "default_poll_interval")]
    pub poll_interval_seconds: u64,

    /// Max rows to process per worker poll loop.
    #[serde(default = "default_batch_size")]
    pub batch_size: i64,

    /// Address to bind the health server.
    #[serde(default = "default_health_addr")]
    pub health_addr: SocketAddr,

    /// Optional directory of *.json ABI files to seed method_signatures on startup.
    pub abi_seed_dir: Option<PathBuf>,

    /// Whether to query 4byte.directory for unknown method selectors.
    #[serde(default = "default_fourbyte_enabled")]
    pub fourbyte_enabled: bool,

    /// Proxy JSON-RPC URL for eth_call (name/symbol/decimals, eth_getCode).
    /// Defaults to local dev stack.
    #[serde(default = "default_proxy_url")]
    pub proxy_url: String,

    /// Solana JSON-RPC URL for fetching sol_tx logs (hook execution parsing,
    /// cross-chain classification).
    #[serde(default = "default_solana_rpc_url")]
    pub solana_rpc_url: String,

    /// Meta-Hook Router program ID. Defaults to the localnet sentinel
    /// `MetaHk1111111111111111111111111111111111111` — chains without a
    /// deployed Meta-Hook Router (which is most of them today) match this
    /// sentinel in the deployment config, so the default is correct for the
    /// no-router case. Chains with a real router override per `registry`.
    #[serde(default = "default_meta_hook_program_id")]
    pub meta_hook_program_id: String,

    /// Rome EVM program ID. REQUIRED — sourced from
    /// `registry/chains/<id>-<slug>/chain.json#romeEvmProgramId`. Used by the
    /// `cross_chain` worker to distinguish Rhea (the Solana tx only invokes
    /// rome-evm itself + infra programs; every `Program X invoke [N]` log
    /// line names a program in the infra set) from Romulus (at least one
    /// `Program X invoke [N]` line names a non-infra program — SPL Token,
    /// custom Solana programs, etc.). "Invoke" here = a real Solana CPI
    /// visible in the log stream, NOT a precompile read shortcut on
    /// `CpiProgram` (those dispatch as `CrossStateEthCall` and produce no
    /// invoke line — see the file-level note above). A wrong value
    /// misclassifies every rome-evm tx as cross-chain.
    pub rome_evm_program_id: String,

    /// Additional program IDs to treat as rome infrastructure (alongside the
    /// defaults: ComputeBudget, System, BPF loaders, native loader, Sysvar,
    /// rome-evm, meta-hook router). Any program NOT in the combined set flips
    /// classification to Romulus when it appears in a `Program X invoke [N]`
    /// log line of the Solana tx. Tune per cluster — e.g., add SPL Token here
    /// if rome-evm performs a real CPI into it during internal deposit
    /// bookkeeping (a syscall, not a `CrossStateEthCall` read) and you do not
    /// want that to count as cross-chain.
    #[serde(default)]
    pub extra_infra_programs: Vec<String>,

    /// Registry-backed contract labels: per-chain `address → label` map
    /// projected from `rome-protocol/registry` into the deployment config. The
    /// `contract_labels` worker consults this FIRST — before any on-chain
    /// `name()`/`symbol()` read — so protocol infra that reverts those selectors
    /// (UniswapV2Router02, AavePool, Multicall3, factories, the faucet, all of
    /// V3/V4) still gets a clean label. Empty by default (chains not yet
    /// re-rolled with the tier fall back to the pure on-chain heuristic).
    #[serde(default)]
    pub contract_labels: Vec<ContractLabel>,

    /// Registry-backed Solana program NAMES: `program_id → label` projected from
    /// `rome-protocol/registry`'s `solana/programs/<cluster>.json` (minus the
    /// universal plumbing programs). The `cross_chain` worker uses this only to
    /// NAME a captured depth ≥ 2 CPI target — it does NOT gate capture (an
    /// uncurated target is still indexed; the frontend truncates its id). Empty
    /// by default → captured CPIs show a truncated id until names are projected.
    #[serde(default)]
    pub program_labels: Vec<ProgramLabel>,

    /// Universal Solana programs that are never a meaningful CPI *target* — the
    /// token/system/memo plumbing a DeFi CPI routes through (splToken,
    /// splToken2022, associatedToken, systemProgram, memo). Projected from the
    /// registry. The `cross_chain` worker skips these when picking the depth ≥ 2
    /// CPI target, so a cached wrapper's inner SPL transfer isn't surfaced as a
    /// CPI. Empty default → only DEFAULT_INFRA runtime programs are skipped (SPL
    /// Token would NOT be, so projecting these suppresses per-transfer noise).
    #[serde(default)]
    pub cpi_plumbing_programs: Vec<String>,

    /// How often the throughput_record worker checks for new blocks (seconds).
    /// Defaults to 30.
    pub throughput_record_poll_secs: Option<u64>,

    /// cross_vm_seams worker poll interval (default 10s).
    pub cross_vm_seams_poll_secs: Option<u64>,

    /// Solana cluster name the chain settles on (e.g. "devnet", "testnet"),
    /// surfaced verbatim as the `solChain` field on `cross_chain` worker
    /// Romulus correlation rows. Defaults to "devnet" (preserves current
    /// behavior); set per `registry/chains/<id>-<slug>/chain.json` for chains
    /// on other Solana clusters.
    #[serde(default = "default_solana_cluster")]
    pub solana_cluster: String,

    /// Base URL of this chain's Sourcify instance (e.g.
    /// `https://verify.example.com`), used by the
    /// `verified_labels` worker to check `GET /v2/contract/{chainId}/{address}`
    /// and promote a verified contract's compilation name into
    /// `contract_labels` (provenance `"verified"`). `None` (the default) — no
    /// `verifier_url` key in the deployment TOML — **disables the worker**
    /// entirely: it logs once and returns, matching how other optional
    /// features degrade (e.g. `meta_hook_program_id`'s no-router sentinel).
    /// Zero behavior change for chains not yet re-rolled with this key.
    #[serde(default)]
    pub verifier_url: Option<String>,

    /// Read-only connection URL of the Hercules database of this chain (the
    /// same read-only URL rome-via-sync reads). Used only when
    /// `[features] cross_chain_tx_from_hercules` is on, where it is required;
    /// with the switch off it is never opened.
    #[serde(default)]
    pub source_db_url: Option<rome_via_classify::redact::SecretUrl>,

    /// Cap on distinct Solana slots read from Hercules in one poll. The
    /// `cross_chain` worker cuts its batch so it never needs more.
    #[serde(default = "default_hercules_max_slots")]
    pub hercules_max_slots_per_query: usize,

    /// `statement_timeout` of the Hercules session, in milliseconds.
    #[serde(default = "default_hercules_statement_timeout_ms")]
    pub hercules_statement_timeout_ms: u64,

    /// Public Arena gallery, e.g. `https://arena.example.com/backend/v1/arena/apps`.
    /// Read only when `[features] arena_app_names` is on, where it is required.
    #[serde(default)]
    pub arena_apps_url: Option<String>,

    /// The chain's registry slug as Arena names it in a linked contract (`hadrian`).
    /// Required with `[features] arena_app_names`.
    #[serde(default)]
    pub arena_chain_slug: Option<String>,

    /// How often the Arena gallery is read, in seconds (default one hour).
    #[serde(default = "default_arena_apps_poll_secs")]
    pub arena_apps_poll_secs: u64,

    /// About how many txs one `address_txs` forward-fill pass reads (a slot is never split). Read
    /// only when `[features] address_txs_index` is on.
    #[serde(default = "default_address_txs_batch_rows")]
    pub address_txs_batch_rows: i64,

    /// How many slots below its cursor each `address_txs` pass reaches back, to pick up a tx whose
    /// `evm_tx` or result row landed after its block row. Read only with `address_txs_index`.
    #[serde(default = "default_address_txs_overlap_slots")]
    pub address_txs_overlap_slots: i64,

    /// Milliseconds the `address_txs` fill sleeps between two passes while it is behind the head.
    /// Read only with `address_txs_index`.
    #[serde(default = "default_address_txs_pause_ms")]
    pub address_txs_pause_ms: u64,

    /// N: how many of its newest txs before the fill's start slot each address keeps in
    /// `address_txs` (older ones are served by the original query). Read only with
    /// `address_txs_index`.
    #[serde(default = "default_address_txs_newest_per_address")]
    pub address_txs_newest_per_address: i64,

    /// About how many txs (by `address_stats.tx_count`) one history statement reads. Read only
    /// with `address_txs_index`.
    #[serde(default = "default_address_txs_history_group_rows")]
    pub address_txs_history_group_rows: i64,

    /// Milliseconds the history fill sleeps between two statements. Read only with `address_txs_index`.
    #[serde(default = "default_address_txs_history_pause_ms")]
    pub address_txs_history_pause_ms: u64,

    /// Seconds the history fill waits between two full passes over `address_stats` (each pass
    /// covers the addresses that appeared since the last). Read only with `address_txs_index`.
    #[serde(default = "default_address_txs_history_resweep_secs")]
    pub address_txs_history_resweep_secs: u64,

    /// `statement_timeout` of the history fill's connection, in seconds. Read only with
    /// `address_txs_index`.
    #[serde(default = "default_address_txs_history_statement_timeout_secs")]
    pub address_txs_history_statement_timeout_secs: u64,

    /// Seconds between two chain-wide `is_contract` sweeps of the `address_stats` worker. Read
    /// only when `[features] address_stats_bounded_sweep` is on; the sweeps in between look
    /// only at the addresses of the batch just processed.
    #[serde(default = "default_address_stats_full_sweep_secs")]
    pub address_stats_full_sweep_secs: u64,

    /// Seconds between two full recipient walks of the `contract_labels` worker. Read only when
    /// `[features] contract_labels_keyset` is on; in between, the worker labels the recipients of
    /// new txs only. The walk re-offers the recipients whose resolution failed.
    #[serde(default = "default_contract_labels_walk_secs")]
    pub contract_labels_walk_secs: u64,

    /// Seconds the `search_indexer` leaves the token / address / label passes alone after a full
    /// wrap that changed no row. Read only when `[features] search_indexer_quiet` is on; the tx
    /// pass keeps its normal poll.
    #[serde(default = "default_search_indexer_idle_secs")]
    pub search_indexer_idle_secs: u64,

    /// Rows one batch of the `search_no_block_rows` cleanup deletes, and the pause between two
    /// batches in milliseconds. Read only when that switch is on.
    #[serde(default = "default_search_block_cleanup_batch")]
    pub search_block_cleanup_batch: i64,
    #[serde(default = "default_search_block_cleanup_pause_ms")]
    pub search_block_cleanup_pause_ms: u64,

    /// Seconds the `contract_labels` worker skips its `has_code IS NULL` backfill after a run
    /// that found nothing. Read only when `[features] contract_labels_backfill_idle` is on.
    #[serde(default = "default_contract_labels_backfill_idle_secs")]
    pub contract_labels_backfill_idle_secs: u64,

    /// Seconds between two reads of what the bridge holds per token (`solgate_bridge`, one
    /// `eth_call` per mapped token). Read only when `[features] solgate_stats` is on.
    #[serde(default = "default_solgate_held_poll_secs")]
    pub solgate_held_poll_secs: u64,

    /// Blocks behind the proxy's head the Solgate held read may be made at: the proxy refuses an
    /// `eth_call` at an older block (window 1000 on Rome). With `solgate_solana` on, the read is at
    /// the tail's block, or, when that is out of this window, at the latest indexed block if the
    /// proxy shows no bridge log in between; a block further behind than this is not read (the last
    /// stored values stay).
    #[serde(default = "default_solgate_held_window_blocks")]
    pub solgate_held_window_blocks: u64,

    /// Seconds between two reads of one pair's figures and controls (`solgate_pair_detail`; at
    /// least 60). Read only when that switch is on.
    #[serde(default = "default_pair_detail_interval_secs")]
    pub pair_detail_interval_secs: u64,

    /// The Solgate bridge. Read only when `[features] solgate_stats` is on, where it is required.
    #[serde(default)]
    pub solgate: Option<SolgateConfig>,

    /// `sanity` worker (read only when `[features] sanity_checks` is on; see `workers/sanity.rs`).
    /// Seconds between two passes of the four checks (at least 60).
    #[serde(default = "default_sanity_interval_secs")]
    pub sanity_interval_secs: u64,
    /// `statement_timeout` of every sanity query, in milliseconds.
    #[serde(default = "default_sanity_statement_timeout_ms")]
    pub sanity_statement_timeout_ms: u64,
    /// `hash_multi_slot`: tx hashes (0x + 64 hex) already known to sit in several slots, which
    /// do not raise the check (per chain).
    #[serde(default)]
    pub sanity_hash_allowlist: Vec<String>,
    /// `hash_multi_slot`: slots read per step (up to 4 steps per run while catching up).
    #[serde(default = "default_sanity_hash_max_slots")]
    pub sanity_hash_max_slots_per_run: i64,
    /// `hash_multi_slot`: how far below the sync tip the first run starts.
    #[serde(default = "default_sanity_hash_lookback")]
    pub sanity_hash_initial_lookback_slots: i64,
    /// `signer_vs_from`: Solana-origin txs judged per run.
    #[serde(default = "default_sanity_sample")]
    pub sanity_signer_sample: i64,
    /// `signer_vs_from`: the window of slots below the tip the sample comes from.
    #[serde(default = "default_sanity_signer_window")]
    pub sanity_signer_window_slots: i64,
    /// `signer_vs_from`: Solana signatures read per tx (a collided hash has one per wallet).
    #[serde(default = "default_sanity_sigs_per_tx")]
    pub sanity_signer_sigs_per_tx: i64,
    /// `nonce_drift`: recent senders compared per run.
    #[serde(default = "default_sanity_sample")]
    pub sanity_nonce_sample: i64,
    /// `nonce_drift`: the window of slots below the tip the senders come from.
    #[serde(default = "default_sanity_nonce_window")]
    pub sanity_nonce_window_slots: i64,
    /// `nonce_drift`: a sender with more txs in Via than this is skipped (the count is capped).
    #[serde(default = "default_sanity_nonce_max_sent")]
    pub sanity_nonce_max_sent: i64,
    /// `hercules_counts`: the window ends this many slots below the Via sync tip.
    #[serde(default = "default_sanity_hercules_back")]
    pub sanity_hercules_back_slots: i64,
    /// `hercules_counts`: slots in the window (default 1000: `[tip-2000, tip-1000]`).
    #[serde(default = "default_sanity_hercules_window")]
    pub sanity_hercules_window_slots: i64,

    /// Factories whose creations the `factory_creations` worker reads. Used only with
    /// `[features] factory_creations` on, where an empty list starts nothing.
    #[serde(default)]
    pub creation_factories: Vec<CreationFactory>,

    /// Feature switches. Every switch defaults to off; an absent `[features]`
    /// table, or one with keys this build does not know, parses fine.
    #[serde(default)]
    pub features: Features,
}

/// The `[features]` table of the rome-via-enrich TOML config.
///
/// The same table is rendered into rome-via-api and rome-via-enrich, so each
/// service reads only its own keys and ignores the rest (no
/// `deny_unknown_fields`). All switches default to false, and false is exactly
/// the behaviour from before the switch existed.
#[derive(serde::Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Features {
    /// When true, the method decoder also seeds `EXTENDED_SIGNATURES`: selectors
    /// of contracts newer than the original table (DEX router, bridge, price
    /// book and token contracts).
    #[serde(default)]
    pub extended_method_seed: bool,

    /// When true, the `cross_chain` worker also writes, for each tx with a CPI
    /// target, the inner-call tree and the token movements of the settling Solana
    /// tx into `cross_chain_correlations.cpi_detail`, from the `getTransaction`
    /// response it already fetches (no extra RPC call). Off writes nothing new.
    #[serde(default)]
    pub cpi_detail_enabled: bool,

    /// When true, the `cross_chain` worker reads each Solana tx from the stored
    /// block in the Hercules database (`source_db_url`) and uses the RPC only
    /// for what is not there. The read is scoped to put no load on the indexer
    /// (see `workers/hercules_source.rs`), and a miss that no source can ever
    /// fill no longer holds the cursor. Off: every tx comes from the RPC and
    /// no Hercules connection is built.
    #[serde(default)]
    pub cross_chain_tx_from_hercules: bool,

    /// When true, the `cross_chain` worker no longer holds its cursor for a tx
    /// that has no `evm_tx_sol_tx` row once `via-sync` has copied that tx's slot
    /// (`sync_cursors.last_synced_slot` for `evm_tx_sol_tx` is at or above it).
    /// Such a tx is permanently leg-less (Hercules keeps one leg per Solana tx,
    /// so a second EVM tx of the same Solana tx has none): it is counted, no
    /// verdict is written, and the cursor moves past it. A leg-less tx above
    /// that sync cursor is still deferred as sync lag. Off: every leg-less tx is
    /// deferred, as before.
    #[serde(default)]
    pub cross_chain_skip_legless: bool,

    /// When true, and a Solana tx carries `evm_tx_sol_tx` rows of several EVM txs (Hercules
    /// `one_leg_per_evm_tx`), the `cross_chain` worker (CPI target, label, instruction, CPI
    /// detail) and the `hook_executions` worker read only the log lines of the row's own
    /// instruction, chosen by its `instr_idx`; token movements are dropped for such a tx, and
    /// lines that do not line up write nothing. A tx no other EVM tx shares is read as before.
    /// Off: the whole Solana tx is read for every row, as before.
    #[serde(default)]
    pub scope_shared_sol_tx: bool,

    /// When true, the `proxy_names` worker names an EIP-1967 proxy that has no better
    /// name after its implementation (`"<Name> (proxy)"`: the implementation's
    /// Sourcify-verified name, else its on-chain name) and stores the implementation
    /// address. Off: the worker does nothing and no column is written.
    #[serde(default)]
    pub proxy_name_resolution: bool,

    /// When true, the `arena_apps` worker reads the public Arena gallery
    /// (`arena_apps_url`, once per `arena_apps_poll_secs`) and stores the app name of
    /// each deployer-proven contract linked on this chain (`arena_chain_slug`). Off: the
    /// worker does nothing and no Arena request is made.
    #[serde(default)]
    pub arena_app_names: bool,

    /// When true, a token (a contract with an on-chain `symbol()`) keeps its own label
    /// over its verified contract name, which moves to the label detail. Off: the
    /// verified name wins, as before.
    #[serde(default)]
    pub token_symbol_over_generic: bool,

    /// When true, the `batch_trace` worker keeps a slot cursor (`enrich_cursors`, worker
    /// `batch_trace`, never above the slot `via-sync` has copied `evm_tx_sol_tx` to) and looks for
    /// untraced txs only above it, instead of walking every `evm_tx_sol_tx` row from slot 0 on
    /// each poll. The cursor stays below the first tx that could not be traced yet. It also starts
    /// each poll above the Solana RPC's first available block, because older txs cannot be
    /// fetched from it. Off: the whole table is walked on each poll, as before.
    #[serde(default)]
    pub batch_trace_cursor: bool,

    /// When true, the `contract_labels` worker labels the recipients of new txs through a slot
    /// cursor (`enrich_cursors`, worker `contract_labels`), and walks the distinct recipients of
    /// `evm_tx` in address order, resuming where its last poll stopped, only while a pass is in
    /// progress and once per `contract_labels_walk_secs` (the finish time is stored, worker
    /// `contract_labels_walk`), instead of starting from the lowest address on each poll. Off:
    /// every poll starts from the lowest address, as before.
    #[serde(default)]
    pub contract_labels_keyset: bool,

    /// When true, the `address_stats` worker runs its `is_contract` sweep over the addresses of
    /// the batch it just processed, and over every address at most once per
    /// `address_stats_full_sweep_secs`, instead of over every address after each batch. Off:
    /// every address after each batch, as before.
    #[serde(default)]
    pub address_stats_bounded_sweep: bool,
    /// When true, the `metadata` worker no longer stores `SPL` for a wrapper whose mint
    /// owner it could not read (RPC failure, mint not yet visible): the kind stays NULL
    /// and is retried every 300 s. At worker start it also re-reads the owner program of
    /// every stored `SPL` / `Token-2022` wrapper once and corrects a kind that
    /// disagrees. Off: an unreadable owner is stored as `SPL`, as before.
    #[serde(default)]
    pub wrapper_kind_no_guess: bool,

    /// When true, the `throughput_record` worker also keeps `activity_minute`: it adds the minute
    /// buckets of the blocks it folds in the same transaction as its cursor advance, and rebuilds
    /// the last 24 h from `eth_block` when the table is behind. Off: the table is not touched and
    /// the worker does exactly what it did before.
    #[serde(default)]
    pub activity_rollup: bool,

    /// When true, the `throughput_record` worker reads blocks only up to the slot via-sync has
    /// copied for `evm_tx` and `eth_block_txs`, and skips a poll while there is none, so a block
    /// that reached `eth_block` before its txs is not folded as empty. Off: uncapped, as before.
    #[serde(default)]
    pub throughput_sync_cap: bool,

    /// When true, the `solgate_bridge` worker runs: it reads the stored logs of the `[solgate]`
    /// bridge (only logs the bridge itself emitted) into `solgate_transfers` and `solgate_tokens`,
    /// and reads what the bridge holds per token into `solgate_held`. Off: no task is spawned.
    #[serde(default)]
    pub solgate_stats: bool,

    /// When true (needs `solgate_stats` and `[solgate]` `factories` and `asset_books`), the
    /// `solgate_bridge` worker also reads the SPL Adapter Factory and Asset Book logs into
    /// `solgate_mints`, stores the Solana wallet of each transfer (`solgate_transfers.solana_wallet`),
    /// asks the current book in the held poll which assets can move, and replays its tail once when
    /// it starts with the switch on and no marker (`enrich_cursors` worker `solgate_solana`). Started
    /// with the switch off, the worker clears the marker, so the next switch-on replays. Off: the
    /// worker writes what it wrote before.
    #[serde(default)]
    pub solgate_solana: bool,

    /// When true (needs `solgate_solana`), the `solgate_pair_detail` worker reads each live pair's
    /// figures and controls on Rome and on the `[[solgate.remotes]]` chains, and finds the
    /// issuer-path tokens. Off: no task is spawned.
    #[serde(default)]
    pub solgate_pair_detail: bool,

    /// When true, a background task (after boot, never in a migration) checks
    /// `rome_via.ix_rv_evm_tx_creations` and, when it is missing or INVALID (a cut-off concurrent
    /// build), builds it with `DROP INDEX CONCURRENTLY` / `CREATE INDEX CONCURRENTLY`: single-flight,
    /// non-fatal, no lock that blocks `evm_tx` reads or writes (`workers/creations_index.rs`).
    /// Off: no task and no index is built; the `contract_creation` worker uses `ix_evm_tx_to`.
    #[serde(default)]
    pub creations_index_repair: bool,

    /// When true, the `address_txs` worker runs and fills `rome_via.address_txs` (one row per
    /// address and tx, in feed order) in the background, in two parts. The forward fill takes
    /// every tx from `S0` (the head of its first pass) on. The history fill takes, per address,
    /// the newest `address_txs_newest_per_address` txs before `S0` and writes the
    /// `address_txs_cover` records that say from where each address is complete. The API's
    /// `address_txs_bounded` reads it. Off: no task is spawned and the table stays empty.
    #[serde(default)]
    pub address_txs_index: bool,

    /// When true, a background task (after boot, never in a migration) builds
    /// `rome_via.ix_rv_address_stats_keyset` on `address_stats (chain_id, tx_count DESC, address)`
    /// with `CREATE INDEX CONCURRENTLY`, dropping and rebuilding an INVALID leftover first:
    /// single-flight, non-fatal, no lock that blocks `address_stats` reads or writes
    /// (`workers/addresses_keyset_index.rs`). Serves rome-via-api's `addresses_keyset`.
    /// Off: no task and no index is built.
    #[serde(default)]
    pub addresses_keyset_index: bool,

    /// When true, the `address_stats` worker matches `evm_tx_result` on `(tx_hash, slot_number,
    /// chain_id)`, so each `(hash, slot)` row of `eth_block_txs` is counted once instead of once
    /// per result the hash has in any slot. Off: the join is on `tx_hash` only, as before. Turn
    /// it on together with rome-via-api's switch of the same name, then rebuild `address_stats`
    /// (the `rebuild_address_stats` example).
    #[serde(default)]
    pub address_txs_join_by_slot: bool,

    /// When true, the `sanity` worker runs four data-correctness checks (one tx hash in several
    /// slots, Solana signer against the indexed `from`, sent count against the on-chain nonce,
    /// Hercules against Via row counts), each on new rows, a recent window or a capped sample, and
    /// stores the result in `rome_via.sanity_checks`. Off: nothing runs, no query is made.
    #[serde(default)]
    pub sanity_checks: bool,

    /// When true (and `fourbyte_enabled`), a selector 4byte.directory has no answer for is asked
    /// of openchain once per batch, and its name is kept only if exactly one keccak-valid
    /// candidate is marked verified there (`workers/method_decoder.rs`). Anything else stays
    /// the raw placeholder. Off: 4byte alone, as before.
    #[serde(default)]
    pub method_openchain_fallback: bool,

    /// When true (and `verifier_url` is set), the `contract_verification` worker copies the
    /// chain's verified-contract list from its own Sourcify into `rome_via.contract_verification`
    /// (`workers/contract_verification.rs`). Off: nothing runs and no request is made.
    #[serde(default)]
    pub contract_verification: bool,

    /// When true (and `contract_verification` is on), each verification pass names a raw selector
    /// from the chain's verified ABIs: only a selector already seen on this chain, only over a raw
    /// placeholder, and only when the ABIs agree on one signature (`source = 'abi'`). Off: nothing
    /// is read or written.
    #[serde(default)]
    pub method_abi_lookup: bool,

    /// When true (and `method_abi_lookup` and `contract_verification` are on), a resolved name
    /// from `4byte`/`openchain` is replaced by this chain's own verified ABI name, for a selector
    /// seen on this chain whose verified ABIs agree on one signature (`source = 'abi'`). `seed` and
    /// `manual` rows are never touched. Off: nothing is read or written.
    #[serde(default)]
    pub method_abi_override: bool,

    /// When true, the `search_indexer` writes no new `Block #N` row (block numbers and hashes are
    /// resolved by the UI header), and a background task deletes the existing block rows in
    /// small batches (`search_block_cleanup_batch`, `search_block_cleanup_pause_ms`). Off: a
    /// row per block, as before.
    #[serde(default)]
    pub search_no_block_rows: bool,

    /// When true, the `search_indexer` writes only the rows whose label or weight changed, a page
    /// in one statement, and after a full wrap of the token / address / label passes that changed
    /// nothing it leaves those passes alone for `search_indexer_idle_secs`. Off: one upsert per
    /// row on every poll, as before.
    #[serde(default)]
    pub search_indexer_quiet: bool,

    /// When true, a background task (after boot, never in a migration) builds
    /// `rome_via.ix_rv_token_transfers_list` on `token_transfers (chain_id, token_address,
    /// block_number DESC, log_index DESC)` with `CREATE INDEX CONCURRENTLY`
    /// (`workers/background_index.rs`). Serves the token transfer list. Off: no task, no index.
    #[serde(default)]
    pub transfers_list_index: bool,

    /// When true, a background task builds `rome_via.ix_rv_cross_chain_list` on
    /// `cross_chain_correlations (chain_id, block_number DESC)` the same way. Serves the
    /// unfiltered `/cross-chain` list. Off: no task, no index.
    #[serde(default)]
    pub cross_chain_list_index: bool,

    /// When true, the `contract_labels` worker, after a `has_code IS NULL` backfill that found no
    /// row, skips that backfill for `contract_labels_backfill_idle_secs`. Off: it runs on every
    /// poll, as before.
    #[serde(default)]
    pub contract_labels_backfill_idle: bool,

    /// When true (and `contract_verification` is on), the verification pass also stores each
    /// verified ABI's events and functions (`contract_verification.abi_items`, read from the same
    /// detail response, no extra request) and fills `event_signatures` from them, one row per
    /// topic0 (`source = 'abi'`). Off: nothing is stored and the pass is as before.
    #[serde(default)]
    pub event_abi_sync: bool,

    /// When true, the `event_decoder` worker looks up the topic0s that have no signature: those of
    /// transactions that arrive after it starts (never a scan of stored logs) and those rome-via-api
    /// queued from opened transaction pages. 4byte.directory first, openchain for a clean 4byte
    /// miss, at most 2 requests a second; an openchain name is kept only when exactly one
    /// keccak-valid candidate is marked verified. Off: no worker, no request.
    #[serde(default)]
    pub event_decoder: bool,

    /// When true, the `cross_chain` worker also stores `cpi_detail` for a tx whose only Solana
    /// calls are plumbing (SPL Token, ATA, System), not just for one with a non-plumbing CPI
    /// target. Same caps (64 calls, 32 movements); forward-only; needs `cpi_detail_enabled`.
    /// Off: a tx without a labelled CPI target stores nothing, as before. On: each such tx also
    /// gets a `cross_chain_correlations` row (Rhea, no legs, no target), so `GET /cross-chain`
    /// lists it and blocks' `typeCounts.rhea` counts it.
    #[serde(default)]
    pub cpi_detail_every_cpi: bool,

    /// When true, the `factory_creations` worker records the creator and creation tx of a
    /// contract a listed factory made (`[[creation_factories]]`), from the stored logs and the
    /// Create2Deployer's txs. Off: no task is spawned.
    #[serde(default)]
    pub factory_creations: bool,

    /// When true, `contract_creation` records a direct deploy only when its receipt status is
    /// `0x1` (a failed deploy is skipped). Off: any receipt with a `contractAddress`, as before.
    /// rome-via-api reads the same key to return `created` on an address detail.
    #[serde(default)]
    pub creation_details: bool,

    /// When true, the AtlasBook keeper call `update(bytes4[])` (`0xb316a698`) counts as an
    /// oracle refresh: `cross_vm_seams.is_oracle`, the app-vs-oracle throughput split, the
    /// activity rollup, `maintenance backfill-oracle-flag` and the method seed all include it.
    /// rome-via-api reads the same key. Off: the keeper selectors are exactly as before.
    #[serde(default)]
    pub atlas_book_oracle: bool,
}

fn default_sanity_interval_secs() -> u64 {
    600
}
fn default_sanity_statement_timeout_ms() -> u64 {
    5000
}
fn default_sanity_hash_max_slots() -> i64 {
    6000
}
fn default_sanity_hash_lookback() -> i64 {
    20_000
}
fn default_sanity_sample() -> i64 {
    20
}
fn default_sanity_signer_window() -> i64 {
    50_000
}
fn default_sanity_sigs_per_tx() -> i64 {
    12
}
fn default_sanity_nonce_window() -> i64 {
    3000
}
fn default_sanity_nonce_max_sent() -> i64 {
    2000
}
fn default_sanity_hercules_back() -> i64 {
    1000
}
fn default_sanity_hercules_window() -> i64 {
    1000
}
fn default_arena_apps_poll_secs() -> u64 {
    3600
}
fn default_poll_interval() -> u64 {
    5
}
fn default_hercules_max_slots() -> usize {
    crate::workers::hercules_source::DEFAULT_MAX_SLOTS
}
fn default_hercules_statement_timeout_ms() -> u64 {
    crate::workers::hercules_source::DEFAULT_STATEMENT_TIMEOUT_MS
}
fn default_address_stats_full_sweep_secs() -> u64 {
    600
}
fn default_contract_labels_walk_secs() -> u64 {
    3600
}
fn default_search_indexer_idle_secs() -> u64 {
    300
}
fn default_search_block_cleanup_batch() -> i64 {
    5000
}
fn default_search_block_cleanup_pause_ms() -> u64 {
    1000
}
fn default_contract_labels_backfill_idle_secs() -> u64 {
    600
}
fn default_solgate_held_poll_secs() -> u64 {
    600
}
fn default_solgate_held_window_blocks() -> u64 {
    1000
}
fn default_pair_detail_interval_secs() -> u64 {
    1800
}
fn default_batch_size() -> i64 {
    500
}
fn default_address_txs_batch_rows() -> i64 {
    crate::workers::address_txs::Settings::default().batch_rows
}
fn default_address_txs_overlap_slots() -> i64 {
    crate::workers::address_txs::Settings::default().overlap_slots
}
fn default_address_txs_pause_ms() -> u64 {
    crate::workers::address_txs::Settings::default().pause.as_millis() as u64
}
fn default_address_txs_newest_per_address() -> i64 {
    crate::workers::address_txs_history::Settings::default().newest
}
fn default_address_txs_history_group_rows() -> i64 {
    crate::workers::address_txs_history::Settings::default().group_rows
}
fn default_address_txs_history_pause_ms() -> u64 {
    crate::workers::address_txs_history::Settings::default().pause.as_millis() as u64
}
fn default_address_txs_history_resweep_secs() -> u64 {
    crate::workers::address_txs_history::Settings::default().resweep.as_secs()
}
fn default_address_txs_history_statement_timeout_secs() -> u64 {
    crate::workers::address_txs_history::Settings::default().statement_timeout.as_secs()
}
fn default_health_addr() -> SocketAddr {
    "0.0.0.0:8092".parse().unwrap()
}
fn default_fourbyte_enabled() -> bool {
    true
}
fn default_proxy_url() -> String {
    "http://localhost:9090".to_string()
}
fn default_solana_rpc_url() -> String {
    "http://solana:8899".to_string()
}
fn default_meta_hook_program_id() -> String {
    "MetaHk1111111111111111111111111111111111111".to_string()
}
fn default_solana_cluster() -> String {
    "devnet".to_string()
}

impl ViaEnrichConfig {
    pub fn throughput_record_poll_interval(&self) -> Duration {
        Duration::from_secs(self.throughput_record_poll_secs.unwrap_or(30))
    }

    pub fn cross_vm_seams_poll_interval(&self) -> Duration {
        Duration::from_secs(self.cross_vm_seams_poll_secs.unwrap_or(10))
    }

    /// Parse a TOML config file from disk.
    pub async fn load(path: &std::path::Path) -> anyhow::Result<Self> {
        let bytes = tokio::fs::read(path)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to read config file {:?}: {e}", path))?;
        let text = std::str::from_utf8(&bytes)
            .map_err(|e| anyhow::anyhow!("Config file is not valid UTF-8: {e}"))?;
        let cfg = Self::parse_toml(text)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Parse TOML text. A parse error never echoes the source excerpt (it may hold a credentialed URL).
    pub fn parse_toml(text: &str) -> anyhow::Result<Self> {
        toml::from_str(text).map_err(|e| {
            anyhow::anyhow!(
                "Failed to parse TOML config: {}",
                rome_via_classify::redact::describe_parse_error(
                    e.message(),
                    text,
                    e.span().map(|s| s.start)
                )
            )
        })
    }

    /// Validates that the per-cluster required fields have non-empty values.
    ///
    /// Empty strings are forbidden because a templated deployment config
    /// injects values via interpolation; an unset template var renders as
    /// `""`, which would otherwise satisfy serde's "present" check. Fail
    /// loud here instead of letting the cross_chain worker run with an
    /// empty infra-program-id and classify every tx as Romulus.
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.rome_evm_program_id.is_empty() {
            return Err(anyhow::anyhow!(
                "rome_evm_program_id must be set (sourced from \
                 rome-protocol/registry chains/<id>-<slug>/chain.json#romeEvmProgramId); \
                 see rome-via-enrich/src/config.rs"
            ));
        }
        if self.features.cross_chain_tx_from_hercules {
            if self.source_db_url.as_deref().map_or(true, str::is_empty) {
                return Err(anyhow::anyhow!(
                    "[features] cross_chain_tx_from_hercules needs source_db_url (the read-only \
                     Hercules database URL)"
                ));
            }
            if self.hercules_max_slots_per_query == 0 || self.hercules_statement_timeout_ms == 0 {
                return Err(anyhow::anyhow!(
                    "hercules_max_slots_per_query and hercules_statement_timeout_ms must be > 0"
                ));
            }
        }
        if self.features.arena_app_names {
            let set = |v: &Option<String>| v.as_deref().is_some_and(|s| !s.trim().is_empty());
            if !set(&self.arena_apps_url) || !set(&self.arena_chain_slug) {
                return Err(anyhow::anyhow!(
                    "[features] arena_app_names needs arena_apps_url and arena_chain_slug"
                ));
            }
            if self.arena_apps_poll_secs < 60 {
                return Err(anyhow::anyhow!("arena_apps_poll_secs must be at least 60"));
            }
        }
        if self.features.sanity_checks {
            self.validate_sanity()?;
        }
        if self.features.address_txs_index {
            self.validate_address_txs()?;
        }
        if self.features.search_no_block_rows
            && (!(1..=100_000).contains(&self.search_block_cleanup_batch)
                || self.search_block_cleanup_pause_ms > 3_600_000)
        {
            return Err(anyhow::anyhow!(
                "[features] search_no_block_rows needs search_block_cleanup_batch 1 to 100000 \
                 and search_block_cleanup_pause_ms at most 3600000"
            ));
        }
        if self.features.solgate_stats {
            let sg = self.solgate.as_ref().ok_or_else(|| {
                anyhow::anyhow!("[features] solgate_stats needs a [solgate] table")
            })?;
            if !is_address(&sg.bridge_address) {
                return Err(anyhow::anyhow!(
                    "[solgate] bridge_address must be a 0x-prefixed 20-byte address"
                ));
            }
            if sg.network_id.is_none_or(|n| n > u32::MAX as u64) {
                return Err(anyhow::anyhow!("[solgate] network_id must be set (a uint32)"));
            }
            if sg.start_block > i64::MAX as u64 {
                return Err(anyhow::anyhow!("[solgate] start_block is out of range"));
            }
            if let Some(w) = sg.weth_token.as_deref() {
                if !is_address(w) {
                    return Err(anyhow::anyhow!("[solgate] weth_token must be a 0x-prefixed 20-byte address"));
                }
            }
            if let Some(bad) = sg.relayers.iter().find(|r| !is_address(r)) {
                return Err(anyhow::anyhow!("[solgate] relayers holds a non-address: {bad}"));
            }
            if self.solgate_held_poll_secs < 10 {
                return Err(anyhow::anyhow!("solgate_held_poll_secs must be at least 10"));
            }
            if self.solgate_held_window_blocks < 1 {
                return Err(anyhow::anyhow!("solgate_held_window_blocks must be at least 1"));
            }
            if self.features.solgate_solana {
                for (name, list) in [("factories", &sg.factories), ("asset_books", &sg.asset_books)] {
                    if list.is_empty() {
                        return Err(anyhow::anyhow!(
                            "[features] solgate_solana needs [solgate] {name} (not empty)"
                        ));
                    }
                    if let Some(bad) = list.iter().find(|a| !is_address(a)) {
                        return Err(anyhow::anyhow!("[solgate] {name} holds a non-address: {bad}"));
                    }
                }
            }
        } else if self.features.solgate_solana {
            return Err(anyhow::anyhow!("[features] solgate_solana needs solgate_stats"));
        }
        if self.features.solgate_pair_detail {
            self.validate_pair_detail()?;
        }
        Ok(())
    }
}

/// Hosts of Solana's public RPC: no worker that checks its URL reads from them.
const PUBLIC_SOLANA_RPC_HOSTS: [&str; 4] = [
    "api.mainnet-beta.solana.com",
    "api.devnet.solana.com",
    "api.testnet.solana.com",
    "api.mainnet.solana.com",
];

impl ViaEnrichConfig {
    fn validate_address_txs(&self) -> anyhow::Result<()> {
        let bad = |what: &str| Err(anyhow::anyhow!("[features] address_txs_index: {what}"));
        for (name, v, max) in [
            ("address_txs_batch_rows", self.address_txs_batch_rows, 1_000_000),
            ("address_txs_newest_per_address", self.address_txs_newest_per_address, 1_000_000),
            ("address_txs_history_group_rows", self.address_txs_history_group_rows, 10_000_000),
        ] {
            if !(1..=max).contains(&v) {
                return bad(&format!("{name} must be 1 to {max}"));
            }
        }
        if !(0..=100_000).contains(&self.address_txs_overlap_slots) {
            return bad("address_txs_overlap_slots must be 0 to 100000");
        }
        if !(1..=86_400).contains(&self.address_txs_history_statement_timeout_secs) {
            return bad("address_txs_history_statement_timeout_secs must be 1 to 86400");
        }
        if self.address_txs_history_resweep_secs < 10 {
            return bad("address_txs_history_resweep_secs must be at least 10");
        }
        Ok(())
    }

    fn validate_pair_detail(&self) -> anyhow::Result<()> {
        let bad = |what: &str| Err(anyhow::anyhow!("[features] solgate_pair_detail: {what}"));
        if !self.features.solgate_solana {
            return bad("needs solgate_solana");
        }
        if self.pair_detail_interval_secs < 60 {
            return bad("pair_detail_interval_secs must be at least 60");
        }
        if is_public_solana_rpc(&self.solana_rpc_url) {
            return bad("solana_rpc_url is a public Solana RPC; use the in-house routing");
        }
        if let Some(sg) = &self.solgate {
            sg.parsed_remotes()?;
        }
        Ok(())
    }

    fn validate_sanity(&self) -> anyhow::Result<()> {
        let bad = |what: &str| Err(anyhow::anyhow!("[features] sanity_checks: {what}"));
        if self.sanity_interval_secs < 60 {
            return bad("sanity_interval_secs must be at least 60");
        }
        if self.sanity_statement_timeout_ms == 0 || self.sanity_statement_timeout_ms > 120_000 {
            return bad("sanity_statement_timeout_ms must be 1 to 120000");
        }
        for (name, v, max) in [
            ("sanity_signer_sample", self.sanity_signer_sample, 200),
            ("sanity_nonce_sample", self.sanity_nonce_sample, 200),
            ("sanity_signer_sigs_per_tx", self.sanity_signer_sigs_per_tx, 50),
        ] {
            if !(1..=max).contains(&v) {
                return bad(&format!("{name} must be 1 to {max}"));
            }
        }
        for (name, v) in [
            ("sanity_hash_max_slots_per_run", self.sanity_hash_max_slots_per_run),
            ("sanity_signer_window_slots", self.sanity_signer_window_slots),
            ("sanity_nonce_window_slots", self.sanity_nonce_window_slots),
            ("sanity_nonce_max_sent", self.sanity_nonce_max_sent),
            ("sanity_hercules_window_slots", self.sanity_hercules_window_slots),
        ] {
            if v < 1 {
                return bad(&format!("{name} must be at least 1"));
            }
        }
        if self.sanity_hash_initial_lookback_slots < 0 || self.sanity_hercules_back_slots < 0 {
            return bad("sanity_hash_initial_lookback_slots and sanity_hercules_back_slots must not be negative");
        }
        if let Some(h) = self.sanity_hash_allowlist.iter().find(|h| !is_tx_hash(h)) {
            return bad(&format!("sanity_hash_allowlist holds a non-hash: {h}"));
        }
        if is_public_solana_rpc(&self.solana_rpc_url) {
            return bad("solana_rpc_url is a public Solana RPC; use the in-house routing");
        }
        Ok(())
    }
}

fn is_public_solana_rpc(url: &str) -> bool {
    let host = url
        .split("://")
        .last()
        .unwrap_or("")
        .split(['/', ':', '?'])
        .next()
        .unwrap_or("")
        .to_lowercase();
    PUBLIC_SOLANA_RPC_HOSTS.contains(&host.as_str())
}

/// A 0x-prefixed 32-byte hex hash.
fn is_tx_hash(s: &str) -> bool {
    s.len() == 66 && s.starts_with("0x") && s[2..].bytes().all(|b| b.is_ascii_hexdigit())
}

/// A 0x-prefixed 20-byte hex address.
pub(crate) fn is_address(s: &str) -> bool {
    s.len() == 42 && s.starts_with("0x") && s[2..].bytes().all(|b| b.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = r#"
        chain_id = 7531
        db_url = "postgres://host:5432/db"
        rome_evm_program_id = "RomePq9X3iAoTr813HR7uRarafFDUJty6GdiEceYpzX"
    "#;

    #[test]
    fn creation_switches_default_off_and_the_list_is_empty() {
        let cfg: ViaEnrichConfig = toml::from_str(BASE).unwrap();
        assert!(!cfg.features.factory_creations && !cfg.features.creation_details);
        assert!(cfg.creation_factories.is_empty());
        let on = format!("{BASE}\n[features]\nfactory_creations = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&on).unwrap();
        assert!(cfg.features.factory_creations && !cfg.features.creation_details);
        let on = format!("{BASE}\n[features]\ncreation_details = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&on).unwrap();
        assert!(cfg.features.creation_details && !cfg.features.factory_creations);
    }

    #[test]
    fn atlas_book_oracle_defaults_off_and_needs_nothing_else() {
        let cfg: ViaEnrichConfig = toml::from_str(BASE).unwrap();
        assert!(!cfg.features.atlas_book_oracle);
        let on = format!("{BASE}\n[features]\natlas_book_oracle = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&on).unwrap();
        assert!(cfg.features.atlas_book_oracle);
        cfg.validate().expect("needs no extra key");
    }

    #[test]
    fn creation_factories_parse_from_array_of_tables() {
        // The list is a top-level table, so it sits before `[features]`.
        let text = r#"
            chain_id = 7531
            db_url = "postgres://host:5432/db"
            rome_evm_program_id = "RomePq9X3iAoTr813HR7uRarafFDUJty6GdiEceYpzX"

            [[creation_factories]]
            address = "0xc15d6c55842ade240181f279bebecc4abf8f30d8"
            kind = "safe"

            [[creation_factories]]
            address = "0x074de773b42d9274a2dbbe422d2e226d820bcf3f"
            kind = "create2_deployer"

            [features]
            factory_creations = true
        "#;
        let cfg: ViaEnrichConfig = toml::from_str(text).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.creation_factories.len(), 2);
        assert_eq!(cfg.creation_factories[1].kind, "create2_deployer");
        assert!(cfg.features.factory_creations);
    }

    /// Baseline: a TOML with all required fields parses cleanly.
    #[test]
    fn parses_with_all_required_fields() {
        let toml = r#"
            chain_id = 121301
            db_url = "postgres://user:pw@host:5432/db"
            rome_evm_program_id = "romedpkFKEu3JJrYujtNUferyEv47UxvjZe2QcdPwN8"
        "#;
        let cfg: ViaEnrichConfig = toml::from_str(toml).expect("baseline parse");
        cfg.validate().expect("baseline validate");
        assert_eq!(cfg.chain_id, 121301);
        assert_eq!(
            cfg.rome_evm_program_id,
            "romedpkFKEu3JJrYujtNUferyEv47UxvjZe2QcdPwN8"
        );
    }

    /// A deployed TOML that still sets the retired `throughput_record_recompute_secs`
    /// key must keep loading (the struct ignores unknown keys).
    #[test]
    fn retired_throughput_record_recompute_secs_key_still_parses() {
        let toml = r#"
            chain_id = 121301
            db_url = "postgres://user:pw@host:5432/db"
            rome_evm_program_id = "romedpkFKEu3JJrYujtNUferyEv47UxvjZe2QcdPwN8"
            throughput_record_poll_secs = 15
            throughput_record_recompute_secs = 3600
        "#;
        let cfg: ViaEnrichConfig = toml::from_str(toml).expect("retired key must not break parsing");
        cfg.validate().expect("validate");
        assert_eq!(cfg.throughput_record_poll_interval(), Duration::from_secs(15));
    }

    /// Missing `chain_id` must fail to parse — no silent fallback to a stale
    /// devnet default (121220 used to be the implicit fallback).
    #[test]
    fn missing_chain_id_fails_to_parse() {
        let toml = r#"
            db_url = "postgres://user:pw@host:5432/db"
            rome_evm_program_id = "romedpkFKEu3JJrYujtNUferyEv47UxvjZe2QcdPwN8"
        "#;
        let err = toml::from_str::<ViaEnrichConfig>(toml).expect_err("must fail");
        assert!(
            err.to_string().contains("chain_id"),
            "error must mention chain_id, got: {err}"
        );
    }

    /// Missing `rome_evm_program_id` must fail to parse — no silent fallback to
    /// the localnet vanity ID. This is the loud-fail that prevents the
    /// cross_chain worker from misclassifying every rome-evm tx as Romulus on
    /// a production chain whose deployment template forgot the variable.
    #[test]
    fn missing_rome_evm_program_id_fails_to_parse() {
        let toml = r#"
            chain_id = 121301
            db_url = "postgres://user:pw@host:5432/db"
        "#;
        let err = toml::from_str::<ViaEnrichConfig>(toml).expect_err("must fail");
        assert!(
            err.to_string().contains("rome_evm_program_id"),
            "error must mention rome_evm_program_id, got: {err}"
        );
    }

    /// Empty `rome_evm_program_id` must fail at validate() time. Catches the
    /// template-interpolation-of-undefined-var → `""` case (vs the missing-key
    /// case which serde catches).
    #[test]
    fn empty_rome_evm_program_id_fails_validate() {
        let toml = r#"
            chain_id = 121301
            db_url = "postgres://user:pw@host:5432/db"
            rome_evm_program_id = ""
        "#;
        let cfg: ViaEnrichConfig = toml::from_str(toml).expect("parses");
        let err = cfg.validate().expect_err("validate must fail");
        assert!(
            err.to_string().contains("rome_evm_program_id"),
            "error must mention rome_evm_program_id, got: {err}"
        );
    }

    /// Optional fields fall back to safe defaults. `meta_hook_program_id`
    /// defaults to the localnet sentinel that matches the deployment config
    /// for chains without a deployed Meta-Hook Router.
    #[test]
    fn optional_fields_keep_their_defaults() {
        let toml = r#"
            chain_id = 121301
            db_url = "postgres://user:pw@host:5432/db"
            rome_evm_program_id = "romedpkFKEu3JJrYujtNUferyEv47UxvjZe2QcdPwN8"
        "#;
        let cfg: ViaEnrichConfig = toml::from_str(toml).expect("parses");
        assert_eq!(cfg.poll_interval_seconds, 5);
        assert_eq!(cfg.batch_size, 500);
        assert_eq!(
            cfg.meta_hook_program_id,
            "MetaHk1111111111111111111111111111111111111"
        );
        assert!(cfg.fourbyte_enabled);
        assert!(cfg.extra_infra_programs.is_empty());
    }

    /// The registry-backed contract-label tier: an array-of-tables TOML block
    /// (`[[contract_labels]]`) parses into a `Vec<ContractLabel>`. This is the
    /// shape the deployment's enrich-config template renders. Addresses come in
    /// already-lowercased from the projector; we assert that here.
    #[test]
    fn contract_labels_parse_from_array_of_tables() {
        let toml = r#"
            chain_id = 121302
            db_url = "postgres://user:pw@host:5432/db"
            rome_evm_program_id = "RPTWwELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf"

            [[contract_labels]]
            address = "0x040f9c2671b2b0c70b32c10727afcdbbf23b92fb"
            label = "MeteoraDAMMv1Factory"
            [[contract_labels]]
            address = "0xb342f70d56855f11b0721fcbe2804a200d0f0533"
            label = "UniswapV2Router02"
        "#;
        let cfg: ViaEnrichConfig = toml::from_str(toml).expect("parses contract_labels");
        assert_eq!(cfg.contract_labels.len(), 2);
        assert_eq!(
            cfg.contract_labels[0].address,
            "0x040f9c2671b2b0c70b32c10727afcdbbf23b92fb"
        );
        assert_eq!(cfg.contract_labels[0].label, "MeteoraDAMMv1Factory");
        assert_eq!(
            cfg.contract_labels[1].address,
            "0xb342f70d56855f11b0721fcbe2804a200d0f0533"
        );
        assert_eq!(cfg.contract_labels[1].label, "UniswapV2Router02");
    }

    /// `contract_labels` is `#[serde(default)]` — a config without the block
    /// parses to an empty vec (backward compatible with chains that haven't
    /// been re-rolled with the label tier).
    #[test]
    fn contract_labels_default_empty() {
        let toml = r#"
            chain_id = 121301
            db_url = "postgres://user:pw@host:5432/db"
            rome_evm_program_id = "romedpkFKEu3JJrYujtNUferyEv47UxvjZe2QcdPwN8"
        "#;
        let cfg: ViaEnrichConfig = toml::from_str(toml).expect("parses");
        assert!(cfg.contract_labels.is_empty());
    }

    /// The registry-backed Solana program-label tier: `[[program_labels]]`
    /// parses into a `Vec<ProgramLabel>` (the cross_chain worker labels CPI
    /// targets from it). base58 program ids are case-significant — preserved
    /// verbatim (NOT lowercased like EVM addresses). Synthetic ids in the test.
    #[test]
    fn program_labels_parse_from_array_of_tables() {
        let toml = r#"
            chain_id = 200010
            db_url = "postgres://user:pw@host:5432/db"
            rome_evm_program_id = "RPTWwELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf"

            [[program_labels]]
            program_id = "MangoTestProg11111111111111111111111111111111"
            label = "mangoV4"
            [[program_labels]]
            program_id = "StakePoolTestPrg1111111111111111111111111111"
            label = "stakePool"
        "#;
        let cfg: ViaEnrichConfig = toml::from_str(toml).expect("parses program_labels");
        assert_eq!(cfg.program_labels.len(), 2);
        assert_eq!(
            cfg.program_labels[0].program_id,
            "MangoTestProg11111111111111111111111111111111"
        );
        assert_eq!(cfg.program_labels[0].label, "mangoV4");
        assert_eq!(cfg.program_labels[1].label, "stakePool");
    }

    /// `program_labels` is `#[serde(default)]` — a config without the block
    /// parses to an empty vec (chains not yet re-rolled get no CPI labels).
    #[test]
    fn program_labels_default_empty() {
        let toml = r#"
            chain_id = 200010
            db_url = "postgres://user:pw@host:5432/db"
            rome_evm_program_id = "RPTWwELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf"
        "#;
        let cfg: ViaEnrichConfig = toml::from_str(toml).expect("parses");
        assert!(cfg.program_labels.is_empty());
    }

    /// `verifier_url` is `#[serde(default)]` — absent in the TOML parses to
    /// `None`, which is the `verified_labels` worker's disabled signal (zero
    /// behavior change for chains not yet re-rolled with the key).
    #[test]
    fn verifier_url_defaults_none() {
        let toml = r#"
            chain_id = 121301
            db_url = "postgres://user:pw@host:5432/db"
            rome_evm_program_id = "romedpkFKEu3JJrYujtNUferyEv47UxvjZe2QcdPwN8"
        "#;
        let cfg: ViaEnrichConfig = toml::from_str(toml).expect("parses");
        assert_eq!(cfg.verifier_url, None);
    }

    /// A configured `verifier_url` parses through as `Some(..)`.
    #[test]
    fn verifier_url_parses_when_present() {
        let toml = r#"
            chain_id = 200010
            db_url = "postgres://user:pw@host:5432/db"
            rome_evm_program_id = "RPTWwELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf"
            verifier_url = "https://verify.example.com"
        "#;
        let cfg: ViaEnrichConfig = toml::from_str(toml).expect("parses");
        assert_eq!(
            cfg.verifier_url,
            Some("https://verify.example.com".to_string())
        );
    }

    #[test]
    fn address_txs_join_by_slot_defaults_off_and_turns_on_alone() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.address_txs_join_by_slot);
        let toml = format!("{FEATURES_BASE}\n[features]\naddress_txs_join_by_slot = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(cfg.features.address_txs_join_by_slot);
        assert!(!cfg.features.address_stats_bounded_sweep && !cfg.features.addresses_keyset_index);
    }

    #[test]
    fn method_openchain_fallback_defaults_off_and_turns_on_alone() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.method_openchain_fallback);
        let toml = format!("{FEATURES_BASE}\n[features]\nmethod_openchain_fallback = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(cfg.features.method_openchain_fallback);
        assert!(!cfg.features.sanity_checks && !cfg.features.extended_method_seed);
        // A key from a newer config is ignored, not an error.
        let toml = format!("{FEATURES_BASE}\n[features]\nsome_future_switch = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("unknown key ignored");
        assert!(!cfg.features.method_openchain_fallback);
    }

    #[test]
    fn contract_verification_defaults_off_and_turns_on_alone() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.contract_verification);
        let toml = format!("{FEATURES_BASE}\n[features]\ncontract_verification = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(cfg.features.contract_verification);
        assert!(!cfg.features.method_openchain_fallback && !cfg.features.sanity_checks);
    }

    #[test]
    fn method_abi_lookup_defaults_off_and_turns_on_alone() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.method_abi_lookup);
        let toml = format!("{FEATURES_BASE}\n[features]\nmethod_abi_lookup = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(cfg.features.method_abi_lookup);
        assert!(!cfg.features.contract_verification && !cfg.features.method_openchain_fallback);
    }

    #[test]
    fn method_abi_override_defaults_off_and_turns_on_alone() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.method_abi_override);
        let toml = format!("{FEATURES_BASE}\n[features]\nmethod_abi_override = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(cfg.features.method_abi_override);
        assert!(!cfg.features.method_abi_lookup && !cfg.features.contract_verification);
    }

    #[test]
    fn bounded_scan_switches_default_off_and_turn_on_one_by_one() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.batch_trace_cursor);
        assert!(!cfg.features.contract_labels_keyset);
        assert!(!cfg.features.address_stats_bounded_sweep);
        assert_eq!(cfg.address_stats_full_sweep_secs, 600);
        assert_eq!(cfg.contract_labels_walk_secs, 3600);
        for key in ["batch_trace_cursor", "contract_labels_keyset", "address_stats_bounded_sweep"] {
            let toml = format!("{FEATURES_BASE}\n[features]\n{key} = true\n");
            let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
            let on = (
                cfg.features.batch_trace_cursor,
                cfg.features.contract_labels_keyset,
                cfg.features.address_stats_bounded_sweep,
            );
            let want = match key {
                "batch_trace_cursor" => (true, false, false),
                "contract_labels_keyset" => (false, true, false),
                _ => (false, false, true),
            };
            assert_eq!(on, want, "{key} must turn on only itself");
        }
    }

    #[test]
    fn load_switches_default_off_and_turn_on_one_by_one() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        let f = &cfg.features;
        assert!(!f.search_no_block_rows && !f.search_indexer_quiet && !f.transfers_list_index);
        assert!(!f.cross_chain_list_index && !f.contract_labels_backfill_idle);
        assert!(!f.event_abi_sync && !f.event_decoder && !f.cpi_detail_every_cpi);
        assert_eq!(
            (
                cfg.search_indexer_idle_secs,
                cfg.search_block_cleanup_batch,
                cfg.search_block_cleanup_pause_ms,
                cfg.contract_labels_backfill_idle_secs
            ),
            (300, 5000, 1000, 600)
        );
        cfg.validate().expect("valid with everything off");
        for key in [
            "search_no_block_rows",
            "search_indexer_quiet",
            "transfers_list_index",
            "cross_chain_list_index",
            "contract_labels_backfill_idle",
            "event_abi_sync",
            "event_decoder",
            "cpi_detail_every_cpi",
        ] {
            let toml = format!("{FEATURES_BASE}\n[features]\n{key} = true\n");
            let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
            let f = &cfg.features;
            let on = [
                f.search_no_block_rows,
                f.search_indexer_quiet,
                f.transfers_list_index,
                f.cross_chain_list_index,
                f.contract_labels_backfill_idle,
                f.event_abi_sync,
                f.event_decoder,
                f.cpi_detail_every_cpi,
            ];
            assert_eq!(on.iter().filter(|b| **b).count(), 1, "{key} must turn on only itself");
            cfg.validate().unwrap_or_else(|e| panic!("{key} needs nothing else: {e}"));
        }
    }

    #[test]
    fn the_block_cleanup_settings_are_bounded_when_the_switch_is_on() {
        for bad in ["search_block_cleanup_batch = 0", "search_block_cleanup_batch = 100001", "search_block_cleanup_pause_ms = 3600001"] {
            let toml = format!("{bad}\n{FEATURES_BASE}\n[features]\nsearch_no_block_rows = true\n");
            let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
            assert!(cfg.validate().is_err(), "{bad}");
        }
    }

    /// An extra unknown key in the TOML (e.g. a deployed config that still
    /// carries the now-removed `multicall3_address`) is ignored by serde — the
    /// struct does NOT `deny_unknown_fields`, so dropping the field is a
    /// backward-compatible change for the live config.
    #[test]
    fn unknown_keys_are_ignored() {
        let toml = r#"
            chain_id = 121302
            db_url = "postgres://user:pw@host:5432/db"
            rome_evm_program_id = "RPTWwELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf"
            multicall3_address = "0x82cd1dab8aff294264151ee09a4295da0dd60e50"
        "#;
        let cfg: ViaEnrichConfig = toml::from_str(toml).expect("unknown key tolerated");
        assert_eq!(cfg.chain_id, 121302);
    }
    // ── [features] table ────────────────────────────────────────────────────

    const FEATURES_BASE: &str = r#"
        chain_id = 121301
        db_url = "postgres://user@host:5432/db"
        rome_evm_program_id = "romedpkFKEu3JJrYujtNUferyEv47UxvjZe2QcdPwN8"
    "#;

    #[test]
    fn features_default_to_off_when_table_is_absent() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.extended_method_seed);
    }

    #[test]
    fn features_default_to_off_when_table_is_empty() {
        let toml = format!("{FEATURES_BASE}\n[features]\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert_eq!(cfg.features, Features::default());
    }

    #[test]
    fn cpi_detail_enabled_defaults_off_and_can_be_turned_on() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.cpi_detail_enabled);
        let toml = format!("{FEATURES_BASE}\n[features]\ncpi_detail_enabled = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(cfg.features.cpi_detail_enabled);
        assert!(!cfg.features.extended_method_seed);
    }

    #[test]
    fn cross_chain_skip_legless_defaults_off_and_can_be_turned_on() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.cross_chain_skip_legless);
        let toml = format!("{FEATURES_BASE}\n[features]\ncross_chain_skip_legless = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(cfg.features.cross_chain_skip_legless);
        assert!(!cfg.features.cross_chain_tx_from_hercules);
        cfg.validate().expect("needs no source url");
    }

    #[test]
    fn scope_shared_sol_tx_defaults_off_and_can_be_turned_on() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.scope_shared_sol_tx);
        let toml = format!("{FEATURES_BASE}\n[features]\nscope_shared_sol_tx = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(cfg.features.scope_shared_sol_tx);
        assert!(!cfg.features.cross_chain_skip_legless);
        cfg.validate().expect("needs no extra key");
    }

    #[test]
    fn wrapper_kind_no_guess_defaults_off_and_can_be_turned_on() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.wrapper_kind_no_guess);
        let toml = format!("{FEATURES_BASE}\n[features]\nwrapper_kind_no_guess = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(cfg.features.wrapper_kind_no_guess);
        assert!(!cfg.features.scope_shared_sol_tx);
        cfg.validate().expect("needs no extra key");
    }

    #[test]
    fn naming_switches_default_off_and_each_turns_on_alone() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.proxy_name_resolution);
        assert!(!cfg.features.arena_app_names);
        assert!(!cfg.features.token_symbol_over_generic);
        for key in ["proxy_name_resolution", "token_symbol_over_generic"] {
            let toml = format!("{FEATURES_BASE}\n[features]\n{key} = true\n");
            let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
            cfg.validate().expect("needs no extra key");
            assert_eq!(
                (cfg.features.proxy_name_resolution, cfg.features.token_symbol_over_generic),
                (key == "proxy_name_resolution", key == "token_symbol_over_generic")
            );
            assert!(!cfg.features.arena_app_names);
        }
    }

    #[test]
    fn arena_app_names_needs_its_url_and_chain_slug() {
        let on = format!("{FEATURES_BASE}\n[features]\narena_app_names = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&on).expect("parses");
        assert!(cfg.validate().is_err(), "no url, no slug");
        // Top-level keys go before the [features] table.
        let toml = format!(
            "{}\narena_apps_url = \"https://arena.example/backend/v1/arena/apps\"\narena_chain_slug = \"hadrian\"\n[features]\narena_app_names = true\n",
            FEATURES_BASE
        );
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        cfg.validate().expect("url and slug set");
        assert_eq!(cfg.arena_apps_poll_secs, 3600);
        let off = format!("{FEATURES_BASE}\narena_apps_url = \"\"\n");
        toml::from_str::<ViaEnrichConfig>(&off).unwrap().validate().expect("off needs nothing");
    }

    #[test]
    fn extended_method_seed_can_be_turned_on() {
        let toml = format!("{FEATURES_BASE}\n[features]\nextended_method_seed = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(cfg.features.extended_method_seed);
    }

    #[test]
    fn unknown_keys_in_the_shared_table_are_ignored() {
        // The same table is rendered into rome-via-api, which owns
        // `address_kind_from_code`; this service must not choke on it.
        let toml = format!(
            "{FEATURES_BASE}\n[features]\naddress_kind_from_code = true\nsome_future_switch = true\n"
        );
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(!cfg.features.extended_method_seed);
    }

    #[test]
    fn cross_chain_tx_from_hercules_defaults_off_with_bounded_reads() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.cross_chain_tx_from_hercules);
        assert_eq!(cfg.source_db_url, None);
        assert_eq!(cfg.hercules_max_slots_per_query, 100);
        assert_eq!(cfg.hercules_statement_timeout_ms, 3000);
        cfg.validate().expect("off needs no source url");
    }

    #[test]
    fn cross_chain_tx_from_hercules_needs_the_source_url() {
        let on = format!("{FEATURES_BASE}\n[features]\ncross_chain_tx_from_hercules = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&on).expect("parses");
        assert!(cfg.features.cross_chain_tx_from_hercules);
        assert!(!cfg.features.cpi_detail_enabled);
        assert!(cfg.validate().is_err(), "switch on without a url must fail the load");

        let with_url = format!(
            "source_db_url = \"postgres://reader@host:5432/hadrian\"\n{FEATURES_BASE}\n[features]\ncross_chain_tx_from_hercules = true\n"
        );
        let cfg: ViaEnrichConfig = toml::from_str(&with_url).expect("parses");
        cfg.validate().expect("switch on with a url is valid");

        let empty_url = with_url.replace("postgres://reader@host:5432/hadrian", "");
        let cfg: ViaEnrichConfig = toml::from_str(&empty_url).expect("parses");
        assert!(cfg.validate().is_err(), "an empty url renders from an unset inventory var");
    }

    #[test]
    fn a_source_url_alone_does_not_turn_the_read_on() {
        let toml = format!("source_db_url = \"postgres://reader@host:5432/hadrian\"\n{FEATURES_BASE}");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(!cfg.features.cross_chain_tx_from_hercules);
        cfg.validate().expect("valid");
    }

    #[test]
    fn hercules_read_bounds_can_be_tuned_but_not_zeroed() {
        let toml = format!(
            "source_db_url = \"postgres://reader@h/d\"\nhercules_max_slots_per_query = 20\nhercules_statement_timeout_ms = 1500\n{FEATURES_BASE}\n[features]\ncross_chain_tx_from_hercules = true\n"
        );
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert_eq!((cfg.hercules_max_slots_per_query, cfg.hercules_statement_timeout_ms), (20, 1500));
        cfg.validate().expect("valid");
        let zero = toml.replace("= 20", "= 0");
        let cfg: ViaEnrichConfig = toml::from_str(&zero).expect("parses");
        assert!(cfg.validate().is_err());
    }

    const SOLGATE_TABLE: &str = r#"
[solgate]
bridge_address = "0x5366000000000000000000000000000000d061af"
network_id = 74
start_block = 518265935
weth_token = "0x1111111111111111111111111111111111111111"
relayers = ["0x2222222222222222222222222222222222222222"]
networks = [{ id = 0, name = "Ethereum" }]
"#;

    #[test]
    fn activity_rollup_and_solgate_switches_default_off_and_turn_on_alone() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.activity_rollup);
        assert!(!cfg.features.throughput_sync_cap);
        assert!(!cfg.features.solgate_stats);
        assert!(cfg.solgate.is_none());
        assert_eq!(cfg.solgate_held_poll_secs, 600);
        assert_eq!(cfg.solgate_held_window_blocks, 1000);
        cfg.validate().expect("off needs nothing");

        let toml = format!("{FEATURES_BASE}\n[features]\nactivity_rollup = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(cfg.features.activity_rollup && !cfg.features.solgate_stats);
        cfg.validate().expect("the rollup needs no table");
    }

    #[test]
    fn solgate_stats_needs_a_valid_solgate_table() {
        let no_table = format!("{FEATURES_BASE}\n[features]\nsolgate_stats = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&no_table).expect("parses");
        assert!(cfg.validate().is_err(), "on without [solgate] must fail the load");

        let ok = format!("{FEATURES_BASE}\n{SOLGATE_TABLE}\n[features]\nsolgate_stats = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&ok).expect("parses");
        cfg.validate().expect("valid");
        let sg = cfg.solgate.as_ref().unwrap();
        assert_eq!((sg.network_id, sg.start_block), (Some(74), 518_265_935));
        assert_eq!(sg.relayers.len(), 1);

        for (from, to) in [
            ("0x5366000000000000000000000000000000d061af", ""),
            ("0x5366000000000000000000000000000000d061af", "0x1234"),
            ("network_id = 74", "network_id = 4294967296"),
            ("0x2222222222222222222222222222222222222222\"]", "nope\"]"),
            ("0x1111111111111111111111111111111111111111", "xyz"),
        ] {
            let bad = ok.replace(from, to);
            let cfg: ViaEnrichConfig = toml::from_str(&bad).expect("parses");
            assert!(cfg.validate().is_err(), "{from} -> {to} must be refused");
        }

        let no_net = ok.replace("network_id = 74\n", "");
        let cfg: ViaEnrichConfig = toml::from_str(&no_net).expect("parses");
        assert!(cfg.validate().is_err(), "network_id is required");

        let fast = format!("solgate_held_poll_secs = 1\n{FEATURES_BASE}\n{SOLGATE_TABLE}\n[features]\nsolgate_stats = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&fast).expect("parses");
        assert!(cfg.validate().is_err());

        let no_window = format!("solgate_held_window_blocks = 0\n{FEATURES_BASE}\n{SOLGATE_TABLE}\n[features]\nsolgate_stats = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&no_window).expect("parses");
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn creations_index_repair_defaults_off_and_turns_on_alone() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.creations_index_repair);
        let toml = format!("{FEATURES_BASE}\n[features]\ncreations_index_repair = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(cfg.features.creations_index_repair && !cfg.features.solgate_stats);
        cfg.validate().expect("needs nothing else");
    }

    #[test]
    fn address_txs_index_defaults_off_turns_on_alone_and_validates() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.address_txs_index);
        assert_eq!(
            (cfg.address_txs_batch_rows, cfg.address_txs_overlap_slots, cfg.address_txs_pause_ms),
            (20_000, 16, 50)
        );
        assert_eq!(
            (
                cfg.address_txs_newest_per_address,
                cfg.address_txs_history_group_rows,
                cfg.address_txs_history_pause_ms,
                cfg.address_txs_history_resweep_secs,
                cfg.address_txs_history_statement_timeout_secs
            ),
            (1_000, 50_000, 200, 600, 1_800)
        );
        let toml = format!("{FEATURES_BASE}\n[features]\naddress_txs_index = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(cfg.features.address_txs_index && !cfg.features.creations_index_repair);
        cfg.validate().expect("needs nothing else");
    }

    #[test]
    fn address_txs_settings_are_range_checked_only_with_the_switch_on() {
        for bad in [
            "address_txs_batch_rows = 0",
            "address_txs_newest_per_address = 0",
            "address_txs_history_group_rows = 0",
            "address_txs_overlap_slots = -1",
            "address_txs_history_statement_timeout_secs = 0",
            "address_txs_history_resweep_secs = 1",
        ] {
            let off: ViaEnrichConfig = toml::from_str(&format!("{bad}\n{FEATURES_BASE}")).expect("parses");
            off.validate().expect("not read while the switch is off");
            let on: ViaEnrichConfig =
                toml::from_str(&format!("{bad}\n{FEATURES_BASE}\n[features]\naddress_txs_index = true\n"))
                    .expect("parses");
            assert!(on.validate().is_err(), "{bad}");
        }
    }

    #[test]
    fn addresses_keyset_index_defaults_off_and_turns_on_alone() {
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.addresses_keyset_index);
        let toml = format!("{FEATURES_BASE}\n[features]\naddresses_keyset_index = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(
            cfg.features.addresses_keyset_index
                && !cfg.features.creations_index_repair
                && !cfg.features.solgate_stats
        );
        cfg.validate().expect("needs nothing else");
    }

    #[test]
    fn a_solgate_table_alone_does_not_turn_the_worker_on() {
        let toml = format!("{FEATURES_BASE}\n{SOLGATE_TABLE}");
        let cfg: ViaEnrichConfig = toml::from_str(&toml).expect("parses");
        assert!(!cfg.features.solgate_stats);
        cfg.validate().expect("valid, and nothing is checked while the switch is off");
    }

    #[test]
    fn solgate_solana_needs_stats_and_both_address_lists() {
        let table = format!(
            "{SOLGATE_TABLE}factories = [\"0x3333333333333333333333333333333333333333\"]\nasset_books = [\"0x4444444444444444444444444444444444444444\"]\n"
        );
        // Off by default, and the lists default to empty.
        let cfg: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!cfg.features.solgate_solana);

        // The table keys live in [solgate]; they must come before [features].
        let ok = format!("{FEATURES_BASE}\n{table}\n[features]\nsolgate_stats = true\nsolgate_solana = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&ok).expect("parses");
        cfg.validate().expect("valid");
        let sg = cfg.solgate.as_ref().unwrap();
        assert_eq!((sg.factories.len(), sg.asset_books.len()), (1, 1));

        // Without solgate_stats.
        let no_stats = ok.replace("solgate_stats = true\n", "");
        let cfg: ViaEnrichConfig = toml::from_str(&no_stats).expect("parses");
        assert!(cfg.validate().is_err(), "solgate_solana without solgate_stats must fail the load");

        // Empty or malformed lists.
        for (from, to) in [
            ("factories = [\"0x3333333333333333333333333333333333333333\"]", "factories = []"),
            ("asset_books = [\"0x4444444444444444444444444444444444444444\"]", "asset_books = []"),
            ("0x3333333333333333333333333333333333333333", "0x1234"),
            ("0x4444444444444444444444444444444444444444", "nope"),
        ] {
            let bad = ok.replace(from, to);
            let cfg: ViaEnrichConfig = toml::from_str(&bad).expect("parses");
            assert!(cfg.validate().is_err(), "{from} -> {to} must be refused");
        }

        // The lists are not checked while the switch is off.
        let off = format!("{FEATURES_BASE}\n{SOLGATE_TABLE}\n[features]\nsolgate_stats = true\n");
        let cfg: ViaEnrichConfig = toml::from_str(&off).expect("parses");
        cfg.validate().expect("valid with no lists while solgate_solana is off");
    }

    const PAIR_REMOTE: &str = "[[solgate.remotes]]\nnetwork_id = 0\nname = \"Ethereum\"\nrpc_url = \"https://rpc.example/v2/zq81marker\"\nbridge_address = \"0x2a3dd3eb832af982ec71669e178424b10dca2ede\"\n";

    fn pair_toml(remote: &str, features: &str) -> String {
        format!(
            "solana_rpc_url = \"http://solana.example\"\n{FEATURES_BASE}\n{SOLGATE_TABLE}factories = [\"0x3333333333333333333333333333333333333333\"]\nasset_books = [\"0x4444444444444444444444444444444444444444\"]\n{remote}[features]\nsolgate_stats = true\n{features}"
        )
    }

    #[test]
    fn solgate_pair_detail_defaults_off_and_needs_the_solana_side() {
        let off: ViaEnrichConfig = toml::from_str(FEATURES_BASE).expect("parses");
        assert!(!off.features.solgate_pair_detail);
        assert_eq!(off.pair_detail_interval_secs, 1800);
        let on = pair_toml(PAIR_REMOTE, "solgate_solana = true\nsolgate_pair_detail = true\n");
        let cfg = ViaEnrichConfig::parse_toml(&on).expect("parses");
        cfg.validate().expect("valid");
        let r = cfg.solgate.as_ref().unwrap().parsed_remotes().expect("remotes");
        assert_eq!((r.len(), r[0].network_id, r[0].name.as_str()), (1, 0, "Ethereum"));
        let alone = pair_toml(PAIR_REMOTE, "solgate_pair_detail = true\n");
        assert!(ViaEnrichConfig::parse_toml(&alone).unwrap().validate().is_err(), "needs solgate_solana");
        let fast = format!("pair_detail_interval_secs = 5\n{on}");
        assert!(ViaEnrichConfig::parse_toml(&fast).unwrap().validate().is_err());
        let public = on.replace("http://solana.example", "https://api.mainnet-beta.solana.com");
        assert!(ViaEnrichConfig::parse_toml(&public).unwrap().validate().is_err());
    }

    #[test]
    fn solgate_remotes_are_checked_only_when_on_and_never_printed() {
        let feature = "solgate_solana = true\nsolgate_pair_detail = true\n";
        for (from, to) in [
            ("network_id = 0", "network_id = \"https://rpc.example/v2/zq81marker\""),
            ("network_id = 0", "network_id = 74"),
            ("bridge_address = \"0x2a3dd3eb832af982ec71669e178424b10dca2ede\"", "bridge_address = \"0x12\""),
            ("https://rpc.example/v2/zq81marker", "rpc.example/v2/zq81marker"),
            ("name = \"Ethereum\"", "name = \"\""),
            ("rpc_url = ", "rpc-url = "),
        ] {
            let remote = PAIR_REMOTE.replacen(from, to, 1);
            assert_ne!(remote, PAIR_REMOTE, "{from}");
            let cfg = ViaEnrichConfig::parse_toml(&pair_toml(&remote, feature)).expect("parses");
            let err = cfg.validate().expect_err(from).to_string();
            assert!(!err.contains("zq81marker"), "{err}");
            assert!(!format!("{cfg:?}").contains("zq81marker"), "Debug");
            // With the switch off the table is not looked at, as before it existed.
            let off = ViaEnrichConfig::parse_toml(&pair_toml(&remote, "")).expect("parses");
            off.validate().expect("off: not checked");
        }
        let twice = format!("{PAIR_REMOTE}{PAIR_REMOTE}");
        assert!(ViaEnrichConfig::parse_toml(&pair_toml(&twice, feature)).unwrap().validate().is_err());
    }

    // ── credentials never reach a message or a Debug dump ─────────────────────
    // Credential-shaped values are built at run time, never written as one literal.
    fn secret_url() -> (String, String) {
        let pass = ["pw", "-", "zq81"].concat();
        (["postgres://", "svc_user", ":", &pass, "@", "db.example:5432/rome_via"].concat(), pass)
    }

    #[test]
    fn debug_of_the_config_hides_url_credentials() {
        let (url, pass) = secret_url();
        let toml = format!(
            "chain_id = 121301\ndb_url = \"{url}\"\nsource_db_url = \"{url}\"\n\
             rome_evm_program_id = \"romedpkFKEu3JJrYujtNUferyEv47UxvjZe2QcdPwN8\"\n"
        );
        let cfg = ViaEnrichConfig::parse_toml(&toml).expect("parses");
        let dump = format!("{cfg:?}");
        assert!(!dump.contains(&pass) && !dump.contains("svc_user"), "{dump}");
        assert!(dump.contains("db.example:5432/rome_via"), "{dump}");
        assert_eq!(&*cfg.db_url, url.as_str());
        assert_eq!(cfg.source_db_url.as_deref(), Some(url.as_str()));
    }

    #[test]
    fn a_parse_error_never_echoes_the_credentialed_url() {
        let (url, pass) = secret_url();
        let err = ViaEnrichConfig::parse_toml(&format!("chain_id = \"{url}\"\ndb_url = \"{url}\"\n"))
            .expect_err("wrong type");
        let msg = format!("{err:#}");
        assert!(!msg.contains(&pass) && !msg.contains("svc_user"), "{msg}");
    }

    // ── sanity_checks ───────────────────────────────────────────────────────

    #[test]
    fn sanity_is_off_by_default_and_has_the_documented_defaults() {
        let cfg = ViaEnrichConfig::parse_toml(FEATURES_BASE).unwrap();
        assert!(!cfg.features.sanity_checks);
        assert_eq!(cfg.sanity_interval_secs, 600);
        assert_eq!(cfg.sanity_statement_timeout_ms, 5000);
        assert_eq!((cfg.sanity_signer_sample, cfg.sanity_nonce_sample), (20, 20));
        assert_eq!((cfg.sanity_hercules_back_slots, cfg.sanity_hercules_window_slots), (1000, 1000));
        assert!(cfg.sanity_hash_allowlist.is_empty());
        assert!(crate::workers::sanity::settings(&cfg).is_none(), "switch off: no settings, nothing spawns");
        // off never validates the sanity keys
        let toml = format!("sanity_interval_secs = 1\n{FEATURES_BASE}");
        ViaEnrichConfig::parse_toml(&toml).unwrap().validate().unwrap();
    }

    #[test]
    fn sanity_on_reads_its_keys_and_validates_them() {
        let hash = format!("0x{}", "ab".repeat(32));
        let toml = format!(
            "sanity_interval_secs = 120\nsanity_hash_allowlist = [\"{hash}\"]\nsanity_signer_sample = 5\n{FEATURES_BASE}\n[features]\nsanity_checks = true\n"
        );
        let cfg = ViaEnrichConfig::parse_toml(&toml).unwrap();
        cfg.validate().unwrap();
        let s = crate::workers::sanity::settings(&cfg).expect("on");
        assert_eq!(s.interval.as_secs(), 120);
        assert_eq!(s.signer_sample, 5);
        assert_eq!(s.allowlist, vec![hash]);
        assert_eq!(s.rome_evm_program_id, cfg.rome_evm_program_id);
    }

    #[test]
    fn sanity_on_refuses_bad_values() {
        let on = "[features]\nsanity_checks = true\n";
        for (bad, why) in [
            ("sanity_interval_secs = 30\n", "interval"),
            ("sanity_signer_sample = 0\n", "sample"),
            ("sanity_nonce_sample = 1000\n", "sample"),
            ("sanity_hash_allowlist = [\"0x12\"]\n", "allowlist"),
            ("solana_rpc_url = \"https://api.devnet.solana.com\"\n", "public RPC"),
            ("solana_rpc_url = \"https://API.MAINNET-BETA.solana.com:443/x\"\n", "public RPC"),
            ("sanity_hercules_window_slots = 0\n", "window"),
        ] {
            let cfg = ViaEnrichConfig::parse_toml(&format!("{bad}{FEATURES_BASE}\n{on}")).unwrap();
            assert!(cfg.validate().is_err(), "{why}: {bad}");
        }
        let ok = ViaEnrichConfig::parse_toml(&format!("solana_rpc_url = \"http://10.0.0.5:8899\"\n{FEATURES_BASE}\n{on}")).unwrap();
        ok.validate().unwrap();
    }
}

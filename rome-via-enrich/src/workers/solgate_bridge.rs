//! Solgate bridge worker: transfer statistics from the bridge's own logs.
//!
//! Runs only while `[features] solgate_stats` is on and a `[solgate]` bridge is configured
//! ([`spawn`] returns `None` otherwise and starts no task). It tails the stored logs of every tx
//! (`evm_tx_result.tx_result`, the same keyset tail as `gate_events` and `factory_tokens`, by
//! `slot_number`) from the configured start block and keeps, from successful txs only, the logs
//! **emitted by the configured bridge address**: a contract that emits a look-alike event is
//! ignored: its `BridgeEvent` writes nothing.
//!
//! Events (AggLayer `AgglayerBridge` v2 ABI, all fields non-indexed):
//! - `BridgeEvent(uint8 leafType, uint32 originNetwork, address originAddress,
//!   uint32 destinationNetwork, address destinationAddress, uint256 amount, bytes metadata,
//!   uint32 depositCount)`: an outbound transfer. `leafType` 0 (assets). A message (`leafType` 1) is
//!   skipped, except with the Solana side on and a value: the value of a message is ETH, stored as an
//!   ETH transfer (`message = true`).
//! - `ClaimEvent(uint256 globalIndex, uint32 originNetwork, address originAddress,
//!   address destinationAddress, uint256 amount)`: an inbound transfer. The source network comes
//!   from `globalIndex` (see [`source_network`]). `claimMessage` emits the same event for a
//!   message: a tx whose top-level selector is `claimMessage` stores nothing (see [`is_message_claim`]),
//!   except with the Solana side on and a value: it is stored as an ETH claim (`message = true`).
//! - `BackwardLET(uint256 previousDepositCount, bytes32 previousRoot, uint256 newDepositCount,
//!   bytes32 newRoot)` (Solana side on): the operator rolled the deposit tree back; the sends with
//!   `new <= depositCount < previous` logged before it move to `solgate_rolled_back` (see
//!   [`ROLLBACK_SQL`]). A later send that reuses a count stays.
//! - `NewWrappedToken(uint32 originNetwork, address originTokenAddress,
//!   address wrappedTokenAddress, bytes metadata)` and
//!   `SetSovereignTokenAddress(uint32 originNetwork, address originTokenAddress,
//!   address sovereignTokenAddress, bool isNotMintable)`: the origin token to Rome token map.
//! - `SetSovereignWETHAddress(address sovereignWETHAddress, bool isNotMintable)`: the same map for
//!   ETH (origin network 0, zero address).
//! - `RemoveLegacySovereignTokenAddress(address sovereignTokenAddress)`: a Rome form leaves the
//!   bridge; it is no longer read.
//!
//! One origin token can have several Rome forms over time (a re-point gives it a new one and the
//! old ones keep their supply). `solgate_tokens` holds the current form per origin token and
//! `solgate_token_forms` every form; the held amount of an origin token is the sum over its forms.
//!
//! Attribution (`rome_address`, the Rome-side user): outbound = the tx sender, or none when the
//! sender is one of the configured `[solgate] relayers` (a relayer is never counted as the user);
//! inbound = the claim's `destinationAddress`.
//!
//! With `[features] solgate_solana` also on (see the "Solana side" part below) the same tail reads
//! three more events from the configured SPL Adapter Factories and Asset Books (`SetUp`,
//! `EvmBornMint`, `MintRecorded`) into `solgate_mints`, stores the Solana wallet of each transfer, and
//! the held poll asks the current Asset Book which assets can move.
//!
//! Every batch (rows, token map, transfers, cursor) is one transaction, and a transfer is stored
//! once by its PK `(chain_id, direction, ref, slot_number)`: a deposit count reused after a
//! `BackwardLET` is a different send in a later slot, and a log stored twice in one slot is one row.
//! The held-on-Rome read (`solgate_held`, one row per form) runs every `solgate_held_poll_secs`,
//! once the tail has caught up: a few `eth_call`s per form through the proxy. With the Solana side
//! on it reads every form (a removed one too) at one block and stores the tail cursor's slot and
//! that block, so the API compares it with the transfers up to that slot. The block is the cursor's
//! own; on a quiet chain the cursor (the last transaction's slot) can be further behind the head
//! than the proxy answers (`solgate_held_window_blocks`, default 1000). When the cursor's block is
//! out of that window the read moves to the latest indexed block (`eth_block` is copied over empty
//! blocks too), provided the proxy's `eth_getLogs` shows no log of the bridge, the factories or the
//! asset books after the cursor's block up to it, so nothing is still waiting to be copied. If the
//! proxy shows one, or cannot answer, the read stays at the cursor's block and, out of the window,
//! is not made: the last stored values stay and one WARN says why.

use crate::config::ViaEnrichConfig;
use crate::supervisor::supervise;
use ethers::types::U256;
use rome_via_classify::derive_status;
use rome_via_classify::status::SUCCESS;
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

/// `enrich_cursors.worker`.
pub const WORKER: &str = "solgate_bridge";

/// Idle poll interval once caught up.
pub(crate) const POLL: Duration = Duration::from_secs(10);

/// Consecutive polls a tx whose block or sender is not indexed yet is held back, before it is
/// stored without them.
pub(crate) const MAX_HOLD: u32 = 30;

const ZERO_ADDRESS: &str = "0x0000000000000000000000000000000000000000";

/// `keccak256("BridgeEvent(uint8,uint32,address,uint32,address,uint256,bytes,uint32)")`.
pub(crate) const BRIDGE_EVENT_TOPIC: &str =
    "0x501781209a1f8899323b96b4ef08b168df93e0a90c673d1e4cce39366cb62f9b";
/// `keccak256("ClaimEvent(uint256,uint32,address,address,uint256)")`.
pub(crate) const CLAIM_EVENT_TOPIC: &str =
    "0x1df3f2a973a00d6635911755c260704e95e8a5876997546798770f76396fda4d";
/// `keccak256("NewWrappedToken(uint32,address,address,bytes)")`.
const NEW_WRAPPED_TOKEN_TOPIC: &str =
    "0x490e59a1701b938786ac72570a1efeac994a3dbe96e2e883e19e902ace6e6a39";
/// `keccak256("SetSovereignTokenAddress(uint32,address,address,bool)")`.
const SET_SOVEREIGN_TOKEN_TOPIC: &str =
    "0xdbe8a5da6a7a916d9adfda9160167a0f8a3da415ee6610e810e753853597fce7";
/// `SetSovereignWETHAddress(address,bool)`.
const SET_SOVEREIGN_WETH_TOPIC: &str =
    "0xc7318b7ed6ba4f2908a3de396d8ab49b1dadb55db5b55123247a401f29ff8d82";
/// `RemoveLegacySovereignTokenAddress(address)`.
const REMOVE_LEGACY_TOPIC: &str =
    "0xc2ae0bd0ec0fd0352bfe5bacac49637af342c1e40f1b80a7f74440dc7fe3f063";

/// `keccak256("BackwardLET(uint256,bytes32,uint256,bytes32)")`.
const BACKWARD_LET_TOPIC: &str =
    "0x2f8b2f36ca0d63af2efffe9d5e728a61c2bc273a3fc0574d12b558a41f149555";
/// `keccak256("ForwardLET(uint256,bytes32,uint256,bytes32,bytes)")`.
const FORWARD_LET_TOPIC: &str =
    "0xe90f3fcbcd86a778012608da0cd7622521c8dac9919dddf25a3fb634adb3d2c8";

/// `SetUp(uint32 indexed originNetwork, address indexed originToken, address adapter,
/// address wrapper)` of the SPL Adapter Factory.
const SET_UP_TOPIC: &str = "0x4666d47a169f431d2eba508190ce991824c772bb4ab7457ab20cd9141f28dd5f";
/// `EvmBornMint(bytes32 indexed mint, bytes32 indexed originKey)` of the Asset Book.
const EVM_BORN_MINT_TOPIC: &str =
    "0x9191e131117174554129ea14463648e9a1f089971060a77f99a6a17d6d18fbd9";
/// `MintRecorded(bytes32 indexed mint, address indexed wrapper, uint8 cls, uint32 flags)` of the
/// Asset Book. Class 0 is `CopiedOut`.
const MINT_RECORDED_TOPIC: &str =
    "0x1defe2d95d160671e0e1f71f1db432cc2d5af9885823ef70131a0ba0d0138dce";
/// Asset Book reads: `copiedOut(bytes32)`, `openCanonical(bytes32)`, `mintBlocked(bytes32)`.
const SEL_COPIED_OUT: &str = "0x120980de";
const SEL_OPEN_CANONICAL: &str = "0x76b1e280";
const SEL_MINT_BLOCKED: &str = "0xaedc249b";
/// `enrich_cursors.worker` of the Solana replay marker.
pub const SOLANA_MARKER: &str = "solgate_solana";
/// `enrich_cursors.worker` of the companion row of the marker: its `last_processed` is the
/// fingerprint of the factory and book lists the marker was written for.
pub const SOLANA_LISTS: &str = "solgate_solana_lists";

/// `balanceOf(address)` and `totalSupply()`.
pub(crate) const SEL_BALANCE_OF: &str = "0x70a08231";
pub(crate) const SEL_TOTAL_SUPPLY: &str = "0x18160ddd";
/// Solgate `SplAdapter`: `scale()`, `circulating()` (wrapper supply minus escrow), `wrapper()`.
/// An adapter is not an ERC-20: it has no `totalSupply()`.
pub(crate) const SEL_SCALE: &str = "0xf51e181a";
const SEL_CIRCULATING: &str = "0xf8718858";
const SEL_WRAPPER: &str = "0xac210cc7";
/// `symbol()` and `decimals()`.
pub(crate) const SEL_SYMBOL: &str = "0x95d89b41";
pub(crate) const SEL_DECIMALS: &str = "0x313ce567";
/// `claimMessage(bytes32[32],bytes32[32],uint256,bytes32,bytes32,uint32,address,uint32,address,uint256,bytes)`.
/// A tx that calls it emits a `ClaimEvent` for a message, which is not an asset transfer.
const SEL_CLAIM_MESSAGE: &str = "0xf5efcd79";

// ─── Settings ────────────────────────────────────────────────────────────────

/// The worker's inputs, read once from the config.
#[derive(Debug, Clone)]
pub struct Settings {
    /// Lowercase bridge address; the only emitter whose logs count.
    pub bridge: String,
    /// This chain's AggLayer network id.
    pub network_id: i64,
    /// First EVM block number to read.
    pub start_block: i64,
    /// The Rome token that stands for ETH.
    pub weth_token: Option<String>,
    /// Lowercase relayer addresses.
    pub relayers: HashSet<String>,
    pub held_poll: Duration,
    /// Blocks behind the proxy's head a held read may be made at (the proxy refuses an older block
    /// with "historical state is not available"); `solgate_held_window_blocks`.
    pub held_window: u64,
    pub proxy_url: String,
    pub batch_size: i64,
    /// The Solana side (`[features] solgate_solana`); `None` while it is off.
    pub solana: Option<SolanaSettings>,
}

/// The emitters of the Solana side: the SPL Adapter Factories whose `SetUp` logs count and the Asset
/// Books whose `EvmBornMint` and `MintRecorded` logs count. Lowercase.
#[derive(Debug, Clone)]
pub struct SolanaSettings {
    pub factories: HashSet<String>,
    /// The first entry is the current book (the one asked which assets can move).
    pub books: Vec<String>,
}

impl SolanaSettings {
    /// The current Asset Book.
    pub fn current_book(&self) -> &str {
        self.books.first().map(String::as_str).unwrap_or_default()
    }
}

/// The settings when the worker is switched on and configured, `None` otherwise.
pub fn settings(cfg: &ViaEnrichConfig) -> Option<Settings> {
    if !cfg.features.solgate_stats {
        return None;
    }
    let sg = cfg.solgate.as_ref()?;
    Some(Settings {
        bridge: sg.bridge_address.to_lowercase(),
        network_id: i64::try_from(sg.network_id?).ok()?,
        start_block: i64::try_from(sg.start_block).ok()?,
        weth_token: sg.weth_token.as_ref().map(|w| w.to_lowercase()),
        relayers: sg.relayers.iter().map(|r| r.to_lowercase()).collect(),
        held_poll: Duration::from_secs(cfg.solgate_held_poll_secs),
        held_window: cfg.solgate_held_window_blocks,
        proxy_url: cfg.proxy_url.clone(),
        batch_size: cfg.batch_size.max(1),
        solana: solana_settings(cfg, sg),
    })
}

fn solana_settings(cfg: &ViaEnrichConfig, sg: &crate::config::SolgateConfig) -> Option<SolanaSettings> {
    if !cfg.features.solgate_solana || sg.factories.is_empty() || sg.asset_books.is_empty() {
        return None;
    }
    Some(SolanaSettings {
        factories: sg.factories.iter().map(|a| a.to_lowercase()).collect(),
        books: sg.asset_books.iter().map(|a| a.to_lowercase()).collect(),
    })
}

/// Start the supervised worker. With the switch off (or no `[solgate]` table) nothing is spawned.
pub fn spawn(pool: &PgPool, cfg: &ViaEnrichConfig) -> Option<JoinHandle<()>> {
    let s = settings(cfg)?;
    let chain_id = cfg.chain_id as i64;
    let pool = pool.clone();
    Some(supervise(WORKER, move || {
        let pool = pool.clone();
        let s = s.clone();
        async move { run(pool, chain_id, s).await }
    }))
}

// ─── Log decoding (pure) ─────────────────────────────────────────────────────

/// One bridge log, decoded. Amounts and refs are decimal strings (uint256).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BridgeLog {
    /// Outbound asset transfer.
    Out {
        origin_network: i64,
        origin_address: String,
        destination_network: i64,
        amount: String,
        deposit_count: String,
        /// A bridge message that carries ETH (`leafType` 1 with a value), as an ETH send.
        message: bool,
    },
    /// Inbound claim.
    In {
        global_index: String,
        source_network: i64,
        origin_network: i64,
        origin_address: String,
        destination_address: String,
        amount: String,
    },
    Wrapped {
        origin_network: i64,
        origin_address: String,
        token: String,
    },
    Sovereign {
        origin_network: i64,
        origin_address: String,
        token: String,
        not_mintable: bool,
    },
    /// The Rome token that stands for ETH changed.
    Weth { token: String, not_mintable: bool },
    /// A legacy Rome form was removed from the bridge.
    LegacyRemoved { address: String },
    /// The operator rolled the deposit tree back from `prev` to `new` leaves: deposits `new..prev`
    /// left the tree.
    BackwardLet { prev: String, new: String },
    /// The operator rolled the deposit tree forward. Not handled; logged.
    ForwardLet,
    /// The SPL Adapter Factory set an EVM token up: its adapter and the ERC-20 on Rome.
    SetUp {
        emitter: String,
        origin_network: i64,
        origin_address: String,
        adapter: String,
        wrapper: String,
    },
    /// The Asset Book names the Solana mint of an EVM-born token (base58 mint, `0x` origin key).
    EvmBornMint {
        emitter: String,
        mint: String,
        origin_key: String,
    },
    /// The Asset Book recorded a mint and its ERC-20 on Rome, with a class (0 = copied out).
    MintRecorded {
        emitter: String,
        mint: String,
        wrapper: String,
        cls: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogAt {
    /// Position in the tx's `logs` array.
    pub log_index: i32,
    pub log: BridgeLog,
}

/// The 32-byte words of an event's `data`.
pub(crate) fn words(data: &str) -> Vec<[u8; 32]> {
    let hex = data.trim_start_matches("0x").trim_start_matches("0X");
    let Ok(bytes) = decode_hex(hex) else {
        return Vec::new();
    };
    bytes
        .chunks_exact(32)
        .map(|c| {
            let mut w = [0u8; 32];
            w.copy_from_slice(c);
            w
        })
        .collect()
}

fn decode_hex(hex: &str) -> Result<Vec<u8>, ()> {
    if hex.len() % 2 != 0 {
        return Err(());
    }
    (0..hex.len() / 2)
        .map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).map_err(|_| ()))
        .collect()
}

/// A uint32 word; `None` when the high 28 bytes are not zero.
pub(crate) fn word_u32(w: &[u8; 32]) -> Option<i64> {
    if w[..28].iter().any(|&b| b != 0) {
        return None;
    }
    Some(u32::from_be_bytes([w[28], w[29], w[30], w[31]]) as i64)
}

/// An address word, lowercase `0x…`; `None` when the high 12 bytes are not zero.
pub(crate) fn word_address(w: &[u8; 32]) -> Option<String> {
    if w[..12].iter().any(|&b| b != 0) {
        return None;
    }
    let mut s = String::with_capacity(42);
    s.push_str("0x");
    for b in &w[12..] {
        s.push_str(&format!("{b:02x}"));
    }
    Some(s)
}

fn word_u256(w: &[u8; 32]) -> U256 {
    U256::from_big_endian(w)
}

/// A bool word; `None` unless it is exactly 0 or 1.
pub(crate) fn word_bool(w: &[u8; 32]) -> Option<bool> {
    if w[..31].iter().any(|&b| b != 0) {
        return None;
    }
    match w[31] {
        0 => Some(false),
        1 => Some(true),
        _ => None,
    }
}

/// The network a claim comes from, from its `globalIndex`
/// (`AgglayerBridge.decodeGlobalIndex`): bit 64 is the mainnet flag (source network 0); otherwise
/// bits 32..63 hold `rollupIndex`, and the source network is `rollupIndex + 1`. Bits 0..31 are the
/// leaf index.
pub fn source_network(global_index: U256) -> i64 {
    let mainnet_flag = U256::one() << 64usize;
    if !(global_index & mainnet_flag).is_zero() {
        return 0;
    }
    ((global_index >> 32usize) & U256::from(u32::MAX)).as_u64() as i64 + 1
}

/// Every bridge log of a tx's result JSON (`{ logs, exit_reason }`), in log order. Only logs
/// whose emitter (`address`) is `bridge` (lowercase) are read, and only from a successful tx;
/// anything else, and any log whose data does not decode, yields nothing. Pure.
pub fn extract_bridge_logs(tx_result: &serde_json::Value, bridge: &str) -> Vec<LogAt> {
    extract_logs(tx_result, bridge, None)
}

/// [`extract_bridge_logs`] plus, with the Solana side on, the three mint events of the listed
/// factories (`SetUp`) and Asset Books (`EvmBornMint`, `MintRecorded`). Each of those events counts
/// only from its own kind of emitter, so a look-alike contract writes no row. Pure.
pub fn extract_logs(
    tx_result: &serde_json::Value,
    bridge: &str,
    solana: Option<&SolanaSettings>,
) -> Vec<LogAt> {
    if derive_status(Some(tx_result)) != SUCCESS {
        return Vec::new();
    }
    let Some(serde_json::Value::Array(logs)) = tx_result.get("logs") else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (idx, log) in logs.iter().enumerate() {
        let emitter = log
            .get("address")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_lowercase();
        let Some(topics) = log.get("topics").and_then(|t| t.as_array()) else {
            continue;
        };
        let Some(topic0) = topics.first().and_then(|v| v.as_str()) else {
            continue;
        };
        let topic0 = topic0.to_lowercase();
        let w = words(log.get("data").and_then(|v| v.as_str()).unwrap_or("0x"));
        let decoded = if emitter == bridge {
            match topic0.as_str() {
                BRIDGE_EVENT_TOPIC => decode_bridge_event(&w),
                CLAIM_EVENT_TOPIC => decode_claim_event(&w),
                NEW_WRAPPED_TOKEN_TOPIC => decode_wrapped(&w),
                SET_SOVEREIGN_TOKEN_TOPIC => decode_sovereign(&w),
                SET_SOVEREIGN_WETH_TOPIC => decode_weth(&w),
                REMOVE_LEGACY_TOPIC => decode_legacy_removed(&w),
                BACKWARD_LET_TOPIC => decode_backward_let(&w),
                FORWARD_LET_TOPIC => Some(BridgeLog::ForwardLet),
                _ => None,
            }
        } else if let Some(sol) = solana {
            if sol.factories.contains(&emitter) && topic0 == SET_UP_TOPIC {
                decode_set_up(&emitter, topics, &w)
            } else if sol.books.contains(&emitter) {
                match topic0.as_str() {
                    EVM_BORN_MINT_TOPIC => decode_evm_born_mint(&emitter, topics),
                    MINT_RECORDED_TOPIC => decode_mint_recorded(&emitter, topics, &w),
                    _ => None,
                }
            } else {
                None
            }
        } else {
            None
        };
        if let Some(log) = decoded {
            out.push(LogAt {
                log_index: idx as i32,
                log,
            });
        }
    }
    out
}

/// The 32 bytes of an indexed topic; `None` when it is absent or not a 32-byte hex word.
pub(crate) fn topic_word(topics: &[serde_json::Value], i: usize) -> Option<[u8; 32]> {
    let hex = topics.get(i)?.as_str()?;
    let bytes = decode_hex(hex.trim_start_matches("0x").trim_start_matches("0X")).ok()?;
    <[u8; 32]>::try_from(bytes.as_slice()).ok()
}

fn hex_of_word(w: &[u8; 32]) -> String {
    let mut s = String::with_capacity(66);
    s.push_str("0x");
    for b in w {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn decode_set_up(emitter: &str, topics: &[serde_json::Value], w: &[[u8; 32]]) -> Option<BridgeLog> {
    // topics: originNetwork, originToken (indexed); data: adapter, wrapper.
    if w.len() < 2 {
        return None;
    }
    Some(BridgeLog::SetUp {
        emitter: emitter.to_string(),
        origin_network: word_u32(&topic_word(topics, 1)?)?,
        origin_address: word_address(&topic_word(topics, 2)?)?,
        adapter: word_address(&w[0])?,
        wrapper: word_address(&w[1])?,
    })
}

fn decode_evm_born_mint(emitter: &str, topics: &[serde_json::Value]) -> Option<BridgeLog> {
    // topics: mint, originKey (indexed); no data.
    Some(BridgeLog::EvmBornMint {
        emitter: emitter.to_string(),
        mint: bs58::encode(topic_word(topics, 1)?).into_string(),
        origin_key: hex_of_word(&topic_word(topics, 2)?),
    })
}

fn decode_mint_recorded(
    emitter: &str,
    topics: &[serde_json::Value],
    w: &[[u8; 32]],
) -> Option<BridgeLog> {
    // topics: mint, wrapper (indexed); data: cls (uint8), flags (uint32).
    if w.len() < 2 {
        return None;
    }
    Some(BridgeLog::MintRecorded {
        emitter: emitter.to_string(),
        mint: bs58::encode(topic_word(topics, 1)?).into_string(),
        wrapper: word_address(&topic_word(topics, 2)?)?,
        cls: word_u32(&w[0])?,
    })
}

/// The Asset Book's key of an origin (network and token address) is `keccak256(abi.encodePacked(uint32
/// network, address token))`; returned as a `0x` hex string.
pub fn origin_key(origin_network: i64, origin_address: &str) -> Option<String> {
    let net = u32::try_from(origin_network).ok()?;
    let addr = decode_hex(origin_address.trim_start_matches("0x")).ok()?;
    if addr.len() != 20 {
        return None;
    }
    let mut packed = Vec::with_capacity(24);
    packed.extend_from_slice(&net.to_be_bytes());
    packed.extend_from_slice(&addr);
    Some(hex_of_word(&ethers::utils::keccak256(packed)))
}

/// The 32 bytes of a base58 Solana mint as `0x` hex (the Asset Book's `bytes32`); `None` when it is
/// not 32 bytes.
pub fn mint_bytes32(mint: &str) -> Option<String> {
    let bytes = bs58::decode(mint).into_vec().ok()?;
    let w = <[u8; 32]>::try_from(bytes.as_slice()).ok()?;
    Some(hex_of_word(&w))
}

fn decode_bridge_event(w: &[[u8; 32]]) -> Option<BridgeLog> {
    // 8 head words (leafType, originNetwork, originAddress, destinationNetwork,
    // destinationAddress, amount, metadata offset, depositCount), then the metadata tail.
    if w.len() < 8 {
        return None;
    }
    // leafType: 0 = asset, 1 = message. A message is not a token transfer; its value, when it has
    // one, is ETH (native, or the WETH of a gas-token chain): an ETH send of origin (0, zero).
    let leaf = word_u32(&w[0])?;
    if leaf > 1 {
        return None;
    }
    let amount = word_u256(&w[5]);
    if leaf == 1 {
        if amount.is_zero() {
            return None;
        }
        return Some(BridgeLog::Out {
            origin_network: 0,
            origin_address: ZERO_ADDRESS.to_string(),
            destination_network: word_u32(&w[3])?,
            amount: amount.to_string(),
            deposit_count: word_u32(&w[7])?.to_string(),
            message: true,
        });
    }
    Some(BridgeLog::Out {
        origin_network: word_u32(&w[1])?,
        origin_address: word_address(&w[2])?,
        destination_network: word_u32(&w[3])?,
        amount: amount.to_string(),
        deposit_count: word_u32(&w[7])?.to_string(),
        message: false,
    })
}

fn decode_backward_let(w: &[[u8; 32]]) -> Option<BridgeLog> {
    // previousDepositCount, previousRoot, newDepositCount, newRoot: exactly 4 words.
    if w.len() != 4 {
        return None;
    }
    Some(BridgeLog::BackwardLet {
        prev: word_u256(&w[0]).to_string(),
        new: word_u256(&w[2]).to_string(),
    })
}

fn decode_claim_event(w: &[[u8; 32]]) -> Option<BridgeLog> {
    // globalIndex, originNetwork, originAddress, destinationAddress, amount.
    if w.len() < 5 {
        return None;
    }
    let global_index = word_u256(&w[0]);
    Some(BridgeLog::In {
        global_index: global_index.to_string(),
        source_network: source_network(global_index),
        origin_network: word_u32(&w[1])?,
        origin_address: word_address(&w[2])?,
        destination_address: word_address(&w[3])?,
        amount: word_u256(&w[4]).to_string(),
    })
}

fn decode_wrapped(w: &[[u8; 32]]) -> Option<BridgeLog> {
    // originNetwork, originTokenAddress, wrappedTokenAddress, metadata offset, …
    if w.len() < 3 {
        return None;
    }
    Some(BridgeLog::Wrapped {
        origin_network: word_u32(&w[0])?,
        origin_address: word_address(&w[1])?,
        token: word_address(&w[2])?,
    })
}

fn decode_sovereign(w: &[[u8; 32]]) -> Option<BridgeLog> {
    // originNetwork, originTokenAddress, sovereignTokenAddress, isNotMintable.
    if w.len() < 4 {
        return None;
    }
    Some(BridgeLog::Sovereign {
        origin_network: word_u32(&w[0])?,
        origin_address: word_address(&w[1])?,
        token: word_address(&w[2])?,
        not_mintable: word_bool(&w[3])?,
    })
}

fn decode_weth(w: &[[u8; 32]]) -> Option<BridgeLog> {
    // sovereignWETHAddress, isNotMintable.
    if w.len() < 2 {
        return None;
    }
    Some(BridgeLog::Weth {
        token: word_address(&w[0])?,
        not_mintable: word_bool(&w[1])?,
    })
}

fn decode_legacy_removed(w: &[[u8; 32]]) -> Option<BridgeLog> {
    // sovereignTokenAddress.
    if w.is_empty() {
        return None;
    }
    Some(BridgeLog::LegacyRemoved {
        address: word_address(&w[0])?,
    })
}

// ─── Token map and attribution (pure) ────────────────────────────────────────

/// `(origin network, origin address)` to the Rome token.
pub type TokenMap = HashMap<(i64, String), String>;

/// A `solgate_tokens` row to write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenRow {
    pub origin_network: i64,
    pub origin_address: String,
    pub rome_token: String,
    pub kind: &'static str,
    pub not_mintable: bool,
    /// Slot of the event (or first transfer) that set this form: the latest one is current.
    pub slot: i64,
}

/// The Rome token of an origin token. The map (wrapped and sovereign tokens) wins; otherwise the
/// zero address is ETH (the configured WETH token) and a token whose origin is this chain is its
/// own Rome token. A row is returned for a token resolved by those two rules, so the held read
/// knows it. `None`: not mapped (yet). The configured WETH token is only the answer before the
/// bridge's first `SetSovereignWETHAddress`; after it the map holds ETH.
pub fn resolve_token(
    s: &Settings,
    map: &TokenMap,
    slot: i64,
    origin_network: i64,
    origin_address: &str,
) -> (Option<String>, Option<TokenRow>) {
    if let Some(t) = map.get(&(origin_network, origin_address.to_string())) {
        return (Some(t.clone()), None);
    }
    if origin_address == ZERO_ADDRESS {
        if let Some(weth) = &s.weth_token {
            let row = TokenRow {
                origin_network,
                origin_address: origin_address.to_string(),
                rome_token: weth.clone(),
                kind: "wrapped",
                not_mintable: false,
                slot,
            };
            return (Some(weth.clone()), Some(row));
        }
        return (None, None);
    }
    if origin_network == s.network_id {
        let row = TokenRow {
            origin_network,
            origin_address: origin_address.to_string(),
            rome_token: origin_address.to_string(),
            kind: "rome",
            not_mintable: false,
            slot,
        };
        return (Some(origin_address.to_string()), Some(row));
    }
    (None, None)
}

/// The Rome-side user of an outbound transfer: the tx sender, or `None` when the sender is a
/// configured relayer (the relayer is never counted as the user) or is unknown.
pub fn out_user(sender: Option<&str>, relayers: &HashSet<String>) -> Option<String> {
    match sender {
        Some(s) if relayers.contains(&s.to_lowercase()) => None,
        Some(s) => Some(s.to_lowercase()),
        None => None,
    }
}

/// How `solgate_held` reads an asset, by kind: `held` (`balanceOf(bridge)`) for a Rome-origin or
/// not-mintable token, `wrapped_supply` (`totalSupply()`) for a wrapped one.
pub fn held_kind(kind: &str, not_mintable: bool) -> &'static str {
    if kind == "rome" || not_mintable {
        "held"
    } else {
        "wrapped_supply"
    }
}

/// The `eth_call` data of a held read.
pub fn held_calldata(kind: &str, bridge: &str) -> String {
    match kind {
        "held" => format!("{SEL_BALANCE_OF}{:0>64}", bridge.trim_start_matches("0x")),
        _ => SEL_TOTAL_SUPPLY.to_string(),
    }
}

/// A uint256 `eth_call` result as a decimal string; `None` when it is empty or not a word.
pub fn parse_uint256_result(hex: &str) -> Option<String> {
    let h = hex.trim_start_matches("0x");
    if h.is_empty() || h.len() > 64 {
        return None;
    }
    U256::from_str_radix(h, 16).ok().map(|n| n.to_string())
}

/// An adapter's held amount in origin units: `circulating() * scale()`. `None` on a parse failure
/// or an overflow.
pub fn adapter_held(circulating: &str, scale: &str) -> Option<String> {
    let c = U256::from_dec_str(circulating).ok()?;
    let k = U256::from_dec_str(scale).ok()?;
    c.checked_mul(k).map(|n| n.to_string())
}

// ─── Batch planning (pure) ───────────────────────────────────────────────────

/// A transfer read from a log, before the sender and block time are known.
#[derive(Debug, Clone)]
struct Draft {
    slot: i64,
    tx_hash: String,
    log_index: i32,
    direction: &'static str,
    reference: String,
    network_id: i64,
    origin_network: i64,
    origin_address: String,
    rome_token: Option<String>,
    amount: String,
    /// Inbound: the claim recipient. Outbound: always `None` (the sender is read from the tx).
    user: Option<String>,
    is_out: bool,
    /// Inbound only: the token row the claim resolved. It is written, with its map entry, only
    /// when the claim is stored, so a message claim leaves no token behind.
    token_row: Option<TokenRow>,
    /// A bridge message that carries ETH: an outbound message leaf (already an ETH draft), or an
    /// inbound claim that turns out to be a `claimMessage` (decided from the tx's selector).
    message: bool,
    /// Inbound only, Solana side on: the Rome token of ETH at this point of the batch (and its token
    /// row when ETH was only resolved by the configured WETH), used when the claim is a message.
    eth_token: Option<String>,
    eth_row: Option<TokenRow>,
}

/// Everything one batch of rows holds: token rows, transfer drafts, and the updated token map.
#[derive(Debug, Default)]
struct Plan {
    tokens: Vec<TokenRow>,
    /// `(rome_token, slot)` of each form the bridge removed.
    removed: Vec<(String, i64)>,
    drafts: Vec<Draft>,
    /// `solgate_mints` rows (the Solana side; empty while it is off).
    mints: Vec<MintDraft>,
    /// `(new, prev, slot, tx_hash)` of each `BackwardLET` (the Solana side only), in slot order.
    rollbacks: Vec<(String, String, i64, String)>,
    /// `ForwardLET` logs seen (the Solana side only): not handled, one warning per batch.
    forwards: usize,
}

/// A `solgate_mints` row read from the logs, before its block time is known.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MintDraft {
    /// The ERC-20 on Rome.
    erc20: String,
    /// `evm` (SetUp) or `solana` (MintRecorded).
    born: &'static str,
    mint: Option<String>,
    origin_network: Option<i64>,
    origin_address: Option<String>,
    adapter: Option<String>,
    added_event: &'static str,
    /// The emitter: the factory for `evm`, the book for `solana`.
    added_by: String,
    slot: i64,
    tx_hash: String,
}

/// The mint rows of one tx's logs. A `SetUp` takes its mint from the `EvmBornMint` of the same tx
/// whose origin key matches `keccak256(abi.encodePacked(uint32 network, address token))`; a
/// `MintRecorded` writes a row only for class 0 (copied out).
fn plan_mints(logs: &[LogAt], slot: i64, tx_hash: &str, out: &mut Vec<MintDraft>) {
    let mints_by_key: HashMap<&str, &str> = logs
        .iter()
        .filter_map(|l| match &l.log {
            BridgeLog::EvmBornMint {
                mint, origin_key, ..
            } => Some((origin_key.as_str(), mint.as_str())),
            _ => None,
        })
        .collect();
    for LogAt { log, .. } in logs {
        match log {
            BridgeLog::SetUp {
                emitter,
                origin_network,
                origin_address,
                adapter,
                wrapper,
            } => {
                let mint = origin_key(*origin_network, origin_address)
                    .and_then(|k| mints_by_key.get(k.as_str()).map(|m| m.to_string()));
                out.push(MintDraft {
                    erc20: wrapper.clone(),
                    born: "evm",
                    mint,
                    origin_network: Some(*origin_network),
                    origin_address: Some(origin_address.clone()),
                    adapter: Some(adapter.clone()),
                    added_event: "SetUp",
                    added_by: emitter.clone(),
                    slot,
                    tx_hash: tx_hash.to_string(),
                });
            }
            BridgeLog::MintRecorded {
                emitter,
                mint,
                wrapper,
                cls: 0,
            } => out.push(MintDraft {
                erc20: wrapper.clone(),
                born: "solana",
                mint: Some(mint.clone()),
                origin_network: None,
                origin_address: None,
                adapter: None,
                added_event: "MintRecorded",
                added_by: emitter.clone(),
                slot,
                tx_hash: tx_hash.to_string(),
            }),
            _ => {}
        }
    }
}

/// Read a batch of `(slot, tx_hash, tx_result)` rows in order. A tx is read in two passes, with its
/// mapping events first (`claimAsset` emits `ClaimEvent` before `NewWrappedToken` for the first
/// claim of a token), then its transfers. Token events update `map` as they are met, so a transfer
/// that follows its mapping, in the same tx or a later one, resolves.
fn plan_rows(s: &Settings, map: &mut TokenMap, rows: &[(i64, String, serde_json::Value)]) -> Plan {
    let mut plan = Plan::default();
    for (slot, tx_hash, tx_result) in rows {
        let logs = extract_logs(tx_result, &s.bridge, s.solana.as_ref());
        if s.solana.is_some() {
            plan_mints(&logs, *slot, tx_hash, &mut plan.mints);
        }
        for LogAt { log, .. } in &logs {
            let row = match log {
                BridgeLog::Wrapped {
                    origin_network,
                    origin_address,
                    token,
                } => TokenRow {
                    origin_network: *origin_network,
                    origin_address: origin_address.clone(),
                    rome_token: token.clone(),
                    kind: "wrapped",
                    not_mintable: false,
                    slot: *slot,
                },
                BridgeLog::Sovereign {
                    origin_network,
                    origin_address,
                    token,
                    not_mintable,
                } => TokenRow {
                    origin_network: *origin_network,
                    origin_address: origin_address.clone(),
                    rome_token: token.clone(),
                    kind: "sovereign",
                    not_mintable: *not_mintable,
                    slot: *slot,
                },
                BridgeLog::Weth {
                    token,
                    not_mintable,
                } => TokenRow {
                    origin_network: 0,
                    origin_address: ZERO_ADDRESS.to_string(),
                    rome_token: token.clone(),
                    kind: "sovereign",
                    not_mintable: *not_mintable,
                    slot: *slot,
                },
                BridgeLog::LegacyRemoved { address } => {
                    plan.removed.push((address.clone(), *slot));
                    continue;
                }
                BridgeLog::Out { .. }
                | BridgeLog::In { .. }
                | BridgeLog::BackwardLet { .. }
                | BridgeLog::ForwardLet
                | BridgeLog::SetUp { .. }
                | BridgeLog::EvmBornMint { .. }
                | BridgeLog::MintRecorded { .. } => continue,
            };
            map.insert(
                (row.origin_network, row.origin_address.clone()),
                row.rome_token.clone(),
            );
            plan.tokens.push(row);
        }
        for LogAt { log_index, log } in logs {
            match log {
                BridgeLog::Out {
                    origin_network,
                    origin_address,
                    destination_network,
                    amount,
                    deposit_count,
                    message,
                } => {
                    // A message that carries ETH counts only with the Solana side on.
                    if message && s.solana.is_none() {
                        continue;
                    }
                    let (rome_token, row) =
                        resolve_token(s, map, *slot, origin_network, &origin_address);
                    if let (Some(_), Some(t)) = (&row, &rome_token) {
                        map.insert((origin_network, origin_address.clone()), t.clone());
                    }
                    plan.tokens.extend(row);
                    plan.drafts.push(Draft {
                        slot: *slot,
                        tx_hash: tx_hash.clone(),
                        log_index,
                        direction: "out",
                        reference: deposit_count,
                        network_id: destination_network,
                        origin_network,
                        origin_address,
                        rome_token,
                        amount,
                        user: None,
                        is_out: true,
                        token_row: None,
                        message,
                        eth_token: None,
                        eth_row: None,
                    });
                }
                BridgeLog::BackwardLet { prev, new } => {
                    if s.solana.is_some() {
                        plan.rollbacks
                            .push((new, prev, *slot, tx_hash.clone()));
                    }
                }
                BridgeLog::ForwardLet => {
                    if s.solana.is_some() {
                        plan.forwards += 1;
                    }
                }
                BridgeLog::In {
                    global_index,
                    source_network,
                    origin_network,
                    origin_address,
                    destination_address,
                    amount,
                } => {
                    let (rome_token, token_row) =
                        resolve_token(s, map, *slot, origin_network, &origin_address);
                    let (eth_token, eth_row) = if s.solana.is_some() {
                        resolve_token(s, map, *slot, 0, ZERO_ADDRESS)
                    } else {
                        (None, None)
                    };
                    plan.drafts.push(Draft {
                        slot: *slot,
                        tx_hash: tx_hash.clone(),
                        log_index,
                        direction: "in",
                        reference: global_index,
                        network_id: source_network,
                        origin_network,
                        origin_address,
                        rome_token,
                        amount,
                        user: Some(destination_address),
                        is_out: false,
                        token_row,
                        message: false,
                        eth_token,
                        eth_row,
                    });
                }
                _ => {}
            }
        }
    }
    plan
}

// ─── Worker ──────────────────────────────────────────────────────────────────

/// What the worker keeps between polls.
pub struct State {
    map: TokenMap,
    loaded: bool,
    hold: super::rpc_verdict::HoldState,
}

impl Default for State {
    fn default() -> Self {
        State {
            map: TokenMap::new(),
            loaded: false,
            hold: super::rpc_verdict::HoldState::clear(),
        }
    }
}

/// What one [`poll_batch`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Polled {
    /// The start block is not indexed yet; nothing to read.
    WaitingForStart,
    /// No new rows.
    Idle,
    /// A batch was processed and the cursor moved; `full` is true when more rows are waiting.
    Batch {
        rows: usize,
        transfers: usize,
        full: bool,
    },
    /// A tx whose block or sender is not indexed yet holds the cursor back.
    Held,
}

async fn load_map(pool: &PgPool, chain_id: i64) -> anyhow::Result<TokenMap> {
    let rows: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT origin_network, origin_address, rome_token FROM rome_via.solgate_tokens WHERE chain_id = $1",
    )
    .bind(chain_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|(n, a, t)| ((n, a), t)).collect())
}

/// The cursor to start from: the slot just below the first block at or above `start_block`.
pub(crate) async fn resolve_start(
    pool: &PgPool,
    chain_id: i64,
    start_block: i64,
) -> anyhow::Result<Option<i64>> {
    let first: Option<i64> = sqlx::query_scalar(
        "SELECT slot_number FROM rome_via.eth_block
         WHERE chain_id = $1 AND params_number >= $2
         ORDER BY params_number LIMIT 1",
    )
    .bind(chain_id)
    .bind(start_block)
    .fetch_optional(pool)
    .await?;
    Ok(first.map(|slot| slot - 1))
}

/// The slot/hash tail of `evm_tx_result` above a cursor. Only the two keys the worker reads are
/// shipped (`logs`, `exit_reason`). `chain_id` is load-bearing: `rome_via_db` is shared.
pub(crate) const TAIL_SQL: &str = "SELECT r.slot_number, r.tx_hash,
        jsonb_build_object('logs', r.tx_result->'logs', 'exit_reason', r.tx_result->'exit_reason')
 FROM rome_via.evm_tx_result r
 WHERE r.chain_id = $1
   AND r.slot_number > $2
   AND r.tx_result IS NOT NULL
 ORDER BY r.slot_number ASC, r.tx_hash ASC
 LIMIT $3";

/// [`TAIL_SQL`] for one whole slot (no limit): the read of a slot that alone fills a batch.
pub(crate) const TAIL_SLOT_SQL: &str = "SELECT r.slot_number, r.tx_hash,
        jsonb_build_object('logs', r.tx_result->'logs', 'exit_reason', r.tx_result->'exit_reason')
 FROM rome_via.evm_tx_result r
 WHERE r.chain_id = $1
   AND r.slot_number = $2
   AND r.tx_result IS NOT NULL
 ORDER BY r.tx_hash ASC";

/// The sender of each tx (`from_addr`, else `from_address`: the synthetic address of a
/// Solana-originated tx), lowercase, its top-level selector (`method_id`), and how it was signed
/// (`origination`, and the base58 `solana_signer` of a Solana-originated tx); a column that is not
/// set maps to `None`.
pub(crate) const SENDER_SQL: &str =
    "SELECT tx_hash, LOWER(COALESCE(from_addr, from_address)), LOWER(method_id), origination, solana_signer
 FROM rome_via.evm_tx WHERE chain_id = $1 AND tx_hash = ANY($2)";

/// The Solana wallet behind each Rome address: the signer of a Solana-originated tx whose synthetic
/// sender is that address. `chain_id = $1` and the exact expression keep the lookup on the partial
/// index `ix_evm_tx_synthetic_from` (sync migration 0014).
const WALLET_PROBE_SQL: &str = "SELECT LOWER(COALESCE(from_addr, from_address)) AS addr, MIN(solana_signer) AS signer
 FROM rome_via.evm_tx
 WHERE chain_id = $1
   AND LOWER(COALESCE(from_addr, from_address)) = ANY($2)
   AND origination <> 'ecdsa' AND solana_signer IS NOT NULL
 GROUP BY 1";

/// Addresses per probe query.
const PROBE_CHUNK: usize = 500;

/// The Solana wallet of a tx from its own row: its `solana_signer` when it was not signed with ECDSA
/// (`origination <> 'ecdsa'`). Pure.
pub fn solana_wallet_of(origination: Option<&str>, signer: Option<&str>) -> Option<String> {
    let o = origination?;
    let signer = signer.filter(|s| !s.is_empty())?;
    (!o.eq_ignore_ascii_case("ecdsa")).then(|| signer.to_string())
}

/// The Solana wallet of an inbound transfer read from the claim tx itself: when the tx was sent by
/// the recipient (`user`, lowercase) and signed by a Solana wallet.
fn inbound_wallet_direct(
    d: &Draft,
    user: &str,
    senders: &HashMap<String, Option<String>>,
    signing: &HashMap<String, (Option<String>, Option<String>)>,
) -> Option<String> {
    let sender = senders.get(&d.tx_hash)?.as_deref()?;
    if sender != user {
        return None;
    }
    let (o, sg) = signing.get(&d.tx_hash)?;
    solana_wallet_of(o.as_deref(), sg.as_deref())
}

/// The Solana wallets of Rome addresses (lowercase) that have signed a Solana-originated tx.
async fn probe_wallets(
    pool: &PgPool,
    chain_id: i64,
    addrs: &[String],
) -> anyhow::Result<HashMap<String, String>> {
    let mut found = HashMap::new();
    for chunk in addrs.chunks(PROBE_CHUNK) {
        let rows: Vec<(String, Option<String>)> = sqlx::query_as(WALLET_PROBE_SQL)
            .bind(chain_id)
            .bind(chunk)
            .fetch_all(pool)
            .await?;
        for (addr, signer) in rows {
            if let Some(signer) = signer {
                found.insert(addr, signer);
            }
        }
    }
    Ok(found)
}

/// Whether a tx's top-level selector is `claimMessage`: its `ClaimEvent` is a message claim, not
/// an asset transfer. An unknown selector (not decoded, or a wrapper) counts as an asset claim.
pub fn is_message_claim(method_id: Option<&str>) -> bool {
    method_id.is_some_and(|m| m.eq_ignore_ascii_case(SEL_CLAIM_MESSAGE))
}

/// The block time (unix seconds) of each tx.
pub(crate) const BLOCK_TS_SQL: &str = "SELECT ebt.tx_hash, eb.params_block_timestamp::BIGINT
 FROM rome_via.eth_block_txs ebt
 JOIN rome_via.eth_block eb
   ON eb.chain_id = ebt.chain_id AND eb.slot_number = ebt.slot_number AND eb.slot_block_idx = ebt.slot_block_idx
 WHERE ebt.chain_id = $1 AND ebt.slot_number = ANY($2) AND ebt.tx_hash = ANY($3)";

/// Store a mapped form. The current row of the origin token moves only to an event at the same or a
/// later slot (so a replay in any order ends on the latest); the form is recorded either way.
async fn upsert_token(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    chain_id: i64,
    t: &TokenRow,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO rome_via.solgate_tokens
             (chain_id, origin_network, origin_address, rome_token, kind, not_mintable, set_slot)
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         ON CONFLICT (chain_id, origin_network, origin_address) DO UPDATE
             SET rome_token = EXCLUDED.rome_token, kind = EXCLUDED.kind,
                 not_mintable = EXCLUDED.not_mintable, set_slot = EXCLUDED.set_slot,
                 symbol = CASE WHEN solgate_tokens.rome_token = EXCLUDED.rome_token
                               THEN solgate_tokens.symbol END,
                 decimals = CASE WHEN solgate_tokens.rome_token = EXCLUDED.rome_token
                                 THEN solgate_tokens.decimals END,
                 wrapper = CASE WHEN solgate_tokens.rome_token = EXCLUDED.rome_token
                                THEN solgate_tokens.wrapper END
             WHERE solgate_tokens.set_slot IS NULL OR EXCLUDED.set_slot >= solgate_tokens.set_slot",
    )
    .bind(chain_id)
    .bind(t.origin_network)
    .bind(&t.origin_address)
    .bind(&t.rome_token)
    .bind(t.kind)
    .bind(t.not_mintable)
    .bind(t.slot)
    .execute(&mut **tx)
    .await?;
    sqlx::query(
        "INSERT INTO rome_via.solgate_token_forms
             (chain_id, rome_token, origin_network, origin_address, kind, not_mintable, first_slot)
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         ON CONFLICT (chain_id, rome_token) DO UPDATE
             SET first_slot = LEAST(solgate_token_forms.first_slot, EXCLUDED.first_slot)",
    )
    .bind(chain_id)
    .bind(&t.rome_token)
    .bind(t.origin_network)
    .bind(&t.origin_address)
    .bind(t.kind)
    .bind(t.not_mintable)
    .bind(t.slot)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Store a mint row. A replay in any order keeps the earliest record (the lower `added_slot` wins
/// its fields); a mint or block time found later fills a NULL. `live` is never touched here.
async fn upsert_mint(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    chain_id: i64,
    m: &MintDraft,
    ts: Option<i64>,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO rome_via.solgate_mints
             (chain_id, added_by, token, born, mint, origin_network, origin_address, adapter,
              added_event, added_slot, added_tx, added_ts)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
         ON CONFLICT (chain_id, added_by, token) DO UPDATE SET
             born = CASE WHEN EXCLUDED.added_slot < solgate_mints.added_slot THEN EXCLUDED.born ELSE solgate_mints.born END,
             origin_network = CASE WHEN EXCLUDED.added_slot < solgate_mints.added_slot THEN EXCLUDED.origin_network ELSE solgate_mints.origin_network END,
             origin_address = CASE WHEN EXCLUDED.added_slot < solgate_mints.added_slot THEN EXCLUDED.origin_address ELSE solgate_mints.origin_address END,
             adapter = CASE WHEN EXCLUDED.added_slot < solgate_mints.added_slot THEN EXCLUDED.adapter ELSE solgate_mints.adapter END,
             added_event = CASE WHEN EXCLUDED.added_slot < solgate_mints.added_slot THEN EXCLUDED.added_event ELSE solgate_mints.added_event END,
             added_tx = CASE WHEN EXCLUDED.added_slot < solgate_mints.added_slot THEN EXCLUDED.added_tx ELSE solgate_mints.added_tx END,
             added_ts = CASE WHEN EXCLUDED.added_slot < solgate_mints.added_slot
                             THEN COALESCE(EXCLUDED.added_ts, solgate_mints.added_ts)
                             ELSE COALESCE(solgate_mints.added_ts, EXCLUDED.added_ts) END,
             mint = COALESCE(solgate_mints.mint, EXCLUDED.mint),
             added_slot = LEAST(solgate_mints.added_slot, EXCLUDED.added_slot)",
    )
    .bind(chain_id)
    .bind(&m.added_by)
    .bind(&m.erc20)
    .bind(m.born)
    .bind(&m.mint)
    .bind(m.origin_network)
    .bind(&m.origin_address)
    .bind(&m.adapter)
    .bind(m.added_event)
    .bind(m.slot)
    .bind(&m.tx_hash)
    .bind(ts)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// The sends a `BackwardLET` removed: `$2 <= ref < $3` logged before it (`slot_number < $4`) move to
/// `solgate_rolled_back`. `$1` chain, `$5` the BackwardLET's tx.
const ROLLBACK_SQL: &str = "WITH moved AS (
    DELETE FROM rome_via.solgate_transfers
    WHERE chain_id = $1 AND direction = 'out' AND ref >= $2::numeric AND ref < $3::numeric
      AND slot_number < $4
    RETURNING *)
 INSERT INTO rome_via.solgate_rolled_back
     (chain_id, ref, slot_number, tx_hash, log_index, network_id, origin_network, origin_address,
      rome_token, rome_address, amount, block_ts, solana_wallet, message,
      rolled_back_slot, rolled_back_tx)
 SELECT chain_id, ref, slot_number, tx_hash, log_index, network_id, origin_network, origin_address,
        rome_token, rome_address, amount, block_ts, solana_wallet, message, $4, $5
 FROM moved
 ON CONFLICT (chain_id, ref, slot_number) DO NOTHING";

/// One poll: read the next batch of rows above the cursor and store what the bridge emitted.
pub async fn poll_batch(
    pool: &PgPool,
    chain_id: i64,
    s: &Settings,
    st: &mut State,
) -> anyhow::Result<Polled> {
    let cursor: Option<i64> = sqlx::query_scalar(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2",
    )
    .bind(chain_id)
    .bind(WORKER)
    .fetch_optional(pool)
    .await?;
    if cursor.is_none() {
        // Reading from the start block (first run, or a rebuild): the map is rebuilt from the
        // events in order, so no transfer resolves through a later re-point.
        st.map.clear();
        st.loaded = true;
    } else if !st.loaded {
        st.map = load_map(pool, chain_id).await?;
        st.loaded = true;
    }
    let cursor = match cursor {
        Some(c) => c,
        None => match resolve_start(pool, chain_id, s.start_block).await? {
            Some(c) => c,
            None => return Ok(Polled::WaitingForStart),
        },
    };

    let mut rows: Vec<(i64, String, serde_json::Value)> = sqlx::query_as(TAIL_SQL)
        .bind(chain_id)
        .bind(cursor)
        .bind(s.batch_size)
        .fetch_all(pool)
        .await?;
    if rows.is_empty() {
        return Ok(Polled::Idle);
    }

    // Defer the (possibly LIMIT-cut) top slot so a full batch never skips a slot's tail.
    let slots: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let mut batch = super::batch_cursor::plan_batch(&slots, s.batch_size as usize);
    if batch.giant_slot {
        // One slot fills the batch: read it whole so its tail is not skipped by the cursor.
        warn!(
            worker = WORKER,
            slot = slots[0],
            "single slot fills an entire batch; reading the slot whole"
        );
        rows = sqlx::query_as(TAIL_SLOT_SQL)
            .bind(chain_id)
            .bind(slots[0])
            .fetch_all(pool)
            .await?;
        batch = super::batch_cursor::BatchPlan {
            process_count: rows.len(),
            new_cursor: slots[0],
            giant_slot: false,
        };
    }
    let full = rows.len() as i64 >= s.batch_size;
    let processed = &rows[..batch.process_count];

    let mut map = st.map.clone();
    let plan = plan_rows(s, &mut map, processed);

    // Sender and block time of the txs that carry a transfer, and the block time of the txs that
    // carry a mint row.
    let hashes: Vec<String> = plan
        .drafts
        .iter()
        .map(|d| d.tx_hash.clone())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let ts_hashes: Vec<String> = plan
        .drafts
        .iter()
        .map(|d| d.tx_hash.clone())
        .chain(plan.mints.iter().map(|m| m.tx_hash.clone()))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let ts_slots: Vec<i64> = plan
        .drafts
        .iter()
        .map(|d| d.slot)
        .chain(plan.mints.iter().map(|m| m.slot))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let mut senders: HashMap<String, Option<String>> = HashMap::new();
    let mut methods: HashMap<String, Option<String>> = HashMap::new();
    // (origination, solana_signer) of each tx.
    let mut signing: HashMap<String, (Option<String>, Option<String>)> = HashMap::new();
    let mut block_ts: HashMap<String, Option<i64>> = HashMap::new();
    if !hashes.is_empty() {
        let sr: Vec<(String, Option<String>, Option<String>, Option<String>, Option<String>)> =
            sqlx::query_as(SENDER_SQL)
                .bind(chain_id)
                .bind(&hashes)
                .fetch_all(pool)
                .await?;
        for (hash, sender, method, origination, signer) in sr {
            methods.insert(hash.clone(), method);
            signing.insert(hash.clone(), (origination, signer));
            senders.insert(hash, sender);
        }
    }
    if !ts_hashes.is_empty() {
        let tr: Vec<(String, Option<i64>)> = sqlx::query_as(BLOCK_TS_SQL)
            .bind(chain_id)
            .bind(&ts_slots)
            .bind(&ts_hashes)
            .fetch_all(pool)
            .await?;
        block_ts.extend(tr);
    }

    // A tx whose evm_tx row or block is not indexed yet holds the cursor below its slot (sync lag).
    let missing: HashSet<&str> = plan
        .drafts
        .iter()
        .filter(|d| {
            !senders.contains_key(&d.tx_hash)
                || block_ts.get(&d.tx_hash).is_none_or(|t| t.is_none())
        })
        .map(|d| d.tx_hash.as_str())
        .collect();
    // A mint row waits for its block time the same way.
    let mint_missing: HashSet<&str> = plan
        .mints
        .iter()
        .filter(|m| block_ts.get(&m.tx_hash).is_none_or(|t| t.is_none()))
        .map(|m| m.tx_hash.as_str())
        .collect();
    let earliest_miss = plan
        .drafts
        .iter()
        .filter(|d| missing.contains(d.tx_hash.as_str()))
        .map(|d| d.slot)
        .chain(
            plan.mints
                .iter()
                .filter(|m| mint_missing.contains(m.tx_hash.as_str()))
                .map(|m| m.slot),
        )
        .map(|slot| (slot, super::rpc_verdict::MissKind::Terminal))
        .min_by_key(|m| m.0);
    let outcome = super::rpc_verdict::valve_persist_cursor(
        batch.new_cursor,
        earliest_miss,
        st.hold,
        MAX_HOLD,
    );
    if outcome.gave_up {
        warn!(
            worker = WORKER,
            "a tx's block or sender stayed unindexed for MAX_HOLD polls; storing it without them"
        );
    }
    st.hold = outcome.hold;

    // The Solana wallet of each transfer's Rome side (the Solana side only). An outbound transfer
    // takes the tx's signer. An inbound one does too when the claim tx was sent by its recipient;
    // otherwise the recipient is looked up by the txs it signed on Rome.
    let mut probed: HashMap<String, String> = HashMap::new();
    if s.solana.is_some() {
        let mut want: HashSet<String> = HashSet::new();
        for d in plan.drafts.iter().filter(|d| !d.is_out) {
            let Some(user) = d.user.as_deref().map(str::to_lowercase) else {
                continue;
            };
            if inbound_wallet_direct(d, &user, &senders, &signing).is_none() {
                want.insert(user);
            }
        }
        if !want.is_empty() {
            let want: Vec<String> = want.into_iter().collect();
            probed = probe_wallets(pool, chain_id, &want).await?;
        }
    }

    let mut tx = pool.begin().await?;
    for m in &plan.mints {
        if mint_missing.contains(m.tx_hash.as_str()) && !(outcome.gave_up && m.slot <= outcome.persist)
        {
            continue;
        }
        let ts = block_ts.get(&m.tx_hash).copied().flatten();
        upsert_mint(&mut tx, chain_id, m, ts).await?;
    }
    for t in &plan.tokens {
        upsert_token(&mut tx, chain_id, t).await?;
    }
    for (token, slot) in &plan.removed {
        sqlx::query(
            "UPDATE rome_via.solgate_token_forms SET removed_slot = $3
             WHERE chain_id = $1 AND rome_token = $2",
        )
        .bind(chain_id)
        .bind(token)
        .bind(slot)
        .execute(&mut *tx)
        .await?;
    }
    let mut stored = 0usize;
    for d in &plan.drafts {
        // A tx still unindexed is skipped, except those at or below the slot just given up on.
        if missing.contains(d.tx_hash.as_str()) && !(outcome.gave_up && d.slot <= outcome.persist) {
            continue;
        }
        // A ClaimEvent from claimMessage is a message, not an asset. It is stored only with the
        // Solana side on and a value: the value of a message is ETH (origin 0, zero address), so
        // it is an ETH claim whose own origin and token row are never used.
        let message_claim = !d.is_out
            && is_message_claim(methods.get(&d.tx_hash).and_then(|m| m.as_deref()));
        if message_claim && (s.solana.is_none() || d.amount == "0") {
            continue;
        }
        let (origin_network, origin_address, rome_token, token_row) = if message_claim {
            (0, ZERO_ADDRESS, &d.eth_token, &d.eth_row)
        } else {
            (
                d.origin_network,
                d.origin_address.as_str(),
                &d.rome_token,
                &d.token_row,
            )
        };
        let message = d.message || message_claim;
        if let Some(t) = token_row {
            // Idempotent: the set_slot guard keeps a later mapping as the current row.
            upsert_token(&mut tx, chain_id, t).await?;
            map.entry((t.origin_network, t.origin_address.clone()))
                .or_insert_with(|| t.rome_token.clone());
        }
        let sender = senders.get(&d.tx_hash).cloned().flatten();
        let rome_address = if d.is_out {
            out_user(sender.as_deref(), &s.relayers)
        } else {
            d.user.clone()
        };
        let ts = block_ts.get(&d.tx_hash).copied().flatten();
        let solana_wallet = if s.solana.is_none() || message {
            None
        } else if d.is_out {
            rome_address.as_ref().and_then(|_| {
                let (o, sg) = signing.get(&d.tx_hash)?;
                solana_wallet_of(o.as_deref(), sg.as_deref())
            })
        } else {
            let user = rome_address.as_deref().map(str::to_lowercase);
            user.and_then(|u| {
                inbound_wallet_direct(d, &u, &senders, &signing).or_else(|| probed.get(&u).cloned())
            })
        };
        let res = sqlx::query(
            "INSERT INTO rome_via.solgate_transfers
                 (chain_id, direction, ref, slot_number, tx_hash, log_index, network_id,
                  origin_network, origin_address, rome_token, rome_address, amount, block_ts,
                  solana_wallet, message)
             VALUES ($1, $2, $3::numeric, $4, $5, $6, $7, $8, $9, $10, $11, $12::numeric, $13, $14, $15)
             ON CONFLICT (chain_id, direction, ref, slot_number) DO UPDATE
                 SET rome_token    = COALESCE(EXCLUDED.rome_token, solgate_transfers.rome_token),
                     solana_wallet = COALESCE(EXCLUDED.solana_wallet, solgate_transfers.solana_wallet)
                 WHERE (EXCLUDED.rome_token IS NOT NULL
                        AND solgate_transfers.rome_token IS DISTINCT FROM EXCLUDED.rome_token)
                    OR (solgate_transfers.solana_wallet IS NULL AND EXCLUDED.solana_wallet IS NOT NULL)",
        )
        .bind(chain_id)
        .bind(d.direction)
        .bind(&d.reference)
        .bind(d.slot)
        .bind(&d.tx_hash)
        .bind(d.log_index)
        .bind(d.network_id)
        .bind(origin_network)
        .bind(origin_address)
        .bind(rome_token)
        .bind(&rome_address)
        .bind(&d.amount)
        .bind(ts)
        .bind(&solana_wallet)
        .bind(message)
        .execute(&mut *tx)
        .await?;
        stored += res.rows_affected() as usize;
    }
    // A BackwardLET moves the earlier sends of its range out of the transfers, in slot order and
    // after this batch's inserts, so a send stored in this very batch moves too. A reused count (a
    // later slot) stays. Safe in any batch size and on a replay: a moved row is no longer in
    // solgate_transfers, and the insert into solgate_rolled_back ignores a row already there.
    for (new, prev, slot, tx_hash) in &plan.rollbacks {
        sqlx::query(ROLLBACK_SQL)
            .bind(chain_id)
            .bind(new)
            .bind(prev)
            .bind(slot)
            .bind(tx_hash)
            .execute(&mut *tx)
            .await?;
    }
    if plan.forwards > 0 {
        warn!(
            worker = WORKER,
            count = plan.forwards,
            "ForwardLET seen on the bridge; it is not handled and stores nothing"
        );
    }
    sqlx::query(
        "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed, last_processed_at)
         VALUES ($1, $2, $3, NOW())
         ON CONFLICT (chain_id, worker) DO UPDATE
             SET last_processed = EXCLUDED.last_processed, last_processed_at = NOW()",
    )
    .bind(chain_id)
    .bind(WORKER)
    .bind(outcome.persist)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    st.map = map;

    if (!missing.is_empty() || !mint_missing.is_empty()) && !outcome.gave_up {
        return Ok(Polled::Held);
    }
    if stored > 0 {
        info!(
            worker = WORKER,
            stored,
            new_cursor = outcome.persist,
            "stored bridge transfers"
        );
    }
    Ok(Polled::Batch {
        rows: processed.len(),
        transfers: stored,
        full,
    })
}

/// Consecutive failed held reads after which a token is backed off.
pub const HELD_BACKOFF_AFTER: u32 = 3;
/// A backed-off token is retried about this often.
const HELD_RETRY_EVERY: Duration = Duration::from_secs(3600);

/// Per-token backoff of the held read, in memory (a restart clears it). A token whose read failed
/// [`HELD_BACKOFF_AFTER`] times in a row is read only every `retry_every` polls until a read
/// succeeds; the other tokens are read every poll.
#[derive(Debug)]
pub struct HeldBackoff {
    after: u32,
    retry_every: u32,
    tokens: HashMap<String, Streak>,
    /// The "block outside the proxy's window" WARN was logged and no read has gone through since.
    window_warned: bool,
    /// `(the cursor's block, the block through which no bridge log was found)` of the last quiet
    /// check; used only while the cursor's block is the same.
    quiet: Option<(i64, i64)>,
}

#[derive(Debug, Default, Clone, Copy)]
struct Streak {
    failures: u32,
    /// Polls still to skip before the next retry.
    skip: u32,
}

impl HeldBackoff {
    pub fn new(after: u32, retry_every_polls: u32) -> Self {
        HeldBackoff {
            after: after.max(1),
            retry_every: retry_every_polls.max(1),
            tokens: HashMap::new(),
            window_warned: false,
            quiet: None,
        }
    }

    /// The hourly-equivalent backoff for a held poll interval.
    pub fn for_interval(held_poll: Duration) -> Self {
        let polls = HELD_RETRY_EVERY
            .as_secs()
            .div_ceil(held_poll.as_secs().max(1));
        Self::new(HELD_BACKOFF_AFTER, u32::try_from(polls).unwrap_or(u32::MAX))
    }

    /// True while the token has failed `after` times in a row.
    pub fn is_backed_off(&self, token: &str) -> bool {
        self.tokens
            .get(token)
            .is_some_and(|t| t.failures >= self.after)
    }

    /// Whether to read the token in this poll. A backed-off token spends one poll of its wait
    /// here; the poll it comes due is a read.
    pub fn should_read(&mut self, token: &str) -> bool {
        match self.tokens.get_mut(token) {
            Some(t) if t.failures >= self.after && t.skip > 0 => {
                t.skip -= 1;
                false
            }
            _ => true,
        }
    }

    pub fn record_success(&mut self, token: &str) {
        self.tokens.remove(token);
    }

    pub fn record_failure(&mut self, token: &str) {
        let t = self.tokens.entry(token.to_string()).or_default();
        t.failures = t.failures.saturating_add(1);
        if t.failures >= self.after {
            t.skip = self.retry_every - 1;
        }
    }

    /// Forget tokens that are no longer mapped.
    pub fn retain(&mut self, live: &HashSet<&str>) {
        self.tokens.retain(|k, _| live.contains(k.as_str()));
    }
}

/// A Rome address from an `eth_call` result word; `None` for the zero address or a non-address.
pub fn parse_address_result(hex: &str) -> Option<String> {
    let w = words(hex);
    let a = word_address(w.first()?)?;
    (a != ZERO_ADDRESS).then_some(a)
}

/// One form as the held read sees it.
struct Form {
    rome_token: String,
    kind: String,
    not_mintable: bool,
    adapter: Option<bool>,
    scale: Option<String>,
}

/// A uint256 `eth_call` at `block` (`None`: latest).
async fn call_uint(
    client: &reqwest::Client,
    s: &Settings,
    token: &str,
    data: &str,
    block: Option<u64>,
) -> Option<String> {
    let raw =
        super::metadata::eth_call_raw_at(client, &s.proxy_url, token, data, block).await?;
    parse_uint256_result(&raw)
}

/// What a form holds, in origin units, and how it was read (`held` | `wrapped_supply`); `None` when
/// the read failed (the last stored value stays).
/// - A Rome-origin or not-mintable token reads `balanceOf(bridge)`.
/// - A Solgate adapter (`scale()` answers; it has no `totalSupply()`): `circulating() * scale()`.
/// - Any other wrapped token reads `totalSupply()`.
/// The adapter probe is stored, so it costs one call once. A `scale()` failure alone does not make
/// a form a plain one; only a working `totalSupply()` does (an adapter's always reverts).
async fn read_form(
    pool: &PgPool,
    chain_id: i64,
    s: &Settings,
    client: &reqwest::Client,
    f: &Form,
    block: Option<u64>,
) -> anyhow::Result<Option<(String, &'static str)>> {
    let hk = held_kind(&f.kind, f.not_mintable);
    let token = f.rome_token.as_str();
    if hk == "held" {
        let data = held_calldata(hk, &s.bridge);
        return Ok(call_uint(client, s, token, &data, block).await.map(|a| (a, hk)));
    }
    let mut adapter = f.adapter;
    let mut scale = f.scale.clone();
    if adapter.is_none() || (adapter == Some(true) && scale.is_none()) {
        if let Some(k) = call_uint(client, s, token, SEL_SCALE, block).await {
            adapter = Some(true);
            scale = Some(k);
        } else if let Some(supply) = call_uint(client, s, token, SEL_TOTAL_SUPPLY, block).await {
            sqlx::query(
                "UPDATE rome_via.solgate_token_forms SET adapter = false
                 WHERE chain_id = $1 AND rome_token = $2",
            )
            .bind(chain_id)
            .bind(token)
            .execute(pool)
            .await?;
            return Ok(Some((supply, hk)));
        } else {
            return Ok(None);
        }
        sqlx::query(
            "UPDATE rome_via.solgate_token_forms SET adapter = true, scale = $3::numeric
             WHERE chain_id = $1 AND rome_token = $2",
        )
        .bind(chain_id)
        .bind(token)
        .bind(scale.as_deref())
        .execute(pool)
        .await?;
    }
    if adapter == Some(false) {
        return Ok(call_uint(client, s, token, SEL_TOTAL_SUPPLY, block)
            .await
            .map(|a| (a, hk)));
    }
    let (Some(scale), Some(circulating)) =
        (scale, call_uint(client, s, token, SEL_CIRCULATING, block).await)
    else {
        return Ok(None);
    };
    Ok(adapter_held(&circulating, &scale).map(|a| (a, hk)))
}

/// Fill symbol, decimals and wrapper() of the current tokens that have none yet (they are read
/// once). A token whose symbol or decimals cannot be read is backed off like a failing held read.
async fn fill_token_facts(
    pool: &PgPool,
    chain_id: i64,
    s: &Settings,
    client: &reqwest::Client,
    backoff: &mut HeldBackoff,
) -> anyhow::Result<()> {
    let rows: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT origin_network, origin_address, rome_token FROM rome_via.solgate_tokens
         WHERE chain_id = $1 AND symbol IS NULL",
    )
    .bind(chain_id)
    .fetch_all(pool)
    .await?;
    for (origin_network, origin_address, token) in rows {
        let key = format!("meta:{token}");
        if !backoff.should_read(&key) {
            continue;
        }
        let symbol =
            super::metadata::eth_call_string_public(client, &s.proxy_url, &token, SEL_SYMBOL)
                .await
                .filter(|v| !v.is_empty());
        let decimals =
            super::metadata::eth_call_uint8(client, &s.proxy_url, &token, SEL_DECIMALS).await;
        let (Some(symbol), Some(decimals)) = (symbol, decimals) else {
            backoff.record_failure(&key);
            continue;
        };
        backoff.record_success(&key);
        let wrapper = super::metadata::eth_call_raw(client, &s.proxy_url, &token, SEL_WRAPPER)
            .await
            .and_then(|r| parse_address_result(&r));
        sqlx::query(
            "UPDATE rome_via.solgate_tokens SET symbol = $5, decimals = $6, wrapper = $7
             WHERE chain_id = $1 AND origin_network = $2 AND origin_address = $3 AND rome_token = $4",
        )
        .bind(chain_id)
        .bind(origin_network)
        .bind(&origin_address)
        .bind(&token)
        .bind(&symbol)
        .bind(i32::from(decimals))
        .bind(wrapper)
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// The point every read of a held run is made at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AsOf {
    /// The slot of the tail cursor: every transfer at or below it is stored, and none above it
    /// is counted against the read.
    slot: i64,
    /// The block the reads are made at.
    block: i64,
    /// The block is past the cursor's own block: the chain has been quiet since the cursor and
    /// the proxy shows no bridge log between the two.
    advanced: bool,
}

/// The widest span one `eth_getLogs` of the quiet check asks for. A proxy whose
/// `get_logs_max_block_range` is set below this refuses the call, and the quiet check does not pass.
const LOGS_SPAN: i64 = 10_000;
/// The `eth_getLogs` calls one poll may spend on the quiet check; a longer gap is covered over
/// several polls (the blocks found quiet are remembered in [`HeldBackoff`]).
const LOGS_CALLS_PER_POLL: usize = 30;

/// The slot of the tail cursor, the block at or below it, and the latest indexed block above that
/// block (`None` when there is none). Nothing is decided here: see [`quiet_through`].
async fn held_as_of(pool: &PgPool, chain_id: i64) -> anyhow::Result<Option<(AsOf, Option<i64>)>> {
    let slot: Option<i64> = sqlx::query_scalar(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2",
    )
    .bind(chain_id)
    .bind(WORKER)
    .fetch_optional(pool)
    .await?;
    let Some(slot) = slot else {
        return Ok(None);
    };
    let block: Option<i64> = sqlx::query_scalar(
        "SELECT params_number FROM rome_via.eth_block
         WHERE chain_id = $1 AND slot_number <= $2
         ORDER BY slot_number DESC, slot_block_idx DESC LIMIT 1",
    )
    .bind(chain_id)
    .bind(slot)
    .fetch_optional(pool)
    .await?;
    let Some(block) = block else {
        return Ok(None);
    };
    // `eth_block` is copied whether or not a block holds a transaction, so on a quiet chain its
    // newest row is far ahead of the cursor (via-sync never moves the `evm_tx_result` cursor past
    // the last transaction's slot).
    let latest: Option<i64> = sqlx::query_scalar(
        "SELECT params_number FROM rome_via.eth_block
         WHERE chain_id = $1 AND params_number IS NOT NULL
         ORDER BY slot_number DESC, slot_block_idx DESC LIMIT 1",
    )
    .bind(chain_id)
    .fetch_optional(pool)
    .await?;
    Ok(Some((
        AsOf { slot, block, advanced: false },
        latest.filter(|b| *b > block),
    )))
}

/// The emitters whose logs the tail reads: the bridge, and with the Solana side on its factories
/// and asset books.
fn emitters(s: &Settings) -> Vec<String> {
    let mut out = vec![s.bridge.clone()];
    if let Some(sol) = &s.solana {
        out.extend(sol.factories.iter().cloned());
        out.extend(sol.books.iter().cloned());
    }
    out.sort();
    out.dedup();
    out
}

/// True when the proxy shows no log of `addresses` in blocks `from..=to`; `None` when it cannot
/// say (an error, a span it refuses).
async fn no_logs(
    client: &reqwest::Client,
    proxy_url: &str,
    addresses: &[String],
    from: i64,
    to: i64,
) -> Option<bool> {
    let body = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "eth_getLogs",
        "params": [{"fromBlock": format!("{from:#x}"), "toBlock": format!("{to:#x}"), "address": addresses}]
    });
    let resp: serde_json::Value = client.post(proxy_url).json(&body).send().await.ok()?.json().await.ok()?;
    Some(resp.get("result")?.as_array()?.is_empty())
}

/// True when no log of the tail's emitters lies in the blocks above `from` up to `to`, so no
/// transfer, mapping or mint is still waiting to be copied between the cursor's block and `to`
/// and a read at `to` sees what the cursor's block saw as far as the bridge is concerned.
///
/// This is asked of the proxy, not read from via-sync's cursors: the `evm_tx_result` cursor never
/// passes the last transaction's slot, and `eth_block` is copied before `evm_tx_result` in a cycle,
/// so neither shows that a transaction in that range is not copied yet; the proxy's own log index
/// does. The blocks found quiet are remembered per cursor block (all but the newest
/// `held_window` blocks, asked again), so a long quiet stretch costs the first poll and then one call.
async fn quiet_through(
    client: &reqwest::Client,
    s: &Settings,
    backoff: &mut HeldBackoff,
    from: i64,
    to: i64,
) -> bool {
    let recheck = i64::try_from(s.held_window).unwrap_or(i64::MAX);
    let mut done = match backoff.quiet {
        Some((f, t)) if f == from => t.saturating_sub(recheck).max(from),
        _ => from,
    };
    let addresses = emitters(s);
    let mut calls = 0;
    while done < to {
        if calls >= LOGS_CALLS_PER_POLL {
            return false;
        }
        let end = to.min(done.saturating_add(LOGS_SPAN));
        match no_logs(client, &s.proxy_url, &addresses, done + 1, end).await {
            Some(true) => {
                done = end;
                backoff.quiet = Some((from, done));
                calls += 1;
            }
            _ => return false,
        }
    }
    true
}

/// The proxy's head block, `None` when it cannot be read.
async fn proxy_head(client: &reqwest::Client, proxy_url: &str) -> Option<i64> {
    let body = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []
    });
    let resp: serde_json::Value = client.post(proxy_url).json(&body).send().await.ok()?.json().await.ok()?;
    i64::from_str_radix(resp.get("result")?.as_str()?.trim_start_matches("0x"), 16).ok()
}

/// Read what the bridge holds per form (every Rome token the bridge mapped) and store it in
/// `solgate_held`, one row per form; the API sums a token's forms. With the Solana side on every
/// form is read, a removed one too (its holders keep that supply), all at one block (see
/// [`held_as_of`]: the tail cursor's block; when that is out of the proxy's window, the latest
/// indexed block if [`quiet_through`] finds no bridge log in between), and the slot and block are
/// stored with each row. A block more than `held_window` behind the proxy's head is not read at
/// all (the proxy would refuse it): the last stored values stay and one WARN says why until a read
/// goes through again (token symbol, decimals and wrapper are still filled). A call the proxy still refuses is a failed read. With the switch off the
/// forms the bridge removed are left out and the reads are at "latest". A form whose call fails
/// keeps its last stored value. A form that keeps failing is backed off (see [`HeldBackoff`]): its
/// failures log at DEBUG, and one WARN summary per run counts only the failures of forms that were
/// not backed off.
pub async fn poll_held(
    pool: &PgPool,
    chain_id: i64,
    s: &Settings,
    client: &reqwest::Client,
    backoff: &mut HeldBackoff,
) -> anyhow::Result<usize> {
    let as_of = if s.solana.is_some() {
        match held_as_of(pool, chain_id).await? {
            Some(a) => Some(a),
            None => {
                debug!(worker = WORKER, "no cursor block yet; the held read waits");
                return Ok(0);
            }
        }
    } else {
        None
    };
    let as_of = match as_of {
        Some((mut a, latest)) => {
            if let Some(head) = proxy_head(client, &s.proxy_url).await {
                let window = i64::try_from(s.held_window).unwrap_or(i64::MAX);
                // The cursor's block is out of the proxy's reach: on a quiet chain the read may
                // move to the latest indexed block if no bridge log lies in between.
                if head.saturating_sub(a.block) > window {
                    if let Some(to) = latest.map(|l| l.min(head)).filter(|to| *to > a.block) {
                        if quiet_through(client, s, backoff, a.block, to).await {
                            a = AsOf { block: to, advanced: true, ..a };
                        }
                    }
                }
                let behind = head.saturating_sub(a.block);
                if u64::try_from(behind).unwrap_or(0) > s.held_window {
                    if !backoff.window_warned {
                        warn!(
                            worker = WORKER,
                            block = a.block,
                            head,
                            behind,
                            window = s.held_window,
                            "the held read is skipped: its block is outside the proxy's window and the read could not be moved forward (the indexer lags the head, or the proxy shows a bridge log after the cursor, or it refused the log query); the last stored values are kept"
                        );
                        backoff.window_warned = true;
                    }
                    // Only the per-form reads are skipped; token facts are read at "latest".
                    fill_token_facts(pool, chain_id, s, client, backoff).await?;
                    return Ok(0);
                }
            }
            backoff.window_warned = false;
            if a.advanced {
                debug!(worker = WORKER, slot = a.slot, block = a.block, "chain quiet since the cursor: the held read moves to the latest indexed block");
            }
            Some(a)
        }
        None => None,
    };
    let (as_of_slot, as_of_block) = (as_of.map(|a| a.slot), as_of.map(|a| a.block));
    let block = as_of_block.and_then(|b| u64::try_from(b).ok());
    let rows: Vec<(String, String, bool, Option<bool>, Option<String>)> = sqlx::query_as(
        "SELECT rome_token, kind, not_mintable, adapter, scale::text
         FROM rome_via.solgate_token_forms
         WHERE chain_id = $1 AND ($2 OR removed_slot IS NULL)",
    )
    .bind(chain_id)
    .bind(s.solana.is_some())
    .fetch_all(pool)
    .await?;
    let forms: Vec<Form> = rows
        .into_iter()
        .map(|(rome_token, kind, not_mintable, adapter, scale)| Form {
            rome_token,
            kind,
            not_mintable,
            adapter,
            scale,
        })
        .collect();
    let live: HashSet<String> = forms
        .iter()
        .flat_map(|f| [f.rome_token.clone(), format!("meta:{}", f.rome_token)])
        .collect();
    backoff.retain(&live.iter().map(String::as_str).collect());
    let mut written = 0usize;
    let mut failed = 0usize;
    let mut backed_off = 0usize;
    for f in &forms {
        let rome_token = f.rome_token.as_str();
        if !backoff.should_read(rome_token) {
            backed_off += 1;
            continue;
        }
        let was_backed_off = backoff.is_backed_off(rome_token);
        let Some((amount, hk)) = read_form(pool, chain_id, s, client, f, block).await? else {
            debug!(worker = WORKER, token = %rome_token, "held read failed; keeping the last value");
            backoff.record_failure(rome_token);
            if !was_backed_off {
                failed += 1;
            }
            continue;
        };
        backoff.record_success(rome_token);
        sqlx::query(
            "INSERT INTO rome_via.solgate_held
                 (chain_id, rome_token, held_raw, held_kind, read_at, as_of_slot, as_of_block)
             VALUES ($1, $2, $3::numeric, $4, NOW(), $5, $6)
             ON CONFLICT (chain_id, rome_token) DO UPDATE
                 SET held_raw = EXCLUDED.held_raw, held_kind = EXCLUDED.held_kind, read_at = NOW(),
                     as_of_slot = EXCLUDED.as_of_slot, as_of_block = EXCLUDED.as_of_block",
        )
        .bind(chain_id)
        .bind(rome_token)
        .bind(&amount)
        .bind(hk)
        .bind(as_of_slot)
        .bind(as_of_block)
        .execute(pool)
        .await?;
        written += 1;
    }
    if failed > 0 {
        warn!(
            worker = WORKER,
            failed, written, backed_off, "held reads failed; the last stored values are kept"
        );
    }
    fill_token_facts(pool, chain_id, s, client, backoff).await?;
    Ok(written)
}

// ─── Solana side: the book reads, the re-probe, the replay marker ────────────

/// What a read of the Asset Book answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BookRead {
    /// The call returned this hex result.
    Value(String),
    /// The call reverted: an answer ("not open", "not carried"), not a failed read.
    Reverted,
    /// Transport or proxy failure: no answer; the last stored value stays.
    Failed,
}

/// One `eth_call` to the book. A JSON-RPC error that names a revert (code 3, or a message with
/// "revert") is [`BookRead::Reverted`]; any other error or a transport failure is
/// [`BookRead::Failed`].
async fn book_call(client: &reqwest::Client, proxy_url: &str, to: &str, data: &str) -> BookRead {
    let body = serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "eth_call",
        "params": [{ "to": to, "data": data }, "latest"]
    });
    let Ok(resp) = client.post(proxy_url).json(&body).send().await else {
        return BookRead::Failed;
    };
    let Ok(json) = resp.json::<serde_json::Value>().await else {
        return BookRead::Failed;
    };
    classify_book_answer(&json)
}

/// [`BookRead`] of a JSON-RPC answer. Pure.
pub fn classify_book_answer(json: &serde_json::Value) -> BookRead {
    if let Some(r) = json.get("result").and_then(|r| r.as_str()) {
        return BookRead::Value(r.to_string());
    }
    if let Some(e) = json.get("error") {
        let code_is_revert = e.get("code").and_then(|c| c.as_i64()) == Some(3);
        let says_revert = e
            .get("message")
            .and_then(|m| m.as_str())
            .is_some_and(|m| m.to_lowercase().contains("revert"));
        if code_is_revert || says_revert {
            return BookRead::Reverted;
        }
    }
    BookRead::Failed
}

/// A bool `eth_call` result; `None` when it is not a 0/1 word.
fn parse_bool_result(hex: &str) -> Option<bool> {
    word_bool(words(hex).first()?)
}

/// A `solgate_mints` row as the book read sees it.
struct MintRow {
    token: String,
    added_by: String,
    born: String,
    /// `solgate_mints.mint`, else `token_metadata.mint`.
    mint: Option<String>,
    origin_network: Option<i64>,
    origin_address: Option<String>,
    adapter: Option<String>,
}

/// Whether the current book lets the asset move today: `Some(answer)`, or `None` when a read failed
/// (the last value stays) or the row cannot be read yet (an EVM-born row whose mint is not known).
/// - Solana-born: `copiedOut(mint)`.
/// - EVM-born: `openCanonical(originKey) == adapter` and `mintBlocked(mint) == false`.
async fn read_live(
    client: &reqwest::Client,
    s: &Settings,
    sol: &SolanaSettings,
    m: &MintRow,
) -> Option<bool> {
    let book = sol.current_book();
    let mint32 = mint_bytes32(m.mint.as_deref()?)?;
    if m.born == "solana" {
        let data = format!("{SEL_COPIED_OUT}{}", mint32.trim_start_matches("0x"));
        return match book_call(client, &s.proxy_url, book, &data).await {
            BookRead::Value(v) => parse_bool_result(&v),
            BookRead::Reverted => Some(false),
            BookRead::Failed => None,
        };
    }
    let key = origin_key(m.origin_network?, m.origin_address.as_deref()?)?;
    let data = format!("{SEL_OPEN_CANONICAL}{}", key.trim_start_matches("0x"));
    match book_call(client, &s.proxy_url, book, &data).await {
        BookRead::Value(v) => {
            if parse_address_result(&v).as_deref() != m.adapter.as_deref() {
                return Some(false);
            }
        }
        BookRead::Reverted => return Some(false),
        BookRead::Failed => return None,
    }
    let data = format!("{SEL_MINT_BLOCKED}{}", mint32.trim_start_matches("0x"));
    match book_call(client, &s.proxy_url, book, &data).await {
        BookRead::Value(v) => parse_bool_result(&v).map(|blocked| !blocked),
        BookRead::Reverted | BookRead::Failed => None,
    }
}

/// Ask the current book which of the stored mint rows can move today and store the answer in
/// `live` / `live_read_at`. A Solana-born row added by an older book is `false` without a read. A
/// failed read keeps the last value and backs the row off. Returns the number of rows written.
pub async fn poll_mints(
    pool: &PgPool,
    chain_id: i64,
    s: &Settings,
    client: &reqwest::Client,
    backoff: &mut HeldBackoff,
) -> anyhow::Result<usize> {
    let Some(sol) = s.solana.as_ref() else {
        return Ok(0);
    };
    let rows: Vec<(String, String, String, Option<String>, Option<i64>, Option<String>, Option<String>)> =
        sqlx::query_as(
            "SELECT m.token, m.added_by, m.born, COALESCE(m.mint, tm.mint), m.origin_network,
                    m.origin_address, m.adapter
             FROM rome_via.solgate_mints m
             LEFT JOIN rome_via.token_metadata tm ON tm.chain_id = m.chain_id AND tm.address = m.token
             WHERE m.chain_id = $1",
        )
        .bind(chain_id)
        .fetch_all(pool)
        .await?;
    let rows: Vec<MintRow> = rows
        .into_iter()
        .map(
            |(token, added_by, born, mint, origin_network, origin_address, adapter)| MintRow {
                token,
                added_by,
                born,
                mint,
                origin_network,
                origin_address,
                adapter,
            },
        )
        .collect();
    let live: HashSet<String> = rows.iter().map(|m| format!("{}:{}", m.added_by, m.token)).collect();
    backoff.retain(&live.iter().map(String::as_str).collect());
    let mut written = 0usize;
    let mut failed = 0usize;
    for m in &rows {
        let key = format!("{}:{}", m.added_by, m.token);
        let answer = if m.born == "solana" && m.added_by != sol.current_book() {
            Some(false)
        } else {
            if !backoff.should_read(&key) {
                continue;
            }
            let was_backed_off = backoff.is_backed_off(&key);
            let a = read_live(client, s, sol, m).await;
            if a.is_none() && m.mint.is_some() {
                backoff.record_failure(&key);
                if !was_backed_off {
                    failed += 1;
                }
            } else if a.is_some() {
                backoff.record_success(&key);
            }
            a
        };
        let Some(answer) = answer else { continue };
        sqlx::query(
            "UPDATE rome_via.solgate_mints SET live = $4, live_read_at = NOW()
             WHERE chain_id = $1 AND added_by = $2 AND token = $3",
        )
        .bind(chain_id)
        .bind(&m.added_by)
        .bind(&m.token)
        .bind(answer)
        .execute(pool)
        .await?;
        written += 1;
    }
    if failed > 0 {
        warn!(worker = WORKER, failed, written, "book reads failed; the last stored values are kept");
    }
    Ok(written)
}

/// The inbound rows still without a Solana wallet get one when their recipient has signed a
/// Solana-originated tx on Rome since (a relayed claim into a wallet that signs later, or a claim
/// stored without its sender after `MAX_HOLD`). Fills NULLs only. Returns the rows filled.
pub async fn reprobe_wallets(pool: &PgPool, chain_id: i64) -> anyhow::Result<usize> {
    let addrs: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT LOWER(rome_address) FROM rome_via.solgate_transfers
         WHERE chain_id = $1 AND direction = 'in' AND solana_wallet IS NULL AND rome_address IS NOT NULL",
    )
    .bind(chain_id)
    .fetch_all(pool)
    .await?;
    if addrs.is_empty() {
        return Ok(0);
    }
    let found = probe_wallets(pool, chain_id, &addrs).await?;
    let mut filled = 0usize;
    for (addr, wallet) in found {
        let r = sqlx::query(
            "UPDATE rome_via.solgate_transfers SET solana_wallet = $3
             WHERE chain_id = $1 AND direction = 'in' AND solana_wallet IS NULL
               AND LOWER(rome_address) = $2",
        )
        .bind(chain_id)
        .bind(&addr)
        .bind(&wallet)
        .execute(pool)
        .await?;
        filled += r.rows_affected() as usize;
    }
    Ok(filled)
}

impl SolanaSettings {
    /// A stable 63-bit fingerprint (FNV-1a) of the sorted factory list and the sorted book list. The
    /// order of the books is left out on purpose: it names the current book, which the held poll
    /// reads fresh, and needs no replay.
    pub fn fingerprint(&self) -> i64 {
        let mut factories: Vec<&str> = self.factories.iter().map(String::as_str).collect();
        factories.sort_unstable();
        let mut books: Vec<&str> = self.books.iter().map(String::as_str).collect();
        books.sort_unstable();
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        let mut feed = |bytes: &[u8]| {
            for b in bytes {
                h ^= u64::from(*b);
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
        };
        for f in factories {
            feed(f.as_bytes());
            feed(b",");
        }
        feed(b"|");
        for b in books {
            feed(b.as_bytes());
            feed(b",");
        }
        (h & (i64::MAX as u64)) as i64
    }
}

/// The replay marker, run once when the worker starts (the switch and the lists are read at start,
/// so a switch or list change is a restart).
/// - Switch on, no marker, or a marker written for other `factories` / `asset_books` lists (the
///   companion row `solgate_solana_lists` holds the fingerprint; a missing one counts as other): in
///   one transaction delete the `solgate_bridge` cursor (the tail re-reads from the bridge start
///   block), write the marker, whose `last_processed` is the newest stored slot of a tx with a
///   result, and write the fingerprint. A new factory or a successor book thereby gets its earlier
///   events. The API shows the Solana fields once the cursor has reached the marker.
/// - Switch off: delete the marker and the fingerprint, so the next switch-on replays what the off
///   window skipped.
/// Returns whether a replay was started.
pub async fn prepare_solana(pool: &PgPool, chain_id: i64, s: &Settings) -> anyhow::Result<bool> {
    let Some(sol) = s.solana.as_ref() else {
        // Off: back to today's data. The message rows go and the rolled-back sends return, in one
        // transaction with the marker delete (a re-run finds nothing more to do).
        let mut tx = pool.begin().await?;
        sqlx::query("DELETE FROM rome_via.solgate_transfers WHERE chain_id = $1 AND message")
            .bind(chain_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "WITH moved AS (DELETE FROM rome_via.solgate_rolled_back WHERE chain_id = $1 RETURNING *)
             INSERT INTO rome_via.solgate_transfers
                 (chain_id, direction, ref, slot_number, tx_hash, log_index, network_id,
                  origin_network, origin_address, rome_token, rome_address, amount, block_ts,
                  solana_wallet, message)
             SELECT chain_id, 'out', ref, slot_number, tx_hash, log_index, network_id,
                    origin_network, origin_address, rome_token, rome_address, amount, block_ts,
                    solana_wallet, message
             FROM moved
             ON CONFLICT DO NOTHING",
        )
        .bind(chain_id)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "DELETE FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker IN ($2, $3)",
        )
        .bind(chain_id)
        .bind(SOLANA_MARKER)
        .bind(SOLANA_LISTS)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(false);
    };
    let fingerprint = sol.fingerprint();
    let read = |worker: &'static str| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2",
            )
            .bind(chain_id)
            .bind(worker)
            .fetch_optional(&pool)
            .await
        }
    };
    let marker = read(SOLANA_MARKER).await?;
    let stored = read(SOLANA_LISTS).await?;
    if marker.is_some() && stored == Some(fingerprint) {
        return Ok(false);
    }
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2")
        .bind(chain_id)
        .bind(WORKER)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed, last_processed_at)
         VALUES ($1, $2,
                 COALESCE((SELECT MAX(slot_number) FROM rome_via.evm_tx_result
                           WHERE chain_id = $1 AND tx_result IS NOT NULL), 0),
                 NOW())
         ON CONFLICT (chain_id, worker)
         DO UPDATE SET last_processed = EXCLUDED.last_processed, last_processed_at = NOW()",
    )
    .bind(chain_id)
    .bind(SOLANA_MARKER)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed, last_processed_at)
         VALUES ($1, $2, $3, NOW())
         ON CONFLICT (chain_id, worker)
         DO UPDATE SET last_processed = EXCLUDED.last_processed, last_processed_at = NOW()",
    )
    .bind(chain_id)
    .bind(SOLANA_LISTS)
    .bind(fingerprint)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    info!(worker = WORKER, "solgate_solana: replaying the bridge tail from its start block");
    Ok(true)
}

pub async fn run(pool: PgPool, chain_id: i64, s: Settings) -> anyhow::Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .user_agent("rome-via-enrich/0.1")
        .build()?;
    let mut st = State::default();
    let mut last_held: Option<Instant> = None;
    // The held read starts once the tail has caught up, so a rebuild never feeds it a partial set
    // of forms.
    let mut caught_up = false;
    let mut backoff = HeldBackoff::for_interval(s.held_poll);
    let mut mint_backoff = HeldBackoff::for_interval(s.held_poll);
    // A marker failure is retried by the supervisor's restart; the tail must not run before it.
    prepare_solana(&pool, chain_id, &s).await?;
    info!(worker = WORKER, bridge = %s.bridge, start_block = s.start_block, solana = s.solana.is_some(), "solgate_bridge started");
    loop {
        if caught_up && last_held.is_none_or(|t| t.elapsed() >= s.held_poll) {
            // A failed held read is retried at the next interval and never stops the tail.
            if let Err(e) = poll_held(&pool, chain_id, &s, &client, &mut backoff).await {
                warn!(worker = WORKER, error = %e, "held read failed");
            }
            if s.solana.is_some() {
                // Likewise: a failed book read or re-probe is retried at the next interval.
                if let Err(e) = poll_mints(&pool, chain_id, &s, &client, &mut mint_backoff).await {
                    warn!(worker = WORKER, error = %e, "book read failed");
                }
                if let Err(e) = reprobe_wallets(&pool, chain_id).await {
                    warn!(worker = WORKER, error = %e, "wallet re-probe failed");
                }
            }
            last_held = Some(Instant::now());
        }
        match poll_batch(&pool, chain_id, &s, &mut st).await? {
            // More rows are waiting: read the next batch at once.
            Polled::Batch { full: true, .. } => {}
            polled => {
                caught_up |= matches!(polled, Polled::Idle | Polled::Batch { .. });
                tokio::time::sleep(POLL).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const BRIDGE: &str = "0x5366000000000000000000000000000000d061af";
    const OTHER_EMITTER: &str = "0x6666666666666666666666666666666666666666";
    const USER: &str = "0x00000000000000000000000000000000000000a1";
    const RELAYER: &str = "0x00000000000000000000000000000000000000b2";
    const TOKEN: &str = "0x00000000000000000000000000000000000000c3";
    const ORIGIN: &str = "0x00000000000000000000000000000000000000d4";

    fn w_u(n: u128) -> String {
        format!("{n:064x}")
    }
    fn w_a(a: &str) -> String {
        format!("{:0>64}", a.trim_start_matches("0x"))
    }

    fn bridge_event_data(
        leaf: u128,
        origin_net: u128,
        origin: &str,
        dest_net: u128,
        dest: &str,
        amount: u128,
        count: u128,
    ) -> String {
        // head (8 words) + metadata tail (offset 0x100, length 0)
        format!(
            "0x{}{}{}{}{}{}{}{}{}",
            w_u(leaf),
            w_u(origin_net),
            w_a(origin),
            w_u(dest_net),
            w_a(dest),
            w_u(amount),
            w_u(0x100),
            w_u(count),
            w_u(0)
        )
    }

    fn claim_data(
        global_index: &str,
        origin_net: u128,
        origin: &str,
        dest: &str,
        amount: u128,
    ) -> String {
        format!(
            "0x{global_index}{}{}{}{}",
            w_u(origin_net),
            w_a(origin),
            w_a(dest),
            w_u(amount)
        )
    }

    fn log(emitter: &str, topic0: &str, data: String) -> serde_json::Value {
        json!({ "address": emitter, "topics": [topic0], "data": data })
    }

    fn ok(logs: Vec<serde_json::Value>) -> serde_json::Value {
        json!({ "exit_reason": { "code": 0, "reason": "Succeed(Stopped)" }, "logs": logs })
    }

    fn settings_for_test() -> Settings {
        Settings {
            bridge: BRIDGE.to_string(),
            network_id: 74,
            start_block: 0,
            weth_token: Some("0x00000000000000000000000000000000000000e5".to_string()),
            relayers: [RELAYER.to_string()].into_iter().collect(),
            held_poll: Duration::from_secs(600),
            held_window: 1000,
            proxy_url: "http://localhost:9090".to_string(),
            batch_size: 500,
            solana: None,
        }
    }

    #[test]
    fn topics_match_the_event_signatures() {
        // keccak256 of each signature, computed with `cast keccak`.
        use sha3::{Digest, Keccak256};
        for (sig, topic) in [
            (
                "BridgeEvent(uint8,uint32,address,uint32,address,uint256,bytes,uint32)",
                BRIDGE_EVENT_TOPIC,
            ),
            (
                "ClaimEvent(uint256,uint32,address,address,uint256)",
                CLAIM_EVENT_TOPIC,
            ),
            (
                "NewWrappedToken(uint32,address,address,bytes)",
                NEW_WRAPPED_TOKEN_TOPIC,
            ),
            (
                "SetSovereignTokenAddress(uint32,address,address,bool)",
                SET_SOVEREIGN_TOKEN_TOPIC,
            ),
            (
                "SetSovereignWETHAddress(address,bool)",
                SET_SOVEREIGN_WETH_TOPIC,
            ),
            (
                "RemoveLegacySovereignTokenAddress(address)",
                REMOVE_LEGACY_TOPIC,
            ),
            (
                "BackwardLET(uint256,bytes32,uint256,bytes32)",
                BACKWARD_LET_TOPIC,
            ),
            (
                "ForwardLET(uint256,bytes32,uint256,bytes32,bytes)",
                FORWARD_LET_TOPIC,
            ),
        ] {
            let h = Keccak256::digest(sig.as_bytes());
            let hex: String = h.iter().map(|b| format!("{b:02x}")).collect();
            assert_eq!(format!("0x{hex}"), topic, "{sig}");
        }
    }

    #[test]
    fn only_a_claim_message_selector_marks_a_message_claim() {
        assert!(is_message_claim(Some("0xf5efcd79")));
        assert!(is_message_claim(Some("0xF5EFCD79")));
        // claimAsset, another call (a wrapper) and an undecoded tx count as asset claims.
        assert!(!is_message_claim(Some("0xccaa2d11")));
        assert!(!is_message_claim(Some("0x12345678")));
        assert!(!is_message_claim(None));
    }

    #[test]
    fn selectors_match_the_signatures() {
        use sha3::{Digest, Keccak256};
        for (sig, sel) in [
            (
                "claimMessage(bytes32[32],bytes32[32],uint256,bytes32,bytes32,uint32,address,uint32,address,uint256,bytes)",
                SEL_CLAIM_MESSAGE,
            ),
            ("balanceOf(address)", SEL_BALANCE_OF),
            ("totalSupply()", SEL_TOTAL_SUPPLY),
            ("scale()", SEL_SCALE),
            ("circulating()", SEL_CIRCULATING),
            ("wrapper()", SEL_WRAPPER),
            ("symbol()", SEL_SYMBOL),
            ("decimals()", SEL_DECIMALS),
        ] {
            let h = Keccak256::digest(sig.as_bytes());
            let hex: String = h[..4].iter().map(|b| format!("{b:02x}")).collect();
            assert_eq!(format!("0x{hex}"), sel, "{sig}");
        }
    }

    #[test]
    fn global_index_decodes_the_source_network() {
        // mainnet flag (bit 64): source network 0, whatever the lower bits are.
        let mainnet = (U256::one() << 64usize) + U256::from(5u64);
        assert_eq!(source_network(mainnet), 0);
        assert_eq!(
            source_network(
                (U256::one() << 64usize) | (U256::from(9u64) << 32usize) | U256::from(1u64)
            ),
            0
        );
        // rollup index r (bits 32..63): source network r + 1.
        assert_eq!(source_network(U256::from(7u64)), 1, "rollup index 0");
        assert_eq!(
            source_network((U256::from(3u64) << 32usize) | U256::from(7u64)),
            4,
            "rollup index 3"
        );
        assert_eq!(
            source_network(U256::from(u32::MAX as u64) << 32usize),
            u32::MAX as i64 + 1
        );
    }

    #[test]
    fn a_bridge_event_decodes() {
        let data = bridge_event_data(0, 74, ORIGIN, 1, USER, 1_500_000, 42);
        let r = ok(vec![log(BRIDGE, BRIDGE_EVENT_TOPIC, data)]);
        let got = extract_bridge_logs(&r, BRIDGE);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].log_index, 0);
        assert_eq!(
            got[0].log,
            BridgeLog::Out {
                origin_network: 74,
                origin_address: ORIGIN.to_string(),
                destination_network: 1,
                amount: "1500000".to_string(),
                deposit_count: "42".to_string(),
                message: false,
            }
        );
    }

    #[test]
    fn a_message_leaf_without_a_value_is_not_a_transfer() {
        let data = bridge_event_data(1, 74, ORIGIN, 1, USER, 0, 3);
        let r = ok(vec![log(BRIDGE, BRIDGE_EVENT_TOPIC, data)]);
        assert!(extract_bridge_logs(&r, BRIDGE).is_empty());
    }

    #[test]
    fn a_message_leaf_with_a_value_is_an_eth_send() {
        // The value of a message is ETH, whatever origin the leaf names.
        let data = bridge_event_data(1, 74, ORIGIN, 1, USER, 500_000_000_000, 141);
        let r = ok(vec![log(BRIDGE, BRIDGE_EVENT_TOPIC, data)]);
        let got = extract_bridge_logs(&r, BRIDGE);
        assert_eq!(
            got[0].log,
            BridgeLog::Out {
                origin_network: 0,
                origin_address: ZERO_ADDRESS.to_string(),
                destination_network: 1,
                amount: "500000000000".to_string(),
                deposit_count: "141".to_string(),
                message: true,
            }
        );
    }

    #[test]
    fn a_message_send_is_stored_only_with_the_solana_side_on() {
        let data = bridge_event_data(1, 74, ORIGIN, 1, USER, 5, 7);
        let r = ok(vec![log(BRIDGE, BRIDGE_EVENT_TOPIC, data)]);
        let mut map = TokenMap::new();
        let off = plan_rows(&settings_for_test(), &mut map, &[(10, "0xaa".to_string(), r.clone())]);
        assert!(off.drafts.is_empty());
        let on = plan_rows(&solana_settings_for_test(), &mut map, &[(10, "0xaa".to_string(), r)]);
        assert_eq!(on.drafts.len(), 1);
        assert!(on.drafts[0].message && on.drafts[0].is_out);
        assert_eq!(
            (on.drafts[0].origin_network, on.drafts[0].origin_address.as_str()),
            (0, ZERO_ADDRESS)
        );
        assert_eq!(
            on.drafts[0].rome_token.as_deref(),
            Some("0x00000000000000000000000000000000000000e5"),
            "ETH resolves through the configured WETH"
        );
    }

    /// A `BackwardLET` log body: previous deposit count, its root, new deposit count, its root.
    fn backward_let_data(prev: u128, new: u128) -> String {
        format!("0x{}{}{}{}", w_u(prev), w_u(0xaa), w_u(new), w_u(0xbb))
    }

    #[test]
    fn a_backward_let_decodes_from_the_bridge_only() {
        let data = backward_let_data(59, 58);
        let r = ok(vec![log(BRIDGE, BACKWARD_LET_TOPIC, data.clone())]);
        assert_eq!(
            extract_bridge_logs(&r, BRIDGE)[0].log,
            BridgeLog::BackwardLet {
                prev: "59".to_string(),
                new: "58".to_string(),
            }
        );
        let other = ok(vec![log(OTHER_EMITTER, BACKWARD_LET_TOPIC, data)]);
        assert!(extract_bridge_logs(&other, BRIDGE).is_empty());
        let three_words = ok(vec![log(
            BRIDGE,
            BACKWARD_LET_TOPIC,
            format!("0x{}{}{}", w_u(59), w_u(1), w_u(58)),
        )]);
        assert!(extract_bridge_logs(&three_words, BRIDGE).is_empty());
    }

    #[test]
    fn a_backward_let_is_planned_only_with_the_solana_side_on() {
        let r = ok(vec![log(BRIDGE, BACKWARD_LET_TOPIC, backward_let_data(59, 58))]);
        let mut map = TokenMap::new();
        let off = plan_rows(&settings_for_test(), &mut map, &[(10, "0xaa".to_string(), r.clone())]);
        assert!(off.rollbacks.is_empty());
        let on = plan_rows(&solana_settings_for_test(), &mut map, &[(10, "0xaa".to_string(), r)]);
        assert_eq!(
            on.rollbacks,
            vec![("58".to_string(), "59".to_string(), 10, "0xaa".to_string())]
        );
        let fwd = ok(vec![log(BRIDGE, FORWARD_LET_TOPIC, format!("0x{}", w_u(1)))]);
        let on = plan_rows(&solana_settings_for_test(), &mut map, &[(11, "0xab".to_string(), fwd)]);
        assert_eq!((on.forwards, on.drafts.len(), on.rollbacks.len()), (1, 0, 0));
    }

    #[test]
    fn a_bridge_event_from_another_emitter_writes_nothing() {
        let data = bridge_event_data(0, 74, ORIGIN, 1, USER, 1_500_000, 42);
        let claim = claim_data(&w_u(7), 0, ORIGIN, USER, 5);
        let r = ok(vec![
            log(OTHER_EMITTER, BRIDGE_EVENT_TOPIC, data),
            log(OTHER_EMITTER, CLAIM_EVENT_TOPIC, claim),
            log(
                OTHER_EMITTER,
                NEW_WRAPPED_TOKEN_TOPIC,
                format!("0x{}{}{}", w_u(1), w_a(ORIGIN), w_a(TOKEN)),
            ),
        ]);
        assert!(extract_bridge_logs(&r, BRIDGE).is_empty());
        // The emitter match is case-insensitive for the real bridge.
        let data = bridge_event_data(0, 74, ORIGIN, 1, USER, 1, 1);
        let upper = BRIDGE.to_uppercase().replace("0X", "0x");
        assert_eq!(
            extract_bridge_logs(&ok(vec![log(&upper, BRIDGE_EVENT_TOPIC, data)]), BRIDGE).len(),
            1
        );
        // And a plan over such a tx stores no transfer and no token.
        let s = settings_for_test();
        let mut map = TokenMap::new();
        let plan = plan_rows(&s, &mut map, &[(10, "0xaa".to_string(), r)]);
        assert!(plan.drafts.is_empty() && plan.tokens.is_empty() && map.is_empty());
    }

    #[test]
    fn a_failed_tx_is_ignored() {
        let data = bridge_event_data(0, 74, ORIGIN, 1, USER, 1, 1);
        let r = json!({
            "exit_reason": { "code": 2, "reason": "Revert(0x)" },
            "logs": [log(BRIDGE, BRIDGE_EVENT_TOPIC, data)],
        });
        assert!(extract_bridge_logs(&r, BRIDGE).is_empty());
        let no_exit = json!({ "logs": [log(BRIDGE, BRIDGE_EVENT_TOPIC, bridge_event_data(0, 74, ORIGIN, 1, USER, 1, 1))] });
        assert!(extract_bridge_logs(&no_exit, BRIDGE).is_empty());
    }

    #[test]
    fn a_claim_event_decodes_with_the_source_network_from_global_index() {
        // rollup index 2 -> network 3
        let gi = format!("{:064x}", (2u128 << 32) | 11);
        let r = ok(vec![log(
            BRIDGE,
            CLAIM_EVENT_TOPIC,
            claim_data(
                &gi,
                0,
                "0x0000000000000000000000000000000000000000",
                USER,
                123,
            ),
        )]);
        let got = extract_bridge_logs(&r, BRIDGE);
        assert_eq!(
            got[0].log,
            BridgeLog::In {
                global_index: ((2u128 << 32) | 11).to_string(),
                source_network: 3,
                origin_network: 0,
                origin_address: ZERO_ADDRESS.to_string(),
                destination_address: USER.to_string(),
                amount: "123".to_string(),
            }
        );
        // mainnet flag: network 0
        let gi = format!("{:064x}", (1u128 << 64) | 5);
        let r = ok(vec![log(
            BRIDGE,
            CLAIM_EVENT_TOPIC,
            claim_data(&gi, 0, ORIGIN, USER, 1),
        )]);
        match &extract_bridge_logs(&r, BRIDGE)[0].log {
            BridgeLog::In { source_network, .. } => assert_eq!(*source_network, 0),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn token_mapping_events_decode() {
        let wrapped = log(
            BRIDGE,
            NEW_WRAPPED_TOKEN_TOPIC,
            format!(
                "0x{}{}{}{}{}",
                w_u(1),
                w_a(ORIGIN),
                w_a(TOKEN),
                w_u(0x80),
                w_u(0)
            ),
        );
        let sovereign = log(
            BRIDGE,
            SET_SOVEREIGN_TOKEN_TOPIC,
            format!("0x{}{}{}{}", w_u(1), w_a(ORIGIN), w_a(TOKEN), w_u(1)),
        );
        let got = extract_bridge_logs(&ok(vec![wrapped, sovereign]), BRIDGE);
        assert_eq!(got.len(), 2);
        assert_eq!(
            got[0].log,
            BridgeLog::Wrapped {
                origin_network: 1,
                origin_address: ORIGIN.to_string(),
                token: TOKEN.to_string()
            }
        );
        assert_eq!(got[1].log_index, 1);
        assert_eq!(
            got[1].log,
            BridgeLog::Sovereign {
                origin_network: 1,
                origin_address: ORIGIN.to_string(),
                token: TOKEN.to_string(),
                not_mintable: true
            }
        );
    }

    #[test]
    fn malformed_data_yields_nothing() {
        // short data, an address word with dirty high bytes, a uint32 word that overflows
        let short = ok(vec![log(BRIDGE, BRIDGE_EVENT_TOPIC, "0x1234".to_string())]);
        assert!(extract_bridge_logs(&short, BRIDGE).is_empty());
        let dirty_addr = format!(
            "0x{}{}{}{}{}{}{}{}",
            w_u(0),
            w_u(74),
            format!("{:0>64}", format!("ff{}", "0".repeat(40))),
            w_u(1),
            w_a(USER),
            w_u(1),
            w_u(0x100),
            w_u(1)
        );
        assert!(extract_bridge_logs(
            &ok(vec![log(BRIDGE, BRIDGE_EVENT_TOPIC, dirty_addr)]),
            BRIDGE
        )
        .is_empty());
        let big_net = bridge_event_data(0, 1u128 << 40, ORIGIN, 1, USER, 1, 1);
        assert!(
            extract_bridge_logs(&ok(vec![log(BRIDGE, BRIDGE_EVENT_TOPIC, big_net)]), BRIDGE)
                .is_empty()
        );
        let odd_hex = ok(vec![log(BRIDGE, BRIDGE_EVENT_TOPIC, "0xabc".to_string())]);
        assert!(extract_bridge_logs(&odd_hex, BRIDGE).is_empty());
        let no_topics = ok(vec![json!({ "address": BRIDGE, "data": "0x" })]);
        assert!(extract_bridge_logs(&no_topics, BRIDGE).is_empty());
    }

    #[test]
    fn the_amount_keeps_all_256_bits() {
        let max = "f".repeat(64);
        let data = format!(
            "0x{}{}{}{}{}{}{}{}{}",
            w_u(0),
            w_u(74),
            w_a(ORIGIN),
            w_u(1),
            w_a(USER),
            max,
            w_u(0x100),
            w_u(1),
            w_u(0)
        );
        match &extract_bridge_logs(&ok(vec![log(BRIDGE, BRIDGE_EVENT_TOPIC, data)]), BRIDGE)[0].log
        {
            BridgeLog::Out { amount, .. } => assert_eq!(
                amount,
                "115792089237316195423570985008687907853269984665640564039457584007913129639935"
            ),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn tokens_resolve_by_map_then_eth_then_own_origin() {
        let s = settings_for_test();
        let mut map = TokenMap::new();
        // a foreign token with no mapping resolves to unknown
        assert_eq!(resolve_token(&s, &map, 0, 1, ORIGIN), (None, None));
        // mapped: the map wins and writes nothing new
        map.insert((1, ORIGIN.to_string()), TOKEN.to_string());
        assert_eq!(
            resolve_token(&s, &map, 0, 1, ORIGIN),
            (Some(TOKEN.to_string()), None)
        );
        // ETH: the zero address is the configured WETH token
        let (t, row) = resolve_token(&s, &map, 0, 0, ZERO_ADDRESS);
        assert_eq!(t.as_deref(), s.weth_token.as_deref());
        assert_eq!(row.unwrap().kind, "wrapped");
        // a Rome-origin token maps to itself
        let (t, row) = resolve_token(&s, &map, 0, 74, ORIGIN);
        assert_eq!(t.as_deref(), Some(ORIGIN));
        assert_eq!(row.unwrap().kind, "rome");
        // no WETH configured: ETH is unmapped
        let mut s2 = s.clone();
        s2.weth_token = None;
        assert_eq!(resolve_token(&s2, &map, 0, 0, ZERO_ADDRESS), (None, None));
    }

    fn transfer_log(token: &str, from: &str, to: &str, amount: u128) -> serde_json::Value {
        json!({
            "address": token,
            "topics": [
                "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
                format!("0x{}", w_a(from)),
                format!("0x{}", w_a(to)),
            ],
            "data": format!("0x{}", w_u(amount)),
        })
    }

    #[test]
    fn outbound_user_is_the_sender_unless_the_sender_is_a_relayer() {
        let s = settings_for_test();
        // direct send: the sender
        assert_eq!(out_user(Some(USER), &s.relayers).as_deref(), Some(USER));
        let upper = USER.to_uppercase().replace("0X", "0x");
        assert_eq!(
            out_user(Some(upper.as_str()), &s.relayers).as_deref(),
            Some(USER)
        );
        // a relayer is never counted as the user
        assert_eq!(out_user(Some(RELAYER), &s.relayers), None);
        // unknown sender
        assert_eq!(out_user(None, &s.relayers), None);
    }

    #[test]
    fn an_outbound_draft_carries_no_user_of_its_own() {
        let s = settings_for_test();
        let data = bridge_event_data(0, 74, TOKEN, 1, USER, 500, 9);
        // the bridge pulls the token from msg.sender, so a Transfer in the tx names the sender
        // (or the relay contract), never the end user: nothing is read from it
        let r = ok(vec![
            transfer_log(TOKEN, USER, BRIDGE, 500),
            log(BRIDGE, BRIDGE_EVENT_TOPIC, data),
        ]);
        let mut map = TokenMap::new();
        let plan = plan_rows(&s, &mut map, &[(10, "0xaa".to_string(), r)]);
        assert_eq!(plan.drafts.len(), 1);
        assert_eq!(plan.drafts[0].user, None);
    }

    #[test]
    fn a_batch_resolves_a_transfer_through_a_mapping_met_earlier() {
        let s = settings_for_test();
        let mapping = ok(vec![log(
            BRIDGE,
            NEW_WRAPPED_TOKEN_TOPIC,
            format!(
                "0x{}{}{}{}{}",
                w_u(1),
                w_a(ORIGIN),
                w_a(TOKEN),
                w_u(0x80),
                w_u(0)
            ),
        )]);
        let gi = format!("{:064x}", 3u128);
        let claim = ok(vec![log(
            BRIDGE,
            CLAIM_EVENT_TOPIC,
            claim_data(&gi, 1, ORIGIN, USER, 10),
        )]);
        let mut map = TokenMap::new();
        let plan = plan_rows(
            &s,
            &mut map,
            &[
                (10, "0xa1".to_string(), mapping),
                (11, "0xa2".to_string(), claim),
            ],
        );
        assert_eq!(plan.tokens.len(), 1);
        assert_eq!(plan.drafts.len(), 1);
        assert_eq!(plan.drafts[0].rome_token.as_deref(), Some(TOKEN));
        assert_eq!(plan.drafts[0].network_id, 1, "rollup index 0 -> network 1");
        assert_eq!(
            plan.drafts[0].user.as_deref(),
            Some(USER),
            "inbound = the claim recipient"
        );
        assert_eq!(
            map.get(&(1, ORIGIN.to_string())).map(String::as_str),
            Some(TOKEN)
        );
    }

    fn weth_log(token: &str, not_mintable: bool) -> serde_json::Value {
        log(
            BRIDGE,
            SET_SOVEREIGN_WETH_TOPIC,
            format!("0x{}{}", w_a(token), w_u(not_mintable as u128)),
        )
    }

    fn sovereign_log(origin: &str, token: &str) -> serde_json::Value {
        log(
            BRIDGE,
            SET_SOVEREIGN_TOKEN_TOPIC,
            format!("0x{}{}{}{}", w_u(1), w_a(origin), w_a(token), w_u(0)),
        )
    }

    #[test]
    fn weth_and_legacy_removal_events_decode() {
        let removed = log(BRIDGE, REMOVE_LEGACY_TOPIC, format!("0x{}", w_a(TOKEN)));
        let got = extract_bridge_logs(&ok(vec![weth_log(TOKEN, true), removed]), BRIDGE);
        assert_eq!(
            got[0].log,
            BridgeLog::Weth {
                token: TOKEN.to_string(),
                not_mintable: true
            }
        );
        assert_eq!(
            got[1].log,
            BridgeLog::LegacyRemoved {
                address: TOKEN.to_string()
            }
        );
        // short data decodes to nothing
        let short = log(
            BRIDGE,
            SET_SOVEREIGN_WETH_TOPIC,
            format!("0x{}", w_a(TOKEN)),
        );
        assert!(extract_bridge_logs(&ok(vec![short]), BRIDGE).is_empty());
    }

    #[test]
    fn a_re_point_keeps_the_origin_on_its_latest_token_and_lists_every_form() {
        let s = settings_for_test();
        let mut map = TokenMap::new();
        let t1 = "0x00000000000000000000000000000000000000a9";
        let t2 = "0x00000000000000000000000000000000000000b9";
        let plan = plan_rows(
            &s,
            &mut map,
            &[
                (10, "0xa1".to_string(), ok(vec![sovereign_log(ORIGIN, t1)])),
                (20, "0xa2".to_string(), ok(vec![sovereign_log(ORIGIN, t2)])),
            ],
        );
        assert_eq!(plan.tokens.len(), 2);
        assert_eq!(plan.tokens[0].slot, 10);
        assert_eq!(plan.tokens[1].slot, 20);
        assert_eq!(
            map.get(&(1, ORIGIN.to_string())).map(String::as_str),
            Some(t2)
        );
    }

    #[test]
    fn a_claim_before_its_new_wrapped_token_in_the_same_tx_gets_that_token() {
        let s = settings_for_test();
        let gi = format!("{:064x}", 3u128);
        let r = ok(vec![
            log(
                BRIDGE,
                CLAIM_EVENT_TOPIC,
                claim_data(&gi, 1, ORIGIN, USER, 10),
            ),
            log(
                BRIDGE,
                NEW_WRAPPED_TOKEN_TOPIC,
                format!(
                    "0x{}{}{}{}{}",
                    w_u(1),
                    w_a(ORIGIN),
                    w_a(TOKEN),
                    w_u(0x80),
                    w_u(0)
                ),
            ),
        ]);
        let mut map = TokenMap::new();
        let plan = plan_rows(&s, &mut map, &[(10, "0xaa".to_string(), r)]);
        assert_eq!(plan.drafts.len(), 1);
        assert_eq!(plan.drafts[0].rome_token.as_deref(), Some(TOKEN));
    }

    #[test]
    fn a_weth_re_point_moves_eth_off_the_configured_token() {
        let s = settings_for_test();
        let mut map = TokenMap::new();
        let new_weth = "0x00000000000000000000000000000000000000f7";
        let claim = |n: u128| {
            ok(vec![log(
                BRIDGE,
                CLAIM_EVENT_TOPIC,
                claim_data(
                    &format!("{:064x}", (1u128 << 64) | n),
                    0,
                    ZERO_ADDRESS,
                    USER,
                    5,
                ),
            )])
        };
        let plan = plan_rows(
            &s,
            &mut map,
            &[
                (10, "0xa1".to_string(), claim(1)),
                (11, "0xa2".to_string(), ok(vec![weth_log(new_weth, false)])),
                (12, "0xa3".to_string(), claim(2)),
            ],
        );
        assert_eq!(
            plan.drafts[0].rome_token, s.weth_token,
            "before the first WETH event"
        );
        assert_eq!(plan.drafts[1].rome_token.as_deref(), Some(new_weth));
        let eth = plan
            .tokens
            .iter()
            .find(|t| t.rome_token == new_weth)
            .unwrap();
        assert_eq!(
            (eth.origin_network, eth.origin_address.as_str()),
            (0, ZERO_ADDRESS)
        );
    }

    #[test]
    fn a_removed_form_is_planned_for_removal() {
        let s = settings_for_test();
        let mut map = TokenMap::new();
        let r = ok(vec![log(
            BRIDGE,
            REMOVE_LEGACY_TOPIC,
            format!("0x{}", w_a(TOKEN)),
        )]);
        let plan = plan_rows(&s, &mut map, &[(33, "0xa1".to_string(), r)]);
        assert_eq!(plan.removed, vec![(TOKEN.to_string(), 33)]);
    }

    #[test]
    fn an_adapter_holds_circulating_times_scale() {
        assert_eq!(
            adapter_held("2750000000", "1000000000").as_deref(),
            Some("2750000000000000000")
        );
        assert_eq!(adapter_held("0", "7").as_deref(), Some("0"));
        assert_eq!(adapter_held("x", "7"), None);
        let max = U256::MAX.to_string();
        assert_eq!(adapter_held(&max, "2"), None, "overflow is a failed read");
    }

    #[test]
    fn a_wrapper_address_is_read_from_the_result_word() {
        assert_eq!(
            parse_address_result(&format!("0x{}", w_a(TOKEN))).as_deref(),
            Some(TOKEN)
        );
        assert_eq!(parse_address_result(&format!("0x{}", w_u(0))), None);
        assert_eq!(parse_address_result("0x"), None);
    }

    #[test]
    fn held_reads_use_balance_for_locked_tokens_and_supply_for_wrapped_ones() {
        assert_eq!(held_kind("rome", false), "held");
        assert_eq!(held_kind("sovereign", true), "held");
        assert_eq!(held_kind("sovereign", false), "wrapped_supply");
        assert_eq!(held_kind("wrapped", false), "wrapped_supply");
        assert_eq!(
            held_calldata("held", BRIDGE),
            format!(
                "0x70a08231{:0>64}",
                "5366000000000000000000000000000000d061af"
            )
        );
        assert_eq!(held_calldata("wrapped_supply", BRIDGE), "0x18160ddd");
        assert_eq!(
            parse_uint256_result(
                "0x00000000000000000000000000000000000000000000000000000000000f4240"
            )
            .as_deref(),
            Some("1000000")
        );
        assert_eq!(parse_uint256_result("0x"), None);
        assert_eq!(parse_uint256_result(&format!("0x{}", "f".repeat(65))), None);
    }

    #[test]
    fn a_token_failing_three_times_is_retried_only_every_m_polls() {
        let mut b = HeldBackoff::new(3, 6);
        // the first three failures: read every poll, not backed off
        for _ in 0..3 {
            assert!(b.should_read("t"));
            assert!(!b.is_backed_off("t"));
            b.record_failure("t");
        }
        assert!(b.is_backed_off("t"));
        // then 5 skipped polls, the 6th is a retry
        for _ in 0..5 {
            assert!(!b.should_read("t"));
        }
        assert!(b.should_read("t"));
        // the retry fails: another full wait
        b.record_failure("t");
        for _ in 0..5 {
            assert!(!b.should_read("t"));
        }
        assert!(b.should_read("t"));
        // a success clears the backoff at once
        b.record_success("t");
        assert!(!b.is_backed_off("t"));
        assert!(b.should_read("t"));
        // and the count starts over: two failures are not enough
        b.record_failure("t");
        b.record_failure("t");
        assert!(!b.is_backed_off("t"));
    }

    #[test]
    fn a_backed_off_token_does_not_slow_the_others() {
        let mut b = HeldBackoff::new(3, 4);
        for _ in 0..3 {
            b.record_failure("bad");
        }
        for _ in 0..3 {
            assert!(!b.should_read("bad"));
            assert!(b.should_read("good"));
        }
        assert!(b.should_read("bad"));
        // a success in between breaks a streak
        let mut b = HeldBackoff::new(3, 4);
        b.record_failure("x");
        b.record_failure("x");
        b.record_success("x");
        b.record_failure("x");
        assert!(!b.is_backed_off("x"));
    }

    #[test]
    fn unmapped_tokens_are_forgotten_and_the_interval_is_hourly() {
        let mut b = HeldBackoff::new(1, 3);
        b.record_failure("gone");
        b.record_failure("kept");
        b.retain(&HashSet::from(["kept"]));
        assert!(!b.is_backed_off("gone"));
        assert!(b.is_backed_off("kept"));
        // 600 s polls: retry every 6th poll; 1 h polls: every poll; 7 s polls: 515 polls
        assert_eq!(
            HeldBackoff::for_interval(Duration::from_secs(600)).retry_every,
            6
        );
        assert_eq!(
            HeldBackoff::for_interval(Duration::from_secs(3600)).retry_every,
            1
        );
        assert_eq!(
            HeldBackoff::for_interval(Duration::from_secs(7)).retry_every,
            515
        );
        assert_eq!(
            HeldBackoff::for_interval(Duration::from_secs(0)).retry_every,
            3600
        );
    }

    #[tokio::test]
    async fn switch_off_spawns_nothing() {
        let base = r#"
            chain_id = 200010
            db_url = "postgres://localhost/db"
            rome_evm_program_id = "RPTWwELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf"
        "#;
        let table = r#"
            [solgate]
            bridge_address = "0x5366000000000000000000000000000000d061af"
            network_id = 74
        "#;
        // off, with and without the table: no settings, so spawn() starts no task
        let cfg: ViaEnrichConfig = toml::from_str(base).unwrap();
        assert!(settings(&cfg).is_none());
        let cfg: ViaEnrichConfig = toml::from_str(&format!("{base}\n{table}")).unwrap();
        assert!(settings(&cfg).is_none());
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/none")
            .unwrap();
        assert!(spawn(&pool, &cfg).is_none());
        // on: the settings carry the config, lowercased
        let on = format!("{base}\n{table}\n[features]\nsolgate_stats = true\n").replace(
            "0x5366000000000000000000000000000000d061af",
            "0x5366000000000000000000000000000000D061AF",
        );
        let cfg: ViaEnrichConfig = toml::from_str(&on).unwrap();
        let s = settings(&cfg).expect("on");
        assert_eq!(
            (s.bridge.as_str(), s.network_id, s.start_block),
            (BRIDGE, 74, 0)
        );
        assert_eq!(s.held_poll, Duration::from_secs(600));
    }

    // ─── Solana side ─────────────────────────────────────────────────────────

    const FACTORY: &str = "0x00000000000000000000000000000000000fac70";
    const OLD_FACTORY: &str = "0x00000000000000000000000000000000000fac71";
    const BOOK: &str = "0x0000000000000000000000000000000000000b00";
    const OLD_BOOK: &str = "0x0000000000000000000000000000000000000b01";
    const ADAPTER: &str = "0x00000000000000000000000000000000000ada01";
    const WRAPPER: &str = "0x00000000000000000000000000000000000a0b01";
    /// `So111…112` (wrapped SOL) and its 32 bytes.
    const SOL_MINT: &str = "So11111111111111111111111111111111111111112";
    const SOL_MINT_HEX: &str = "069b8857feab8184fb687f634618c035dac439dc1aeb3b5598a0f00000000001";

    fn solana() -> SolanaSettings {
        SolanaSettings {
            factories: [FACTORY.to_string(), OLD_FACTORY.to_string()].into_iter().collect(),
            books: vec![BOOK.to_string(), OLD_BOOK.to_string()],
        }
    }

    fn solana_settings_for_test() -> Settings {
        Settings {
            solana: Some(solana()),
            ..settings_for_test()
        }
    }

    fn log_topics(emitter: &str, topics: Vec<String>, data: String) -> serde_json::Value {
        json!({ "address": emitter, "topics": topics, "data": data })
    }

    fn set_up_log(emitter: &str, net: u128, origin: &str, adapter: &str, wrapper: &str) -> serde_json::Value {
        log_topics(
            emitter,
            vec![SET_UP_TOPIC.to_string(), format!("0x{}", w_u(net)), format!("0x{}", w_a(origin))],
            format!("0x{}{}", w_a(adapter), w_a(wrapper)),
        )
    }

    fn evm_born_log(emitter: &str, mint_hex: &str, key: &str) -> serde_json::Value {
        log_topics(
            emitter,
            vec![EVM_BORN_MINT_TOPIC.to_string(), format!("0x{mint_hex}"), key.to_string()],
            "0x".to_string(),
        )
    }

    fn recorded_log(emitter: &str, mint_hex: &str, wrapper: &str, cls: u128) -> serde_json::Value {
        log_topics(
            emitter,
            vec![MINT_RECORDED_TOPIC.to_string(), format!("0x{mint_hex}"), format!("0x{}", w_a(wrapper))],
            format!("0x{}{}", w_u(cls), w_u(0)),
        )
    }

    #[test]
    fn solana_topics_and_selectors_match_the_signatures() {
        use sha3::{Digest, Keccak256};
        for (sig, topic) in [
            ("SetUp(uint32,address,address,address)", SET_UP_TOPIC),
            ("EvmBornMint(bytes32,bytes32)", EVM_BORN_MINT_TOPIC),
            ("MintRecorded(bytes32,address,uint8,uint32)", MINT_RECORDED_TOPIC),
        ] {
            let h = Keccak256::digest(sig.as_bytes());
            let hex: String = h.iter().map(|b| format!("{b:02x}")).collect();
            assert_eq!(format!("0x{hex}"), topic, "{sig}");
        }
        for (sig, sel) in [
            ("copiedOut(bytes32)", SEL_COPIED_OUT),
            ("openCanonical(bytes32)", SEL_OPEN_CANONICAL),
            ("mintBlocked(bytes32)", SEL_MINT_BLOCKED),
        ] {
            let h = Keccak256::digest(sig.as_bytes());
            let hex: String = h[..4].iter().map(|b| format!("{b:02x}")).collect();
            assert_eq!(format!("0x{hex}"), sel, "{sig}");
        }
    }

    #[test]
    fn the_origin_key_and_the_mint_bytes_are_computed_as_the_book_does() {
        // keccak256(abi.encodePacked(uint32(1), address(0xd4))), from `cast keccak`.
        assert_eq!(
            origin_key(1, ORIGIN).as_deref(),
            Some("0xeb6c152cd7eeb6030f3242567db5d05bbb5c444ad5c6edd5e8e6f2bbc9763358")
        );
        assert_eq!(origin_key(-1, ORIGIN), None);
        assert_eq!(origin_key(1, "0x12"), None);
        assert_eq!(mint_bytes32(SOL_MINT), Some(format!("0x{SOL_MINT_HEX}")));
        assert_eq!(mint_bytes32("1111"), None);
    }

    #[test]
    fn the_three_mint_events_decode_from_their_topics_and_only_from_their_emitters() {
        let sol = solana();
        let key = origin_key(1, ORIGIN).unwrap();
        let r = ok(vec![
            set_up_log(FACTORY, 1, ORIGIN, ADAPTER, WRAPPER),
            evm_born_log(BOOK, SOL_MINT_HEX, &key),
            recorded_log(BOOK, SOL_MINT_HEX, WRAPPER, 0),
        ]);
        let got = extract_logs(&r, BRIDGE, Some(&sol));
        assert_eq!(
            got.iter().map(|l| l.log.clone()).collect::<Vec<_>>(),
            vec![
                BridgeLog::SetUp {
                    emitter: FACTORY.to_string(),
                    origin_network: 1,
                    origin_address: ORIGIN.to_string(),
                    adapter: ADAPTER.to_string(),
                    wrapper: WRAPPER.to_string(),
                },
                BridgeLog::EvmBornMint {
                    emitter: BOOK.to_string(),
                    mint: SOL_MINT.to_string(),
                    origin_key: key.clone(),
                },
                BridgeLog::MintRecorded {
                    emitter: BOOK.to_string(),
                    mint: SOL_MINT.to_string(),
                    wrapper: WRAPPER.to_string(),
                    cls: 0,
                },
            ]
        );
        // With the Solana side off, none of them decodes.
        assert!(extract_bridge_logs(&r, BRIDGE).is_empty());
        // A look-alike emitter writes nothing; a factory cannot speak for the book and the other way.
        let other = ok(vec![
            set_up_log(OTHER_EMITTER, 1, ORIGIN, ADAPTER, WRAPPER),
            evm_born_log(OTHER_EMITTER, SOL_MINT_HEX, &key),
            recorded_log(OTHER_EMITTER, SOL_MINT_HEX, WRAPPER, 0),
            set_up_log(BOOK, 1, ORIGIN, ADAPTER, WRAPPER),
            evm_born_log(FACTORY, SOL_MINT_HEX, &key),
            recorded_log(FACTORY, SOL_MINT_HEX, WRAPPER, 0),
        ]);
        assert!(extract_logs(&other, BRIDGE, Some(&sol)).is_empty());
        // A failed tx is ignored and a short topic list does not decode.
        let failed = json!({
            "exit_reason": { "code": 2, "reason": "Revert(0x)" },
            "logs": [set_up_log(FACTORY, 1, ORIGIN, ADAPTER, WRAPPER)],
        });
        assert!(extract_logs(&failed, BRIDGE, Some(&sol)).is_empty());
        let short = ok(vec![log_topics(FACTORY, vec![SET_UP_TOPIC.to_string()], format!("0x{}{}", w_a(ADAPTER), w_a(WRAPPER)))]);
        assert!(extract_logs(&short, BRIDGE, Some(&sol)).is_empty());
        // The bridge's own events still decode alongside.
        let data = bridge_event_data(0, 74, ORIGIN, 1, USER, 5, 1);
        let mixed = ok(vec![log(BRIDGE, BRIDGE_EVENT_TOPIC, data), set_up_log(FACTORY, 1, ORIGIN, ADAPTER, WRAPPER)]);
        assert_eq!(extract_logs(&mixed, BRIDGE, Some(&sol)).len(), 2);
    }

    #[test]
    fn a_set_up_takes_its_mint_from_the_matching_evm_born_mint_of_the_same_tx() {
        let s = solana_settings_for_test();
        let key = origin_key(1, ORIGIN).unwrap();
        let other_key = origin_key(1, TOKEN).unwrap();
        let mut map = TokenMap::new();
        let rows = [
            (
                10,
                "0xaa".to_string(),
                ok(vec![
                    set_up_log(FACTORY, 1, ORIGIN, ADAPTER, WRAPPER),
                    evm_born_log(BOOK, SOL_MINT_HEX, &key),
                ]),
            ),
            // No EvmBornMint for this key: the mint stays unknown.
            (
                11,
                "0xbb".to_string(),
                ok(vec![
                    set_up_log(OLD_FACTORY, 1, TOKEN, ADAPTER, WRAPPER),
                    evm_born_log(BOOK, SOL_MINT_HEX, &key),
                ]),
            ),
            // A mint recorded in another tx does not pair either.
            (12, "0xcc".to_string(), ok(vec![evm_born_log(BOOK, SOL_MINT_HEX, &other_key)])),
        ];
        let plan = plan_rows(&s, &mut map, &rows);
        assert_eq!(plan.mints.len(), 2);
        assert_eq!(plan.mints[0].mint.as_deref(), Some(SOL_MINT));
        assert_eq!(
            (plan.mints[0].born, plan.mints[0].added_event, plan.mints[0].added_by.as_str()),
            ("evm", "SetUp", FACTORY)
        );
        assert_eq!(plan.mints[0].origin_address.as_deref(), Some(ORIGIN));
        assert_eq!(plan.mints[0].adapter.as_deref(), Some(ADAPTER));
        assert_eq!(plan.mints[0].erc20, WRAPPER);
        assert_eq!(plan.mints[1].mint, None);
        assert_eq!(plan.mints[1].added_by, OLD_FACTORY);
        // The mint events leave no token map entry and no transfer.
        assert!(plan.tokens.is_empty() && plan.drafts.is_empty() && map.is_empty());
    }

    #[test]
    fn only_a_copied_out_record_makes_a_solana_born_row() {
        let s = solana_settings_for_test();
        let mut map = TokenMap::new();
        let rows = [
            (10, "0xaa".to_string(), ok(vec![recorded_log(BOOK, SOL_MINT_HEX, WRAPPER, 0)])),
            (11, "0xbb".to_string(), ok(vec![recorded_log(BOOK, SOL_MINT_HEX, WRAPPER, 1)])),
            (12, "0xcc".to_string(), ok(vec![recorded_log(OLD_BOOK, SOL_MINT_HEX, WRAPPER, 0)])),
        ];
        let plan = plan_rows(&s, &mut map, &rows);
        assert_eq!(plan.mints.len(), 2, "class 1 writes nothing");
        assert_eq!(
            (plan.mints[0].born, plan.mints[0].added_by.as_str(), plan.mints[0].slot),
            ("solana", BOOK, 10)
        );
        assert_eq!(plan.mints[0].mint.as_deref(), Some(SOL_MINT));
        assert_eq!(plan.mints[1].added_by, OLD_BOOK, "each book keeps its own record");
        // With the Solana side off, the same rows plan nothing.
        let plan = plan_rows(&settings_for_test(), &mut TokenMap::new(), &rows);
        assert!(plan.mints.is_empty());
    }

    #[test]
    fn a_solana_wallet_comes_from_a_non_ecdsa_origination_with_a_signer() {
        assert_eq!(solana_wallet_of(Some("solana"), Some("9wJG")).as_deref(), Some("9wJG"));
        assert_eq!(solana_wallet_of(Some("ecdsa"), Some("9wJG")), None);
        assert_eq!(solana_wallet_of(Some("ECDSA"), Some("9wJG")), None);
        assert_eq!(solana_wallet_of(Some("solana"), None), None);
        assert_eq!(solana_wallet_of(Some("solana"), Some("")), None);
        assert_eq!(solana_wallet_of(None, Some("9wJG")), None);
    }

    #[test]
    fn a_book_answer_is_a_value_a_revert_or_a_failed_read() {
        assert_eq!(
            classify_book_answer(&json!({"result": "0x01"})),
            BookRead::Value("0x01".to_string())
        );
        assert_eq!(
            classify_book_answer(&json!({"error": {"code": 3, "message": "execution reverted"}})),
            BookRead::Reverted
        );
        assert_eq!(
            classify_book_answer(&json!({"error": {"code": -32000, "message": "Execution Reverted: route closed"}})),
            BookRead::Reverted
        );
        // Another error is not an answer.
        assert_eq!(
            classify_book_answer(&json!({"error": {"code": -32603, "message": "timeout"}})),
            BookRead::Failed
        );
        assert_eq!(classify_book_answer(&json!({})), BookRead::Failed);
    }

    #[tokio::test]
    async fn the_solana_switch_reads_the_lists_lowercased_and_never_without_them() {
        let base = r#"
            chain_id = 200010
            db_url = "postgres://localhost/db"
            rome_evm_program_id = "RPTWwELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf"
            [solgate]
            bridge_address = "0x5366000000000000000000000000000000d061af"
            network_id = 74
            factories = ["0x00000000000000000000000000000000000FAC70"]
            asset_books = ["0x0000000000000000000000000000000000000B00", "0x0000000000000000000000000000000000000B01"]
        "#;
        // solgate_stats on, solgate_solana off: the worker as before.
        let cfg: ViaEnrichConfig =
            toml::from_str(&format!("{base}\n[features]\nsolgate_stats = true\n")).unwrap();
        assert!(settings(&cfg).expect("on").solana.is_none());
        let cfg: ViaEnrichConfig =
            toml::from_str(&format!("{base}\n[features]\nsolgate_stats = true\nsolgate_solana = true\n"))
                .unwrap();
        let sol = settings(&cfg).expect("on").solana.expect("solana on");
        assert_eq!(sol.current_book(), BOOK, "the first book is the current one");
        assert_eq!(sol.books.len(), 2);
        assert!(sol.factories.contains(FACTORY));
    }
}

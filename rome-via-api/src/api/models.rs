/// Response DTOs for the rome-via-api REST endpoints.
///
/// All responses are camelCase JSON (via `#[serde(rename_all = "camelCase")]`).
///
/// # BigInt encoding
/// Per SPEC §Conformance: Wei values, large amounts, gas figures are string-encoded.
/// Block numbers (u64 ≤ 2^53) are returned as JSON numbers since they are JS-safe
/// and the UI uses them directly as numbers. This is a documented deviation from strict
/// "all bigints as strings" conformance rule.
///
/// # Timestamps
/// Returned as ISO-8601 UTC strings. The UI computes "ago" client-side via `format.ts`.
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// A single Ethereum block as returned by GET /api/v1/blocks/:number.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct Block {
    /// EVM block number (JS-safe u64, returned as JSON number).
    pub number: i64,

    /// Solana slot number containing this block.
    pub slot: i64,

    /// Index of this block within the slot (multi-block slots).
    pub slot_block_idx: i32,

    /// Block hash (0x-prefixed hex).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hash: Option<String>,

    /// Parent block hash (0x-prefixed hex).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_hash: Option<String>,

    /// Number of transactions in this block.
    pub tx_count: i64,

    /// Total gas used (string-encoded bigint).
    pub gas_used: String,

    /// Sum of per-tx `gas` (gas-limit) for every tx in this block, as a
    /// decimal string. Useful as a denominator alongside `gas_used` to show
    /// "block utilization of requested ceilings" — much more meaningful for
    /// Rome than `gas_used / chain-block-ceiling` (the latter is 48e12 on
    /// Marcus, so the bar is always near-zero). Null when the block has no
    /// indexed txs (e.g. empty block, or txs not yet mirrored).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gas_limit_sum: Option<String>,

    /// Per-block tx-type counts (Rhea / Remus / Romulus), sourced from
    /// `cross_chain_correlations.rome_tx_type` aggregated by `block_number`.
    /// Lets the explorer render a real distribution instead of fabricating
    /// a 70/20/10 split. Counts can lag tx_count slightly if the cross-chain
    /// classifier hasn't caught up to the latest block — in that case
    /// rhea+remus+romulus < tx_count.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub type_counts: Option<TypeCounts>,

    /// Fee recipient (gas-fee receiver) for this block — 0x-prefixed hex.
    /// Sourced from `rome_via.eth_block.gas_recipient`, populated by Hercules
    /// from per-tx `gas_report.gas_recipient` and projected to a flat column
    /// at the block level (one block per recipient run by construction).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gas_recipient: Option<String>,

    /// Block timestamp (ISO-8601 UTC).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
}

/// A single EVM transaction as returned by GET /api/v1/txs/:hash.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct Tx {
    /// Transaction hash (0x-prefixed hex).
    pub hash: String,

    /// Transaction status derived from evm_tx_result.status.
    /// - "success": result row present with success status
    /// - "failed": result row present with failure status
    /// - "pending": no result row yet
    pub status: TxStatus,

    /// Transaction type classification (depth-aware — see [`crate::api::models::TxType`]).
    /// Rhea = stayed within rome-evm + infra (a wrapper's inner SPL CPI fires at
    /// depth ≥ 2 under rome-evm and is therefore still Rhea, NOT a native leg);
    /// Romulus = a TOP-LEVEL (depth-1) native Solana instruction composed
    /// alongside the EVM RLP; Remus = cross-rollup (≥ 2 EVM chains, deferred).
    #[serde(rename = "type")]
    pub tx_type: TxType,

    /// Method selector (first 4 bytes of calldata as 0x-prefixed hex).
    /// Method name decoding is Phase 3. Empty string for plain transfers.
    pub method: String,

    /// Sender address (0x-prefixed hex).
    pub from: String,

    /// Recipient address (0x-prefixed hex). Null for contract creation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,

    /// Value transferred in Wei (string-encoded bigint).
    pub value: String,

    /// Gas consumed by this transaction (string-encoded bigint).
    /// Extracted from the `tx_result.gas_report.gas_value` JSONB.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gas_used: Option<String>,

    /// Effective gas price paid in Wei (string-encoded bigint).
    /// Extracted from the `tx_result.gas_report.gas_price` JSONB.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gas_price: Option<String>,

    /// Per-tx fee recipient (0x-prefixed hex). Same source as the block-level
    /// `gas_recipient` — extracted from `tx_result.gas_report.gas_recipient`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gas_recipient: Option<String>,

    /// Priority portion of the fee in lamports (string-encoded bigint), from the
    /// on-chain `PRIORITY_FEE` marker via `tx_result.gas_report.priority_fee`.
    /// `"0"` for pre-priority txs / when no priority was bid. Pairs with `base`
    /// to show the base-vs-priority split (`gas_used` remains the total).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub priority_fee: Option<String>,

    /// Base portion of the fee (string-encoded bigint) = `gas_used − priority_fee`.
    /// Derived here from the same gas_report so it stays consistent even on rows
    /// synced before the priority split shipped (no `base` key in their JSONB).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,

    /// Per-tx gas limit (the ceiling the sender chose when signing) as a
    /// decimal-string i64. Sourced from `evm_tx.gas_limit`. Used together
    /// with `gas_used` to show "X of Y gas (Z%)" on tx-detail.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gas_limit: Option<i64>,

    /// Wire-level transaction type byte: 0=legacy, 1=EIP-2930, 2=EIP-1559,
    /// 0x7E=126=op-stack DepositTransaction. Sourced from `evm_tx.tx_type_byte`.
    /// Lets clients distinguish contract-creation (null `to` + non-empty input)
    /// from a deposit (null `to` carrying tx_type_byte=0x7E in some cases, or
    /// recipient = depositor address in others).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tx_type_byte: Option<i16>,

    /// Block timestamp of the containing block (ISO-8601 UTC).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,

    /// Block number containing this transaction.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block_number: Option<i64>,

    /// Hook executions for this transaction (empty if no hooks fired).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub hook_executions: Vec<TxHookExecution>,

    /// EVM logs emitted during execution. Populated on detail endpoint only.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub logs: Vec<TxLog>,

    /// Count of EVM logs this tx emitted. Populated on list AND detail.
    /// Retained alongside `action_tags` as a raw event count (action tags
    /// dedup multiple Transfer logs into a single `token_transfer` tag, so
    /// `logs_count` and `action_tags.len()` are different units).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logs_count: Option<i32>,

    /// Server-classified action categories for this tx (e.g.
    /// `["cross_chain_call", "swap", "token_transfer"]`). Authoritative —
    /// computed from `to`, `method`, `tx_type_byte`, `cross_chain_type`,
    /// solana legs, and the logs in `tx_result.logs`. The frontend renders
    /// these as chips. See [`crate::classify`] for the taxonomy.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub action_tags: Vec<String>,

    /// Solana-side legs of this tx (empty for Rhea/Remus and pre-classification rows).
    /// Sourced from the same `cross_chain_correlations.solana_legs` JSONB used by
    /// the cross-chain endpoint — inlined here so the tx-detail page does not need
    /// a separate cross-chain lookup.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub solana_legs: Vec<SolanaLeg>,

    /// Transaction origination: "ecdsa" (signature-recovered) or "solana_unsigned"
    /// (Solana-native DoTxUnsigned — `from` is a synthetic address, authorized by `solanaSigner`).
    pub origination: String,

    /// Base58 Solana pubkey that authorized this tx. Present only for solana_unsigned txs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub solana_signer: Option<String>,

    /// Clean protocol/token label for the `to` contract (e.g. "Compound", "Aave V3",
    /// or a token symbol), resolved from `rome_via.contract_labels.display_label`.
    /// Null when the destination has no resolved label (or `to` is a plain EOA / null).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to_label: Option<String>,

    /// Optional secondary detail for the `to` contract label (e.g. "cwUSDC-9"),
    /// from `rome_via.contract_labels.display_label_detail`. Null when absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to_label_detail: Option<String>,

    /// Name of the Arena app that linked the `to` contract (deployer-signed), from
    /// `rome_via.contract_labels.app_name`. Present only with `[features] arena_app_names`
    /// on and an app name stored for `to`; absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to_app_name: Option<String>,

    /// Decoded ERC-20 token movements ("value moved") for this tx, one per
    /// `Transfer` log, ordered by `log_index`. Sourced from
    /// `rome_via.token_transfers` joined to `rome_via.token_metadata` for
    /// symbol/decimals. Populated on the **detail** endpoint only (like `logs`)
    /// — the list query leaves it empty so the key is omitted there.
    /// Lane-agnostic: keyed by (chain_id, tx_hash), identical for ecdsa and
    /// solana_unsigned origination.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub transfers: Vec<DecodedTransfer>,

    /// Base58 Solana signature of the transaction that SETTLED this EVM tx on
    /// Solana, from `rome_via.evm_tx_sol_tx` (populated for every tx by sync).
    /// This is the "which Solana tx settled this" link — distinct from
    /// `solana_legs` (composed native legs of a Romulus tx) and `solana_signer`
    /// (the authorizing signer of a solana_unsigned tx). Detail-endpoint only;
    /// null when the settlement mapping has not synced yet.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub solana_settlement_sig: Option<String>,

    /// base58 Solana program id this tx invoked via the CpiProgram precompile
    /// (the depth >= 2 inner program), from `cross_chain_correlations.cpi_program`.
    /// Detail-endpoint only; null when the tx isn't a (labeled) CPI.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpi_program: Option<String>,

    /// Registry-curated human label for `cpi_program` (e.g. "mangoV4"), resolved
    /// at index time from the projected program-label map — the Solana analogue
    /// of `to_label`. Null when the program isn't curated.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpi_program_label: Option<String>,

    /// Instruction name of the CPI (the program's Anchor "Instruction: <Name>"
    /// log), e.g. "PlaceOrder". Null when the program emits no such log.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpi_instruction: Option<String>,

    /// What happened inside the CPI: the inner-call tree and the token movements
    /// of the settling Solana tx, from `cross_chain_correlations.cpi_detail` with
    /// token symbols joined from `token_metadata`. Detail endpoint only, and
    /// present only with `[features] cpi_detail_enabled` on AND data stored for
    /// this tx (txs indexed before the switch have none); otherwise the key is
    /// absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpi_detail: Option<CpiDetail>,

    /// Contract address created by this tx, when it is a deployment (`to`
    /// absent). Never stored — derived on read from `from` + `nonce` via the
    /// standard CREATE formula, so it is retroactively correct for every
    /// existing row with no migration or backfill. Null for non-creation txs.
    #[serde(rename = "contractAddress", skip_serializing_if = "Option::is_none")]
    pub contract_address: Option<String>,

    /// Raw calldata length in bytes, from `evm_tx.input_len`. Lets the frontend's
    /// local classifier distinguish contract-creation from a gap row without a
    /// second round-trip. Null when unknown (unindexed / pre-column rows).
    #[serde(rename = "inputLen", skip_serializing_if = "Option::is_none")]
    pub input_len: Option<i32>,

    /// Revert cause for a failed tx (e.g. "Revert(0x…)" or a named error), from
    /// `tx_result.exit_reason.reason` via [`rome_via_classify::revert_reason`]. Detail-endpoint only.
    #[serde(rename = "revertReason", skip_serializing_if = "Option::is_none")]
    pub revert_reason: Option<String>,

    /// The sender's nonce for this tx, from `evm_tx.nonce`. Detail endpoint only, and present
    /// only with `[features] tx_nonce_position` on and a nonce stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nonce: Option<i64>,

    /// Position of the tx in its block, counted from 0 (Ethereum `transactionIndex`), from
    /// `eth_block_txs.tx_idx`. Detail endpoint only, and present only with
    /// `[features] tx_nonce_position` on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tx_index: Option<i32>,
}

/// A single decoded ERC-20 token movement on a transaction.
///
/// `amount_raw` is the on-chain integer (base units) as a decimal string.
/// `amount_display` is `amount_raw` shifted by `decimals` (a human-readable
/// decimal string), computed only when `decimals` is known — `None` otherwise
/// so the UI can fall back to the raw amount. Both are strings: token amounts
/// can exceed `u64`/`u128`, so the decimal shift is big-decimal math, never a
/// native-integer divide.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase")]
pub struct DecodedTransfer {
    /// ERC-20 token contract address (0x-prefixed hex).
    pub token_address: String,
    /// Token symbol from `token_metadata` (e.g. "wUSDC"). Null if unresolved.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    /// Token decimals from `token_metadata`. Null if the metadata worker has
    /// not filled it yet — in that case `amount_display` is also null.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decimals: Option<i16>,
    /// Sender of the tokens (0x-prefixed hex).
    pub from: String,
    /// Recipient of the tokens (0x-prefixed hex).
    pub to: String,
    /// Raw transferred amount in base units, as a decimal string.
    pub amount_raw: String,
    /// Human-readable amount (`amount_raw` / 10^decimals) as a decimal string.
    /// Null when `decimals` is unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amount_display: Option<String>,
}

/// Inner-call tree and token movements of the Solana tx that settled a CPI tx.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CpiDetail {
    /// Shape version of the stored detail (currently 1).
    pub version: u32,
    /// Base58 signature of the Solana tx the detail was read from.
    pub sol_signature: String,
    /// The depth-1 Solana instruction that holds the CPI target and everything it
    /// called, in invocation order. Nest by `depth` (1 = the Rome program's own
    /// instruction).
    pub calls: Vec<CpiCall>,
    /// Net change of every SPL token account whose balance moved in that tx.
    pub token_movements: Vec<CpiTokenMovement>,
    /// True when the call list or the movement list was cut at its cap.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

/// One call in the inner-call tree.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CpiCall {
    /// Solana CPI depth (1 = top-level instruction of the settling tx).
    pub depth: u32,
    /// Base58 program id.
    pub program: String,
    /// Registry program name (or SPL-Token / Token-2022 / ATA / System for the
    /// standard programs). Absent when the program is not named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Instruction name (the program's `Instruction:` log line, or the decoded
    /// SPL Token / System / ATA instruction). Absent when unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instruction: Option<String>,
}

/// Net balance change of one SPL token account over the settling Solana tx.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CpiTokenMovement {
    /// Base58 token account address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_account: Option<String>,
    /// Base58 owner of the token account.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    /// Base58 SPL mint.
    pub mint: String,
    /// Token symbol from `token_metadata` (by mint). Absent for a mint with no
    /// Rome wrapper.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    /// Mint decimals, from the Solana tx.
    pub decimals: u8,
    /// Signed change in base units, as a decimal string (e.g. "-11067064").
    pub delta: String,
    /// `delta` shifted by `decimals`, as a decimal string (e.g. "-11.067064").
    /// Computed on read, not stored.
    #[serde(default)]
    pub delta_display: String,
}

/// A single EVM event log.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase")]
pub struct TxLog {
    /// Emitting contract address (0x-prefixed hex).
    pub address: String,
    /// Indexed topics (0x-prefixed hex, topic[0] is the event signature).
    pub topics: Vec<String>,
    /// Non-indexed ABI-encoded data (0x-prefixed hex).
    pub data: String,
}

/// A single hook execution result for a transaction.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase")]
pub struct TxHookExecution {
    /// Hook program address.
    pub hook_address: String,
    /// Hook kind: "evm_kyc" | "native" | "evm_custom" | ...
    pub hook_kind: String,
    /// Execution result: "pass" | "reject" | "error" | "skipped".
    pub result: String,
    /// Human-readable reason (e.g. revert reason for rejected hooks).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Compute units consumed by the hook.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gas_used: Option<i64>,
    /// Resolved hook contract name (from ERC-20-style `name()`), if available.
    /// Empty string means "we queried and got nothing"; null means "not yet
    /// resolved". UIs should fall back to the short address in either case.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hook_name: Option<String>,
}

/// Transaction execution status.
#[derive(Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TxStatus {
    Success,
    Pending,
    Failed,
}

/// Transaction type classification (depth-aware; stamped by the
/// rome-via-enrich `cross_chain` worker from top-level Solana program sets).
/// - **Rhea** — 1 EVM RLP leg → 1 chain (signed `ecdsa` OR `solana_unsigned`;
///   origination is irrelevant). A cached wrapper's inner SPL CPI fires at
///   depth ≥ 2 under rome-evm, so single-chain DeFi stays Rhea.
/// - **Romulus** — an EVM RLP plus a genuinely-composed native Solana leg
///   (a top-level / depth-1 program that is neither infra nor rome-evm).
/// - **Remus** — ≥ 2 EVM RLP legs across ≥ 2 chains. NOT produced by the
///   single-chain enrich pass (sister-rollup legs are not observable here);
///   detecting it needs cross-chain indexing.
#[derive(Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub enum TxType {
    Rhea,
    Remus,
    Romulus,
}

impl TxType {
    /// String form used by the action classifier (`"Rhea" | "Remus" | "Romulus"`).
    pub fn as_str(&self) -> &'static str {
        match self {
            TxType::Rhea => "Rhea",
            TxType::Remus => "Remus",
            TxType::Romulus => "Romulus",
        }
    }
}

/// Per-block count of txs by Rome classification. Embedded in `Block`.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, Default)]
#[serde(rename_all = "camelCase")]
pub struct TypeCounts {
    pub rhea: i64,
    pub remus: i64,
    pub romulus: i64,
}

/// Chain-wide per-kind token counts. Embedded in `StatsOverview` so the Tokens
/// header can render "Wrapped SPL / ERC-20 / Token-2022" real numbers instead of
/// a lone always-0 tile. Counted from `token_metadata.kind` (`COUNT(*) FILTER`)
/// over the whole chain. `kind` is nullable — NULL (unclassified) counts toward
/// none of the three buckets (that's correct: it isn't classified yet).
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, Default)]
#[serde(rename_all = "camelCase")]
pub struct TokenKindCounts {
    /// Plain ERC-20 tokens (`kind = 'ERC-20'`).
    pub erc20: i64,
    /// SPL-backed cached wrappers (`kind = 'SPL'`) — relabeled "Wrapped SPL" in UI.
    pub spl: i64,
    /// Token-2022 wrappers (`kind = 'Token-2022'`).
    pub token2022: i64,
}

/// Chain-wide address-type counts. Embedded in `StatsOverview` so the Addresses
/// header can render "Contracts / EOAs / Synthetics" chain-wide instead of
/// filtering the 50-row page. Classification priority mirrors the per-row UI
/// (synthetic > contract > EOA): `synthetics` = DISTINCT Solana-controlled
/// `from` addresses on `evm_tx`; `contracts` = `address_stats.is_contract`;
/// `eoas` = active addresses − contracts − synthetics, clamped ≥ 0.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone, Default)]
#[serde(rename_all = "camelCase")]
pub struct AddressTypeCounts {
    /// Smart-contract addresses (`address_stats.is_contract = true`).
    pub contracts: i64,
    /// Externally-owned accounts (active addresses − contracts − synthetics, ≥ 0).
    pub eoas: i64,
    /// Solana-controlled synthetic addresses (originate `origination <> 'ecdsa'` txs).
    pub synthetics: i64,
}

/// Overview statistics for the explorer home page.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StatsOverview {
    /// Latest confirmed EVM block number.
    pub latest_block_number: i64,

    /// Latest confirmed Solana slot number.
    pub latest_slot: i64,

    /// Highest slot the SOURCE indexer has written, as last observed by
    /// rome-via-sync. `latest_slot` is how far THIS explorer has got; the gap
    /// between them is the sync lag.
    ///
    /// `None` when the sync has not recorded it yet (fresh DB, or a deploy older
    /// than migration 0017). Consumers must treat absence as "lag unknown" and
    /// stay silent rather than claim to be live — an explorer that presents
    /// itself as caught up while hours behind looks broken, not honest.
    pub source_max_slot: Option<i64>,

    /// Total number of indexed transactions.
    pub total_txs: i64,

    /// Estimated transactions per second over the last 60 seconds.
    /// Returns 0.0 if fewer than 2 blocks in the window.
    pub tps_60s_estimate: f64,

    /// Chain-wide total indexed EVM transactions (`COUNT(*)` over `evm_tx`).
    /// Distinct from `total_txs` (which carries the same value today) — exposed
    /// as an explicit chain-wide aggregate the Home dashboard can trust instead
    /// of deriving from a truncated tx page. Defaults to 0 on an empty chain.
    pub tx_count_total: i64,

    /// Number of distinct addresses with on-chain activity (`COUNT(*)` over
    /// `address_stats`). Powers the "active addresses" tile. 0 on empty chain.
    pub active_addresses: i64,

    /// Chain-wide total of indexed token contracts (`COUNT(*)` over
    /// `token_metadata`). Powers the Tokens-page header count (which previously
    /// counted only the current page). 0 on empty chain.
    pub token_count_total: i64,


    /// Chain-wide per-kind token counts (Wrapped SPL / ERC-20 / Token-2022),
    /// from `token_metadata.kind`. Powers the Tokens-page header breakdown
    /// (previously a lone always-0 "Token-2022" tile). All zero on an empty
    /// chain; NULL (unclassified) kinds count toward none.
    pub token_kind_counts: TokenKindCounts,

    /// Chain-wide address-type counts (Contracts / EOAs / Synthetics). Powers
    /// the Addresses-page header breakdown (previously page-derived over 50
    /// rows). All zero on an empty chain.
    pub address_type_counts: AddressTypeCounts,
}

/// Cursor-paginated response wrapper.
///
/// `next_cursor` is an opaque HMAC-signed token. Pass it as `?cursor=` on the next request.
/// When `null`, there are no more pages.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct Page<T: ToSchema + 'static> {
    /// The items on this page.
    pub items: Vec<T>,

    /// Cursor token for the next page (null if this is the last page).
    pub next_cursor: Option<String>,

    /// Total count is not returned (unbounded datasets). Use stats endpoint for totals.
    pub has_more: bool,
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 3: Token / Address / Search DTOs
// ─────────────────────────────────────────────────────────────────────────────

/// Summary of a token for the token list page.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TokenSummary {
    /// Token contract address (0x-prefixed hex).
    pub address: String,
    /// Token symbol (e.g. "USDC").
    pub symbol: Option<String>,
    /// Token name (e.g. "USD Coin").
    pub name: Option<String>,
    /// Token standard ("ERC-20" | "SPL" | "Token-2022"). Nullable: the source
    /// column is NULL for a freshly-discovered, not-yet-classified token (the
    /// "unclassified, needs probing" sentinel — see migration 0213). Modeled as
    /// Option so a NULL doesn't fail decode; omitted from JSON when None (no
    /// fabricated 'ERC-20').
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Number of current holders (balance > 0).
    pub holders: i64,
    /// Total supply (string-encoded NUMERIC — can exceed JS safe integer).
    pub supply: Option<String>,
    /// Decimal places (`token_metadata.decimals` SMALLINT). Lets the list page
    /// render a decimated amount instead of a raw integer. Null when the
    /// metadata worker has not filled it yet — omitted from JSON when None
    /// (matches `TokenDetail.decimals` typing).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decimals: Option<i16>,
    /// Derived circulating supply for wrapper kinds (`SPL` / `Token-2022`):
    /// `SUM(token_holders.balance) WHERE balance > 0` — the SAME decimal-agnostic
    /// value the detail endpoint returns (raw `supply` is 18-vs-6 misaligned or
    /// literally 0 for cached wrappers). `None` for plain ERC-20s (raw `supply`
    /// is self-consistent) — string-encoded NUMERIC, may exceed JS safe-integer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub circulating_supply: Option<String>,
    /// True when transfers are currently gated by an on-chain WhitelistRestrictions
    /// module (`transfersAllowed() == false`) — derived by the enrich metadata
    /// worker from chain state, not curated. Null until first probed; omitted from
    /// JSON when None.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gated: Option<bool>,
    /// The wired WhitelistRestrictions module address (0x-hex), when the token has
    /// a per-token allowlist gate. Null for ungated tokens.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restriction_module: Option<String>,
}

/// Full token detail for the token detail page.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TokenDetail {
    /// Token contract address (0x-prefixed hex).
    pub address: String,
    /// Token symbol.
    pub symbol: Option<String>,
    /// Token name.
    pub name: Option<String>,
    /// Token standard ("ERC-20" | "SPL" | "Token-2022"). Nullable — NULL is the
    /// not-yet-classified sentinel (migration 0213). Option so NULL decodes
    /// cleanly; omitted from JSON when None (no fabricated 'ERC-20').
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Number of current holders.
    pub holders: i64,
    /// Raw on-chain `total_supply()` as a decimal string. For plain ERC-20s
    /// this is self-consistent with balances. For cached SPL_ERC20 / Token-2022
    /// wrappers it is decimal-misaligned (18-dec-scaled against 6-dec balances)
    /// or literally 0 (e.g. wSOL with live holders), so for those kinds the UI
    /// should prefer `circulating_supply` below for display + share math; this
    /// raw value is kept as a secondary / tooltip value.
    pub supply: Option<String>,
    /// Derived circulating supply for wrapper kinds (`SPL` / `Token-2022`):
    /// `SUM(token_holders.balance) WHERE balance > 0`. Decimal-agnostic (same
    /// base-unit scale as the per-holder balances), never divides by a
    /// mismatched / zero on-chain `total_supply`, and is consistent with
    /// holder `share` by construction. `None` for plain ERC-20s (whose raw
    /// `supply` is already self-consistent) — string-encoded NUMERIC, may
    /// exceed JS safe-integer range.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub circulating_supply: Option<String>,
    /// Decimal places.
    pub decimals: Option<i16>,
    /// Last metadata update (ISO-8601 UTC).
    pub updated_at: String,

    // ── Provenance (the trust story) ────────────────────────────────────────
    // The UI derives the trust tier from these + its own config
    // (verifiedTokens registry, canonicalFactories set): NOT derived server-side.
    /// Underlying Solana SPL mint this token wraps (base58 pubkey). Present only
    /// for SPL / Token-2022 wrappers (`mint_id()` returns it); null for plain
    /// ERC-20s, which have no underlying mint.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mint: Option<String>,
    /// The `ERC20SPLFactory` that created this token (0x-prefixed hex), from the
    /// `TokenCreated` event emitter. Null if the token was discovered via a
    /// Transfer log and never matched to a creation event.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub factory: Option<String>,
    /// The account that created this token (0x-prefixed hex), from the
    /// `TokenCreated` event's indexed `creator`. Null if unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub creator: Option<String>,

    // ── Gated-RWA (on-chain-derived) ────────────────────────────────────────
    /// True when transfers are currently gated by an on-chain WhitelistRestrictions
    /// module (`transfersAllowed() == false`) — derived by the enrich metadata
    /// worker from chain state, not curated. Null until first probed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gated: Option<bool>,
    /// The wired WhitelistRestrictions module address (0x-hex), when present.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restriction_module: Option<String>,
}

/// A single token holder.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TokenHolder {
    /// Holder address (0x-prefixed hex).
    pub address: String,
    /// Token balance (string-encoded NUMERIC).
    pub balance: String,
    /// Share of total supply (0.0–1.0), if computable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub share: Option<f64>,
}

/// A single ERC-20 Transfer log event.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TokenTransfer {
    /// Transaction hash.
    pub tx_hash: String,
    /// Log index within the transaction.
    pub log_index: i32,
    /// Token contract address.
    pub token_address: String,
    /// Sender address.
    pub from: String,
    /// Recipient address.
    pub to: String,
    /// Amount transferred (string-encoded NUMERIC).
    pub amount: String,
    /// Block number.
    pub block_number: i64,
    /// Block timestamp (ISO-8601 UTC), if available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
}

/// One gate-change event in a gated (Arc-style) token's history.
///
/// Two kinds, distinguished by `eventType`:
/// * `module_wired` — the token attached its TRANSFER_RESTRICTION module
///   (`SpecificRestrictionModuleSet`); `transfersAllowed` is null (no gate state
///   in the event itself).
/// * `transfers_toggled` — the module's gate was opened/closed
///   (`TransfersRestrictionToggled`); `transfersAllowed` carries the new value
///   (false = restricted/gated, true = open).
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GateEvent {
    /// `module_wired` | `transfers_toggled`.
    pub event_type: String,
    /// The WhitelistRestrictions module address (0x).
    pub module_address: String,
    /// The new transfers-allowed value for a toggle (false = gated); null for a
    /// module-wired event.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transfers_allowed: Option<bool>,
    /// Solana slot the event landed in (monotonic ordering key).
    pub slot_number: i64,
    /// Transaction hash the event was emitted in.
    pub tx_hash: String,
    /// Log index within the transaction.
    pub log_index: i32,
    /// Block timestamp (ISO-8601 UTC), if the block is indexed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
}

/// The minimal proxy facts of an address detail.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AddressProxy {
    /// The proxy standard: `eip1167`.
    pub kind: String,
    /// The implementation address (0x, lowercase).
    pub implementation: String,
}

/// Address detail for the address detail page.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AddressDetail {
    /// The EVM address (0x-prefixed hex).
    pub address: String,
    /// ETH balance in Wei (string-encoded bigint, via eth_getBalance). `null` when the read
    /// failed and `balance_unavailable_null` is on; otherwise a failed read is "0".
    pub balance: Option<String>,
    /// Total transaction count (from address_stats).
    pub tx_count: i64,
    /// Whether this address is a smart contract.
    pub is_contract: bool,
    /// Code hash (0x-prefixed hex), if is_contract = true.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code_hash: Option<String>,
    /// First transaction timestamp (ISO-8601 UTC).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_seen: Option<String>,
    /// Most recent transaction timestamp (ISO-8601 UTC).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_seen: Option<String>,
    /// True if this synthetic address is controlled by a Solana account (i.e. it
    /// originates Solana-native txs). Derived directly from `evm_tx` — the
    /// indexer-populated `origination`/`solana_signer` columns ARE the reverse map.
    pub controlled_by_solana: bool,
    /// The controlling Solana pubkey (base58), if controlledBySolana.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub solana_pubkey: Option<String>,

    /// Clean protocol/token label for this address when it is a known contract
    /// (e.g. "Compound", "Aave V3", or a token symbol), resolved from
    /// `rome_via.contract_labels.display_label`. Same source the address tx-list
    /// uses for `Tx::to_label`. Null when the address has no resolved label.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,

    /// Optional secondary detail for the contract label (e.g. "cWETHv3"), from
    /// `rome_via.contract_labels.display_label_detail`. Null when absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label_detail: Option<String>,

    /// Name of the Arena app that linked this contract (deployer-signed). Present only
    /// with `[features] arena_app_names` on and a name stored; absent otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_name: Option<String>,

    /// Implementation address of an EIP-1967 proxy (0x, lowercase). Present only with
    /// `[features] proxy_name_resolution` on and a proxy read by rome-via-enrich.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proxy_impl: Option<String>,

    /// Set when the address is an EIP-1167 minimal proxy (exactly the 45-byte clone code).
    /// Present only with `[features] minimal_proxy_detect` on. Separate from `proxyImpl`, which
    /// is the EIP-1967 implementation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proxy: Option<AddressProxy>,

    /// Creator (0x): the deployer of a direct deploy (`contract_creation`), or the factory that
    /// made the contract (`factory_creations`). Absent for EOAs, contracts created inside another
    /// contract's constructor, and rows not read yet.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub creator: Option<String>,

    /// Creation transaction hash (0x). Absent in the same cases as `creator`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub creation_tx: Option<String>,

    /// Block time of the creation tx (`YYYY-MM-DDTHH:MM:SSZ`). Present only with
    /// `[features] creation_details` on and a creation tx whose block is known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created: Option<String>,

    /// Server-classified address kind (`burn` | `precompile_rome` |
    /// `precompile_eth` | `token` | `contract` | `sol_account` | `eoa`).
    /// `factory` is a client-side refinement of `contract` (deploy-time
    /// config), deliberately not emitted here. See `api::address_kind`.
    pub kind: crate::api::address_kind::AddressKind,
}

/// One token position of an address (GET /addresses/:address/tokens).
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AddressTokenHolding {
    /// Token contract address (0x-prefixed hex, lowercased).
    pub token_address: String,
    /// Token symbol from token_metadata.
    pub symbol: String,
    /// Token name from token_metadata.
    pub name: String,
    /// Token standard ("ERC-20" | "SPL" | "Token-2022"); null while unclassified.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Token decimals.
    pub decimals: i32,
    /// Current balance in base units (string-encoded bigint).
    pub balance: String,
}

/// A single search result hit.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SearchHit {
    /// Entity type: "tx" | "block" | "address" | "token".
    pub entity_type: String,
    /// Entity identifier (hash / block number / address).
    pub entity_id: String,
    /// Human-readable label shown in the search dropdown.
    pub display_label: String,
    /// UI navigation URL for this entity.
    pub url: String,
    /// Token standard ("ERC-20" | "SPL" | "Token-2022") for `token`-type hits,
    /// resolved from `token_metadata.kind`. Lets the dropdown relabel kind (e.g.
    /// SPL → "Wrapped SPL"). `None` for non-token hits (and omitted from JSON).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
}

/// Search results response.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SearchResults {
    /// Up to 20 top results ordered by (similarity × weight).
    pub results: Vec<SearchHit>,
    /// True if the result set was truncated due to a timeout or partial match.
    pub partial: bool,
}

// ─────────────────────────────────────────────────────────────────────────────
// Phase 4: Cross-chain + Hooks DTOs
// ─────────────────────────────────────────────────────────────────────────────

/// An EVM leg of a cross-chain tx.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct EvmLeg {
    pub chain_id: i64,
    pub block_number: Option<i64>,
    pub tx_hash: String,
}

/// A Solana leg of a cross-chain (Romulus) tx.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase")]
pub struct SolanaLeg {
    pub sol_chain: String,       // "mainnet" | "devnet"
    pub sol_signature: String,   // base58 Solana tx signature
}

/// One Solana "leg" of an EVM transaction. Iterative txs execute across many
/// Solana txs; this carries the intra-block ordinal (`tx_idx`, `instr_idx`) so
/// the full set is presentable in execution order (slot_number, tx_idx,
/// instr_idx) across AND within Solana blocks. Mirrored from hercules's
/// `evm_tx_sol_tx` (rome-sdk #454) by rome-via-sync.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase")]
pub struct SolTxLeg {
    pub sol_signature: String,
    pub slot_number: i64,
    pub tx_idx: i32,
    pub instr_idx: i32,
}

/// Cross-chain correlation record.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CrossChainCorrelation {
    /// The primary EVM tx hash (on this chain).
    pub rome_tx_hash: String,
    /// Classification: "Rhea" | "Remus" | "Romulus".
    pub rome_tx_type: String,
    /// EVM legs (always includes the tx itself as the first leg).
    pub evm_legs: Vec<EvmLeg>,
    /// Solana legs (empty for Rhea/Remus).
    pub solana_legs: Vec<SolanaLeg>,
    /// Block timestamp (ISO-8601 UTC), if available.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
}

/// A hook registration entry from hooks_registry.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct HookEntry {
    /// Token contract address (0x-prefixed hex).
    pub token_address: String,
    /// Hook program address (Solana pubkey or EVM address).
    pub hook_address: String,
    /// Hook kind: "native" | "evm_kyc" | "evm_custom" | ...
    pub hook_kind: String,
    /// When the hook was registered (ISO-8601 UTC).
    pub registered_at: String,
    /// Registration tx hash (0x-prefixed hex), if known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub registered_tx_hash: Option<String>,
    /// Contract name resolved via eth_call `name()`, if available. Empty
    /// string = queried but unnamed; null = not yet resolved.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// Tx response wrapped with a `source` field (for cross-chain RPC fallback).
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TxWithSource {
    #[serde(flatten)]
    pub tx: Tx,
    /// "indexed" — served from local DB; "live" — fetched from foreign Proxy.
    pub source: String,
}

/// A Meta-Hook Router invocation (a Solana Token-2022 transfer whose mint
/// has the rome meta-hook router attached as a transfer hook).
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MetaHookInvocation {
    /// Solana transaction signature (base58).
    pub sol_signature: String,
    /// Slot containing the invocation.
    pub slot_number: i64,
    /// Block time (unix epoch seconds), if reported by the validator.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block_time: Option<i64>,
    /// Mint address parsed from the router's anchor log (base58).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mint: Option<String>,
    /// Number of hooks the router declared it would execute.
    pub hook_count: i32,
    /// Overall tx outcome: "success" | "reject" | "error" | "unknown".
    pub outcome: String,
    /// Fee-payer pubkey (first account key).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fee_payer: Option<String>,
}

/// Meta-Hook Router invocation detail: the invocation row plus the joined
/// per-hook execution outcomes.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MetaHookInvocationDetail {
    #[serde(flatten)]
    pub invocation: MetaHookInvocation,
    /// Executions observed from the router's per-hook log entries.
    pub hook_executions: Vec<TxHookExecution>,
}

/// Marker re-export so utoipa can generate schema for ProblemJson.
pub use crate::error::ProblemJson as ErrorResponse;

// ── /throughput/* response shapes ────────────────────────────────────────
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CurrentTps {
    pub window_seconds: i64,
    pub total_tps: f64,
    pub application_tps: f64,
    pub total_txs: i64,
    pub oracle_txs: i64,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PeakWindowJson {
    pub from_block: i64,
    pub to_block: i64,
    pub blocks: i64,
    pub total_txs: i64,
    pub elapsed_seconds: i64,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PeakTps {
    pub tps: f64,
    pub window: Option<PeakWindowJson>,
    pub min_elapsed_seconds: i64,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TopBlock {
    pub number: i64,
    pub slot: i64,
    pub tx_count: i64,
    pub gas_used: String,
    pub timestamp: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TimeseriesPoint {
    pub t: i64,
    pub txs: i64,
    pub tps: f64,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct HistogramBucket {
    pub label: String,
    pub blocks: i64,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct Histogram {
    pub buckets: Vec<HistogramBucket>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct Cadence {
    pub total_blocks: i64,
    pub filled_blocks: i64,
    pub slots_filled_pct: f64,
    pub slots_per_sec: f64,
    pub avg_slot_ms: f64,
}

/// One entry in the persisted all-time top-10 sustained-TPS windows.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TopWindowRow {
    pub rank: i32,
    pub from_block: i64,
    pub to_block: i64,
    pub from_slot: i64,
    pub to_slot: i64,
    pub elapsed_seconds: i64,
    pub total_txs: i64,
    pub app_txs: i64,
    pub total_tps: f64,
    pub app_tps: f64,
}

/// One entry in the persisted all-time top-10 busiest blocks.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TopBlockRow {
    pub rank: i32,
    pub block_number: i64,
    pub slot_number: i64,
    pub total_txs: i64,
    pub app_txs: i64,
    pub block_timestamp: i64,
}

/// Persisted all-time throughput record: top-10 sustained-TPS windows + top-10 busiest blocks.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ThroughputRecord {
    pub peak_windows: Vec<TopWindowRow>,
    pub busiest_blocks: Vec<TopBlockRow>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_serializes_camel_case() {
        let b = Block {
            number: 100,
            slot: 999,
            slot_block_idx: 0,
            hash: Some("0xabc".to_string()),
            parent_hash: None,
            tx_count: 5,
            gas_used: "21000".to_string(),
            gas_limit_sum: None,
            type_counts: None,
            gas_recipient: None,
            timestamp: Some("2026-04-13T00:00:00Z".to_string()),
        };
        let json = serde_json::to_string(&b).unwrap();
        assert!(json.contains("\"number\":100"), "block number should be JSON number");
        assert!(json.contains("\"slotBlockIdx\":0"), "should use camelCase");
        assert!(json.contains("\"gasUsed\":\"21000\""), "gasUsed should be string");
        assert!(json.contains("\"txCount\":5"), "txCount camelCase");
        assert!(!json.contains("parentHash"), "null parentHash should be omitted");
    }

    #[test]
    fn tx_status_serializes_lowercase() {
        let s = serde_json::to_string(&TxStatus::Success).unwrap();
        assert_eq!(s, "\"success\"");
        let s2 = serde_json::to_string(&TxStatus::Pending).unwrap();
        assert_eq!(s2, "\"pending\"");
        let s3 = serde_json::to_string(&TxStatus::Failed).unwrap();
        assert_eq!(s3, "\"failed\"");
    }

    #[test]
    fn tx_type_serializes() {
        let t = serde_json::to_string(&TxType::Rhea).unwrap();
        assert_eq!(t, "\"Rhea\"");
    }

    #[test]
    fn page_serializes_correctly() {
        let p: Page<Block> = Page {
            items: vec![],
            next_cursor: Some("tok123".to_string()),
            has_more: true,
        };
        let json = serde_json::to_string(&p).unwrap();
        assert!(json.contains("\"nextCursor\":\"tok123\""));
        assert!(json.contains("\"hasMore\":true"));
    }

    #[test]
    fn tx_origination_fields_serialize_camel_case() {
        // Build a minimal Tx with origination="solana_unsigned" and a solanaSigner.
        let tx = Tx {
            hash: "0xabc".to_string(),
            status: TxStatus::Success,
            tx_type: TxType::Rhea,
            method: "0x".to_string(),
            from: "0x1234".to_string(),
            to: None,
            value: "0".to_string(),
            gas_used: None,
            gas_price: None,
            gas_recipient: None,
            priority_fee: None,
            base: None,
            gas_limit: None,
            tx_type_byte: None,
            timestamp: None,
            block_number: None,
            hook_executions: vec![],
            logs: vec![],
            logs_count: None,
            action_tags: vec![],
            solana_legs: vec![],
            origination: "solana_unsigned".to_string(),
            solana_signer: Some("9wJGxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx".to_string()),
            to_label: None,
            to_label_detail: None,
            to_app_name: None,
            transfers: vec![],
            solana_settlement_sig: None,
            cpi_program: None,
            cpi_program_label: None,
            cpi_instruction: None,
            cpi_detail: None,
            contract_address: None,
            input_len: None,
            revert_reason: None,
            nonce: None,
            tx_index: None,
        };
        let json = serde_json::to_string(&tx).unwrap();
        assert!(
            json.contains("\"origination\":\"solana_unsigned\""),
            "origination field should be present as camelCase key"
        );
        assert!(
            json.contains("\"solanaSigner\":\"9wJG"),
            "solanaSigner should serialize with camelCase key"
        );
    }

    #[test]
    fn tx_ecdsa_omits_solana_signer() {
        let tx = Tx {
            hash: "0xdef".to_string(),
            status: TxStatus::Success,
            tx_type: TxType::Rhea,
            method: "0x".to_string(),
            from: "0x5678".to_string(),
            to: None,
            value: "0".to_string(),
            gas_used: None,
            gas_price: None,
            gas_recipient: None,
            priority_fee: None,
            base: None,
            gas_limit: None,
            tx_type_byte: None,
            timestamp: None,
            block_number: None,
            hook_executions: vec![],
            logs: vec![],
            logs_count: None,
            action_tags: vec![],
            solana_legs: vec![],
            origination: "ecdsa".to_string(),
            solana_signer: None,
            to_label: None,
            to_label_detail: None,
            to_app_name: None,
            transfers: vec![],
            solana_settlement_sig: None,
            cpi_program: None,
            cpi_program_label: None,
            cpi_instruction: None,
            cpi_detail: None,
            contract_address: None,
            input_len: None,
            revert_reason: None,
            nonce: None,
            tx_index: None,
        };
        let json = serde_json::to_string(&tx).unwrap();
        assert!(json.contains("\"origination\":\"ecdsa\""));
        assert!(!json.contains("solanaSigner"), "solanaSigner should be omitted when None");
    }

    fn bare_tx(cpi_detail: Option<CpiDetail>) -> Tx {
        Tx {
            hash: "0xabc".to_string(),
            status: TxStatus::Success,
            tx_type: TxType::Rhea,
            method: "open(bytes32,uint64)".to_string(),
            from: "0x1111".to_string(),
            to: None,
            value: "0".to_string(),
            gas_used: None,
            gas_price: None,
            gas_recipient: None,
            priority_fee: None,
            base: None,
            gas_limit: None,
            tx_type_byte: None,
            timestamp: None,
            block_number: None,
            hook_executions: vec![],
            logs: vec![],
            logs_count: None,
            action_tags: vec![],
            solana_legs: vec![],
            origination: "ecdsa".to_string(),
            solana_signer: None,
            to_label: None,
            to_label_detail: None,
            to_app_name: None,
            transfers: vec![],
            solana_settlement_sig: None,
            cpi_program: None,
            cpi_program_label: None,
            cpi_instruction: None,
            cpi_detail,
            contract_address: None,
            input_len: None,
            revert_reason: None,
            nonce: None,
            tx_index: None,
        }
    }

    #[test]
    fn tx_cpi_detail_key_is_absent_when_none_and_camel_case_when_present() {
        let absent = serde_json::to_value(bare_tx(None)).unwrap();
        assert!(absent.get("cpiDetail").is_none(), "no key when there is no detail");

        let detail = CpiDetail {
            version: 1,
            sol_signature: "sig".to_string(),
            calls: vec![
                CpiCall { depth: 1, program: "Rome".into(), label: None, instruction: None },
                CpiCall {
                    depth: 2,
                    program: "KLend".into(),
                    label: Some("kaminoLend".into()),
                    instruction: Some("DepositReserveLiquidity".into()),
                },
            ],
            token_movements: vec![CpiTokenMovement {
                token_account: Some("acct".into()),
                owner: Some("owner".into()),
                mint: "EPjF".into(),
                symbol: Some("USDC".into()),
                decimals: 6,
                delta: "-11067064".into(),
                delta_display: "-11.067064".into(),
            }],
            truncated: false,
        };
        let present = serde_json::to_value(bare_tx(Some(detail.clone()))).unwrap();
        assert_eq!(
            present["cpiDetail"],
            serde_json::json!({
                "version": 1,
                "solSignature": "sig",
                "calls": [
                    {"depth": 1, "program": "Rome"},
                    {"depth": 2, "program": "KLend", "label": "kaminoLend",
                     "instruction": "DepositReserveLiquidity"}
                ],
                "tokenMovements": [{
                    "tokenAccount": "acct", "owner": "owner", "mint": "EPjF", "symbol": "USDC",
                    "decimals": 6, "delta": "-11067064", "deltaDisplay": "-11.067064"
                }]
            })
        );
        // Every other key a reader already uses is unchanged by the new field.
        let mut without = present.clone();
        without.as_object_mut().unwrap().remove("cpiDetail");
        assert_eq!(without, absent);
    }

    #[test]
    fn tx_contract_label_serializes_camel_case() {
        // A tx whose `to` contract has a resolved protocol label should surface
        // `toLabel` / `toLabelDetail` (camelCase) on the JSON response.
        let tx = Tx {
            hash: "0xfeed".to_string(),
            status: TxStatus::Success,
            tx_type: TxType::Rhea,
            method: "supply(address,uint256)".to_string(),
            from: "0x1111".to_string(),
            to: Some("0x771d2f00".to_string()),
            value: "0".to_string(),
            gas_used: None,
            gas_price: None,
            gas_recipient: None,
            priority_fee: None,
            base: None,
            gas_limit: None,
            tx_type_byte: None,
            timestamp: None,
            block_number: None,
            hook_executions: vec![],
            logs: vec![],
            logs_count: None,
            action_tags: vec![],
            solana_legs: vec![],
            origination: "ecdsa".to_string(),
            solana_signer: None,
            to_label: Some("Compound".to_string()),
            to_label_detail: Some("cwUSDC-9".to_string()),
            to_app_name: None,
            transfers: vec![],
            solana_settlement_sig: None,
            cpi_program: None,
            cpi_program_label: None,
            cpi_instruction: None,
            cpi_detail: None,
            contract_address: None,
            input_len: None,
            revert_reason: None,
            nonce: None,
            tx_index: None,
        };
        let json = serde_json::to_string(&tx).unwrap();
        assert!(
            json.contains("\"toLabel\":\"Compound\""),
            "toLabel should serialize with camelCase key, got: {json}"
        );
        assert!(
            json.contains("\"toLabelDetail\":\"cwUSDC-9\""),
            "toLabelDetail should serialize with camelCase key, got: {json}"
        );
    }

    #[test]
    fn tx_decoded_transfers_serialize_camel_case() {
        // A tx with a decoded ERC-20 Transfer should surface a `transfers` array,
        // each item camelCase: tokenAddress / amountRaw / amountDisplay.
        let tx = Tx {
            hash: "0xc0de".to_string(),
            status: TxStatus::Success,
            tx_type: TxType::Rhea,
            method: "withdraw(address,uint256)".to_string(),
            from: "0x1111".to_string(),
            to: Some("0x771d2f00".to_string()),
            value: "0".to_string(),
            gas_used: None,
            gas_price: None,
            gas_recipient: None,
            priority_fee: None,
            base: None,
            gas_limit: None,
            tx_type_byte: None,
            timestamp: None,
            block_number: None,
            hook_executions: vec![],
            logs: vec![],
            logs_count: None,
            action_tags: vec![],
            solana_legs: vec![],
            origination: "ecdsa".to_string(),
            solana_signer: None,
            to_label: None,
            to_label_detail: None,
            to_app_name: None,
            transfers: vec![DecodedTransfer {
                token_address: "0x9a8b4cb7".to_string(),
                symbol: Some("wUSDC".to_string()),
                decimals: Some(6),
                from: "0x771d2f00".to_string(),
                to: "0x1111".to_string(),
                amount_raw: "1999999".to_string(),
                amount_display: Some("1.999999".to_string()),
            }],
            solana_settlement_sig: None,
            cpi_program: None,
            cpi_program_label: None,
            cpi_instruction: None,
            cpi_detail: None,
            contract_address: None,
            input_len: None,
            revert_reason: None,
            nonce: None,
            tx_index: None,
        };
        let json = serde_json::to_string(&tx).unwrap();
        assert!(
            json.contains("\"transfers\":["),
            "transfers array should be present, got: {json}"
        );
        assert!(
            json.contains("\"tokenAddress\":\"0x9a8b4cb7\""),
            "tokenAddress should serialize camelCase, got: {json}"
        );
        assert!(
            json.contains("\"amountRaw\":\"1999999\""),
            "amountRaw should serialize camelCase as a string, got: {json}"
        );
        assert!(
            json.contains("\"amountDisplay\":\"1.999999\""),
            "amountDisplay should serialize camelCase, got: {json}"
        );
        assert!(
            json.contains("\"symbol\":\"wUSDC\""),
            "symbol should be present, got: {json}"
        );
        assert!(
            json.contains("\"decimals\":6"),
            "decimals should be a JSON number, got: {json}"
        );
    }

    #[test]
    fn tx_empty_transfers_omits_key() {
        // No decoded transfers → the `transfers` key is omitted entirely.
        let tx = Tx {
            hash: "0xfade".to_string(),
            status: TxStatus::Success,
            tx_type: TxType::Rhea,
            method: "0x".to_string(),
            from: "0x2222".to_string(),
            to: None,
            value: "0".to_string(),
            gas_used: None,
            gas_price: None,
            gas_recipient: None,
            priority_fee: None,
            base: None,
            gas_limit: None,
            tx_type_byte: None,
            timestamp: None,
            block_number: None,
            hook_executions: vec![],
            logs: vec![],
            logs_count: None,
            action_tags: vec![],
            solana_legs: vec![],
            origination: "ecdsa".to_string(),
            solana_signer: None,
            to_label: None,
            to_label_detail: None,
            to_app_name: None,
            transfers: vec![],
            solana_settlement_sig: None,
            cpi_program: None,
            cpi_program_label: None,
            cpi_instruction: None,
            cpi_detail: None,
            contract_address: None,
            input_len: None,
            revert_reason: None,
            nonce: None,
            tx_index: None,
        };
        let json = serde_json::to_string(&tx).unwrap();
        assert!(
            !json.contains("transfers"),
            "transfers should be omitted when empty, got: {json}"
        );
    }

    #[test]
    fn decoded_transfer_unknown_decimals_omits_amount_display() {
        // When decimals is unknown, amountDisplay is None and must be omitted,
        // but amountRaw (the raw integer string) is always present.
        let t = DecodedTransfer {
            token_address: "0xabc".to_string(),
            symbol: None,
            decimals: None,
            from: "0x1".to_string(),
            to: "0x2".to_string(),
            amount_raw: "12345".to_string(),
            amount_display: None,
        };
        let json = serde_json::to_string(&t).unwrap();
        assert!(
            json.contains("\"amountRaw\":\"12345\""),
            "amountRaw should always be present, got: {json}"
        );
        assert!(
            !json.contains("amountDisplay"),
            "amountDisplay should be omitted when None, got: {json}"
        );
        assert!(
            !json.contains("symbol"),
            "symbol should be omitted when None, got: {json}"
        );
        assert!(
            !json.contains("decimals"),
            "decimals should be omitted when None, got: {json}"
        );
    }

    #[test]
    fn tx_without_contract_label_omits_keys() {
        // A tx whose `to` contract has no label row must omit both keys entirely.
        let tx = Tx {
            hash: "0xbeef".to_string(),
            status: TxStatus::Success,
            tx_type: TxType::Rhea,
            method: "0x".to_string(),
            from: "0x2222".to_string(),
            to: Some("0xdeadbeef".to_string()),
            value: "0".to_string(),
            gas_used: None,
            gas_price: None,
            gas_recipient: None,
            priority_fee: None,
            base: None,
            gas_limit: None,
            tx_type_byte: None,
            timestamp: None,
            block_number: None,
            hook_executions: vec![],
            logs: vec![],
            logs_count: None,
            action_tags: vec![],
            solana_legs: vec![],
            origination: "ecdsa".to_string(),
            solana_signer: None,
            to_label: None,
            to_label_detail: None,
            to_app_name: None,
            transfers: vec![],
            solana_settlement_sig: None,
            cpi_program: None,
            cpi_program_label: None,
            cpi_instruction: None,
            cpi_detail: None,
            contract_address: None,
            input_len: None,
            revert_reason: None,
            nonce: None,
            tx_index: None,
        };
        let json = serde_json::to_string(&tx).unwrap();
        assert!(
            !json.contains("toLabel"),
            "toLabel should be omitted when None, got: {json}"
        );
        assert!(
            !json.contains("toLabelDetail"),
            "toLabelDetail should be omitted when None, got: {json}"
        );
    }

    #[test]
    fn token_detail_provenance_serializes_camel_case() {
        // A fully-resolved wrapper carries its underlying Solana mint (base58),
        // the factory that created it, and the creator — all camelCase keys.
        let td = TokenDetail {
            address: "0x9a8b4cb7326033d72ca393c6b4c0d7fb904fa900".to_string(),
            symbol: Some("wUSDC".to_string()),
            name: Some("Wrapped USDC".to_string()),
            kind: Some("SPL".to_string()),
            holders: 3,
            supply: Some("1000000".to_string()),
            circulating_supply: None,
            decimals: Some(6),
            updated_at: "2026-06-04T00:00:00+00:00".to_string(),
            mint: Some("4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU".to_string()),
            factory: Some("0x86149124d74ebb3aa41a19641b700e88202b6285".to_string()),
            creator: Some("0x1f4946be340f06c46a50e65084790968abcc48f6".to_string()),
            gated: None,
            restriction_module: None,
        };
        let json = serde_json::to_string(&td).unwrap();
        assert!(
            json.contains("\"mint\":\"4zMMC9srt5Ri5X14GAgXhaHii3GnPAEERYPJgZJDncDU\""),
            "mint (base58) should serialize as camelCase key, got: {json}"
        );
        assert!(
            json.contains("\"factory\":\"0x86149124d74ebb3aa41a19641b700e88202b6285\""),
            "factory should serialize as camelCase key, got: {json}"
        );
        assert!(
            json.contains("\"creator\":\"0x1f4946be340f06c46a50e65084790968abcc48f6\""),
            "creator should serialize as camelCase key, got: {json}"
        );
    }

    #[test]
    fn token_detail_provenance_omits_when_none() {
        // A plain ERC-20 (no underlying mint, never seen via TokenCreated) carries
        // none of the provenance fields — all three keys are omitted entirely.
        let td = TokenDetail {
            address: "0xdeadbeef".to_string(),
            symbol: Some("LP".to_string()),
            name: Some("Uniswap V2".to_string()),
            kind: Some("ERC-20".to_string()),
            holders: 0,
            supply: None,
            circulating_supply: None,
            decimals: Some(18),
            updated_at: "2026-06-04T00:00:00+00:00".to_string(),
            mint: None,
            factory: None,
            creator: None,
            gated: None,
            restriction_module: None,
        };
        let json = serde_json::to_string(&td).unwrap();
        assert!(!json.contains("mint"), "mint should be omitted when None, got: {json}");
        assert!(!json.contains("factory"), "factory should be omitted when None, got: {json}");
        assert!(!json.contains("creator"), "creator should be omitted when None, got: {json}");
    }

    // ── circulating supply for wrapper kinds ────────────────────────────────
    // A cached SPL wrapper's raw on-chain total_supply is decimal-misaligned or
    // 0, so the detail endpoint derives `circulating_supply` = SUM(holder
    // balances) for SPL / Token-2022 kinds. Present (camelCase) for wrappers;
    // omitted entirely for plain ERC-20s (whose raw supply is self-consistent).
    #[test]
    fn token_detail_circulating_supply_some_emits_camel_case() {
        let td = TokenDetail {
            address: "0x9a8b4cb7326033d72ca393c6b4c0d7fb904fa900".to_string(),
            symbol: Some("wSOL".to_string()),
            name: Some("Wrapped SOL".to_string()),
            kind: Some("SPL".to_string()),
            holders: 5,
            // Raw on-chain supply is 0 (the bug) — kept as the secondary value.
            supply: Some("0".to_string()),
            // Derived from SUM(holder balances) — the real circulating amount.
            circulating_supply: Some("123456789".to_string()),
            decimals: Some(9),
            updated_at: "2026-06-04T00:00:00+00:00".to_string(),
            mint: Some("So11111111111111111111111111111111111111112".to_string()),
            factory: None,
            creator: None,
            gated: None,
            restriction_module: None,
        };
        let json = serde_json::to_string(&td).unwrap();
        assert!(
            json.contains("\"circulatingSupply\":\"123456789\""),
            "circulating_supply=Some should serialize as camelCase key, got: {json}"
        );
        // Raw supply is still present as the secondary value.
        assert!(
            json.contains("\"supply\":\"0\""),
            "raw supply should still serialize, got: {json}"
        );
    }

    #[test]
    fn token_detail_circulating_supply_none_omits() {
        // Plain ERC-20: raw `supply` is self-consistent, no derived circulating
        // supply — the key is omitted entirely.
        let td = TokenDetail {
            address: "0xdeadbeef".to_string(),
            symbol: Some("LP".to_string()),
            name: Some("Uniswap V2".to_string()),
            kind: Some("ERC-20".to_string()),
            holders: 2,
            supply: Some("1000000000000000000".to_string()),
            circulating_supply: None,
            decimals: Some(18),
            updated_at: "2026-06-04T00:00:00+00:00".to_string(),
            mint: None,
            factory: None,
            creator: None,
            gated: None,
            restriction_module: None,
        };
        let json = serde_json::to_string(&td).unwrap();
        assert!(
            !json.contains("circulatingSupply"),
            "circulating_supply=None should be omitted entirely, got: {json}"
        );
    }

    #[test]
    fn problem_json_serializes_type_field() {
        let p = ErrorResponse {
            problem_type: "https://example.com/errors/not-found".to_string(),
            title: "Not Found".to_string(),
            status: 404,
            detail: Some("block 999 not found".to_string()),
            instance: None,
        };
        let json = serde_json::to_string(&p).unwrap();
        assert!(json.contains("\"type\":\"https://example.com/errors/not-found\""));
        assert!(!json.contains("\"instance\""), "null instance should be omitted");
    }

    // ── C1: AddressDetail contract label ────────────────────────────────────
    // The address-detail endpoint resolves the `to` contract's clean label
    // from `rome_via.contract_labels` (same source the address tx-list uses for
    // `toLabel`). A labelled contract (e.g. the Compound Comet) must surface
    // `label` / `labelDetail` as camelCase keys; an unlabelled address omits
    // both entirely. Mirrors the `Tx::to_label` serde contract.
    #[test]
    fn address_detail_created_is_omitted_when_none_and_camel_case_when_set() {
        let mut d = AddressDetail {
            address: "0x771d2f0e9c2a1d05c5e9c2a1d05c5e9c2a1d05c5".to_string(),
            balance: None,
            tx_count: 0,
            is_contract: true,
            code_hash: None,
            first_seen: None,
            last_seen: None,
            controlled_by_solana: false,
            solana_pubkey: None,
            label: None,
            label_detail: None,
            creator: None,
            app_name: None,
            proxy_impl: None,
            proxy: None,
            creation_tx: None,
            created: None,
            kind: crate::api::address_kind::AddressKind::Contract,
        };
        assert!(!serde_json::to_string(&d).unwrap().contains("created"));
        d.created = Some("2026-12-13T01:02:03Z".to_string());
        assert!(serde_json::to_string(&d).unwrap().contains("\"created\":\"2026-12-13T01:02:03Z\""));
    }

    #[test]
    fn address_detail_label_serializes_camel_case() {
        let d = AddressDetail {
            address: "0x771d2f0e9c2a1d05c5e9c2a1d05c5e9c2a1d05c5".to_string(),
            balance: Some("0".to_string()),
            tx_count: 42,
            is_contract: true,
            code_hash: None,
            first_seen: None,
            last_seen: None,
            controlled_by_solana: false,
            solana_pubkey: None,
            label: Some("Compound".to_string()),
            label_detail: Some("cWETHv3".to_string()),
            creator: None,
            app_name: None,
            proxy_impl: None,
            proxy: None,
            creation_tx: None,
            created: None,
            kind: crate::api::address_kind::AddressKind::Contract,
        };
        let json = serde_json::to_string(&d).unwrap();
        assert!(
            json.contains("\"label\":\"Compound\""),
            "label should serialize with camelCase key, got: {json}"
        );
        assert!(
            json.contains("\"labelDetail\":\"cWETHv3\""),
            "labelDetail should serialize with camelCase key, got: {json}"
        );
        assert!(
            json.contains("\"kind\":\"contract\""),
            "kind should serialize as its snake_case variant string, got: {json}"
        );
    }

    #[test]
    fn address_detail_names_serialize_camel_case_and_are_omitted_when_none() {
        let mut d = AddressDetail {
            address: "0x6861f568a7974860b6c90e76d16656e6fbbb8f14".to_string(),
            balance: Some("0".to_string()),
            tx_count: 40,
            is_contract: true,
            code_hash: None,
            first_seen: None,
            last_seen: None,
            controlled_by_solana: false,
            solana_pubkey: None,
            label: Some("LenderV2 (proxy)".to_string()),
            label_detail: None,
            app_name: None,
            proxy_impl: None,
            proxy: None,
            creator: None,
            creation_tx: None,
            created: None,
            kind: crate::api::address_kind::AddressKind::Contract,
        };
        let json = serde_json::to_value(&d).unwrap();
        assert!(json.get("appName").is_none() && json.get("proxyImpl").is_none(), "{json}");
        d.app_name = Some("Lender".to_string());
        d.proxy_impl = Some("0x56cc14735053405d202b8f9b2ff321cdd4119e14".to_string());
        let json = serde_json::to_value(&d).unwrap();
        assert_eq!(json["appName"], "Lender");
        assert_eq!(json["proxyImpl"], "0x56cc14735053405d202b8f9b2ff321cdd4119e14");
    }

    #[test]
    fn address_detail_proxy_is_absent_until_set_and_camel_case() {
        let mut d = AddressDetail {
            address: "0xbf48000000000000000000000000000000006774".to_string(),
            balance: Some("0".to_string()),
            tx_count: 0,
            is_contract: true,
            code_hash: None,
            first_seen: None,
            last_seen: None,
            controlled_by_solana: false,
            solana_pubkey: None,
            label: None,
            label_detail: None,
            app_name: None,
            proxy_impl: None,
            proxy: None,
            creator: None,
            creation_tx: None,
            created: None,
            kind: crate::api::address_kind::AddressKind::Contract,
        };
        assert!(serde_json::to_value(&d).unwrap().get("proxy").is_none());
        d.proxy = Some(AddressProxy {
            kind: "eip1167".to_string(),
            implementation: "0x0b97657ddb31c6e0bc21d826e85a8b7663ef5585".to_string(),
        });
        let json = serde_json::to_value(&d).unwrap();
        assert_eq!(json["proxy"]["kind"], "eip1167");
        assert_eq!(json["proxy"]["implementation"], "0x0b97657ddb31c6e0bc21d826e85a8b7663ef5585");
        assert!(json.get("proxyImpl").is_none(), "proxyImpl stays the EIP-1967 field");
    }

    #[test]
    fn address_detail_without_label_omits_keys() {
        // A plain EOA (no contract_labels row) must omit both keys entirely.
        let d = AddressDetail {
            address: "0xdeadbeef00000000000000000000000000000000".to_string(),
            balance: Some("0".to_string()),
            tx_count: 1,
            is_contract: false,
            code_hash: None,
            first_seen: None,
            last_seen: None,
            controlled_by_solana: false,
            solana_pubkey: None,
            label: None,
            label_detail: None,
            creator: None,
            app_name: None,
            proxy_impl: None,
            proxy: None,
            creation_tx: None,
            created: None,
            kind: crate::api::address_kind::AddressKind::Eoa,
        };
        let json = serde_json::to_string(&d).unwrap();
        assert!(
            !json.contains("\"label\""),
            "label should be omitted when None, got: {json}"
        );
        assert!(
            !json.contains("labelDetail"),
            "labelDetail should be omitted when None, got: {json}"
        );
    }

    #[test]
    fn address_detail_balance_is_a_string_or_a_present_null() {
        let mut d = AddressDetail {
            address: "0xdeadbeef00000000000000000000000000000000".to_string(),
            balance: Some("0".to_string()),
            tx_count: 1,
            is_contract: false,
            code_hash: None,
            first_seen: None,
            last_seen: None,
            controlled_by_solana: false,
            solana_pubkey: None,
            label: None,
            label_detail: None,
            creator: None,
            app_name: None,
            proxy_impl: None,
            proxy: None,
            creation_tx: None,
            created: None,
            kind: crate::api::address_kind::AddressKind::Eoa,
        };
        assert_eq!(serde_json::to_value(&d).unwrap()["balance"], "0");
        d.balance = None;
        let json = serde_json::to_value(&d).unwrap();
        assert!(json.get("balance").is_some_and(|v| v.is_null()), "key present as null: {json}");
    }

    // ── C3: token `kind` is nullable ────────────────────────────────────────
    // The `kind` column is nullable (migration 0213 dropped NOT NULL — NULL is
    // the "unclassified, needs probing" sentinel). The DTO must model it as
    // Option so a freshly-discovered token with kind=NULL doesn't fail decode
    // (latent 500 on the whole /tokens response). Some emits the value; None is
    // omitted (no fabricated 'ERC-20' — that's the audit's explicit forbid).
    #[test]
    fn token_summary_kind_some_emits_none_omits() {
        let classified = TokenSummary {
            address: "0x9a8b4cb7326033d72ca393c6b4c0d7fb904fa900".to_string(),
            symbol: Some("wUSDC".to_string()),
            name: Some("Wrapped USDC".to_string()),
            kind: Some("SPL".to_string()),
            holders: 3,
            supply: Some("1000000".to_string()),
            decimals: Some(6),
            circulating_supply: Some("1000000".to_string()),
            gated: None,
            restriction_module: None,
        };
        let json = serde_json::to_string(&classified).unwrap();
        assert!(
            json.contains("\"kind\":\"SPL\""),
            "kind=Some should serialize the value, got: {json}"
        );

        let unclassified = TokenSummary {
            address: "0xabc0000000000000000000000000000000000000".to_string(),
            symbol: None,
            name: None,
            kind: None,
            holders: 0,
            supply: None,
            decimals: None,
            circulating_supply: None,
            gated: None,
            restriction_module: None,
        };
        let json = serde_json::to_string(&unclassified).unwrap();
        assert!(
            !json.contains("kind"),
            "kind=None should be omitted entirely (no fabricated ERC-20), got: {json}"
        );
    }

    #[test]
    fn token_detail_kind_some_emits_none_omits() {
        let unclassified = TokenDetail {
            address: "0xabc0000000000000000000000000000000000000".to_string(),
            symbol: None,
            name: None,
            kind: None,
            holders: 0,
            supply: None,
            circulating_supply: None,
            decimals: None,
            updated_at: "2026-06-04T00:00:00+00:00".to_string(),
            mint: None,
            factory: None,
            creator: None,
            gated: None,
            restriction_module: None,
        };
        let json = serde_json::to_string(&unclassified).unwrap();
        assert!(
            !json.contains("kind"),
            "kind=None should be omitted entirely, got: {json}"
        );
    }

    // ── C5: settling Solana signature on tx detail ──────────────────────────
    // Every tx maps to its settling Solana signature via
    // `rome_via.evm_tx_sol_tx`; the detail endpoint surfaces it as
    // `solanaSettlementSig` (camelCase). Present when known; omitted when the
    // mapping row is absent (pending sync). Mirrors the `solana_signer` serde
    // contract.
    #[test]
    fn tx_solana_settlement_sig_serializes_camel_case() {
        let tx = Tx {
            hash: "0xabc".to_string(),
            status: TxStatus::Success,
            tx_type: TxType::Rhea,
            method: "0x".to_string(),
            from: "0x1234".to_string(),
            to: None,
            value: "0".to_string(),
            gas_used: None,
            gas_price: None,
            gas_recipient: None,
            priority_fee: None,
            base: None,
            gas_limit: None,
            tx_type_byte: None,
            timestamp: None,
            block_number: None,
            hook_executions: vec![],
            logs: vec![],
            logs_count: None,
            action_tags: vec![],
            solana_legs: vec![],
            origination: "ecdsa".to_string(),
            solana_signer: None,
            to_label: None,
            to_label_detail: None,
            to_app_name: None,
            transfers: vec![],
            solana_settlement_sig: Some(
                "5j7s8K9wELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf3xZ".to_string(),
            ),
            cpi_program: None,
            cpi_program_label: None,
            cpi_instruction: None,
            cpi_detail: None,
            contract_address: None,
            input_len: None,
            revert_reason: None,
            nonce: None,
            tx_index: None,
        };
        let json = serde_json::to_string(&tx).unwrap();
        assert!(
            json.contains("\"solanaSettlementSig\":\"5j7s8K9wELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf3xZ\""),
            "solanaSettlementSig should serialize with camelCase key, got: {json}"
        );
    }

    #[test]
    fn tx_without_solana_settlement_sig_omits_key() {
        let tx = Tx {
            hash: "0xdef".to_string(),
            status: TxStatus::Success,
            tx_type: TxType::Rhea,
            method: "0x".to_string(),
            from: "0x5678".to_string(),
            to: None,
            value: "0".to_string(),
            gas_used: None,
            gas_price: None,
            gas_recipient: None,
            priority_fee: None,
            base: None,
            gas_limit: None,
            tx_type_byte: None,
            timestamp: None,
            block_number: None,
            hook_executions: vec![],
            logs: vec![],
            logs_count: None,
            action_tags: vec![],
            solana_legs: vec![],
            origination: "ecdsa".to_string(),
            solana_signer: None,
            to_label: None,
            to_label_detail: None,
            to_app_name: None,
            transfers: vec![],
            solana_settlement_sig: None,
            cpi_program: None,
            cpi_program_label: None,
            cpi_instruction: None,
            cpi_detail: None,
            contract_address: None,
            input_len: None,
            revert_reason: None,
            nonce: None,
            tx_index: None,
        };
        let json = serde_json::to_string(&tx).unwrap();
        assert!(
            !json.contains("solanaSettlementSig"),
            "solanaSettlementSig should be omitted when None, got: {json}"
        );
    }

    // ── /stats/overview chain-wide aggregates (Fix C7) ───────────────────────
    // The Home dashboard + Tokens header consume these chain-wide totals.
    // Lock the JSON contract: camelCase keys + nested typeCounts object.
    /// The chain-wide Rhea/Remus/Romulus counts cost three whole-table scans of
    /// cross_chain_correlations — 87,627 buffers and 665 ms EACH, measured on
    /// hadrian at 13.4M rows — to produce three integers that nothing renders.
    /// The per-BLOCK counts (bounded by `ccc.block_number = eb.params_number`) are
    /// a different thing and stay; BlockList draws its distribution from those.
    ///
    /// Asserting absence, because re-adding the field is how the scans come back.
    #[test]
    fn stats_overview_does_not_carry_chain_wide_type_counts() {
        let s = StatsOverview {
            latest_block_number: 1,
            latest_slot: 2,
            source_max_slot: Some(3),
            total_txs: 4,
            tps_60s_estimate: 0.0,
            tx_count_total: 4,
            active_addresses: 0,
            token_count_total: 0,
            token_kind_counts: TokenKindCounts::default(),
            address_type_counts: AddressTypeCounts::default(),
        };
        let v = serde_json::to_value(&s).expect("serializes");
        let obj = v.as_object().expect("object");
        assert!(
            !obj.contains_key("typeCounts"),
            "chain-wide typeCounts must not be served: it costs 3x a 13.4M-row scan \
             per cache miss and no surface renders it. Per-block counts live on Block."
        );
    }

    /// `sourceMaxSlot` is what lights up the explorer's catching-up banner, and the
    /// deployed client keys on that exact camelCase name (rome-via
    /// `SyncBanner.tsx` / `api.ts`). serde's rename_all does the conversion, so a
    /// field rename here would not fail any Rust test — it would just make the
    /// banner permanently silent. Pin the wire name.
    #[test]
    fn stats_overview_exposes_source_max_slot_as_camel_case() {
        let s = StatsOverview {
            latest_block_number: 10,
            latest_slot: 999,
            source_max_slot: Some(1_500),
            total_txs: 0,
            tps_60s_estimate: 0.0,
            tx_count_total: 0,
            active_addresses: 0,
            token_count_total: 0,
            token_kind_counts: TokenKindCounts::default(),
            address_type_counts: AddressTypeCounts::default(),
        };
        let v = serde_json::to_value(&s).expect("serializes");
        assert_eq!(v["sourceMaxSlot"], 1_500);
        assert!(v.get("source_max_slot").is_none(), "must be camelCase on the wire");

        // Absent must serialize as null, NOT as 0 and NOT as latest_slot — either
        // would assert a lag the sync never reported.
        let unknown = StatsOverview { source_max_slot: None, ..s };
        let v2 = serde_json::to_value(&unknown).expect("serializes");
        assert!(v2["sourceMaxSlot"].is_null(), "unknown lag must be null: {v2}");
    }

    #[test]
    fn stats_overview_chainwide_aggregates_serialize_camel_case() {
        let s = StatsOverview {
            latest_block_number: 100,
            latest_slot: 999,
            source_max_slot: None,
            total_txs: 4242,
            tps_60s_estimate: 1.5,
            tx_count_total: 4242,
            active_addresses: 37,
            token_count_total: 12,
            token_kind_counts: TokenKindCounts::default(),
            address_type_counts: AddressTypeCounts::default(),
        };
        let json = serde_json::to_string(&s).unwrap();
        // new top-level chain-wide aggregate keys, all camelCase numbers
        assert!(json.contains("\"txCountTotal\":4242"), "txCountTotal camelCase number, got: {json}");
        assert!(json.contains("\"activeAddresses\":37"), "activeAddresses camelCase number, got: {json}");
        assert!(json.contains("\"tokenCountTotal\":12"), "tokenCountTotal camelCase number, got: {json}");
        // pre-existing fields preserved
        assert!(json.contains("\"latestBlockNumber\":100"), "latestBlockNumber preserved");
        assert!(json.contains("\"totalTxs\":4242"), "totalTxs preserved");
        // The chain-wide typeCounts object is deliberately GONE — it cost three
        // whole-table scans of a 13.4M-row table per cache miss and nothing rendered
        // it. Per-block counts live on Block and are bounded by block_number.
        assert!(
            !json.contains("typeCounts"),
            "chain-wide typeCounts must stay removed, got: {json}"
        );
    }

    #[test]
    fn stats_overview_empty_chain_serializes_zeros_without_type_counts() {
        let s = StatsOverview {
            latest_block_number: 0,
            latest_slot: 0,
            source_max_slot: None,
            total_txs: 0,
            tps_60s_estimate: 0.0,
            tx_count_total: 0,
            active_addresses: 0,
            token_count_total: 0,
            token_kind_counts: TokenKindCounts::default(),
            address_type_counts: AddressTypeCounts::default(),
        };
        let json = serde_json::to_string(&s).unwrap();
        assert!(
            !json.contains("typeCounts"),
            "chain-wide typeCounts must stay removed on an empty chain too, got: {json}"
        );
        assert!(json.contains("\"txCountTotal\":0"), "txCountTotal 0 on empty chain");
    }

    // ── SearchHit.kind (Fix 2 — token kind relabeling) ───────────────────────
    #[test]
    fn search_hit_kind_serializes_when_present() {
        let hit = SearchHit {
            entity_type: "token".to_string(),
            entity_id: "0xabc".to_string(),
            display_label: "WUSDC Wrapped USDC 0xabc".to_string(),
            url: "/token/0xabc".to_string(),
            kind: Some("SPL".to_string()),
        };
        let json = serde_json::to_string(&hit).unwrap();
        assert!(json.contains("\"kind\":\"SPL\""), "kind should serialize, got: {json}");
        assert!(json.contains("\"entityType\":\"token\""), "entityType camelCase preserved");
    }

    #[test]
    fn search_hit_kind_omitted_when_none() {
        let hit = SearchHit {
            entity_type: "address".to_string(),
            entity_id: "0xdef".to_string(),
            display_label: "0xdef".to_string(),
            url: "/address/0xdef".to_string(),
            kind: None,
        };
        let json = serde_json::to_string(&hit).unwrap();
        assert!(!json.contains("kind"), "None kind should be omitted, got: {json}");
    }

    // ── Fix 1: token kind breakdown on /stats/overview ───────────────────────
    // The Tokens header consumes a chain-wide per-kind breakdown so it can show
    // "Wrapped SPL / ERC-20 / Token-2022" instead of a lone always-0 tile. Lock
    // the exact JSON shape: nested `tokenKindCounts` object with `erc20` / `spl`
    // / `token2022` keys (all camelCase JSON numbers).
    #[test]
    fn token_kind_counts_serializes_camel_case() {
        let c = TokenKindCounts {
            erc20: 7,
            spl: 4,
            token2022: 2,
        };
        let json = serde_json::to_string(&c).unwrap();
        assert_eq!(
            json, "{\"erc20\":7,\"spl\":4,\"token2022\":2}",
            "TokenKindCounts must serialize exactly erc20/spl/token2022, got: {json}"
        );
    }

    // ── Fix 2: address type breakdown on /stats/overview ─────────────────────
    // The Addresses header consumes a chain-wide breakdown so it can show
    // "Contracts / EOAs / Synthetics" chain-wide. Lock the exact JSON shape:
    // nested `addressTypeCounts` object with `contracts` / `eoas` / `synthetics`.
    #[test]
    fn address_type_counts_serializes_camel_case() {
        let c = AddressTypeCounts {
            contracts: 3,
            eoas: 30,
            synthetics: 4,
        };
        let json = serde_json::to_string(&c).unwrap();
        assert_eq!(
            json, "{\"contracts\":3,\"eoas\":30,\"synthetics\":4}",
            "AddressTypeCounts must serialize exactly contracts/eoas/synthetics, got: {json}"
        );
    }

    // The two new breakdown objects must appear (nested, camelCase keys) on the
    // full StatsOverview response alongside the existing aggregates.
    #[test]
    fn stats_overview_breakdowns_serialize_camel_case() {
        let s = StatsOverview {
            latest_block_number: 100,
            latest_slot: 999,
            source_max_slot: None,
            total_txs: 4242,
            tps_60s_estimate: 1.5,
            tx_count_total: 4242,
            active_addresses: 37,
            token_count_total: 13,
            token_kind_counts: TokenKindCounts {
                erc20: 7,
                spl: 4,
                token2022: 2,
            },
            address_type_counts: AddressTypeCounts {
                contracts: 3,
                eoas: 30,
                synthetics: 4,
            },
        };
        let json = serde_json::to_string(&s).unwrap();
        assert!(
            json.contains("\"tokenKindCounts\":{\"erc20\":7,\"spl\":4,\"token2022\":2}"),
            "tokenKindCounts nested object, got: {json}"
        );
        assert!(
            json.contains("\"addressTypeCounts\":{\"contracts\":3,\"eoas\":30,\"synthetics\":4}"),
            "addressTypeCounts nested object, got: {json}"
        );
    }

    #[test]
    fn stats_overview_breakdowns_default_zero_on_empty_chain() {
        let s = StatsOverview {
            latest_block_number: 0,
            latest_slot: 0,
            source_max_slot: None,
            total_txs: 0,
            tps_60s_estimate: 0.0,
            tx_count_total: 0,
            active_addresses: 0,
            token_count_total: 0,
            token_kind_counts: TokenKindCounts::default(),
            address_type_counts: AddressTypeCounts::default(),
        };
        let json = serde_json::to_string(&s).unwrap();
        assert!(
            json.contains("\"tokenKindCounts\":{\"erc20\":0,\"spl\":0,\"token2022\":0}"),
            "empty-chain tokenKindCounts all-zero, got: {json}"
        );
        assert!(
            json.contains("\"addressTypeCounts\":{\"contracts\":0,\"eoas\":0,\"synthetics\":0}"),
            "empty-chain addressTypeCounts all-zero, got: {json}"
        );
    }

    // ── Fix 3: token list decimals + circulatingSupply ───────────────────────
    // The token LIST previously returned only raw `supply`, so the UI rendered a
    // raw undecimated integer. Add `decimals` + `circulatingSupply` (the same
    // derived value the detail endpoint computes for wrappers). Some emits;
    // circulatingSupply=None is omitted (decimals follows TokenDetail typing).
    #[test]
    fn token_summary_decimals_and_circulating_supply_emit() {
        let t = TokenSummary {
            address: "0x9a8b4cb7326033d72ca393c6b4c0d7fb904fa900".to_string(),
            symbol: Some("wUSDC".to_string()),
            name: Some("Wrapped USDC".to_string()),
            kind: Some("SPL".to_string()),
            holders: 3,
            supply: Some("0".to_string()),
            decimals: Some(6),
            circulating_supply: Some("162397368".to_string()),
            gated: None,
            restriction_module: None,
        };
        let json = serde_json::to_string(&t).unwrap();
        assert!(
            json.contains("\"decimals\":6"),
            "decimals should serialize as a JSON number, got: {json}"
        );
        assert!(
            json.contains("\"circulatingSupply\":\"162397368\""),
            "circulatingSupply should serialize as a camelCase string, got: {json}"
        );
    }

    #[test]
    fn token_summary_none_circulating_supply_omitted() {
        // Plain ERC-20: no derived circulating supply → the key is omitted; a
        // None decimals is omitted too (skip_serializing_if).
        let t = TokenSummary {
            address: "0xdeadbeef".to_string(),
            symbol: Some("LP".to_string()),
            name: Some("Uniswap V2".to_string()),
            kind: Some("ERC-20".to_string()),
            holders: 2,
            supply: Some("1000000000000000000".to_string()),
            decimals: None,
            circulating_supply: None,
            gated: None,
            restriction_module: None,
        };
        let json = serde_json::to_string(&t).unwrap();
        assert!(
            !json.contains("circulatingSupply"),
            "circulatingSupply=None should be omitted, got: {json}"
        );
        assert!(
            !json.contains("decimals"),
            "decimals=None should be omitted, got: {json}"
        );
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Redesign: EVM blocks, activity, apps (each endpoint sits behind a switch)
// ─────────────────────────────────────────────────────────────────────────────

/// One block of `GET /api/v1/blocks/evm`: a block that carries at least one EVM tx.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct EvmBlock {
    pub number: i64,
    pub slot: i64,
    pub tx_count: i64,
    /// Gas used, a decimal string.
    pub gas_used: String,
    /// Block time, ISO-8601 UTC.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
    /// Slots between this block and the next older EVM block; `null` when none is older.
    pub gap_below: Option<i64>,
}

/// `GET /api/v1/blocks/evm`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct EvmBlocksPage {
    pub items: Vec<EvmBlock>,
    /// First page only: slots between the chain head and the newest EVM block.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub head_gap: Option<i64>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

/// One minute of the activity sparkline.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SparkPoint {
    /// Unix time of the start of the minute.
    pub t: i64,
    pub txs: i64,
}

/// `GET /api/v1/stats/activity`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ActivityStats {
    pub txs_24h: i64,
    pub app_txs_24h: i64,
    pub evm_blocks_24h: i64,
    pub tps_1h: f64,
    pub app_tps_1h: f64,
    /// Record sustained tx/s (rank 1 of `throughput_peak_windows`); absent before one exists.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_tps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_at: Option<String>,
    /// 30 one-minute buckets, oldest first, ending with the last complete minute.
    pub sparkline: Vec<SparkPoint>,
    /// Start of the newest minute the rollup holds, ISO-8601 UTC.
    pub as_of: String,
    /// Seconds between the end of that minute and the lag reference (0 when it is the current
    /// minute). The reference is the clock, or with `activity_stale_guard` on the sync watermark
    /// (the clock when none), so an idle chain does not report a growing lag.
    pub rollup_lag_secs: i64,
}

/// One tab of `GET /api/v1/apps`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AppTab {
    pub key: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// `GET /api/v1/apps`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AppsResponse {
    pub apps: Vec<AppTab>,
}

/// One Rome DEX pool of `GET /api/v1/apps/pools`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RomeDexPool {
    pub pair: String,
    pub tier: String,
    /// `cp` (constant product) or `clmm` (concentrated).
    pub kind: String,
    pub tvl_usd: Option<f64>,
    /// True when the TVL is a lower bound (a token of the pool has no price).
    pub tvl_partial: bool,
    pub vol24h_usd: Option<f64>,
    pub vol7d_usd: Option<f64>,
    pub pool_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RomeDexTotals {
    pub tvl_usd: Option<f64>,
    pub tvl_partial: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RomeDexSnapshot {
    /// When the snapshot was fetched, ISO-8601 UTC.
    pub fetched_at: String,
    pub totals: RomeDexTotals,
    pub pools: Vec<RomeDexPool>,
}

/// One Aave market. `supplied` and `borrowed` are token amounts; the APYs are fractions
/// (0.0123 is 1.23 %).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AaveMarket {
    pub asset: String,
    pub supplied: Option<f64>,
    pub borrowed: Option<f64>,
    pub supply_apy: Option<f64>,
    pub borrow_apy: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AaveTotals {
    pub tvl_usd: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AaveSnapshot {
    pub fetched_at: String,
    pub totals: AaveTotals,
    pub markets: Vec<AaveMarket>,
}

/// `GET /api/v1/apps/pools`: each source is `null` until its first successful fetch, and for a
/// source that is not configured.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PoolsResponse {
    pub rome_dex: Option<RomeDexSnapshot>,
    /// Aave v3.
    pub aave: Option<AaveSnapshot>,
    /// Aave v4.
    pub aave_v4: Option<AaveSnapshot>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct BridgeAmount {
    pub count: i64,
    /// Raw integer amount; absent for the "Other tokens" group, whose tokens have no common unit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amount: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeHeld {
    /// Raw integer amount.
    pub amount: String,
    /// `held` (balance of the bridge) or `wrapped` (supply of the wrapped token).
    pub kind: String,
    pub read_at: String,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeAsset {
    /// The Rome token; absent for the "Other tokens" group.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    pub symbol: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decimals: Option<i32>,
    pub out: BridgeAmount,
    #[serde(rename = "in")]
    pub in_: BridgeAmount,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub held: Option<BridgeHeld>,
    /// Whether the asset's books balance: what it holds on Rome, as of one slot, against its
    /// transfers up to that slot. Only with the solgate_solana switch on, its replay caught up, and
    /// when the comparison is exact for the asset (see `BridgeBalance`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub balance: Option<BridgeBalance>,
    /// The origin key of the asset (what its transfers are grouped by); `null` on the "Other
    /// tokens" group. Only with `[features] solgate_solana` on and its replay caught up.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<Option<BridgeOrigin>>,
    /// Where the asset started; `null` on the "Other tokens" group. Same gate as `origin`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start: Option<Option<BridgeEnd>>,
}

/// The balance of one asset. Amounts are raw integer strings in the asset's origin unit.
/// `expected` is what its transfers say the asset holds (`out + rolledBack - in` for a Rome-origin
/// token the bridge holds, `in - out - rolledBack` for a wrapped one), `held` what it holds, and
/// `diff = held - expected` (signed). `state` is `balanced` at 0, else `off`. `asOfBlock` is the Rome
/// block `held` was read at; only the transfers up to that point are counted. `rolledBack` is the
/// sends a BackwardLET removed from the bridge's tree (still outflows here), present only when there
/// are any.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeBalance {
    pub expected: String,
    pub held: String,
    pub diff: String,
    pub state: String,
    pub as_of_block: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rolled_back: Option<BridgeAmount>,
}

/// The origin key of an asset: the network and token its transfers carry.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeOrigin {
    pub network_id: i64,
    pub address: String,
}

/// One end of a movement. `solana`: a Solana wallet; `rome`: an EVM wallet on this Rome chain;
/// `chain`: a connected chain (with `networkId` and `name`).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeEnd {
    pub end: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeChain {
    pub network_id: i64,
    pub name: String,
    pub out: i64,
    #[serde(rename = "in")]
    pub in_: i64,
    /// Of `out` / `in`, the transfers whose Rome side is a Solana wallet. Only with
    /// `[features] solgate_solana` on and its replay caught up.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub solana: Option<BridgeSolanaCount>,
}

/// Transfers whose Rome side is a Solana wallet, per direction.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
pub struct BridgeSolanaCount {
    pub out: i64,
    #[serde(rename = "in")]
    pub in_: i64,
}

/// The home of an EVM-born asset: the network and the token (the zero address is the network's coin).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeMintHome {
    pub network_id: i64,
    pub address: String,
    /// The network's name.
    pub name: String,
}

/// When and how Solgate's contracts on Rome added an asset.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeMintAdded {
    /// Block time of the event; absent when it is not known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
    pub tx_hash: String,
    /// The emitter: the SPL Adapter Factory (EVM-born) or the Asset Book (Solana-born).
    pub contract: String,
    /// `SetUp` or `MintRecorded`.
    pub event: String,
}

/// One Solana mint and its ERC-20 on Rome that Solgate carries today (`mints[]`).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeMint {
    /// The ERC-20 on Rome.
    pub token: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decimals: Option<i32>,
    /// The Solana mint, base58.
    pub mint: Option<String>,
    /// `evm` or `solana`.
    pub born: String,
    /// The home token of an EVM-born asset; `null` for a Solana-born one.
    pub home: Option<BridgeMintHome>,
    pub added: BridgeMintAdded,
    /// Where the pair started: `solana`, or the chain `home.networkId`.
    pub start: BridgeEnd,
    /// The ends the asset reached, other than its start: Solana, Rome, then chains in the
    /// `chains[]` order.
    pub went_to: Vec<BridgeEnd>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeTransfer {
    /// `out` or `in`.
    pub direction: String,
    /// Raw integer amount.
    pub amount: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decimals: Option<i32>,
    pub network_id: i64,
    /// The Rome-side user; absent when the transfer cannot be tied to one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rome_address: Option<String>,
    pub tx_hash: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block_ts: Option<String>,
    /// base58 pubkey of the Solana wallet when the Rome side is one. Only with
    /// `[features] solgate_solana` on and its replay caught up.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub solana_wallet: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct BridgeSince {
    pub block: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeTotals {
    pub out: i64,
    #[serde(rename = "in")]
    pub in_: i64,
    pub distinct_addresses: i64,
    pub connected_chains: i64,
}

/// `GET /api/v1/apps/bridge`.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeStats {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub bridge: String,
    pub network_id: i64,
    pub since: BridgeSince,
    pub totals: BridgeTotals,
    pub assets: Vec<BridgeAsset>,
    pub chains: Vec<BridgeChain>,
    /// The latest 20 transfers.
    pub recent: Vec<BridgeTransfer>,
    /// Transfers whose Rome side is a Solana wallet. Only with `[features] solgate_solana` on and
    /// its replay caught up (also `mints`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub solana: Option<BridgeSolanaCount>,
    /// The Solana mints and ERC-20s Solgate carries today, newest first.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mints: Option<Vec<BridgeMint>>,
    /// The issuer-path tokens found on chain. Only with `[features] solgate_pair_detail` on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub issuer_tokens: Option<Vec<IssuerToken>>,
}

/// An issuer-path token (`issuerTokens[]`): a Rome contract that sends or receives bridge messages
/// and holds a Solana mint's authority, or an escrow of it (born on Solana). One per mint.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IssuerToken {
    pub controller: String,
    pub symbol: String,
    pub mint: String,
    pub counterpart: IssuerCounterpart,
    pub first_seen: IssuerFirstSeen,
    /// `listed` or `not_listed` (in the Rome registry).
    pub registry: String,
    /// `evm` or `solana`.
    pub born: String,
    /// As [`PairDetail::tag`].
    pub tag: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IssuerCounterpart {
    pub network_id: i64,
    pub name: String,
    pub address: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IssuerFirstSeen {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
    pub tx_hash: String,
}

/// `GET /api/v1/apps/bridge/pairs/{originNetwork}/{originAddress}` and
/// `GET /api/v1/apps/bridge/issuer/{controller}`. Amounts are raw integer strings in `decimals`.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PairDetail {
    /// `open` or `issuer`.
    pub kind: String,
    pub symbol: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub decimals: u32,
    /// `evm` or `solana`.
    pub born: String,
    /// `open`, `issuer_controlled`, or `unknown` when an end's control was not read.
    pub tag: String,
    /// `listed` or `not_listed` (in the Rome registry).
    pub registry: String,
    pub origin: PairOrigin,
    pub ends: Vec<PairEnd>,
    pub made_bridgeable: PairMadeBridgeable,
    pub control: Vec<PairControl>,
    pub supply: PairSupply,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub balance: Option<BridgeBalance>,
    pub transfers_href: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PairOrigin {
    pub network_id: i64,
    pub name: String,
    pub address: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PairEnd {
    /// `solana`, `rome` or `chain`.
    pub end: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network_id: Option<i64>,
    pub name: String,
    pub address: String,
    /// `home`, `copy`, `rome_token`, `mint`, `controller` or `counterpart`.
    pub role: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PairMadeBridgeable {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ts: Option<String>,
    pub tx_hash: String,
    /// `factory`, `asset_book` or `issuer_messages`.
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caller: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PairControl {
    pub end: String,
    pub name: String,
    pub powers: Vec<PairPower>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extensions: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PairPower {
    pub power: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub holder: Option<String>,
    /// `bridge`, `none`, `issuer` or `unknown`.
    pub holder_kind: String,
    pub detected: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PairSupply {
    pub rows: Vec<PairSupplyRow>,
    /// What is on chains with no measure and in transit, computed; `null` when an input is missing
    /// or old, or the result is negative.
    pub bucket: Option<PairBucket>,
    /// Set when the measured copies exceed the lock.
    pub flag: Option<String>,
    /// The home lock is pooled for every AggLayer chain.
    pub pool_note: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PairSupplyRow {
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amount: Option<String>,
    pub measured: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PairBucket {
    pub amount: String,
    pub inputs_as_of: String,
}

/// One row of `GET /api/v1/apps/bridge/transfers`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeListItem {
    /// `out` or `in`.
    pub direction: String,
    pub network_id: i64,
    pub network_name: String,
    /// `solana` (the Rome side is a Solana wallet) or `evm`.
    pub wallet: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub solana_wallet: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rome_address: Option<String>,
    pub origin: BridgeOrigin,
    /// The Rome token (`token` in the answer); absent when the origin is not mapped.
    #[serde(rename = "token", skip_serializing_if = "Option::is_none")]
    pub erc20: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decimals: Option<i32>,
    /// Raw integer amount.
    pub amount: String,
    pub tx_hash: String,
    pub log_index: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block_ts: Option<String>,
}

/// A route in the summary: direction, other network and wallet kind, with its count.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeListRoute {
    pub direction: String,
    pub network_id: i64,
    pub network_name: String,
    pub wallet: String,
    pub count: i64,
    /// Raw integer amount; set only when the filter fixes one asset (one unit), else `null`.
    pub amount: Option<String>,
}

/// An asset in the summary.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeListAsset {
    pub origin: BridgeOrigin,
    #[serde(rename = "token", skip_serializing_if = "Option::is_none")]
    pub erc20: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decimals: Option<i32>,
    pub count: i64,
    /// Raw integer amount; `null` for an origin the bridge never mapped.
    pub amount: Option<String>,
}

/// The first page's summary of `GET /api/v1/apps/bridge/transfers`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeListSummary {
    pub total: i64,
    pub routes: Vec<BridgeListRoute>,
    /// The 12 assets with the most transfers.
    pub assets: Vec<BridgeListAsset>,
    /// How many more assets there are beyond `assets`.
    pub assets_more: i64,
}

/// `GET /api/v1/apps/bridge/transfers`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeTransferPage {
    pub items: Vec<BridgeListItem>,
    pub next_cursor: Option<String>,
    /// First page only (no `cursor`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<BridgeListSummary>,
}

/// One row of `GET /api/v1/apps/bridge/addresses`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeAddressItem {
    pub rome_address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub solana_wallet: Option<String>,
    pub out: i64,
    #[serde(rename = "in")]
    pub in_: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_ts: Option<String>,
    pub last_tx: String,
}

/// `GET /api/v1/apps/bridge/addresses`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct BridgeAddressPage {
    pub items: Vec<BridgeAddressItem>,
    pub next_cursor: Option<String>,
    /// First page only: the distinct Rome addresses (the Bridge tile's number).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total: Option<i64>,
}

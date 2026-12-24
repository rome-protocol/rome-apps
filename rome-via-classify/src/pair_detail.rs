//! The Solgate pair-detail facts rome-via-enrich stores and rome-via-api reads
//! (`rome_via.solgate_pair_detail.facts`), and the one query that says which pairs are live, so the
//! writer and the reader cannot drift. Amounts are raw integer strings; times are unix seconds.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const ZERO_ADDRESS: &str = "0x0000000000000000000000000000000000000000";

/// One row per live pair, the newest record of the origin key: `$1` chain, `$2` this chain's
/// AggLayer network id. Same rule as the Bridge page's `mints[]`.
pub const LIVE_PAIRS_SQL: &str = "
    SELECT DISTINCT ON (p.born, p.origin_network, p.origin_address)
           p.token, p.added_by, p.born, p.mint, p.origin_network, p.origin_address, p.adapter,
           p.added_ts, p.added_tx, p.symbol, p.name, p.decimals
    FROM (
        SELECT m.token, m.added_by, m.born, COALESCE(m.mint, tm.mint) AS mint,
               CASE WHEN m.born = 'solana' THEN $2::BIGINT ELSE m.origin_network END AS origin_network,
               CASE WHEN m.born = 'solana' THEN m.token ELSE m.origin_address END AS origin_address,
               m.adapter, m.added_ts, m.added_tx, m.added_slot,
               COALESCE(NULLIF(tk.symbol, ''), tm.symbol) AS symbol, tm.name,
               COALESCE(tk.decimals, tm.decimals::INT) AS decimals
        FROM rome_via.solgate_mints m
        LEFT JOIN rome_via.token_metadata tm ON tm.chain_id = m.chain_id AND tm.address = m.token
        LEFT JOIN LATERAL (
            SELECT k.symbol, k.decimals, k.chain_id
            FROM rome_via.solgate_tokens k
            WHERE k.chain_id = m.chain_id
              AND k.rome_token = COALESCE(m.adapter, m.token)
              AND (m.born = 'solana'
                   OR (k.origin_network = m.origin_network AND k.origin_address = m.origin_address))
            ORDER BY k.set_slot DESC NULLS LAST
            LIMIT 1
        ) tk ON true
        WHERE m.chain_id = $1 AND m.live = true AND (m.born = 'solana' OR tk.chain_id IS NOT NULL)
    ) p
    WHERE p.origin_network IS NOT NULL AND p.origin_address IS NOT NULL
    ORDER BY p.born, p.origin_network, p.origin_address, p.added_slot DESC";

/// One measured amount and when it was read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Figure {
    pub amount: String,
    pub as_of: i64,
}

/// What the Solana mint says (`MintReader.read`). Keys are base58; `None` = no such power.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MintFacts {
    /// In mint units.
    pub supply: String,
    pub decimals: u8,
    pub mint_authority: Option<String>,
    pub freeze_authority: Option<String>,
    pub close_authority: Option<String>,
    pub pause_authority: Option<String>,
    pub hook_authority: Option<String>,
    pub hook_program: Option<String>,
    pub fee_authority: Option<String>,
    /// The higher of the two fee epochs.
    pub fee_bps: u16,
    pub permanent_delegate: Option<String>,
    /// Token-2022 extension names.
    pub extensions: Vec<String>,
    pub as_of: i64,
}

/// One best-effort read of an EVM control. `detected` false is "not detected", never "none".
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Probe {
    pub detected: bool,
    pub holder: Option<String>,
    pub as_of: i64,
}

/// The controls of an EVM token; `None` = never read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct EvmControl {
    pub owner: Option<Probe>,
    pub pause: Option<Probe>,
    pub blacklist: Option<Probe>,
    pub proxy_admin: Option<Probe>,
}

/// The home chain of an EVM-born token.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HomeFacts {
    pub network_id: u32,
    pub lock: Option<Figure>,
    /// Absent for the chain's native coin.
    pub total: Option<Figure>,
    pub control: EvmControl,
}

/// One measured chain that is not the home. `supply` `None` and not `gas_coin` = not read yet.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CopyFacts {
    /// The copy's token; `None` when the chain has none.
    pub address: Option<String>,
    pub supply: Option<Figure>,
    /// The copy is this chain's gas coin, so it is not measured.
    pub gas_coin: bool,
}

/// The token behind an issuer's counterpart contract, where readable.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CounterpartToken {
    pub network_id: u32,
    pub address: String,
    pub symbol: Option<String>,
    pub decimals: Option<u8>,
    pub supply: Option<Figure>,
    pub control: EvmControl,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PairFacts {
    /// The worker's read interval, so the reader knows how old a figure may be.
    pub interval_secs: u64,
    /// Origin decimals.
    pub decimals: Option<u8>,
    pub mint: Option<MintFacts>,
    /// The bridge's own key on the mint, base58: the adapter PDA (EVM-born pair) or the issuer's
    /// controller PDA. `None` for a Solana-born pair.
    pub pda: Option<String>,
    /// Born on Solana only: what the controller's escrow holds, in mint units.
    pub escrow: Option<Figure>,
    pub home: Option<HomeFacts>,
    /// Keyed by network id: every configured chain that is neither the home nor this chain.
    pub copies: BTreeMap<u32, CopyFacts>,
    pub counterpart: Option<CounterpartToken>,
}

//! Server-side address-kind classification for `GET /addresses/:address`.
//!
//! Mirrors the client resolver in rome-via `src/lib/address-kind.ts` —
//! precedence is address-intrinsic facts (burn sentinel, precompiles) over
//! indexer-derived facts (token, contract) over behavioral facts
//! (Solana-controlled), with EOA as the fallthrough. `factory` is deliberately
//! NOT a server kind: canonical-factory membership is deploy-time config
//! (`/config.json#canonicalFactories`), so the client refines `contract` →
//! `factory` itself. When you change the precedence here, mirror it in the
//! client resolver or the two will drift.

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AddressKind {
    Burn,
    PrecompileRome,
    PrecompileEth,
    Token,
    Contract,
    SolAccount,
    Eoa,
}

const ZERO_ADDRESS: &str = "0x0000000000000000000000000000000000000000";

/// The four Rome precompiles (lowercased). Same set the tx classifier in
/// `classify.rs` detects by address.
const ROME_PRECOMPILES: [&str; 4] = [
    "0xff00000000000000000000000000000000000007", // System
    "0xff00000000000000000000000000000000000008", // Solana CPI
    "0xff00000000000000000000000000000000000009", // Helper
    "0x4200000000000000000000000000000000000016", // Withdraw
];

/// Standard Ethereum precompiles 0x01–0x0a, all implemented by rome-evm.
fn is_eth_precompile(addr_lower: &str) -> bool {
    let Some(hex) = addr_lower.strip_prefix("0x") else {
        return false;
    };
    if hex.len() != 40 || !hex[..38].bytes().all(|b| b == b'0') {
        return false;
    }
    matches!(
        u8::from_str_radix(&hex[38..], 16),
        Ok(n) if (1..=0x0a).contains(&n)
    )
}

/// Addresses whose kind is fixed by the address itself: the burn address, the
/// four Rome precompiles and the Ethereum precompiles 0x01-0x0a, lowercased.
///
/// `classify_address_kind` already puts these first, so their `kind` never
/// depends on code or stats. The `address_kind_from_code` switch must not move
/// their `isContract` either, so the SQL that applies the switch skips them.
pub fn intrinsic_kind_addresses() -> Vec<String> {
    let mut v = vec![ZERO_ADDRESS.to_string()];
    v.extend(ROME_PRECOMPILES.iter().map(|a| a.to_string()));
    v.extend((1u8..=0x0a).map(|n| format!("0x{n:040x}")));
    v
}

/// Whether an address counts as a contract.
///
/// `stats_is_contract` is `address_stats.is_contract` (false when the address
/// has no `address_stats` row). `has_code` is `contract_labels.has_code`: `Some(true)`
/// means the label worker saw code at the address with `eth_getCode`, `None`
/// means it has not probed it or there is no label row.
///
/// With `from_code` off (the `address_kind_from_code` switch) this is just
/// `stats_is_contract`, which is how it behaved before the switch existed.
/// With it on, confirmed code also makes the address a contract. A contract
/// nobody has called yet has no `address_stats` row, so without this it was
/// reported as a wallet. Burn and precompile addresses are left as they were.
///
/// This feeds the `is_contract` input of [`classify_address_kind`], which
/// still puts the burn address, the precompiles and tokens first.
pub fn effective_is_contract(
    address: &str,
    stats_is_contract: bool,
    has_code: Option<bool>,
    from_code: bool,
) -> bool {
    if stats_is_contract {
        return true;
    }
    if !from_code || has_code != Some(true) {
        return false;
    }
    let addr = address.to_lowercase();
    !intrinsic_kind_addresses().contains(&addr)
}

/// First match wins, top to bottom.
pub fn classify_address_kind(
    address: &str,
    is_token: bool,
    is_contract: bool,
    controlled_by_solana: bool,
) -> AddressKind {
    let addr = address.to_lowercase();
    if addr == ZERO_ADDRESS {
        return AddressKind::Burn;
    }
    if ROME_PRECOMPILES.contains(&addr.as_str()) {
        return AddressKind::PrecompileRome;
    }
    if is_eth_precompile(&addr) {
        return AddressKind::PrecompileEth;
    }
    if is_token {
        return AddressKind::Token;
    }
    if is_contract {
        return AddressKind::Contract;
    }
    if controlled_by_solana {
        return AddressKind::SolAccount;
    }
    AddressKind::Eoa
}

#[cfg(test)]
mod tests {
    use super::*;

    const ZERO: &str = "0x0000000000000000000000000000000000000000";
    const CPI: &str = "0xff00000000000000000000000000000000000008";
    const ECRECOVER: &str = "0x0000000000000000000000000000000000000001";
    const KZG: &str = "0x000000000000000000000000000000000000000a";
    const EOA: &str = "0x1111111111111111111111111111111111111111";

    #[test]
    fn burn_wins_over_everything() {
        assert_eq!(classify_address_kind(ZERO, true, true, true), AddressKind::Burn);
    }

    #[test]
    fn rome_precompiles_win_over_data_kinds() {
        for addr in [
            "0xff00000000000000000000000000000000000007",
            CPI,
            "0xff00000000000000000000000000000000000009",
            "0x4200000000000000000000000000000000000016",
        ] {
            assert_eq!(
                classify_address_kind(addr, true, true, true),
                AddressKind::PrecompileRome
            );
        }
    }

    #[test]
    fn eth_precompile_range_is_01_to_0a() {
        assert_eq!(classify_address_kind(ECRECOVER, false, false, false), AddressKind::PrecompileEth);
        assert_eq!(classify_address_kind(KZG, false, false, false), AddressKind::PrecompileEth);
        assert_eq!(
            classify_address_kind("0x000000000000000000000000000000000000000b", false, false, false),
            AddressKind::Eoa
        );
    }

    #[test]
    fn token_beats_contract_beats_sol_account_beats_eoa() {
        assert_eq!(classify_address_kind(EOA, true, true, true), AddressKind::Token);
        assert_eq!(classify_address_kind(EOA, false, true, true), AddressKind::Contract);
        assert_eq!(classify_address_kind(EOA, false, false, true), AddressKind::SolAccount);
        assert_eq!(classify_address_kind(EOA, false, false, false), AddressKind::Eoa);
    }

    const MULTICALL: &str = "0xd6e0b13ea70aea0d44db083544f01d8b7693a759";

    #[test]
    fn switch_off_ignores_has_code() {
        // Exactly today's behaviour: only the address_stats flag counts.
        assert!(!effective_is_contract(MULTICALL, false, Some(true), false));
        assert!(!effective_is_contract(MULTICALL, false, None, false));
        assert!(effective_is_contract(MULTICALL, true, Some(false), false));
        assert!(effective_is_contract(MULTICALL, true, None, false));
    }

    #[test]
    fn switch_on_confirmed_code_makes_a_contract_without_stats() {
        assert!(effective_is_contract(MULTICALL, false, Some(true), true));
        // Not probed, probed-and-empty, or no label row: still not a contract.
        assert!(!effective_is_contract(MULTICALL, false, None, true));
        assert!(!effective_is_contract(MULTICALL, false, Some(false), true));
        // address_stats saying contract still wins.
        assert!(effective_is_contract(MULTICALL, true, Some(false), true));
    }

    #[test]
    fn upper_case_address_is_treated_the_same() {
        let upper = MULTICALL.to_uppercase().replace("0X", "0x");
        assert!(effective_is_contract(&upper, false, Some(true), true));
    }

    #[test]
    fn contract_without_stats_row_is_a_wallet_off_and_a_contract_on() {
        // A registry-named contract nobody has called (Rubicon Multicall3):
        // no address_stats row, has_code = true.
        let off = effective_is_contract(MULTICALL, false, Some(true), false);
        let on = effective_is_contract(MULTICALL, false, Some(true), true);
        assert_eq!(classify_address_kind(MULTICALL, false, off, false), AddressKind::Eoa);
        assert_eq!(classify_address_kind(MULTICALL, false, on, false), AddressKind::Contract);
    }

    #[test]
    fn switch_on_leaves_precompile_burn_and_token_kinds_alone() {
        // Burn and every precompile keep their kind AND their isContract, even
        // if a label row claims code there.
        for addr in intrinsic_kind_addresses() {
            let on = effective_is_contract(&addr, false, Some(true), true);
            assert!(!on, "{addr} must not become a contract");
            let off = effective_is_contract(&addr, false, Some(true), false);
            assert_eq!(
                classify_address_kind(&addr, false, on, false),
                classify_address_kind(&addr, false, off, false),
                "{addr}: kind must not depend on the switch"
            );
        }
        // A token keeps its kind when the switch makes it a contract too.
        let on = effective_is_contract(EOA, false, Some(true), true);
        assert!(on);
        assert_eq!(classify_address_kind(EOA, true, on, false), AddressKind::Token);
    }

    #[test]
    fn intrinsic_addresses_cover_burn_rome_and_eth_precompiles() {
        let v = intrinsic_kind_addresses();
        assert_eq!(v.len(), 1 + 4 + 10);
        assert!(v.contains(&ZERO.to_string()));
        assert!(v.contains(&CPI.to_string()));
        assert!(v.contains(&ECRECOVER.to_string()));
        assert!(v.contains(&KZG.to_string()));
        assert!(!v.contains(&"0x000000000000000000000000000000000000000b".to_string()));
    }

    #[test]
    fn case_insensitive_on_address() {
        let upper = CPI.to_uppercase().replace("0X", "0x");
        assert_eq!(classify_address_kind(&upper, false, false, false), AddressKind::PrecompileRome);
    }

    #[test]
    fn serializes_snake_case() {
        assert_eq!(
            serde_json::to_string(&AddressKind::PrecompileRome).unwrap(),
            "\"precompile_rome\""
        );
        assert_eq!(serde_json::to_string(&AddressKind::SolAccount).unwrap(), "\"sol_account\"");
        assert_eq!(serde_json::to_string(&AddressKind::Eoa).unwrap(), "\"eoa\"");
    }
}

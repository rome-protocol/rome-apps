//! Balance changes of one transaction, built at read time from data already stored (the same
//! tx the detail endpoint reads): the sender's gas (and the gas recipient's credit of it) and the
//! top-level value, ERC-20 transfers and SPL movements. No inner native value: that needs the
//! program to record nested calls.
//!
//! `GET /txs/:hash/balance-changes`, behind `[features] tx_balance_changes` (404 while off).
//! ERC-20 and native changes are netted per (address, asset); a zero net is left out. SPL movements
//! come from the settling Solana tx's own balance deltas, so they are per token account.
use std::collections::BTreeMap;
use std::str::FromStr;

use axum::{
    extract::{Path, State},
    response::IntoResponse,
    Json,
};
use bigdecimal::BigDecimal;
use serde::Serialize;
use utoipa::ToSchema;

use crate::api::models::{Tx, TxStatus};
use crate::api::txs::get_tx_internal;
use crate::{error::AppError, state::AppState};

/// ERC-20 transfers read per response.
pub const MAX_TRANSFERS: usize = 200;
/// Decimals of the native gas token's wei amounts.
const NATIVE_DECIMALS: i16 = 18;

#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BalanceChange {
    /// `native`, `erc20` or `spl`.
    pub kind: String,
    /// EVM address (`native`, `erc20`) or the SPL token account's owner, else its address (`spl`).
    pub address: String,
    /// ERC-20 contract or SPL mint; absent for `native`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decimals: Option<i16>,
    /// Signed change in base units, a decimal string.
    pub delta: String,
    /// `delta` shifted by `decimals`; absent when the decimals are unknown.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_display: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BalanceChanges {
    pub hash: String,
    /// The sender's gas fee in wei, a plain integer: `"0"` for a tx that paid nothing (zero gas
    /// price or zero gas, so no gas row in `changes`). Absent while the tx is pending or its stored
    /// gas data is incomplete.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gas_fee: Option<String>,
    pub changes: Vec<BalanceChange>,
    /// Incomplete: more ERC-20 transfers than `MAX_TRANSFERS` (the later ones are not counted), or
    /// the Solana token movements were cut in the tx's `cpiDetail`.
    pub truncated: bool,
}

fn big(s: &str) -> Option<BigDecimal> {
    BigDecimal::from_str(s).ok()
}

type Key = (u8, String, String);
type Net = (BigDecimal, Option<String>, Option<i16>);

fn add(
    map: &mut BTreeMap<Key, Net>,
    key: (u8, String, String),
    d: BigDecimal,
    symbol: Option<String>,
    decimals: Option<i16>,
) {
    let e = map
        .entry(key)
        .or_insert((BigDecimal::from(0), symbol, decimals));
    e.0 += d;
}

/// The balance changes the stored tx gives. Pure.
pub fn build_balance_changes(tx: &Tx) -> BalanceChanges {
    // (order, address, asset) -> (net, symbol, decimals); order 0 native, 1 erc20, 2 spl.
    let mut nets = BTreeMap::new();
    let failed = tx.status == TxStatus::Failed;
    let pending = tx.status == TxStatus::Pending;

    // Gas: gas used times the effective price, paid by the sender, also when the tx failed.
    let fee = match (
        tx.gas_used.as_deref().and_then(big),
        tx.gas_price.as_deref().and_then(big),
    ) {
        (Some(used), Some(price)) => Some(used * price),
        _ => None,
    };
    let gas_fee = fee
        .as_ref()
        .filter(|_| !pending)
        .map(|f| plain_integer(f).unwrap_or_else(|| f.normalized().to_string()));
    if let (Some(fee), false) = (fee, pending) {
        // The program moves the same fee to the gas recipient, so the native rows sum to zero.
        if let Some(recipient) = &tx.gas_recipient {
            add(
                &mut nets,
                (0, recipient.to_ascii_lowercase(), String::new()),
                fee.clone(),
                None,
                Some(NATIVE_DECIMALS),
            );
        }
        add(
            &mut nets,
            (0, tx.from.to_ascii_lowercase(), String::new()),
            -fee,
            None,
            Some(NATIVE_DECIMALS),
        );
    }
    // The top-level value moves only when the tx succeeded.
    if !failed && !pending {
        let value = big(&tx.value).unwrap_or_default();
        let recipient = tx.to.clone().or_else(|| tx.contract_address.clone());
        if let (true, Some(to)) = (value.sign() == bigdecimal::num_bigint::Sign::Plus, recipient) {
            add(
                &mut nets,
                (0, tx.from.to_ascii_lowercase(), String::new()),
                -value.clone(),
                None,
                Some(NATIVE_DECIMALS),
            );
            add(
                &mut nets,
                (0, to.to_ascii_lowercase(), String::new()),
                value,
                None,
                Some(NATIVE_DECIMALS),
            );
        }
    }
    let truncated =
        tx.transfers.len() > MAX_TRANSFERS || tx.cpi_detail.as_ref().is_some_and(|d| d.truncated);
    for t in tx.transfers.iter().take(MAX_TRANSFERS) {
        let Some(amount) = big(&t.amount_raw) else {
            continue;
        };
        let asset = t.token_address.to_ascii_lowercase();
        add(
            &mut nets,
            (1, t.from.to_ascii_lowercase(), asset.clone()),
            -amount.clone(),
            t.symbol.clone(),
            t.decimals,
        );
        add(
            &mut nets,
            (1, t.to.to_ascii_lowercase(), asset),
            amount,
            t.symbol.clone(),
            t.decimals,
        );
    }
    if let Some(detail) = &tx.cpi_detail {
        for m in &detail.token_movements {
            let Some(delta) = big(&m.delta) else { continue };
            let holder = m
                .owner
                .clone()
                .or_else(|| m.token_account.clone())
                .unwrap_or_default();
            // One row per token account: two accounts of one owner stay two rows.
            let key_asset = format!("{}|{}", m.mint, m.token_account.clone().unwrap_or_default());
            add(
                &mut nets,
                (2, holder, key_asset),
                delta,
                m.symbol.clone(),
                Some(i16::from(m.decimals)),
            );
        }
    }

    let changes = nets
        .into_iter()
        .filter(|(_, (net, _, _))| net.sign() != bigdecimal::num_bigint::Sign::NoSign)
        .map(|((kind, address, asset), (net, symbol, decimals))| {
            let delta = net.normalized().to_string();
            // `normalized()` may print an integer in exponent form for large trailing zeros; keep
            // base units as a plain integer string.
            let delta = plain_integer(&net).unwrap_or(delta);
            let asset = match kind {
                0 => None,
                2 => asset.split('|').next().map(str::to_string),
                _ => Some(asset),
            };
            BalanceChange {
                kind: ["native", "erc20", "spl"][kind as usize].to_string(),
                address,
                asset,
                symbol,
                decimals,
                delta_display: decimals.map(|d| plain_display(&delta, d)),
                delta,
            }
        })
        .collect();
    BalanceChanges {
        hash: tx.hash.clone(),
        gas_fee,
        changes,
        truncated,
    }
}

/// A base-unit integer string shifted by `decimals` as a plain decimal: no exponent, full
/// precision, no trailing zeros (`-12650000` at 18 decimals is `-0.00000000001265`).
fn plain_display(raw: &str, decimals: i16) -> String {
    let (neg, digits) = match raw.strip_prefix('-') {
        Some(d) => (true, d),
        None => (false, raw),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return raw.to_string();
    }
    let digits = digits.trim_start_matches('0');
    let d = decimals.max(0) as usize;
    let padded = format!("{digits:0>width$}", width = d + 1);
    let (int, frac) = padded.split_at(padded.len() - d);
    let frac = frac.trim_end_matches('0');
    let sign = if neg && (int != "0" || !frac.is_empty()) {
        "-"
    } else {
        ""
    };
    if frac.is_empty() {
        format!("{sign}{int}")
    } else {
        format!("{sign}{int}.{frac}")
    }
}

/// An integer-valued `BigDecimal` as a plain digit string (with a leading `-` when negative).
fn plain_integer(v: &BigDecimal) -> Option<String> {
    let (int, exp) = v.normalized().as_bigint_and_exponent();
    if exp > 0 {
        return None;
    }
    let mut s = int.to_string();
    if exp < 0 {
        s.push_str(&"0".repeat((-exp) as usize));
    }
    Some(s)
}

#[utoipa::path(
    get,
    path = "/api/v1/txs/{hash}/balance-changes",
    params(("hash" = String, Path, description = "Transaction hash (0x-prefixed)")),
    responses(
        (status = 200, description = "Balance changes of the tx", body = BalanceChanges),
        (status = 404, description = "Unknown tx, or the switch is off", body = crate::error::ProblemJson)
    ),
    tag = "txs"
)]
pub async fn get_balance_changes(
    State(state): State<AppState>,
    Path(hash): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    if !state.features.tx_balance_changes {
        return Err(AppError::NotFound("not found".into()));
    }
    let tx = get_tx_internal(&state, &hash).await?;
    Ok(Json(build_balance_changes(&tx)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::models::{CpiDetail, CpiTokenMovement, DecodedTransfer, TxType};

    fn tx() -> Tx {
        Tx {
            hash: "0xabc".into(),
            status: TxStatus::Success,
            tx_type: TxType::Rhea,
            method: "0x".into(),
            from: "0xAAAA".into(),
            to: Some("0xBBBB".into()),
            value: "1000000000000000000".into(),
            gas_used: Some("100".into()),
            gas_price: Some("2000000000".into()),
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
            origination: "ecdsa".into(),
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
        }
    }

    fn transfer(from: &str, to: &str, amount: &str) -> DecodedTransfer {
        DecodedTransfer {
            token_address: "0x00000000000000000000000000000000000000c1".into(),
            symbol: Some("wUSDC".into()),
            decimals: Some(6),
            from: from.into(),
            to: to.into(),
            amount_raw: amount.into(),
            amount_display: None,
        }
    }

    #[test]
    fn gas_and_value_net_on_the_sender() {
        let r = build_balance_changes(&tx());
        assert_eq!(r.changes.len(), 2);
        // fee 100 * 2e9 = 2e11, value 1e18: sender -1000000200000000000, recipient +1e18.
        assert_eq!(r.changes[0].address, "0xaaaa");
        assert_eq!(r.changes[0].delta, "-1000000200000000000");
        assert_eq!(r.changes[0].kind, "native");
        assert_eq!(r.changes[1].address, "0xbbbb");
        assert_eq!(r.changes[1].delta, "1000000000000000000");
        assert_eq!(r.changes[1].delta_display.as_deref(), Some("1"));
    }

    #[test]
    fn a_failed_tx_costs_gas_and_moves_no_value() {
        let mut t = tx();
        t.status = TxStatus::Failed;
        let r = build_balance_changes(&t);
        assert_eq!(r.changes.len(), 1);
        assert_eq!(r.changes[0].delta, "-200000000000");
        let mut t = tx();
        t.status = TxStatus::Pending;
        assert!(build_balance_changes(&t).changes.is_empty());
    }

    #[test]
    fn a_creation_credits_the_new_contract() {
        let mut t = tx();
        t.to = None;
        t.contract_address = Some("0xCCCC".into());
        let r = build_balance_changes(&t);
        assert!(r
            .changes
            .iter()
            .any(|c| c.address == "0xcccc" && c.delta == "1000000000000000000"));
    }

    #[test]
    fn erc20_transfers_net_per_address_and_a_zero_net_is_dropped() {
        let mut t = tx();
        t.value = "0".into();
        t.gas_used = None;
        t.transfers = vec![
            transfer("0x1", "0x2", "5000000"),
            transfer("0x2", "0x3", "5000000"),
            transfer("0x3", "0x1", "1"),
        ];
        let r = build_balance_changes(&t);
        // 0x1: -5000000 + 1; 0x2: +5000000 - 5000000 = 0 (dropped); 0x3: +5000000 - 1.
        let by: Vec<(&str, &str)> = r
            .changes
            .iter()
            .map(|c| (c.address.as_str(), c.delta.as_str()))
            .collect();
        assert_eq!(by, vec![("0x1", "-4999999"), ("0x3", "4999999")]);
        assert_eq!(r.changes[0].delta_display.as_deref(), Some("-4.999999"));
        assert_eq!(r.changes[0].asset.as_deref(), Some("0x00000000000000000000000000000000000000c1"));
        assert_eq!(r.changes[0].symbol.as_deref(), Some("wUSDC"));
    }

    #[test]
    fn transfers_beyond_the_cap_are_not_counted() {
        let mut t = tx();
        t.value = "0".into();
        t.gas_used = None;
        t.transfers = (0..MAX_TRANSFERS + 3)
            .map(|_| transfer("0x1", "0x2", "1"))
            .collect();
        let r = build_balance_changes(&t);
        assert!(r.truncated);
        assert_eq!(r.changes[0].delta, format!("-{MAX_TRANSFERS}"));
    }

    #[test]
    fn spl_movements_are_one_row_per_token_account() {
        let mut t = tx();
        t.value = "0".into();
        t.gas_used = None;
        t.cpi_detail = Some(CpiDetail {
            version: 1,
            sol_signature: "sig".into(),
            calls: vec![],
            token_movements: vec![
                CpiTokenMovement {
                    token_account: Some("acct1".into()),
                    owner: Some("own".into()),
                    mint: "MINT".into(),
                    symbol: Some("USDC".into()),
                    decimals: 6,
                    delta: "-11067064".into(),
                    delta_display: String::new(),
                },
                CpiTokenMovement {
                    token_account: Some("acct2".into()),
                    owner: Some("own".into()),
                    mint: "MINT".into(),
                    symbol: Some("USDC".into()),
                    decimals: 6,
                    delta: "11067064".into(),
                    delta_display: String::new(),
                },
            ],
            truncated: false,
        });
        let r = build_balance_changes(&t);
        assert_eq!(r.changes.len(), 2);
        assert!(r
            .changes
            .iter()
            .all(|c| c.kind == "spl" && c.asset.as_deref() == Some("MINT")));
        assert_eq!(r.changes[0].delta_display.as_deref(), Some("-11.067064"));
    }

    #[test]
    fn cut_spl_movements_mark_the_changes_truncated() {
        let mut t = tx();
        t.cpi_detail = Some(CpiDetail {
            version: 1,
            sol_signature: "sig".into(),
            calls: vec![],
            token_movements: vec![],
            truncated: true,
        });
        assert!(build_balance_changes(&t).truncated);
        t.cpi_detail.as_mut().unwrap().truncated = false;
        assert!(!build_balance_changes(&t).truncated);
    }

    #[test]
    fn small_amounts_are_plain_decimals_not_exponents() {
        // 12,650,000 wei of an 18-decimal token.
        assert_eq!(plain_display("-12650000", 18), "-0.00000000001265");
        assert_eq!(plain_display("1", 18), "0.000000000000000001");
        assert_eq!(plain_display("1000000000000000000", 18), "1");
        assert_eq!(plain_display("1500000000000000000", 18), "1.5");
        assert_eq!(plain_display("-4999999", 6), "-4.999999");
        assert_eq!(plain_display("123456789", 0), "123456789");
        assert_eq!(plain_display("0", 6), "0");
        assert_eq!(plain_display("not a number", 6), "not a number");
        // Through the builder: a sender that only pays a tiny gas fee.
        let mut t = tx();
        t.value = "0".into();
        t.gas_used = Some("10".into());
        t.gas_price = Some("1265000".into());
        let r = build_balance_changes(&t);
        assert_eq!(r.changes[0].delta, "-12650000");
        assert_eq!(
            r.changes[0].delta_display.as_deref(),
            Some("-0.00000000001265")
        );
        assert!(r.changes[0]
            .delta_display
            .as_deref()
            .unwrap()
            .bytes()
            .all(|b| b == b'-' || b == b'.' || b.is_ascii_digit()));
    }

    #[test]
    fn a_tx_that_paid_nothing_says_so_the_same_way() {
        for (used, price) in [("0", "0"), ("10000", "0"), ("0", "5")] {
            let mut t = tx();
            t.value = "0".into();
            t.gas_used = Some(used.into());
            t.gas_price = Some(price.into());
            let r = build_balance_changes(&t);
            assert!(r.changes.is_empty(), "{used} {price}");
            assert_eq!(r.gas_fee.as_deref(), Some("0"), "{used} {price}");
            // Failed too.
            t.status = TxStatus::Failed;
            assert_eq!(build_balance_changes(&t).gas_fee.as_deref(), Some("0"));
        }
        // A paying tx names the fee that is also its sender row.
        let r = build_balance_changes(&tx());
        assert_eq!(r.gas_fee.as_deref(), Some("200000000000"));
        let mut t = tx();
        t.status = TxStatus::Failed;
        assert_eq!(
            build_balance_changes(&t).gas_fee.as_deref(),
            Some("200000000000")
        );
        // Unknown or pending: no claim.
        let mut t = tx();
        t.gas_price = None;
        assert_eq!(build_balance_changes(&t).gas_fee, None);
        let mut t = tx();
        t.status = TxStatus::Pending;
        assert_eq!(build_balance_changes(&t).gas_fee, None);
    }

    #[test]
    fn missing_gas_data_leaves_the_fee_out() {
        let mut t = tx();
        t.gas_price = None;
        let r = build_balance_changes(&t);
        assert_eq!(r.changes[0].delta, "-1000000000000000000");
    }

    fn native_by(r: &BalanceChanges) -> Vec<(&str, &str)> {
        r.changes
            .iter()
            .filter(|c| c.kind == "native")
            .map(|c| (c.address.as_str(), c.delta.as_str()))
            .collect()
    }

    fn native_sum(r: &BalanceChanges) -> BigDecimal {
        r.changes
            .iter()
            .filter(|c| c.kind == "native")
            .map(|c| big(&c.delta).unwrap())
            .sum()
    }

    #[test]
    fn the_gas_recipient_is_credited_the_fee_on_success() {
        let mut t = tx();
        t.gas_recipient = Some("0xGGGG".into());
        let r = build_balance_changes(&t);
        assert_eq!(
            native_by(&r),
            vec![
                ("0xaaaa", "-1000000200000000000"),
                ("0xbbbb", "1000000000000000000"),
                ("0xgggg", "200000000000"),
            ]
        );
        assert_eq!(native_sum(&r), BigDecimal::from(0));
    }

    #[test]
    fn a_failed_tx_credits_the_gas_recipient_and_moves_no_value() {
        let mut t = tx();
        t.status = TxStatus::Failed;
        t.gas_recipient = Some("0xGGGG".into());
        let r = build_balance_changes(&t);
        assert_eq!(
            native_by(&r),
            vec![("0xaaaa", "-200000000000"), ("0xgggg", "200000000000")]
        );
        assert_eq!(native_sum(&r), BigDecimal::from(0));
    }

    #[test]
    fn a_sender_that_is_the_gas_recipient_nets_the_fee_out() {
        let mut t = tx();
        t.gas_recipient = Some("0xaaAA".into());
        let r = build_balance_changes(&t);
        assert_eq!(
            native_by(&r),
            vec![
                ("0xaaaa", "-1000000000000000000"),
                ("0xbbbb", "1000000000000000000")
            ]
        );
        // Without a value the sender has no row at all.
        t.value = "0".into();
        assert!(build_balance_changes(&t).changes.is_empty());
    }

    #[test]
    fn a_pending_tx_has_no_gas_rows_even_with_a_gas_recipient() {
        let mut t = tx();
        t.status = TxStatus::Pending;
        t.gas_recipient = Some("0xGGGG".into());
        assert!(build_balance_changes(&t).changes.is_empty());
    }

    #[test]
    fn no_gas_recipient_keeps_the_debit_only() {
        let t = tx();
        assert!(t.gas_recipient.is_none());
        let r = build_balance_changes(&t);
        assert_eq!(
            native_by(&r),
            vec![
                ("0xaaaa", "-1000000200000000000"),
                ("0xbbbb", "1000000000000000000")
            ]
        );
    }

    #[test]
    fn a_gas_recipient_that_is_the_to_address_gets_one_netted_row() {
        let mut t = tx();
        t.gas_recipient = Some("0xBBBB".into());
        let r = build_balance_changes(&t);
        assert_eq!(
            native_by(&r),
            vec![
                ("0xaaaa", "-1000000200000000000"),
                ("0xbbbb", "1000000200000000000"),
            ]
        );
        assert_eq!(native_sum(&r), BigDecimal::from(0));
    }
}

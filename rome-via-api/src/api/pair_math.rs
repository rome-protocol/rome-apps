//! The supply and control rules of the pair detail page. Pure: no database, no RPC.

use ethers::types::U256;
use rome_via_classify::pair_detail::{EvmControl, MintFacts, Probe};

use crate::api::apps::iso_from_unix;
use crate::api::models::{PairBucket, PairControl, PairPower, PairSupply, PairSupplyRow};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Measured {
    pub amount: U256,
    pub as_of: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Born {
    Evm,
    Solana,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CopyState {
    Measured(Measured),
    Unread,
    GasCoin,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyInput {
    pub network_id: i64,
    pub name: String,
    pub state: CopyState,
}

/// The figures of one pair, in origin units.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupplyInputs {
    pub born: Born,
    pub symbol: String,
    pub decimals: u32,
    pub home_name: String,
    pub home_network: Option<i64>,
    /// The home coin of an EVM-born pair, or native SOL: there is no total supply.
    pub native: bool,
    /// The home `totalSupply`, or the Solana mint supply.
    pub total: Option<Measured>,
    /// What the home bridge (EVM-born) or Rome's bridge (Solana-born) holds.
    pub lock: Option<Measured>,
    /// EVM-born only: what Rome and Solana hold.
    pub rome: Option<Measured>,
    pub copies: Vec<CopyInput>,
    /// The block time of the asset's latest transfer on Rome.
    pub last_transfer: Option<i64>,
    /// A transfer of the asset landed after the slot Rome's figure was read at.
    pub unread_transfer: bool,
}

/// A figure no older than `max_age`.
fn fresh(m: Option<Measured>, now: i64, max_age: i64) -> Option<Measured> {
    m.filter(|m| now - m.as_of <= max_age)
}

fn row(label: String, network_id: Option<i64>, value: Option<Measured>, note: Option<String>) -> PairSupplyRow {
    PairSupplyRow {
        label,
        network_id,
        amount: value.map(|m| m.amount.to_string()),
        measured: value.is_some(),
        as_of: value.map(|m| iso_from_unix(m.as_of)),
        note: note.or_else(|| value.is_none().then(|| "not measured".to_string())),
    }
}

/// A figure worked out from measured ones: shown, but not as measured.
fn computed(r: PairSupplyRow) -> PairSupplyRow {
    PairSupplyRow { measured: false, ..r }
}

/// `a - b` of two measured figures, as old as the older one; `None` when it would be negative.
fn less(a: Option<Measured>, b: Option<Measured>) -> Option<Measured> {
    let (a, b) = (a?, b?);
    Some(Measured {
        amount: a.amount.checked_sub(b.amount)?,
        as_of: a.as_of.min(b.as_of),
    })
}

/// What is left of the lock once everything measured is taken from it: the bucket, or a flag when
/// the measured copies exceed it. Both `None` unless every input is present and fresh, and the
/// asset has not moved since the oldest was read.
fn residual(i: &SupplyInputs, now: i64, max_age: i64) -> (Option<PairBucket>, Option<String>) {
    let none = (None, None);
    let Some(lock) = fresh(i.lock, now, max_age) else {
        return none;
    };
    let mut parts = Vec::new();
    if i.born == Born::Evm {
        let Some(rome) = fresh(i.rome, now, max_age) else {
            return none;
        };
        parts.push(rome);
    }
    for c in &i.copies {
        match &c.state {
            CopyState::Measured(m) => match fresh(Some(*m), now, max_age) {
                Some(m) => parts.push(m),
                None => return none,
            },
            CopyState::Unread => return none,
            // Its share stays in the bucket.
            CopyState::GasCoin => {}
        }
    }
    let as_of = parts.iter().map(|p| p.as_of).fold(lock.as_of, i64::min);
    // The figures are read at different times: a transfer between two reads is in only one of them.
    if i.unread_transfer || i.last_transfer.is_some_and(|t| t > as_of) {
        return none;
    }
    let Some(sum) = parts.iter().try_fold(U256::zero(), |a, p| a.checked_add(p.amount)) else {
        return none;
    };
    match lock.amount.checked_sub(sum) {
        Some(left) => (
            Some(PairBucket {
                amount: left.to_string(),
                inputs_as_of: iso_from_unix(as_of),
            }),
            None,
        ),
        None => (
            None,
            Some(format!(
                "measured copies exceed the lock by {}",
                format_units(sum - lock.amount, i.decimals)
            )),
        ),
    }
}

/// The supply rows of a pair and the computed bucket.
pub fn supply(i: &SupplyInputs, now: i64, max_age: i64) -> PairSupply {
    let home = i.home_network;
    let total_note = i.native.then(|| match i.born {
        Born::Evm => "native coin: no total supply".to_string(),
        Born::Solana => "native SOL".to_string(),
    });
    let mut rows = Vec::new();
    match i.born {
        Born::Evm => {
            let h = &i.home_name;
            rows.push(row(format!("Total supply on {h}"), home, i.total, total_note.clone()));
            rows.push(computed(row(format!("On {h}, outside the bridge"), home, less(i.total, i.lock), total_note)));
            rows.push(row("On Rome and Solana".to_string(), None, i.rome, None));
        }
        Born::Solana => {
            rows.push(row("Total supply on Solana".to_string(), None, i.total, total_note.clone()));
            rows.push(row("Locked in Rome's bridge".to_string(), None, i.lock, None));
            let free = less(i.total, i.lock);
            rows.push(computed(row("Free on Solana and Rome".to_string(), None, free, total_note)));
        }
    }
    for c in &i.copies {
        let (value, note) = match &c.state {
            CopyState::Measured(m) => (Some(*m), None),
            CopyState::Unread => (None, None),
            CopyState::GasCoin => (None, Some(format!("{} is this chain's gas coin; not measured", i.symbol))),
        };
        rows.push(row(format!("On {}", c.name), Some(c.network_id), value, note));
    }
    let (bucket, flag) = residual(i, now, max_age);
    PairSupply { rows, bucket, flag, pool_note: true }
}

/// The figures of a Solana-issuer token, in mint units.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EscrowInputs {
    pub decimals: u32,
    /// The Solana mint supply.
    pub total: Option<Measured>,
    /// What the issuer contract's escrow holds.
    pub escrow: Option<Measured>,
    /// The counterpart's token, its symbol and supply; `None` when none was found.
    pub copy: Option<(String, CopyInput)>,
    /// The block time of the issuer contract's latest bridge message.
    pub last_message: Option<i64>,
}

/// The supply rows of a Solana-issuer token. In transit (the bucket) is the escrow less the
/// counterpart token's supply, under the pair bucket's rules.
pub fn escrow_supply(i: &EscrowInputs, now: i64, max_age: i64) -> PairSupply {
    let mut rows = vec![
        row("Solana mint supply".to_string(), None, i.total, None),
        row("Locked in the issuer's escrow".to_string(), None, i.escrow, None),
    ];
    let (mut bucket, mut flag) = (None, None);
    if let Some((symbol, copy)) = &i.copy {
        let value = match &copy.state {
            CopyState::Measured(m) => Some(*m),
            _ => None,
        };
        rows.push(row(format!("{symbol} supply on {}", copy.name), Some(copy.network_id), value, None));
        let inputs = SupplyInputs {
            born: Born::Solana,
            symbol: symbol.clone(),
            decimals: i.decimals,
            home_name: "Solana".to_string(),
            home_network: None,
            native: false,
            total: None,
            lock: i.escrow,
            rome: None,
            copies: vec![copy.clone()],
            last_transfer: i.last_message,
            unread_transfer: false,
        };
        (bucket, flag) = residual(&inputs, now, max_age);
    }
    PairSupply { rows, bucket, flag, pool_note: true }
}

/// `amount` in `to_decimals` units (rounded down); `None` on overflow.
pub fn scale_units(amount: U256, from_decimals: u32, to_decimals: u32) -> Option<U256> {
    let power = |n: u32| U256::from(10u8).checked_pow(U256::from(n));
    if to_decimals >= from_decimals {
        amount.checked_mul(power(to_decimals - from_decimals)?)
    } else {
        amount.checked_div(power(from_decimals - to_decimals)?)
    }
}

/// An integer amount as a plain decimal number.
pub fn format_units(amount: U256, decimals: u32) -> String {
    let d = decimals as usize;
    let digits = format!("{:0>width$}", amount.to_string(), width = d + 1);
    let (whole, part) = digits.split_at(digits.len() - d);
    let part = part.trim_end_matches('0');
    if part.is_empty() {
        whole.to_string()
    } else {
        format!("{whole}.{part}")
    }
}

fn power(name: &str, holder: Option<String>, holder_kind: &str, detected: bool) -> PairPower {
    PairPower {
        power: name.to_string(),
        holder,
        holder_kind: holder_kind.to_string(),
        detected,
    }
}

/// The powers of a Solana mint. `bridge_key` is the adapter PDA of an EVM-born pair; any other key
/// is an issuer power.
pub fn mint_powers(m: &MintFacts, bridge_key: Option<&str>) -> Vec<PairPower> {
    let of = |name: &str, key: Option<&String>, set: bool| {
        let kind = match key {
            None => "none",
            Some(k) if Some(k.as_str()) == bridge_key => "bridge",
            Some(_) => "issuer",
        };
        power(name, key.cloned(), kind, set || key.is_some())
    };
    let hook = m.hook_authority.as_ref().or(m.hook_program.as_ref());
    vec![
        of("mint", m.mint_authority.as_ref(), false),
        of("freeze", m.freeze_authority.as_ref(), false),
        of("close", m.close_authority.as_ref(), false),
        of("pause", m.pause_authority.as_ref(), false),
        of("transfer_hook", hook, false),
        of("transfer_fee", m.fee_authority.as_ref(), m.fee_bps > 0),
        of("permanent_delegate", m.permanent_delegate.as_ref(), false),
    ]
}

/// The mint's powers on a pair page. Until an EVM-born pair's adapter PDA is read, a key on the
/// mint may be the bridge's own, so its holder is `unknown`, not `issuer`.
pub fn pair_mint_powers(m: &MintFacts, born: Born, pda: Option<&str>) -> Vec<PairPower> {
    let mut powers = mint_powers(m, if born == Born::Evm { pda } else { None });
    if born == Born::Evm && pda.is_none() {
        for p in powers.iter_mut().filter(|p| p.holder_kind == "issuer") {
            p.holder_kind = "unknown".to_string();
        }
    }
    powers
}

/// The controls of an EVM token that were read. A probe that found nothing is "not detected", never
/// "none"; one never read is left out.
pub fn evm_powers(c: &EvmControl) -> Vec<PairPower> {
    let found = |p: &Option<Probe>| p.as_ref().is_some_and(|p| p.detected);
    let holder = |p: &Option<Probe>| p.as_ref().filter(|p| p.detected).and_then(|p| p.holder.clone());
    let blocks = found(&c.pause) || found(&c.blacklist);
    let kind = |detected: bool, issuer: bool| if detected && issuer { "issuer" } else { "unknown" };
    let admin = holder(&c.proxy_admin);
    let powers = [
        // An owner counts when there is something for it to pause or block with.
        power("owner", holder(&c.owner), kind(found(&c.owner), blocks), found(&c.owner)),
        // A pause or a blacklist has someone who works it, named or not.
        power("pause", None, kind(found(&c.pause), true), found(&c.pause)),
        power("blacklist", None, kind(found(&c.blacklist), true), found(&c.blacklist)),
        power(
            "proxy_admin",
            admin.clone(),
            kind(found(&c.proxy_admin), admin.is_some()),
            found(&c.proxy_admin),
        ),
    ];
    let probes = [&c.owner, &c.pause, &c.blacklist, &c.proxy_admin];
    powers.into_iter().zip(probes).filter_map(|(power, probe)| probe.is_some().then_some(power)).collect()
}

/// A page's tag: `issuer_controlled` when a read end has an issuer power; `open` only when every
/// end's control was read (`all_read`) and none has one; else `unknown`.
pub fn page_tag(control: &[PairControl], all_read: bool) -> &'static str {
    match tag(control) {
        "open" if !all_read => "unknown",
        t => t,
    }
}

/// `issuer_controlled` when any end has an issuer power.
pub fn tag(control: &[PairControl]) -> &'static str {
    let issuer = control
        .iter()
        .flat_map(|c| &c.powers)
        .any(|p| p.detected && p.holder_kind == "issuer");
    if issuer {
        "issuer_controlled"
    } else {
        "open"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000;
    const AGE: i64 = 3600;

    fn m(amount: u128) -> Option<Measured> {
        Some(Measured { amount: U256::from(amount), as_of: NOW - 10 })
    }
    fn copy(network_id: i64, name: &str, amount: u128) -> CopyInput {
        CopyInput { network_id, name: name.to_string(), state: CopyState::Measured(m(amount).unwrap()) }
    }
    fn evm() -> SupplyInputs {
        SupplyInputs {
            born: Born::Evm,
            symbol: "USDT".into(),
            decimals: 6,
            home_name: "Ethereum".into(),
            home_network: Some(0),
            native: false,
            total: m(80_000_000_000),
            lock: m(5_000_000),
            rome: m(580_000),
            copies: vec![copy(3, "X Layer", 3_000_000), copy(20, "Katana", 100_000)],
            last_transfer: None,
            unread_transfer: false,
        }
    }
    fn solana() -> SupplyInputs {
        SupplyInputs {
            born: Born::Solana,
            symbol: "TROME".into(),
            decimals: 9,
            home_name: "Solana".into(),
            home_network: None,
            native: false,
            total: m(10_000),
            lock: m(4_000),
            rome: None,
            copies: vec![copy(0, "Ethereum", 1_500)],
            last_transfer: None,
            unread_transfer: false,
        }
    }
    fn rows(s: &PairSupply) -> Vec<(&str, Option<&str>, bool)> {
        s.rows.iter().map(|r| (r.label.as_str(), r.amount.as_deref(), r.measured)).collect()
    }
    fn bucket(s: &PairSupply) -> Option<&str> {
        s.bucket.as_ref().map(|b| b.amount.as_str())
    }

    #[test]
    fn evm_born_rows_and_bucket() {
        // Rome + Solana is what circulates (580,000), not the mint supply with its parked units.
        let s = supply(&evm(), NOW, AGE);
        assert_eq!(
            rows(&s),
            vec![
                ("Total supply on Ethereum", Some("80000000000"), true),
                ("On Ethereum, outside the bridge", Some("79995000000"), false),
                ("On Rome and Solana", Some("580000"), true),
                ("On X Layer", Some("3000000"), true),
                ("On Katana", Some("100000"), true),
            ]
        );
        // 5,000,000 - 580,000 - 3,000,000 - 100,000
        assert_eq!(bucket(&s), Some("1320000"));
        assert_eq!(s.bucket.unwrap().inputs_as_of, "2027-01-15T07:59:50Z");
        assert_eq!(s.flag, None);
        assert!(s.pool_note);
    }

    #[test]
    fn eth_has_no_total_and_keeps_the_bucket() {
        let mut i = evm();
        i.symbol = "ETH".into();
        i.native = true;
        i.total = None;
        i.copies = vec![
            copy(3, "X Layer", 1_000_000),
            CopyInput { network_id: 20, name: "Katana".into(), state: CopyState::GasCoin },
        ];
        let s = supply(&i, NOW, AGE);
        assert_eq!(s.rows[0].amount, None);
        assert_eq!(s.rows[0].note.as_deref(), Some("native coin: no total supply"));
        assert_eq!(s.rows[1].amount, None);
        let katana = s.rows.last().unwrap();
        assert_eq!((katana.amount.clone(), katana.measured), (None, false));
        assert_eq!(katana.note.as_deref(), Some("ETH is this chain's gas coin; not measured"));
        // The gas-coin chain's share stays in the bucket: 5,000,000 - 580,000 - 1,000,000.
        assert_eq!(bucket(&s), Some("3420000"));
    }

    #[test]
    fn a_missing_remote_goes_to_the_bucket_and_a_missing_input_hides_it() {
        let mut i = evm();
        i.copies.pop();
        assert_eq!(bucket(&supply(&i, NOW, AGE)), Some("1420000"), "no Katana remote");
        for f in [
            |i: &mut SupplyInputs| i.lock = None,
            |i: &mut SupplyInputs| i.rome = None,
            |i: &mut SupplyInputs| i.copies[0].state = CopyState::Unread,
        ] {
            let mut i = evm();
            f(&mut i);
            let s = supply(&i, NOW, AGE);
            assert_eq!((bucket(&s), s.flag.clone()), (None, None));
        }
        // The home chain has no remote: its rows say not measured.
        let mut i = evm();
        i.lock = None;
        i.total = None;
        let s = supply(&i, NOW, AGE);
        assert_eq!((s.rows[0].measured, s.rows[0].note.as_deref()), (false, Some("not measured")));
        assert_eq!(s.rows[1].measured, false);
    }

    #[test]
    fn a_stale_input_hides_the_bucket_but_keeps_the_row() {
        let mut i = evm();
        i.lock = Some(Measured { amount: U256::from(5_000_000u64), as_of: NOW - AGE - 1 });
        let s = supply(&i, NOW, AGE);
        assert_eq!(bucket(&s), None);
        assert_eq!(s.rows[1].amount.as_deref(), Some("79995000000"), "the last value is shown with its age");
        let mut i = evm();
        i.copies[1].state = CopyState::Measured(Measured { amount: U256::one(), as_of: NOW - AGE - 1 });
        assert_eq!(bucket(&supply(&i, NOW, AGE)), None);
    }

    #[test]
    fn a_negative_residual_is_a_flag_not_a_bucket() {
        let mut i = evm();
        i.copies = vec![copy(20, "Katana", 6_000_000)];
        let s = supply(&i, NOW, AGE);
        assert_eq!(bucket(&s), None);
        // 580,000 + 6,000,000 - 5,000,000 in 6 decimals
        assert_eq!(s.flag.as_deref(), Some("measured copies exceed the lock by 1.58"));
    }

    #[test]
    fn a_transfer_since_the_oldest_read_gives_no_bucket_and_no_flag() {
        for (katana, rest, excess) in [
            (1_000_000, Some("3420000"), None),
            (6_000_000, None, Some("measured copies exceed the lock by 1.58")),
        ] {
            let mut i = evm();
            i.copies = vec![copy(20, "Katana", katana)];
            for (last, unread) in [(Some(NOW - 9), false), (None, true)] {
                (i.last_transfer, i.unread_transfer) = (last, unread);
                let s = supply(&i, NOW, AGE);
                assert_eq!((bucket(&s), s.flag.as_deref()), (None, None));
            }
            // The oldest input was read at NOW - 10: a transfer by then is in every figure.
            (i.last_transfer, i.unread_transfer) = (Some(NOW - 10), false);
            let s = supply(&i, NOW, AGE);
            assert_eq!((bucket(&s), s.flag.as_deref()), (rest, excess));
        }
    }

    #[test]
    fn solana_born_rows_and_bucket() {
        let s = supply(&solana(), NOW, AGE);
        assert_eq!(
            rows(&s),
            vec![
                ("Total supply on Solana", Some("10000"), true),
                ("Locked in Rome's bridge", Some("4000"), true),
                ("Free on Solana and Rome", Some("6000"), false),
                ("On Ethereum", Some("1500"), true),
            ]
        );
        assert_eq!(bucket(&s), Some("2500"));
    }

    #[test]
    fn native_sol_has_no_total_but_a_bucket() {
        let mut i = solana();
        i.symbol = "SOL".into();
        i.native = true;
        i.total = None;
        let s = supply(&i, NOW, AGE);
        assert_eq!(s.rows[0].note.as_deref(), Some("native SOL"));
        assert_eq!((s.rows[0].amount.clone(), s.rows[2].amount.clone()), (None, None));
        assert_eq!(bucket(&s), Some("2500"));
    }

    #[test]
    fn units_scale_to_origin_decimals() {
        assert_eq!(scale_units(U256::from(15u64), 9, 18), Some(U256::from(15_000_000_000u64)));
        assert_eq!(scale_units(U256::from(1_500u64), 6, 6), Some(U256::from(1_500u64)));
        assert_eq!(scale_units(U256::from(1_999u64), 6, 3), Some(U256::from(1u64)), "down rounds down");
        assert_eq!(scale_units(U256::MAX, 0, 18), None);
        assert_eq!(format_units(U256::from(1_580_000u64), 6), "1.58");
        assert_eq!(format_units(U256::from(5u64), 0), "5");
        assert_eq!(format_units(U256::from(5u64), 3), "0.005");
    }

    fn powers_of<'a>(p: &'a [PairPower]) -> Vec<(&'a str, Option<&'a str>, &'a str, bool)> {
        p.iter().map(|p| (p.power.as_str(), p.holder.as_deref(), p.holder_kind.as_str(), p.detected)).collect()
    }
    fn end(powers: Vec<PairPower>) -> Vec<PairControl> {
        vec![PairControl { end: "solana".into(), name: "Solana".into(), powers, extensions: None }]
    }

    #[test]
    fn mint_powers_name_the_bridge_and_the_issuer() {
        let mut f = MintFacts { mint_authority: Some("Pda".into()), ..MintFacts::default() };
        let p = mint_powers(&f, Some("Pda"));
        assert_eq!(
            powers_of(&p),
            vec![
                ("mint", Some("Pda"), "bridge", true),
                ("freeze", None, "none", false),
                ("close", None, "none", false),
                ("pause", None, "none", false),
                ("transfer_hook", None, "none", false),
                ("transfer_fee", None, "none", false),
                ("permanent_delegate", None, "none", false),
            ]
        );
        assert_eq!(tag(&end(p)), "open");
        f.freeze_authority = Some("Issuer".into());
        f.hook_program = Some("Hook".into());
        let p = mint_powers(&f, Some("Pda"));
        assert_eq!(powers_of(&p)[1], ("freeze", Some("Issuer"), "issuer", true));
        assert_eq!(powers_of(&p)[4], ("transfer_hook", Some("Hook"), "issuer", true));
        assert_eq!(tag(&end(p)), "issuer_controlled");
        // An issuer controller's own PDA is an issuer power.
        let p = mint_powers(&MintFacts { mint_authority: Some("Ctl".into()), ..MintFacts::default() }, None);
        assert_eq!(powers_of(&p)[0], ("mint", Some("Ctl"), "issuer", true));
        let p = mint_powers(&MintFacts { fee_bps: 10, ..MintFacts::default() }, None);
        assert_eq!(powers_of(&p)[5], ("transfer_fee", None, "none", true));
    }

    #[test]
    fn an_unknown_adapter_pda_names_no_issuer() {
        let f = MintFacts {
            mint_authority: Some("Key".into()),
            freeze_authority: Some("Key".into()),
            ..MintFacts::default()
        };
        let p = pair_mint_powers(&f, Born::Evm, None);
        assert_eq!(powers_of(&p)[0], ("mint", Some("Key"), "unknown", true));
        assert_eq!(powers_of(&p)[1], ("freeze", Some("Key"), "unknown", true));
        assert_eq!(powers_of(&p)[2], ("close", None, "none", false));
        assert_eq!(tag(&end(p)), "open");
        let p = pair_mint_powers(&f, Born::Evm, Some("Pda"));
        assert_eq!(powers_of(&p)[0], ("mint", Some("Key"), "issuer", true));
        // A Solana-born pair has no bridge key: any holder is an issuer.
        let p = pair_mint_powers(&f, Born::Solana, None);
        assert_eq!(powers_of(&p)[0], ("mint", Some("Key"), "issuer", true));
    }

    #[test]
    fn evm_probes_say_not_detected_never_none() {
        // Controls never read are left out.
        assert!(evm_powers(&EvmControl::default()).is_empty());
        let no = Some(Probe { detected: false, holder: None, as_of: 1 });
        let p = evm_powers(&EvmControl { owner: no.clone(), pause: no.clone(), blacklist: no.clone(), proxy_admin: no });
        assert_eq!(
            powers_of(&p),
            vec![
                ("owner", None, "unknown", false),
                ("pause", None, "unknown", false),
                ("blacklist", None, "unknown", false),
                ("proxy_admin", None, "unknown", false),
            ]
        );
        assert_eq!(tag(&end(p)), "open");
        let yes = |holder: Option<&str>| Some(Probe { detected: true, holder: holder.map(str::to_string), as_of: 1 });
        let off = || Some(Probe { detected: false, holder: None, as_of: 1 });
        let read = || EvmControl { owner: off(), pause: off(), blacklist: off(), proxy_admin: off() };
        // An owner alone (nothing to pause or block with) is not an issuer power.
        let p = evm_powers(&EvmControl { owner: yes(Some("0xo")), ..read() });
        assert_eq!(powers_of(&p)[0], ("owner", Some("0xo"), "unknown", true));
        assert_eq!(tag(&end(p)), "open");
        let p = evm_powers(&EvmControl { owner: yes(Some("0xo")), pause: yes(None), ..read() });
        assert_eq!(powers_of(&p)[0], ("owner", Some("0xo"), "issuer", true));
        assert_eq!(powers_of(&p)[1], ("pause", None, "issuer", true));
        assert_eq!(tag(&end(p)), "issuer_controlled");
        let p = evm_powers(&EvmControl { proxy_admin: yes(Some("0xa")), ..read() });
        assert_eq!(powers_of(&p)[3], ("proxy_admin", Some("0xa"), "issuer", true));
        // A proxy with no admin slot: who can upgrade it is not known.
        let p = evm_powers(&EvmControl { proxy_admin: yes(None), ..read() });
        assert_eq!(powers_of(&p)[3], ("proxy_admin", None, "unknown", true));
        assert_eq!(tag(&end(p)), "open");
    }

    fn escrow() -> EscrowInputs {
        EscrowInputs {
            decimals: 6,
            total: m(10_000_000),
            escrow: m(4_000_000),
            copy: Some(("cUSD".into(), copy(0, "Ethereum", 3_000_000))),
            last_message: None,
        }
    }

    #[test]
    fn a_solana_issuer_token_has_its_escrow_and_what_is_in_transit() {
        let s = escrow_supply(&escrow(), NOW, AGE);
        assert_eq!(
            rows(&s),
            vec![
                ("Solana mint supply", Some("10000000"), true),
                ("Locked in the issuer's escrow", Some("4000000"), true),
                ("cUSD supply on Ethereum", Some("3000000"), true),
            ]
        );
        assert_eq!(bucket(&s), Some("1000000"));
        assert_eq!((s.flag.clone(), s.pool_note), (None, true));
    }

    #[test]
    fn in_transit_follows_the_bucket_rules() {
        // Negative: a flag, not a bucket.
        let mut i = escrow();
        i.escrow = m(2_000_000);
        let s = escrow_supply(&i, NOW, AGE);
        assert_eq!((bucket(&s), s.flag.as_deref()), (None, Some("measured copies exceed the lock by 1")));

        // Stale, unread or missing inputs, and a message since the oldest read: neither.
        for f in [
            |i: &mut EscrowInputs| i.escrow = Some(Measured { amount: U256::from(4_000_000u64), as_of: NOW - AGE - 1 }),
            |i: &mut EscrowInputs| i.escrow = None,
            |i: &mut EscrowInputs| i.copy.as_mut().unwrap().1.state = CopyState::Unread,
            |i: &mut EscrowInputs| i.last_message = Some(NOW - 9),
        ] {
            let mut i = escrow();
            f(&mut i);
            let s = escrow_supply(&i, NOW, AGE);
            assert_eq!((bucket(&s), s.flag.as_deref()), (None, None), "{i:?}");
        }
        // No token found behind the counterpart: no row and nothing computed from the escrow alone.
        let mut i = escrow();
        i.copy = None;
        let s = escrow_supply(&i, NOW, AGE);
        assert_eq!(s.rows.len(), 2);
        assert_eq!((bucket(&s), s.flag.clone()), (None, None));
    }

    #[test]
    fn open_needs_every_control_read() {
        let issuer = end(mint_powers(&MintFacts { freeze_authority: Some("K".into()), ..MintFacts::default() }, None));
        let none = end(mint_powers(&MintFacts::default(), None));
        assert_eq!(page_tag(&none, true), "open");
        assert_eq!(page_tag(&none, false), "unknown");
        // One read end with an issuer power is enough, whatever else was not read.
        assert_eq!(page_tag(&issuer, true), "issuer_controlled");
        assert_eq!(page_tag(&issuer, false), "issuer_controlled");
    }
}

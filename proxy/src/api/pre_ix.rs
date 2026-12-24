//! Optional `opts.preInstructions` for `rome_emulateCallAccounts` and
//! `rome_composeExternalDepositV1`.
//!
//! Account discovery that sees the Solana instructions which run before the
//! call in the same transaction (for example a `CreateIdempotent` ATA and an
//! `ActivateAta`). Opt-in twice: the request carries a non-empty
//! `preInstructions` array AND the `emulate_pre_instructions` switch is on.
//! Absent `opts`, or an empty array, is exactly today's code path: nothing in
//! this module runs past [`select`], which returns [`Selected::Old`].
//!
//! Bounds and programs come from a profile ([`PreIxSet`]): the built-in default
//! (today's programs, the proxy-level limits) or a named profile from the proxy
//! config. `opts.profile` picks one by name; without it the call's target
//! (`call.to`) is matched against the profiles' contracts; else the default.

use {
    crate::error::ApiError,
    base64::{engine::general_purpose::STANDARD, Engine as _},
    ethers::types::Address,
    jsonrpsee::types::ErrorObjectOwned,
    rome_sdk::rome_evm_client::tx::pre_ix::{
        PreIxAllowlist, PreIxLimits, PreIxProfile, DEFAULT_PROFILE_NAME, MAX_PRE_IX_DATA,
    },
    serde::Deserialize,
    solana_sdk::{
        instruction::{AccountMeta, Instruction},
        pubkey::Pubkey,
    },
    std::{collections::HashSet, str::FromStr},
};

/// JSON-RPC "invalid params".
pub(crate) const INVALID_PARAMS: i32 = -32602;

/// The optional `opts` object. Unknown fields are ignored.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct PreInstructionOpts {
    #[serde(default, rename = "preInstructions")]
    pub pre_instructions: Vec<PreInstructionJson>,
    /// Name of a profile from the proxy config (or `default`). Unknown name:
    /// -32602. Absent: the call's target decides, else the default profile.
    #[serde(default)]
    pub profile: Option<String>,
}

/// One instruction in the `@solana/web3.js` `TransactionInstruction` shape:
/// base58 program id and keys, base64 data.
#[derive(Debug, Clone, Deserialize)]
pub struct PreInstructionJson {
    #[serde(rename = "programId")]
    pub program_id: String,
    #[serde(default)]
    pub keys: Vec<PreKeyJson>,
    #[serde(default)]
    pub data: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PreKeyJson {
    pub pubkey: String,
    #[serde(rename = "isSigner", alias = "is_signer", default)]
    pub is_signer: bool,
    #[serde(rename = "isWritable", alias = "is_writable", default)]
    pub is_writable: bool,
}

/// The profiles a proxy serves, built once at start-up from the config: the
/// built-in default plus the named profiles. Every entry is an allowlist for
/// one profile; they all share one program cache. Cheap to clone.
#[derive(Debug, Clone)]
pub struct PreIxSet {
    default: PreIxAllowlist,
    named: Vec<PreIxAllowlist>,
}

impl PreIxSet {
    /// Only the default profile (default limits), no named profiles: the proxy
    /// as it was before profiles existed.
    #[cfg(test)]
    pub fn only_default(base: PreIxAllowlist) -> Self {
        Self {
            default: base,
            named: Vec::new(),
        }
    }

    /// Validate and build. `base` is the allowlist with the Rome program set
    /// (and the program cache); `limits` are the default profile's limits and
    /// the limits of every named profile that sets none. Every refusal is a
    /// plain, clear message for the start-up error:
    /// a limit above its fixed ceiling, a bad name, a duplicate name, a contract
    /// listed twice, too many or reserved added programs.
    pub fn build(
        base: PreIxAllowlist,
        limits: PreIxLimits,
        profiles: Vec<PreIxProfile>,
    ) -> Result<Self, String> {
        let default = base
            .clone()
            .with_profile(PreIxProfile {
                limits,
                ..PreIxProfile::default()
            })
            .map_err(|why| format!("pre_instruction_limits: {why}"))?;
        let mut names: HashSet<String> = HashSet::new();
        let mut contracts: Vec<(Address, String)> = Vec::new();
        let mut named = Vec::with_capacity(profiles.len());
        for profile in profiles {
            if profile.name.trim().is_empty() {
                return Err("pre-instruction profile with an empty name".to_string());
            }
            if profile.name == DEFAULT_PROFILE_NAME {
                return Err(format!(
                    "pre-instruction profile name {DEFAULT_PROFILE_NAME:?} is the built-in default, pick another name"
                ));
            }
            if !names.insert(profile.name.clone()) {
                return Err(format!(
                    "pre-instruction profile {} is listed twice",
                    profile.name
                ));
            }
            for contract in &profile.contracts {
                if let Some((_, other)) = contracts.iter().find(|(known, _)| known == contract) {
                    return Err(format!(
                        "pre-instruction contract {contract:?} is in both profile {other} and profile {}",
                        profile.name
                    ));
                }
                contracts.push((*contract, profile.name.clone()));
            }
            named.push(base.clone().with_profile(profile)?);
        }
        Ok(Self { default, named })
    }

    /// The default profile's limits (what a request with no matching profile
    /// is held to).
    pub fn default_limits(&self) -> &PreIxLimits {
        self.default.limits()
    }

    /// The named profiles, in config order.
    pub fn profiles(&self) -> impl Iterator<Item = &PreIxProfile> {
        self.named.iter().map(|allow| allow.profile())
    }

    /// Profile for a request: `opts.profile` when given (`default` or a name
    /// from the config; any other name is -32602), else the profile whose
    /// contracts hold the call's target `to`, else the built-in default.
    fn pick(
        &self,
        name: Option<&str>,
        to: Option<&Address>,
    ) -> Result<&PreIxAllowlist, ApiError> {
        if let Some(name) = name {
            if name == DEFAULT_PROFILE_NAME {
                return Ok(&self.default);
            }
            return self
                .named
                .iter()
                .find(|allow| allow.profile().name == name)
                .ok_or_else(|| invalid_params(format!("unknown pre-instruction profile {name:?}")));
        }
        if let Some(to) = to {
            if let Some(allow) = self
                .named
                .iter()
                .find(|allow| allow.profile().contracts.contains(to))
            {
                return Ok(allow);
            }
        }
        Ok(&self.default)
    }
}

/// Which code path a request takes.
#[derive(Debug)]
pub(crate) enum Selected {
    /// No pre-instructions: the code that was there before, untouched.
    Old,
    /// Run the pre-instructions first, with the selected profile's allowlist
    /// (programs and limits).
    After(Vec<Instruction>, PreIxAllowlist),
}

pub(crate) fn invalid_params(msg: impl Into<String>) -> ApiError {
    ApiError::ResponseFailed(ErrorObjectOwned::owned(
        INVALID_PARAMS,
        msg.into(),
        None::<String>,
    ))
}

/// Branch selector. `set` is `Some` only when `emulate_pre_instructions` is on.
/// `to` is the call's target address (`None` for `rome_composeExternalDepositV1`
/// and for a call with no target or a name).
///
/// - `opts` absent, or `preInstructions` empty: `Old`, whatever the switch or
///   `opts.profile` say.
/// - non-empty with the switch off: -32602 `preInstructions are not enabled on this proxy`.
/// - non-empty with the switch on: the profile is picked (`opts.profile`, else
///   `to`, else the default; an unknown name is -32602), then the input is
///   parsed and bound-checked against that profile's limits (bad input is -32602).
pub(crate) fn select(
    opts: Option<PreInstructionOpts>,
    set: Option<&PreIxSet>,
    to: Option<&Address>,
) -> Result<Selected, ApiError> {
    let Some(opts) = opts else {
        return Ok(Selected::Old);
    };
    if opts.pre_instructions.is_empty() {
        return Ok(Selected::Old);
    }
    let Some(set) = set else {
        return Err(invalid_params(
            "preInstructions are not enabled on this proxy",
        ));
    };
    let allow = set.pick(opts.profile.as_deref(), to)?;
    let ixs = parse(&opts.pre_instructions, allow.limits(), &allow.profile().name)?;
    Ok(Selected::After(ixs, allow.clone()))
}

/// The call's target when it is an address (a name never selects a profile).
pub(crate) fn target_address(to: Option<&ethers::types::NameOrAddress>) -> Option<Address> {
    match to {
        Some(ethers::types::NameOrAddress::Address(addr)) => Some(*addr),
        _ => None,
    }
}

/// What a refusal says about the limits of the transaction itself: the proxy
/// bounds what a pre-instruction lists, never the transaction's own accounts.
/// The same words as the SDK's refusals (the per-instruction text says `keys`, the JSON
/// field, where the SDK says `accounts`).
const OWN_ACCOUNTS_NOT_LIMITED: &str = "the transaction's own accounts are not limited by this";

/// Where a limit is set, for the refusal texts: the proxy setting that holds it
/// for the profile in use (`pre_instruction_limits.<key>`, or the `limits` of the
/// selected named profile). Same text as the SDK's.
fn limit_setting(profile: &str, key: &str) -> String {
    if profile == DEFAULT_PROFILE_NAME {
        format!("proxy setting pre_instruction_limits.{key}")
    } else {
        format!("proxy setting pre_instruction_limits.{key}, or limits.{key} of the profile {profile}")
    }
}

/// Parse and bound-check the instructions against `limits`. Every failure is
/// -32602. `profile` is the name of the selected profile, for the refusal texts
/// (each names the limit, its value and the setting). The SDK checks the same
/// counts again when it runs them.
pub(crate) fn parse(
    items: &[PreInstructionJson],
    limits: &PreIxLimits,
    profile: &str,
) -> Result<Vec<Instruction>, ApiError> {
    if items.len() > limits.max_instructions {
        return Err(invalid_params(format!(
            "too many preInstructions: the request has {}; a request may carry at most {} \
             ({}; ComputeBudget instructions count)",
            items.len(),
            limits.max_instructions,
            limit_setting(profile, "max_instructions"),
        )));
    }
    items
        .iter()
        .enumerate()
        .map(|(i, item)| parse_one(i, item, limits.max_accounts_per_instruction, profile))
        .collect()
}

fn parse_one(
    index: usize,
    item: &PreInstructionJson,
    max_accounts: usize,
    profile: &str,
) -> Result<Instruction, ApiError> {
    let program_id = Pubkey::from_str(&item.program_id).map_err(|e| {
        invalid_params(format!("preInstructions[{index}].programId: invalid base58: {e}"))
    })?;
    if item.keys.len() > max_accounts {
        return Err(invalid_params(format!(
            "preInstructions[{index}]: lists {} keys; a pre-instruction may list at most {max_accounts} \
             ({}; {OWN_ACCOUNTS_NOT_LIMITED})",
            item.keys.len(),
            limit_setting(profile, "max_accounts_per_instruction"),
        )));
    }
    let mut accounts = Vec::with_capacity(item.keys.len());
    for (k, key) in item.keys.iter().enumerate() {
        let pubkey = Pubkey::from_str(&key.pubkey).map_err(|e| {
            invalid_params(format!(
                "preInstructions[{index}].keys[{k}].pubkey: invalid base58: {e}"
            ))
        })?;
        accounts.push(AccountMeta {
            pubkey,
            is_signer: key.is_signer,
            is_writable: key.is_writable,
        });
    }
    // Bound the encoded text before decoding it: base64 is 4 chars per 3 bytes.
    if item.data.len() > MAX_PRE_IX_DATA.div_ceil(3) * 4 {
        return Err(invalid_params(format!(
            "preInstructions[{index}].data: carries more than {MAX_PRE_IX_DATA} data bytes; a \
             pre-instruction may carry at most {MAX_PRE_IX_DATA} (a fixed proxy limit, not a setting)"
        )));
    }
    let data = STANDARD.decode(&item.data).map_err(|e| {
        invalid_params(format!("preInstructions[{index}].data: invalid base64: {e}"))
    })?;
    if data.len() > MAX_PRE_IX_DATA {
        return Err(invalid_params(format!(
            "preInstructions[{index}].data: carries {} data bytes; a pre-instruction may carry at \
             most {MAX_PRE_IX_DATA} (a fixed proxy limit, not a setting)",
            data.len()
        )));
    }
    Ok(Instruction {
        program_id,
        accounts,
        data,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(pubkey: &Pubkey, signer: bool, writable: bool) -> PreKeyJson {
        PreKeyJson {
            pubkey: pubkey.to_string(),
            is_signer: signer,
            is_writable: writable,
        }
    }

    fn item(data: &[u8]) -> PreInstructionJson {
        PreInstructionJson {
            program_id: Pubkey::new_unique().to_string(),
            keys: vec![key(&Pubkey::new_unique(), true, true)],
            data: STANDARD.encode(data),
        }
    }

    fn opts(items: Vec<PreInstructionJson>) -> Option<PreInstructionOpts> {
        Some(PreInstructionOpts {
            pre_instructions: items,
            profile: None,
        })
    }

    fn opts_profile(items: Vec<PreInstructionJson>, profile: &str) -> Option<PreInstructionOpts> {
        Some(PreInstructionOpts {
            pre_instructions: items,
            profile: Some(profile.to_string()),
        })
    }

    fn code(err: &ApiError) -> i32 {
        ErrorObjectOwned::from(match err {
            ApiError::ResponseFailed(e) => ApiError::ResponseFailed(e.clone()),
            other => ApiError::custom(other.to_string()),
        })
        .code()
    }

    fn defaults() -> PreIxLimits {
        PreIxLimits::default()
    }

    fn profile(name: &str, contracts: &[Address], limits: PreIxLimits) -> PreIxProfile {
        PreIxProfile {
            name: name.to_string(),
            contracts: contracts.to_vec(),
            added_programs: vec![Pubkey::new_unique()],
            limits,
        }
    }

    /// The default profile only (no named profiles), the Rome program unset.
    fn only_default() -> PreIxSet {
        PreIxSet::only_default(PreIxAllowlist::standard_only())
    }

    /// Two named profiles: `alpha` (contract `a`, tighter limits) and `beta`
    /// (contract `b`, the default limits).
    fn two_profiles(a: Address, b: Address) -> PreIxSet {
        let tight = PreIxLimits {
            max_instructions: 2,
            max_accounts_per_instruction: 4,
            ..defaults()
        };
        PreIxSet::build(
            PreIxAllowlist::new(Pubkey::new_unique()),
            defaults(),
            vec![profile("alpha", &[a], tight), profile("beta", &[b], defaults())],
        )
        .expect("valid profiles")
    }

    fn selected_profile(sel: Result<Selected, ApiError>) -> String {
        match sel {
            Ok(Selected::After(_, allow)) => allow.profile().name.clone(),
            other => panic!("expected After, got {other:?}"),
        }
    }

    #[test]
    fn absent_or_empty_opts_take_the_old_path_switch_on_or_off() {
        let set = only_default();
        for set in [None, Some(&set)] {
            assert!(matches!(select(None, set, None), Ok(Selected::Old)));
            assert!(matches!(select(opts(vec![]), set, None), Ok(Selected::Old)));
            assert!(matches!(
                select(Some(PreInstructionOpts::default()), set, None),
                Ok(Selected::Old)
            ));
        }
    }

    /// An empty `preInstructions` is the old path even when `opts.profile` names
    /// a profile that does not exist: nothing runs, nothing is looked up.
    #[test]
    fn empty_pre_instructions_ignore_opts_profile() {
        let set = only_default();
        for set in [None, Some(&set)] {
            assert!(matches!(
                select(opts_profile(vec![], "no-such-profile"), set, None),
                Ok(Selected::Old)
            ));
        }
    }

    #[test]
    fn opts_present_with_the_switch_off_is_refused() {
        let err = select(opts(vec![item(&[1, 2, 3])]), None, None).expect_err("must be refused");
        assert_eq!(code(&err), INVALID_PARAMS);
        assert!(err
            .to_string()
            .contains("preInstructions are not enabled on this proxy"));
        // A profile name does not change the refusal.
        let err = select(opts_profile(vec![item(&[1])], "alpha"), None, None)
            .expect_err("must be refused");
        assert!(err
            .to_string()
            .contains("preInstructions are not enabled on this proxy"));
    }

    #[test]
    fn opts_present_with_the_switch_on_runs_the_pre_instructions() {
        let set = only_default();
        match select(opts(vec![item(&[7]), item(&[8, 9])]), Some(&set), None) {
            Ok(Selected::After(ixs, allow)) => {
                assert_eq!(ixs.len(), 2);
                assert_eq!(ixs[1].data, vec![8, 9]);
                assert_eq!(allow.profile().name, DEFAULT_PROFILE_NAME);
                assert_eq!(*allow.limits(), defaults());
            }
            other => panic!("expected After, got {other:?}"),
        }
    }

    /// Selection order: `opts.profile`, then the call's target, then the default.
    #[test]
    fn selection_order_opts_profile_then_call_target_then_default() {
        let a = Address::repeat_byte(0xaa);
        let b = Address::repeat_byte(0xbb);
        let other = Address::repeat_byte(0xcc);
        let set = two_profiles(a, b);
        let one = || vec![item(&[1])];

        // call.to matches a profile's contract
        assert_eq!(selected_profile(select(opts(one()), Some(&set), Some(&a))), "alpha");
        assert_eq!(selected_profile(select(opts(one()), Some(&set), Some(&b))), "beta");
        // no match, or no target: the built-in default
        assert_eq!(
            selected_profile(select(opts(one()), Some(&set), Some(&other))),
            DEFAULT_PROFILE_NAME
        );
        assert_eq!(
            selected_profile(select(opts(one()), Some(&set), None)),
            DEFAULT_PROFILE_NAME
        );
        // opts.profile wins over the target
        assert_eq!(
            selected_profile(select(opts_profile(one(), "beta"), Some(&set), Some(&a))),
            "beta"
        );
        assert_eq!(
            selected_profile(select(opts_profile(one(), "alpha"), Some(&set), None)),
            "alpha"
        );
        // `default` by name selects the built-in default even for a profile's contract
        assert_eq!(
            selected_profile(select(opts_profile(one(), "default"), Some(&set), Some(&a))),
            DEFAULT_PROFILE_NAME
        );
    }

    #[test]
    fn unknown_profile_name_is_invalid_params() {
        let a = Address::repeat_byte(0xaa);
        let set = two_profiles(a, Address::repeat_byte(0xbb));
        let err = select(opts_profile(vec![item(&[1])], "gamma"), Some(&set), Some(&a))
            .expect_err("unknown profile");
        assert_eq!(code(&err), INVALID_PARAMS);
        assert!(err.to_string().contains("unknown pre-instruction profile"));
        assert!(err.to_string().contains("gamma"));
        // Also with no named profiles at all.
        let err = select(
            opts_profile(vec![item(&[1])], "alpha"),
            Some(&only_default()),
            None,
        )
        .expect_err("unknown profile");
        assert_eq!(code(&err), INVALID_PARAMS);
    }

    /// The selected profile's limits bound the parse: `alpha` allows 2
    /// instructions and 4 keys, the default 8 and 16.
    #[test]
    fn the_selected_profiles_limits_bound_the_request() {
        let a = Address::repeat_byte(0xaa);
        let set = two_profiles(a, Address::repeat_byte(0xbb));
        let three: Vec<_> = (0..3).map(|_| item(&[1])).collect();
        let err = select(opts(three.clone()), Some(&set), Some(&a)).expect_err("alpha: max 2");
        assert_eq!(code(&err), INVALID_PARAMS);
        assert!(err.to_string().contains("too many preInstructions"));
        // the same three under the default profile are fine
        assert!(select(opts(three), Some(&set), None).is_ok());

        let mut wide = item(&[1]);
        wide.keys = (0..5).map(|_| key(&Pubkey::new_unique(), false, false)).collect();
        let err = select(opts(vec![wide.clone()]), Some(&set), Some(&a)).expect_err("alpha: 4 keys");
        assert_eq!(code(&err), INVALID_PARAMS);
        assert!(select(opts(vec![wide]), Some(&set), None).is_ok());
    }

    #[test]
    fn target_address_only_takes_an_address() {
        let a = Address::repeat_byte(0xaa);
        assert_eq!(
            target_address(Some(&ethers::types::NameOrAddress::Address(a))),
            Some(a)
        );
        assert_eq!(
            target_address(Some(&ethers::types::NameOrAddress::Name("x.eth".into()))),
            None
        );
        assert_eq!(target_address(None), None);
    }

    // ---- start-up validation (PreIxSet::build) ----

    fn build(limits: PreIxLimits, profiles: Vec<PreIxProfile>) -> Result<PreIxSet, String> {
        PreIxSet::build(PreIxAllowlist::new(Pubkey::new_unique()), limits, profiles)
    }

    #[test]
    fn no_settings_build_the_sdk_defaults_with_no_profiles() {
        let set = build(defaults(), vec![]).expect("defaults are valid");
        assert_eq!(*set.default_limits(), defaults());
        assert_eq!(set.profiles().count(), 0);
        assert_eq!(defaults().max_instructions, 8);
        assert_eq!(defaults().max_cu, 1_400_000);
    }

    #[test]
    fn limits_at_the_ceilings_are_accepted_and_above_refuse_to_start() {
        let at = PreIxLimits {
            max_instructions: 8,
            max_accounts_per_instruction: 32,
            max_distinct_accounts: 32,
            max_account_bytes: 64 * 1024,
            max_total_bytes: 256 * 1024,
            max_cu: 1_400_000,
        };
        assert!(build(at, vec![]).is_ok());
        for (name, over) in [
            ("max_instructions", PreIxLimits { max_instructions: 9, ..at }),
            (
                "max_accounts_per_instruction",
                PreIxLimits { max_accounts_per_instruction: 33, ..at },
            ),
            ("max_distinct_accounts", PreIxLimits { max_distinct_accounts: 33, ..at }),
            ("max_account_bytes", PreIxLimits { max_account_bytes: 64 * 1024 + 1, ..at }),
            ("max_total_bytes", PreIxLimits { max_total_bytes: 256 * 1024 + 1, ..at }),
            ("max_cu", PreIxLimits { max_cu: 1_400_001, ..at }),
        ] {
            let err = build(over, vec![]).expect_err(name);
            assert!(err.contains(name), "{err}");
            assert!(err.contains("above the fixed ceiling"), "{err}");
            // the same value in a profile refuses too, and the message names it
            let err = build(defaults(), vec![profile("p", &[], over)]).expect_err(name);
            assert!(err.contains(name) && err.contains("p"), "{err}");
        }
    }

    #[test]
    fn profile_validation_names_and_contracts() {
        let a = Address::repeat_byte(0xaa);
        // empty name
        assert!(build(defaults(), vec![profile("", &[], defaults())])
            .expect_err("empty")
            .contains("empty name"));
        // `default` is the built-in
        assert!(build(defaults(), vec![profile("default", &[], defaults())])
            .expect_err("default")
            .contains("built-in default"));
        // duplicate name
        assert!(build(
            defaults(),
            vec![profile("p", &[], defaults()), profile("p", &[], defaults())]
        )
        .expect_err("dup name")
        .contains("listed twice"));
        // a contract in two profiles
        let err = build(
            defaults(),
            vec![profile("p", &[a], defaults()), profile("q", &[a], defaults())],
        )
        .expect_err("dup contract");
        assert!(err.contains("both profile p and profile q"), "{err}");
        // a valid pair builds
        assert!(build(
            defaults(),
            vec![profile("p", &[a], defaults()), profile("q", &[], defaults())]
        )
        .is_ok());
    }

    #[test]
    fn profile_validation_added_programs() {
        // more than the SDK maximum
        let mut p = profile("p", &[], defaults());
        p.added_programs = (0..5).map(|_| Pubkey::new_unique()).collect();
        assert!(build(defaults(), vec![p]).expect_err("5 programs").contains("added programs"));
        // a loader, a builtin and the Rome program are never added
        let rome = Pubkey::new_unique();
        let base = PreIxAllowlist::new(rome);
        for bad in [
            Pubkey::from_str_const("BPFLoaderUpgradeab1e11111111111111111111111"),
            Pubkey::from_str_const("11111111111111111111111111111111"),
            rome,
        ] {
            let mut p = profile("p", &[], defaults());
            p.added_programs = vec![bad];
            assert!(
                PreIxSet::build(base.clone(), defaults(), vec![p]).is_err(),
                "{bad} must be refused"
            );
        }
    }

    #[test]
    fn valid_shape_parses_exactly() {
        let program = Pubkey::new_unique();
        let a = Pubkey::new_unique();
        let b = Pubkey::new_unique();
        let json = serde_json::json!({
            "preInstructions": [{
                "programId": program.to_string(),
                "keys": [
                    { "pubkey": a.to_string(), "isSigner": true, "isWritable": true },
                    { "pubkey": b.to_string(), "isSigner": false, "isWritable": false }
                ],
                "data": STANDARD.encode([1u8, 2, 3]),
            }]
        });
        let parsed: PreInstructionOpts = serde_json::from_value(json).expect("shape");
        assert_eq!(parsed.profile, None);
        let ixs = parse(&parsed.pre_instructions, &defaults(), DEFAULT_PROFILE_NAME).expect("valid");
        assert_eq!(ixs.len(), 1);
        assert_eq!(ixs[0].program_id, program);
        assert_eq!(ixs[0].data, vec![1, 2, 3]);
        assert_eq!(ixs[0].accounts, vec![
            AccountMeta { pubkey: a, is_signer: true, is_writable: true },
            AccountMeta { pubkey: b, is_signer: false, is_writable: false },
        ]);
    }

    #[test]
    fn opts_profile_parses_and_unknown_fields_are_ignored() {
        let parsed: PreInstructionOpts = serde_json::from_value(serde_json::json!({
            "profile": "alpha",
            "somethingElse": 1,
            "preInstructions": []
        }))
        .expect("shape");
        assert_eq!(parsed.profile.as_deref(), Some("alpha"));
        let parsed: PreInstructionOpts =
            serde_json::from_value(serde_json::json!({ "profile": null })).expect("null profile");
        assert_eq!(parsed.profile, None);
        assert!(serde_json::from_value::<PreInstructionOpts>(serde_json::json!({ "profile": 7 }))
            .is_err());
    }

    #[test]
    fn missing_data_and_keys_default_to_empty() {
        let program = Pubkey::new_unique();
        let json = serde_json::json!({
            "preInstructions": [{ "programId": program.to_string() }]
        });
        let parsed: PreInstructionOpts = serde_json::from_value(json).expect("shape");
        let ixs = parse(&parsed.pre_instructions, &defaults(), DEFAULT_PROFILE_NAME).expect("valid");
        assert!(ixs[0].accounts.is_empty() && ixs[0].data.is_empty());
    }

    #[test]
    fn bad_base58_program_id_is_invalid_params() {
        let mut bad = item(&[1]);
        bad.program_id = "not-base58-0OIl".to_string();
        let err = parse(&[bad], &defaults(), DEFAULT_PROFILE_NAME).expect_err("bad program id");
        assert_eq!(code(&err), INVALID_PARAMS);
        assert!(err.to_string().contains("programId"));
    }

    #[test]
    fn bad_base58_key_is_invalid_params() {
        let mut bad = item(&[1]);
        bad.keys[0].pubkey = "zzzz".to_string();
        let err = parse(&[bad], &defaults(), DEFAULT_PROFILE_NAME).expect_err("bad key");
        assert_eq!(code(&err), INVALID_PARAMS);
        assert!(err.to_string().contains("keys[0].pubkey"));
    }

    #[test]
    fn bad_base64_data_is_invalid_params() {
        let mut bad = item(&[1]);
        bad.data = "***not base64***".to_string();
        let err = parse(&[bad], &defaults(), DEFAULT_PROFILE_NAME).expect_err("bad data");
        assert_eq!(code(&err), INVALID_PARAMS);
        assert!(err.to_string().contains("invalid base64"));
    }

    #[test]
    fn too_many_instructions_is_invalid_params() {
        let max = defaults().max_instructions;
        let items: Vec<_> = (0..=max).map(|_| item(&[1])).collect();
        let err = parse(&items, &defaults(), DEFAULT_PROFILE_NAME).expect_err("too many");
        assert_eq!(code(&err), INVALID_PARAMS);
        assert!(err.to_string().contains("too many preInstructions"));
        // exactly the maximum is fine
        assert!(parse(&items[..max], &defaults(), DEFAULT_PROFILE_NAME).is_ok());
    }

    #[test]
    fn oversized_data_and_too_many_keys_are_invalid_params() {
        let limits = defaults();
        let big = item(&vec![0u8; MAX_PRE_IX_DATA + 1]);
        assert_eq!(
            code(&parse(&[big], &limits, DEFAULT_PROFILE_NAME).expect_err("data")),
            INVALID_PARAMS
        );
        assert!(parse(&[item(&vec![0u8; MAX_PRE_IX_DATA])], &limits, DEFAULT_PROFILE_NAME).is_ok());

        let mut many = item(&[1]);
        many.keys = (0..=limits.max_accounts_per_instruction)
            .map(|_| key(&Pubkey::new_unique(), false, false))
            .collect();
        assert_eq!(
            code(&parse(&[many], &limits, DEFAULT_PROFILE_NAME).expect_err("keys")),
            INVALID_PARAMS
        );
    }

    const OWN: &str = "the transaction's own accounts are not limited by this";

    /// Every refusal of the proxy's own parsing names the limit, its value and
    /// the setting, in the SDK's words; the transaction's own accounts are said
    /// to be unlimited.
    #[test]
    fn refusals_name_the_limit_its_value_and_the_setting() {
        // Keys in one instruction (the default profile).
        let mut wide = item(&[1]);
        wide.keys = (0..65).map(|_| key(&Pubkey::new_unique(), false, false)).collect();
        let err = parse(&[wide.clone()], &defaults(), DEFAULT_PROFILE_NAME).expect_err("65 keys");
        assert_eq!(code(&err), INVALID_PARAMS);
        assert_eq!(
            rpc_message(&err),
            format!(
                "preInstructions[0]: lists 65 keys; a pre-instruction may list at most 16 \
                 (proxy setting pre_instruction_limits.max_accounts_per_instruction; {OWN})"
            )
        );

        // Instructions in the request.
        let items: Vec<_> = (0..9).map(|_| item(&[1])).collect();
        let err = parse(&items, &defaults(), DEFAULT_PROFILE_NAME).expect_err("9 instructions");
        assert_eq!(code(&err), INVALID_PARAMS);
        assert_eq!(
            rpc_message(&err),
            "too many preInstructions: the request has 9; a request may carry at most 8 \
             (proxy setting pre_instruction_limits.max_instructions; ComputeBudget instructions count)"
        );

        // Data bytes (a fixed limit, no setting).
        let err = parse(&[item(&vec![0u8; MAX_PRE_IX_DATA + 1])], &defaults(), DEFAULT_PROFILE_NAME)
            .expect_err("data");
        let text = rpc_message(&err);
        assert!(text.starts_with("preInstructions[0].data: carries "), "{text}");
        assert!(
            text.ends_with(&format!(
                "a pre-instruction may carry at most {MAX_PRE_IX_DATA} (a fixed proxy limit, not a setting)"
            )),
            "{text}"
        );
        // Far over: refused before decoding, same limit named.
        let mut huge = item(&[1]);
        huge.data = "A".repeat(MAX_PRE_IX_DATA * 4);
        let text = rpc_message(&parse(&[huge], &defaults(), DEFAULT_PROFILE_NAME).expect_err("huge"));
        assert!(text.contains(&format!("more than {MAX_PRE_IX_DATA} data bytes")), "{text}");
        assert!(text.contains("a fixed proxy limit, not a setting"), "{text}");

        // A named profile: the text names the profile's own `limits` too.
        let err = parse(&[wide], &defaults(), "alpha").expect_err("65 keys, alpha");
        assert!(
            rpc_message(&err).contains(
                "(proxy setting pre_instruction_limits.max_accounts_per_instruction, or \
                 limits.max_accounts_per_instruction of the profile alpha; "
            ),
            "{}",
            rpc_message(&err)
        );
        let err = parse(&items, &defaults(), "alpha").expect_err("9 instructions, alpha");
        assert!(
            rpc_message(&err).contains(
                "proxy setting pre_instruction_limits.max_instructions, or limits.max_instructions \
                 of the profile alpha;"
            ),
            "{}",
            rpc_message(&err)
        );
    }

    /// Through `select`, the limit named is the selected profile's value, not
    /// the default's.
    #[test]
    fn refusal_names_the_selected_profiles_value() {
        let a = Address::repeat_byte(0xaa);
        let set = two_profiles(a, Address::repeat_byte(0xbb));
        let three: Vec<_> = (0..3).map(|_| item(&[1])).collect();
        let err = select(opts(three), Some(&set), Some(&a)).expect_err("alpha: max 2");
        let text = rpc_message(&err);
        assert!(text.contains("the request has 3; a request may carry at most 2"), "{text}");
        assert!(text.contains("of the profile alpha"), "{text}");
    }

    fn rpc_message(err: &ApiError) -> String {
        match err {
            ApiError::ResponseFailed(e) => e.message().to_string(),
            other => panic!("expected ResponseFailed, got {other:?}"),
        }
    }
}

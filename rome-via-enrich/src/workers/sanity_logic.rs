//! Pure logic of the `sanity` worker (`[features] sanity_checks`): tolerance, allowlist, sampling,
//! the Solana signer to EVM sender derivation, the 2-in-a-row rules and the log line format. No
//! database, no network: everything here is unit-tested and mutation-checked directly; the
//! stateful glue lives in `sanity.rs`.

use rome_sdk::rome_evm_client::indexer::parsers::unsigned_tx::derive_synthetic_sender;
use serde_json::Value;
use solana_sdk::pubkey::Pubkey;
use std::collections::HashSet;
use std::str::FromStr;

/// Solana's Ed25519 signature-verify program: the verifier that precedes every external-V1 `DoTx`.
pub const ED25519_PROGRAM: &str = "Ed25519SigVerify111111111111111111111111111";

/// Readable Ed25519 authorisation message prefix, byte for byte the SDK's
/// `unsigned_tx::ED25519_AUTH_MESSAGE_PREFIX` (and the program's).
const AUTH_PREFIX: &[u8] = b"Rome authorization\n0x";

// ─── (b) nonce drift ─────────────────────────────────────────────────────────

/// Whether Via's sent count for an address is out of tolerance against the on-chain nonce:
/// `via_sent > 1.2 * nonce + 3` or `via_sent < 0.9 * nonce - 3`, in integers (both sides x10).
pub fn nonce_breach(via_sent: i64, nonce: i64) -> bool {
    let (s, n) = (via_sent as i128, nonce as i128);
    s * 10 > 12 * n + 30 || s * 10 < 9 * n - 30
}

// ─── (a) allowlist ───────────────────────────────────────────────────────────

/// The allowlist as a lowercase set.
pub fn allowlist_set(hashes: &[String]) -> HashSet<String> {
    hashes.iter().map(|h| h.trim().to_lowercase()).collect()
}

/// Whether a hash that sits in several slots is already known (case-insensitive).
pub fn is_allowlisted(allow: &HashSet<String>, hash: &str) -> bool {
    allow.contains(&hash.to_lowercase())
}

// ─── Rules: 2 runs in a row, windows, sampling ───────────────────────────────

/// The consecutive-breach counter after one more run.
pub fn advance_streak(prev: i32, breached: bool) -> i32 {
    if breached {
        prev.saturating_add(1)
    } else {
        0
    }
}

/// A breach is a violation only once it held for two runs in a row.
pub fn streak_confirmed(streak: i32) -> bool {
    streak >= 2
}

/// The closed Hercules/Via comparison window `[tip - back - len, tip - back]` (both ends
/// inclusive); `None` when it would start below slot 0.
pub fn closed_window(tip: i64, back: i64, len: i64) -> Option<(i64, i64)> {
    let hi = tip.checked_sub(back)?;
    let lo = hi.checked_sub(len)?;
    (lo >= 0 && len > 0).then_some((lo, hi))
}

/// The slot span of the next `hash_multi_slot` step after a step timed out: half of it, `None`
/// once it is already at the floor (the error is then real).
pub fn halve_span(span: i64) -> Option<i64> {
    const FLOOR: i64 = 100;
    (span > FLOOR).then(|| (span / 2).max(FLOOR))
}

fn fnv(seed: u64, s: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325 ^ seed;
    for b in s.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// `n` items out of `items`, in a stable pseudo-random order given `seed` (distinct items only).
pub fn pick_sample(items: Vec<String>, n: usize, seed: u64) -> Vec<String> {
    let mut items: Vec<String> = items.into_iter().collect::<std::collections::BTreeSet<_>>().into_iter().collect();
    items.sort_by_key(|s| fnv(seed, s));
    items.truncate(n);
    items
}

// ─── Log line ────────────────────────────────────────────────────────────────

/// The one WARN line per violation. The prefix `via sanity violation check=<name>` is stable: the
/// alert rules can match on it.
pub fn violation_line(check: &str, severity: &str, chain_id: i64, detail: &str) -> String {
    format!("via sanity violation check={check} severity={severity} chain_id={chain_id} {detail}")
}

// ─── (d) Solana signer to EVM sender ─────────────────────────────────────────

/// The EVM sender of a Solana key, `keccak256(pubkey)[12..]`, lowercase `0x`: the SDK's own
/// `derive_synthetic_sender`.
pub fn derive_sender(pubkey_b58: &str) -> Option<String> {
    let key = Pubkey::from_str(pubkey_b58).ok()?;
    Some(format!("0x{:x}", derive_synthetic_sender(&key)))
}

/// Does an Ed25519-signed message look like a Rome authorisation: the raw 32-byte hash, or the
/// readable prefix followed by 64 lowercase hex characters. (The SDK also binds it to the hash of
/// the `DoTx` body; this reader judges the shape only.)
pub fn message_is_authorization(message: &[u8]) -> bool {
    if message.len() == 32 {
        return true;
    }
    message.len() == AUTH_PREFIX.len() + 64
        && message.starts_with(AUTH_PREFIX)
        && message[AUTH_PREFIX.len()..]
            .iter()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
}

const OFFSETS_START: usize = 2;
const OFFSETS_SIZE: usize = 14;
const INLINE: u16 = u16::MAX;

/// The public keys an Ed25519 verifier instruction (`data`) verified over an authorisation
/// message, mirroring the SDK's `ed25519_authorizer`: only entries whose signature, key and
/// message all sit inside the instruction itself count.
pub fn ed25519_signers(data: &[u8]) -> Vec<[u8; 32]> {
    let mut out = Vec::new();
    let Some(count) = data.first().map(|c| *c as usize) else {
        return out;
    };
    let Some(header_len) = count.checked_mul(OFFSETS_SIZE).and_then(|n| n.checked_add(OFFSETS_START)) else {
        return out;
    };
    if data.len() < header_len {
        return out;
    }
    for start in (OFFSETS_START..header_len).step_by(OFFSETS_SIZE) {
        let o = &data[start..start + OFFSETS_SIZE];
        let u = |i: usize| u16::from_le_bytes([o[i], o[i + 1]]);
        let (sig_ix, pk_off, pk_ix, msg_off, msg_size, msg_ix) =
            (u(2), u(4) as usize, u(6), u(8) as usize, u(10) as usize, u(12));
        if sig_ix != INLINE || pk_ix != INLINE || msg_ix != INLINE {
            continue;
        }
        let Some(message) = data.get(msg_off..msg_off.saturating_add(msg_size)) else {
            continue;
        };
        if !message_is_authorization(message) {
            continue;
        }
        let Some(key) = data.get(pk_off..pk_off.saturating_add(32)) else {
            continue;
        };
        let mut k = [0u8; 32];
        k.copy_from_slice(key);
        out.push(k);
    }
    out
}

/// The rome-evm instruction tag of `DoTxUnsigned` (`rome-evm-client` `Instruction::DoTxUnsigned`).
pub const DO_TX_UNSIGNED: u8 = 17;

/// What one Solana transaction says about who sent its EVM txs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SolEvidence {
    /// The fee payer (base58). It is the sender only of a `DoTxUnsigned`; see `unsigned`.
    pub fee_payer: String,
    /// The transaction holds a rome-evm `DoTxUnsigned` instruction: the only leg whose fee payer
    /// names the sender. A holder chunk (`TransmitTx`) or any other leg never does (on a relay the
    /// proxy pays them), so those are no evidence.
    pub unsigned: bool,
    /// The base58 keys the Ed25519 verifiers before the rome-evm instructions verified: the
    /// sender of an external-V1 tx (a relay's fee payer is the proxy, not the sender).
    pub verified: Vec<String>,
}

/// Read a `getTransaction` result (default `json` encoding). `Err` when the result is not a
/// readable transaction (null, pruned, malformed): that is "not judged", never a mismatch.
pub fn parse_sol_tx(result: &Value, rome_evm_program: &str) -> Result<SolEvidence, String> {
    if result.is_null() {
        return Err("transaction not available".into());
    }
    let message = result
        .pointer("/transaction/message")
        .ok_or_else(|| "no transaction.message".to_string())?;
    let mut keys: Vec<String> = message
        .get("accountKeys")
        .and_then(Value::as_array)
        .ok_or_else(|| "no accountKeys".to_string())?
        .iter()
        .map(|k| k.as_str().map(str::to_string))
        .collect::<Option<_>>()
        .ok_or_else(|| "accountKeys holds a non-string".to_string())?;
    for part in ["writable", "readonly"] {
        if let Some(extra) = result.pointer(&format!("/meta/loadedAddresses/{part}")).and_then(Value::as_array) {
            keys.extend(extra.iter().filter_map(|k| k.as_str().map(str::to_string)));
        }
    }
    let fee_payer = keys.first().cloned().ok_or_else(|| "empty accountKeys".to_string())?;
    let instructions = message
        .get("instructions")
        .and_then(Value::as_array)
        .ok_or_else(|| "no instructions".to_string())?;
    let is_program = |ix: &Value, program: &str| -> bool {
        ix.get("programIdIndex")
            .and_then(Value::as_u64)
            .and_then(|i| keys.get(i as usize))
            .is_some_and(|k| k.as_str() == program)
    };
    let mut verified: Vec<String> = Vec::new();
    let unsigned = instructions.iter().any(|ix| {
        is_program(ix, rome_evm_program)
            && ix
                .get("data")
                .and_then(Value::as_str)
                .and_then(|d| bs58::decode(d).into_vec().ok())
                .is_some_and(|d| d.first() == Some(&DO_TX_UNSIGNED))
    });
    for (i, ix) in instructions.iter().enumerate() {
        if i == 0 || !is_program(ix, rome_evm_program) || !is_program(&instructions[i - 1], ED25519_PROGRAM) {
            continue;
        }
        let Some(data) = instructions[i - 1].get("data").and_then(Value::as_str) else {
            continue;
        };
        let Ok(data) = bs58::decode(data).into_vec() else {
            continue;
        };
        for key in ed25519_signers(&data) {
            let b58 = bs58::encode(key).into_string();
            if !verified.contains(&b58) {
                verified.push(b58);
            }
        }
    }
    Ok(SolEvidence { fee_payer, unsigned, verified })
}

/// The verdict on one indexed tx given the evidence of its Solana signatures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Match,
    /// `expected` = the senders the Solana side implies.
    Mismatch { expected: Vec<String> },
    /// Nothing to judge from.
    NoEvidence,
}

/// Does the indexed `from` agree with the Solana side?
/// * Verifier evidence (external V1) is the strong one: any signature whose verified keys do not
///   derive `from` is a mismatch, whatever its fee payer is.
/// * With no verifier on any signature, only a `DoTxUnsigned` leg is evidence: `from` must be the
///   sender of the fee payer of at least one of those. Other legs (holder chunks) are no evidence,
///   so a holder tx whose execute leg was not read is `NoEvidence`, never a mismatch.
pub fn judge(from: &str, evidence: &[SolEvidence]) -> Verdict {
    let from = from.to_lowercase();
    if evidence.is_empty() {
        return Verdict::NoEvidence;
    }
    let mut expected: Vec<String> = Vec::new();
    let mut bad = false;
    let mut any_verified = false;
    for e in evidence.iter().filter(|e| !e.verified.is_empty()) {
        any_verified = true;
        let senders: Vec<String> = e.verified.iter().filter_map(|k| derive_sender(k)).collect();
        if !senders.contains(&from) {
            bad = true;
        }
        expected.extend(senders);
    }
    if any_verified {
        expected.sort();
        expected.dedup();
        return if bad { Verdict::Mismatch { expected } } else { Verdict::Match };
    }
    let payers: Vec<String> = evidence.iter().filter(|e| e.unsigned).filter_map(|e| derive_sender(&e.fee_payer)).collect();
    if payers.is_empty() {
        return Verdict::NoEvidence;
    }
    if payers.contains(&from) {
        Verdict::Match
    } else {
        Verdict::Mismatch { expected: payers }
    }
}

// ─── Small parsers ───────────────────────────────────────────────────────────

/// A `0x`-prefixed hex quantity (`eth_getTransactionCount`).
pub fn parse_quantity(s: &str) -> Option<i64> {
    let h = s.strip_prefix("0x")?;
    if h.is_empty() {
        return None;
    }
    i64::from_str_radix(h, 16).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // Pinned (Solana key -> synthetic EVM sender) pairs, the SDK's `derive_synthetic_sender_pinned`.
    const KEY_A: &str = "9wJGNGWdFaotGrqBEuAkujhnRi94vyadDS4vz8YeiAds";
    const SENDER_A: &str = "0x857534c27f4c0e8394921ad3b5b73cb4d7963633";
    const KEY_B: &str = "HmhootYjpEQjivKVnBy3d7E684YCwdcSi5moo3Y9keMM";
    const SENDER_B: &str = "0x777303509bbe7778ce9cbda6e2aee8e3cfded8c4";
    const ROME: &str = "RomeEvm1111111111111111111111111111111111";

    #[test]
    fn derive_sender_matches_the_sdk_pinned_vectors() {
        assert_eq!(derive_sender(KEY_A).as_deref(), Some(SENDER_A));
        assert_eq!(derive_sender(KEY_B).as_deref(), Some(SENDER_B));
        assert_eq!(derive_sender("not a key"), None);
    }

    #[test]
    fn nonce_tolerance_edges() {
        // within: 1.2*10+3 = 15 and 0.9*10-3 = 6
        assert!(!nonce_breach(10, 10));
        assert!(!nonce_breach(15, 10));
        assert!(nonce_breach(16, 10));
        assert!(!nonce_breach(6, 10));
        assert!(nonce_breach(5, 10));
        // far more sent than the nonce
        assert!(nonce_breach(264, 4));
        assert!(nonce_breach(44, 4));
        // small numbers sit inside the +-3 slack
        assert!(!nonce_breach(3, 0));
        assert!(nonce_breach(4, 0));
        assert!(!nonce_breach(0, 3));
        assert!(nonce_breach(0, 4)); // 0 < 0.9*4-3 = 0.6
        // zero nonce, nothing sent
        assert!(!nonce_breach(0, 0));
    }

    #[test]
    fn allowlist_is_case_insensitive_and_exact() {
        let allow = allowlist_set(&["0xAbC".to_string(), " 0xdef ".to_string()]);
        assert!(is_allowlisted(&allow, "0xabc"));
        assert!(is_allowlisted(&allow, "0xDEF"));
        assert!(!is_allowlisted(&allow, "0xabcd"));
        assert!(!is_allowlisted(&allowlist_set(&[]), "0xabc"));
    }

    #[test]
    fn streak_needs_two_runs_in_a_row() {
        assert_eq!(advance_streak(0, true), 1);
        assert!(!streak_confirmed(1));
        assert_eq!(advance_streak(1, true), 2);
        assert!(streak_confirmed(2));
        assert_eq!(advance_streak(5, false), 0);
        assert!(!streak_confirmed(advance_streak(advance_streak(1, false), true)));
    }

    #[test]
    fn closed_window_is_tip_minus_2000_to_tip_minus_1000() {
        assert_eq!(closed_window(10_000, 1000, 1000), Some((8000, 9000)));
        assert_eq!(closed_window(1500, 1000, 1000), None);
        assert_eq!(closed_window(2000, 1000, 1000), Some((0, 1000)));
        assert_eq!(closed_window(10_000, 1000, 0), None);
    }

    #[test]
    fn pick_sample_is_capped_distinct_and_stable_per_seed() {
        let items: Vec<String> = (0..50).map(|i| format!("0x{i:040x}")).chain(vec!["0x00".to_string(); 3]).collect();
        let a = pick_sample(items.clone(), 20, 7);
        assert_eq!(a.len(), 20);
        assert_eq!(a, pick_sample(items.clone(), 20, 7));
        assert_ne!(a, pick_sample(items.clone(), 20, 8));
        let mut d = a.clone();
        d.sort();
        d.dedup();
        assert_eq!(d.len(), 20);
        assert_eq!(pick_sample(vec!["x".into()], 20, 1), vec!["x".to_string()]);
    }

    #[test]
    fn violation_line_has_the_stable_prefix() {
        let l = violation_line("hash_multi_slot", "critical", 200010, "tx_hash=0xab slots=1,2");
        assert!(l.starts_with("via sanity violation check=hash_multi_slot "));
        assert_eq!(l, "via sanity violation check=hash_multi_slot severity=critical chain_id=200010 tx_hash=0xab slots=1,2");
    }

    /// Build an Ed25519 verifier instruction body with one inline entry.
    pub fn verifier(pubkey: &[u8; 32], message: &[u8]) -> Vec<u8> {
        let header = 2 + 14;
        let (sig_off, pk_off, msg_off) = (header, header + 64, header + 64 + 32);
        let mut d = vec![1u8, 0u8];
        for v in [sig_off as u16, INLINE, pk_off as u16, INLINE, msg_off as u16, message.len() as u16, INLINE] {
            d.extend_from_slice(&v.to_le_bytes());
        }
        d.extend_from_slice(&[0u8; 64]);
        d.extend_from_slice(pubkey);
        d.extend_from_slice(message);
        d
    }

    fn key_bytes(b58: &str) -> [u8; 32] {
        let mut k = [0u8; 32];
        k.copy_from_slice(&bs58::decode(b58).into_vec().unwrap());
        k
    }

    fn envelope() -> Vec<u8> {
        [AUTH_PREFIX, "ab".repeat(32).as_bytes()].concat()
    }

    #[test]
    fn ed25519_signers_accepts_both_authorisation_forms_only() {
        let k = key_bytes(KEY_A);
        assert_eq!(ed25519_signers(&verifier(&k, &[7u8; 32])), vec![k]);
        assert_eq!(ed25519_signers(&verifier(&k, &envelope())), vec![k]);
        // text that merely has the right length, a wrong prefix, upper-case hex, or any other size
        assert!(ed25519_signers(&verifier(&k, &[b'x'; 21 + 64])).is_empty());
        let mut upper = envelope();
        *upper.last_mut().unwrap() = b'A';
        assert!(ed25519_signers(&verifier(&k, &upper)).is_empty());
        assert!(ed25519_signers(&verifier(&k, &[7u8; 31])).is_empty());
        // truncated or empty instruction data never panics
        assert!(ed25519_signers(&[]).is_empty());
        assert!(ed25519_signers(&[1, 0, 0, 0]).is_empty());
        let mut cut = verifier(&k, &[7u8; 32]);
        cut.truncate(cut.len() - 20);
        assert!(ed25519_signers(&cut).is_empty());
        // an entry that points outside the instruction (sig index != inline) is ignored
        let mut ext = verifier(&k, &[7u8; 32]);
        ext[4] = 0; // signature_ix low byte: no longer 0xFFFF
        assert!(ed25519_signers(&ext).is_empty());
    }

    fn b58(bytes: &[u8]) -> String {
        bs58::encode(bytes).into_string()
    }

    fn sol_tx(payer: &str, verifier_key: Option<&str>) -> Value {
        let keys = vec![payer.to_string(), ED25519_PROGRAM.to_string(), ROME.to_string()];
        let mut ixs = vec![];
        if let Some(vk) = verifier_key {
            ixs.push(json!({"programIdIndex": 1, "accounts": [], "data": bs58::encode(verifier(&key_bytes(vk), &[9u8; 32])).into_string()}));
        }
        ixs.push(json!({"programIdIndex": 2, "accounts": [0], "data": "3Bxs4h24hBtQy9rw"}));
        json!({"transaction": {"message": {"accountKeys": keys, "instructions": ixs}}, "meta": {"err": null}})
    }

    /// A tx with one rome-evm instruction of the given tag (no verifier), paid by `payer`.
    fn rome_leg(payer: &str, tag: u8) -> Value {
        json!({"transaction": {"message": {"accountKeys": [payer, ROME],
            "instructions": [{"programIdIndex": 1, "accounts": [0], "data": b58(&[tag, 1, 2, 3])}]}}})
    }

    #[test]
    fn parse_sol_tx_reads_payer_and_verifier_keys() {
        let ev = parse_sol_tx(&sol_tx(KEY_B, Some(KEY_A)), ROME).unwrap();
        assert_eq!(ev, SolEvidence { fee_payer: KEY_B.into(), unsigned: false, verified: vec![KEY_A.into()] });
        // no verifier: payer only
        let ev = parse_sol_tx(&sol_tx(KEY_B, None), ROME).unwrap();
        assert!(ev.verified.is_empty());
        // the verifier must sit right before a rome-evm instruction
        assert!(parse_sol_tx(&sol_tx(KEY_B, Some(KEY_A)), "OtherProgram111111111111111111111111111111").unwrap().verified.is_empty());
        // unreadable results are errors, never evidence
        assert!(parse_sol_tx(&Value::Null, ROME).is_err());
        assert!(parse_sol_tx(&json!({"transaction": {}}), ROME).is_err());
    }

    #[test]
    fn parse_sol_tx_resolves_loaded_addresses_for_program_indexes() {
        // v0 tx: the rome-evm program is a loaded (lookup table) key, index 3.
        let v = json!({
            "transaction": {"message": {
                "accountKeys": [KEY_B, ED25519_PROGRAM, "SomeKey1111111111111111111111111111111111"],
                "instructions": [
                    {"programIdIndex": 1, "accounts": [], "data": bs58::encode(verifier(&key_bytes(KEY_A), &[1u8; 32])).into_string()},
                    {"programIdIndex": 3, "accounts": [], "data": "1"}
                ]}},
            "meta": {"loadedAddresses": {"writable": [], "readonly": [ROME]}}
        });
        assert_eq!(parse_sol_tx(&v, ROME).unwrap().verified, vec![KEY_A.to_string()]);
    }

    /// Evidence of an external-V1 leg (`verified` non-empty) or a `DoTxUnsigned` leg (empty).
    fn ev(payer: &str, verified: &[&str]) -> SolEvidence {
        SolEvidence { fee_payer: payer.into(), unsigned: verified.is_empty(), verified: verified.iter().map(|s| s.to_string()).collect() }
    }

    /// A holder chunk or other verifier-less leg: no evidence of the sender.
    fn chunk(payer: &str) -> SolEvidence {
        SolEvidence { fee_payer: payer.into(), unsigned: false, verified: vec![] }
    }

    #[test]
    fn only_a_do_tx_unsigned_leg_makes_the_fee_payer_evidence() {
        assert!(parse_sol_tx(&rome_leg(KEY_A, DO_TX_UNSIGNED), ROME).unwrap().unsigned);
        // DoTxHolder (3), a holder chunk, DoTxBatch (16): never
        for tag in [0u8, 1, 2, 3, 4, 5, 16, 18, 19] {
            assert!(!parse_sol_tx(&rome_leg(KEY_A, tag), ROME).unwrap().unsigned, "tag {tag}");
        }
        // an instruction of another program with tag 17 is not a rome-evm one
        assert!(!parse_sol_tx(&rome_leg(KEY_A, DO_TX_UNSIGNED), "OtherProgram111111111111111111111111111111").unwrap().unsigned);
        // undecodable data is not a tag
        let bad = json!({"transaction": {"message": {"accountKeys": [KEY_A, ROME],
            "instructions": [{"programIdIndex": 1, "accounts": [], "data": "0OIl"}]}}});
        assert!(!parse_sol_tx(&bad, ROME).unwrap().unsigned);
    }

    #[test]
    fn a_holder_shaped_tx_is_never_a_mismatch() {
        // proxy-paid (B) chunk legs, no verifier, the wallet's sender (A) is `from`
        let chunks = [chunk(KEY_B), chunk(KEY_B), chunk(KEY_B)];
        assert_eq!(judge(SENDER_A, &chunks), Verdict::NoEvidence, "only chunks read");
        // the verified execute leg beside them decides
        let mut all = chunks.to_vec();
        all.push(ev(KEY_B, &[KEY_A]));
        assert_eq!(judge(SENDER_A, &all), Verdict::Match);
        // chunks beside a DoTxUnsigned leg paid by the wallet itself
        let mut mixed = chunks.to_vec();
        mixed.push(ev(KEY_A, &[]));
        assert_eq!(judge(SENDER_A, &mixed), Verdict::Match);
        // a real DoTxUnsigned mismatch is still one
        assert!(matches!(judge(SENDER_A, &[chunk(KEY_A), ev(KEY_B, &[])]), Verdict::Mismatch { .. }));
    }

    #[test]
    fn the_hash_step_halves_down_to_a_floor() {
        assert_eq!(halve_span(6000), Some(3000));
        assert_eq!(halve_span(150), Some(100));
        assert_eq!(halve_span(100), None);
        assert_eq!(halve_span(1), None);
    }

    #[test]
    fn judge_external_v1_uses_the_verified_key_not_the_fee_payer() {
        // relay: fee payer B (the proxy), wallet A verified; from = A is right
        assert_eq!(judge(SENDER_A, &[ev(KEY_B, &[KEY_A])]), Verdict::Match);
        // from is the first wallet (A) but this signature belongs to wallet B
        match judge(SENDER_A, &[ev(KEY_A, &[KEY_B])]) {
            Verdict::Mismatch { expected } => assert_eq!(expected, vec![SENDER_B.to_string()]),
            other => panic!("{other:?}"),
        }
        // from equal to the fee payer's sender is NOT enough when a verifier says otherwise
        assert!(matches!(judge(SENDER_B, &[ev(KEY_B, &[KEY_A])]), Verdict::Mismatch { .. }));
        // one bad signature among several good ones is a mismatch
        assert!(matches!(
            judge(SENDER_A, &[ev(KEY_B, &[KEY_A]), ev(KEY_B, &[KEY_B]), ev(KEY_B, &[KEY_A])]),
            Verdict::Mismatch { .. }
        ));
        assert_eq!(judge(&SENDER_A.to_uppercase().replace("0X", "0x"), &[ev(KEY_B, &[KEY_A])]), Verdict::Match);
    }

    #[test]
    fn judge_do_tx_unsigned_uses_the_fee_payer() {
        assert_eq!(judge(SENDER_A, &[ev(KEY_A, &[])]), Verdict::Match);
        assert!(matches!(judge(SENDER_A, &[ev(KEY_B, &[])]), Verdict::Mismatch { .. }));
        // several signatures with no verifier: any fee payer matching is enough
        assert_eq!(judge(SENDER_A, &[ev(KEY_B, &[]), ev(KEY_A, &[])]), Verdict::Match);
        // verifier-less legs beside a verified one do not weaken the verified verdict
        assert_eq!(judge(SENDER_A, &[ev(KEY_B, &[]), ev(KEY_B, &[KEY_A])]), Verdict::Match);
    }

    #[test]
    fn judge_without_evidence_is_not_a_verdict() {
        assert_eq!(judge(SENDER_A, &[]), Verdict::NoEvidence);
        assert_eq!(judge(SENDER_A, &[ev("garbage", &[])]), Verdict::NoEvidence);
        assert_eq!(judge(SENDER_A, &[chunk(KEY_B)]), Verdict::NoEvidence);
    }

    #[test]
    fn quantity_parser() {
        assert_eq!(parse_quantity("0x0"), Some(0));
        assert_eq!(parse_quantity("0x10"), Some(16));
        assert_eq!(parse_quantity("0x"), None);
        assert_eq!(parse_quantity("10"), None);
        assert_eq!(parse_quantity("0xzz"), None);
    }
}

//! CPI detail: what happened inside a Rome tx's Solana CPI, built from the
//! `getTransaction` response the `cross_chain` worker already fetched (no extra
//! RPC call).
//!
//! Two parts, both pure functions over that response:
//! * **inner-call tree** — the program path under the depth-1 instruction that
//!   holds the CPI target, in invocation order with the depth of each call and
//!   the instruction name. Programs come from the `Program <id> invoke [N]` log
//!   frames; names come from the program's own `Instruction: <Name>` log line,
//!   or, for the standard SPL Token / Token-2022 / System / ATA programs, from
//!   the instruction data through fixed, generic tag tables.
//! * **token movements** — the per-token-account balance change from
//!   `meta.preTokenBalances` / `meta.postTokenBalances`.
//!
//! The result is stored as JSONB in `cross_chain_correlations.cpi_detail`
//! (migration 0237) only when `[features] cpi_detail_enabled` is on. Nothing here
//! is app-specific: program names come from the registry `program_labels` the
//! worker already holds, token symbols are joined at read time from
//! `token_metadata` by the API.
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;

/// Version of the stored JSON shape.
pub const DETAIL_VERSION: u32 = 1;
/// Upper bound on stored calls / movements; `truncated` is set when hit.
pub const MAX_CALLS: usize = 64;
pub const MAX_MOVEMENTS: usize = 32;
/// Instruction data longer than this is not decoded (only its first bytes matter).
const MAX_DATA_B58_LEN: usize = 4096;

const SPL_TOKEN: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const TOKEN_2022: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
const ATA: &str = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL";
const SYSTEM: &str = "11111111111111111111111111111111";

/// One call in the inner-call tree. `depth` is the Solana CPI depth (1 = a
/// top-level instruction of the settling tx).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CallFrame {
    pub depth: u32,
    pub program: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instruction: Option<String>,
}

/// Net balance change of one SPL token account over the settling tx.
/// `delta` is the signed change in base units, as a decimal string.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenMovement {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_account: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    pub mint: String,
    pub decimals: u8,
    pub delta: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CpiDetail {
    pub version: u32,
    pub sol_signature: String,
    pub calls: Vec<CallFrame>,
    pub token_movements: Vec<TokenMovement>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

// ── log frames ───────────────────────────────────────────────────────────────

/// A frame parsed from the log stream: one `invoke [N]` .. `success|failed` span.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LogFrame {
    program: String,
    depth: u32,
    /// The program's own `Program log: Instruction: <Name>` line, taken only
    /// before the frame makes any deeper call (so a child's line is never
    /// attributed to its parent).
    instruction: Option<String>,
}

/// Parse `Program <ID> invoke [<N>]` into `(program, depth)`.
fn parse_invoke(line: &str) -> Option<(String, u32)> {
    let rest = line.strip_prefix("Program ")?;
    let idx = rest.find(" invoke [")?;
    let after = &rest[idx + " invoke [".len()..];
    let close = after.find(']')?;
    Some((rest[..idx].to_string(), after[..close].parse().ok()?))
}

/// Walk the ordered log lines into the invocation frames, in invocation order.
fn parse_log_frames(lines: &[&str]) -> Vec<LogFrame> {
    let mut frames: Vec<LogFrame> = Vec::new();
    // Indexes into `frames` of the currently open calls.
    let mut stack: Vec<usize> = Vec::new();
    let mut has_child: Vec<bool> = Vec::new();
    for line in lines {
        if let Some((program, depth)) = parse_invoke(line) {
            if let Some(&parent) = stack.last() {
                has_child[parent] = true;
            }
            frames.push(LogFrame { program, depth, instruction: None });
            has_child.push(false);
            stack.push(frames.len() - 1);
        } else if let Some(name) = line.strip_prefix("Program log: Instruction: ") {
            if let Some(&top) = stack.last() {
                if !has_child[top] && frames[top].instruction.is_none() {
                    frames[top].instruction = Some(name.to_string());
                }
            }
        } else if let Some(rest) = line.strip_prefix("Program ") {
            if rest.ends_with(" success") || rest.contains(" failed") {
                stack.pop();
            }
        }
    }
    frames
}

// ── instruction data (generic tag tables) ────────────────────────────────────

/// Decode a base58 string (the `data` field of a `json`-encoded instruction).
/// `None` on an invalid character or an over-long input.
fn base58_decode(s: &str) -> Option<Vec<u8>> {
    if s.len() > MAX_DATA_B58_LEN {
        return None;
    }
    bs58::decode(s).into_vec().ok()
}

/// SPL `TokenInstruction` tag → name (legacy Token and Token-2022 share 0..=24).
fn spl_token_name(tag: u8) -> Option<&'static str> {
    Some(match tag {
        0 => "InitializeMint",
        1 => "InitializeAccount",
        2 => "InitializeMultisig",
        3 => "Transfer",
        4 => "Approve",
        5 => "Revoke",
        6 => "SetAuthority",
        7 => "MintTo",
        8 => "Burn",
        9 => "CloseAccount",
        10 => "FreezeAccount",
        11 => "ThawAccount",
        12 => "TransferChecked",
        13 => "ApproveChecked",
        14 => "MintToChecked",
        15 => "BurnChecked",
        16 => "InitializeAccount2",
        17 => "SyncNative",
        18 => "InitializeAccount3",
        19 => "InitializeMultisig2",
        20 => "InitializeMint2",
        21 => "GetAccountDataSize",
        22 => "InitializeImmutableOwner",
        23 => "AmountToUiAmount",
        24 => "UiAmountToAmount",
        _ => return None,
    })
}

/// System program instruction (u32 little-endian tag) → name.
fn system_name(tag: u32) -> Option<&'static str> {
    Some(match tag {
        0 => "CreateAccount",
        1 => "Assign",
        2 => "Transfer",
        3 => "CreateAccountWithSeed",
        4 => "AdvanceNonceAccount",
        5 => "WithdrawNonceAccount",
        6 => "InitializeNonceAccount",
        7 => "AuthorizeNonceAccount",
        8 => "Allocate",
        9 => "AllocateWithSeed",
        10 => "AssignWithSeed",
        11 => "TransferWithSeed",
        12 => "UpgradeNonceAccount",
        _ => return None,
    })
}

/// Instruction name of a standard SPL Token / Token-2022 / System / ATA call,
/// from its raw data. `None` for any other program or an unknown tag.
fn generic_instruction_name(program: &str, data: &[u8]) -> Option<String> {
    match program {
        SPL_TOKEN | TOKEN_2022 => spl_token_name(*data.first()?).map(str::to_string),
        SYSTEM => {
            let tag = u32::from_le_bytes(data.get(..4)?.try_into().ok()?);
            system_name(tag).map(str::to_string)
        }
        // ATA: empty data = Create; else a one-byte tag.
        ATA => match data.first() {
            None | Some(0) => Some("Create".to_string()),
            Some(1) => Some("CreateIdempotent".to_string()),
            Some(2) => Some("RecoverNested".to_string()),
            Some(_) => None,
        },
        _ => None,
    }
}

/// Fixed display label of the standard programs, used only when the registry
/// `program_labels` has no entry. Same names the sync calldata decoder uses.
fn standard_label(program: &str) -> Option<&'static str> {
    match program {
        SPL_TOKEN => Some("SPL-Token"),
        TOKEN_2022 => Some("Token-2022"),
        ATA => Some("ATA"),
        SYSTEM => Some("System"),
        _ => None,
    }
}

// ── the response ─────────────────────────────────────────────────────────────

/// Full account list of a `getTransaction` result: static keys, then the
/// address-lookup-table writable and readonly addresses (v0 txs).
fn account_keys(result: &Value) -> Vec<String> {
    let mut keys: Vec<String> = Vec::new();
    if let Some(arr) = result
        .pointer("/transaction/message/accountKeys")
        .and_then(Value::as_array)
    {
        for k in arr {
            // `json` encoding: plain strings; `jsonParsed`: {pubkey: ..}.
            if let Some(s) = k.as_str().or_else(|| k.get("pubkey").and_then(Value::as_str)) {
                keys.push(s.to_string());
            }
        }
    }
    for part in ["writable", "readonly"] {
        if let Some(arr) = result
            .pointer(&format!("/meta/loadedAddresses/{part}"))
            .and_then(Value::as_array)
        {
            keys.extend(arr.iter().filter_map(Value::as_str).map(str::to_string));
        }
    }
    keys
}

/// One executed instruction: its program, stack height and raw data.
struct ExecIx {
    /// Position of its top-level instruction, and its place among that one's inner
    /// instructions (`None` for the top-level instruction itself).
    top: usize,
    inner: Option<usize>,
    program: String,
    /// `stackHeight` (inner instructions) — 1 for a top-level instruction. `None`
    /// when the node did not report it for an inner instruction.
    depth: Option<u32>,
    data: Vec<u8>,
}

/// The tx's instructions in execution order: each top-level instruction followed
/// by its inner instructions. `None` when a program index cannot be resolved.
fn executed_instructions(result: &Value, keys: &[String]) -> Option<Vec<ExecIx>> {
    let top = result
        .pointer("/transaction/message/instructions")
        .and_then(Value::as_array)?;
    let inner = result
        .pointer("/meta/innerInstructions")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut inner_by_index: BTreeMap<u64, Vec<Value>> = BTreeMap::new();
    for group in &inner {
        let idx = group.get("index").and_then(Value::as_u64)?;
        let list = group.get("instructions").and_then(Value::as_array)?;
        inner_by_index.entry(idx).or_default().extend(list.iter().cloned());
    }
    let mk = |ix: &Value, top: usize, inner: Option<usize>, depth: Option<u32>| -> Option<ExecIx> {
        let pid = ix.get("programIdIndex").and_then(Value::as_u64)? as usize;
        let data = ix
            .get("data")
            .and_then(Value::as_str)
            .and_then(base58_decode)
            .unwrap_or_default();
        Some(ExecIx { top, inner, program: keys.get(pid)?.clone(), depth, data })
    };
    let mut out = Vec::new();
    for (i, ix) in top.iter().enumerate() {
        out.push(mk(ix, i, None, Some(1))?);
        if let Some(list) = inner_by_index.get(&(i as u64)) {
            for (j, inner_ix) in list.iter().enumerate() {
                let depth = inner_ix
                    .get("stackHeight")
                    .and_then(Value::as_u64)
                    .map(|d| d as u32);
                out.push(mk(inner_ix, i, Some(j), depth)?);
            }
        }
    }
    Some(out)
}

/// Net per-token-account balance change from pre/post token balances. Zero
/// deltas are dropped; rows follow the account index order.
pub fn token_movements(result: &Value) -> Vec<TokenMovement> {
    let keys = account_keys(result);
    struct Side {
        amount: i128,
        decimals: u8,
        mint: String,
        owner: Option<String>,
    }
    let read = |field: &str| -> BTreeMap<u64, Side> {
        let mut m = BTreeMap::new();
        let Some(arr) = result.pointer(&format!("/meta/{field}")).and_then(Value::as_array) else {
            return m;
        };
        for b in arr {
            let (Some(idx), Some(mint)) = (
                b.get("accountIndex").and_then(Value::as_u64),
                b.get("mint").and_then(Value::as_str),
            ) else {
                continue;
            };
            let Some(amount) = b
                .pointer("/uiTokenAmount/amount")
                .and_then(Value::as_str)
                .and_then(|s| s.parse::<i128>().ok())
            else {
                continue;
            };
            let decimals = b
                .pointer("/uiTokenAmount/decimals")
                .and_then(Value::as_u64)
                .unwrap_or(0) as u8;
            m.insert(
                idx,
                Side {
                    amount,
                    decimals,
                    mint: mint.to_string(),
                    owner: b.get("owner").and_then(Value::as_str).map(str::to_string),
                },
            );
        }
        m
    };
    let pre = read("preTokenBalances");
    let post = read("postTokenBalances");
    let indexes: std::collections::BTreeSet<u64> =
        pre.keys().chain(post.keys()).copied().collect();
    let mut out = Vec::new();
    for idx in indexes {
        let before = pre.get(&idx);
        let after = post.get(&idx);
        let delta = after.map_or(0, |s| s.amount) - before.map_or(0, |s| s.amount);
        if delta == 0 {
            continue;
        }
        let Some(side) = after.or(before) else { continue };
        out.push(TokenMovement {
            token_account: keys.get(idx as usize).cloned(),
            owner: side.owner.clone(),
            mint: side.mint.clone(),
            decimals: side.decimals,
            delta: delta.to_string(),
        });
    }
    out
}

/// Build the CPI detail of one settling Solana tx.
///
/// `result` is the `result` object of its `getTransaction` response and `lines`
/// its log lines. The call tree is the depth-1 instruction that holds the CPI
/// target (the first depth >= 2 program not in `plumbing`, the same pick as the
/// worker's CPI target) and everything it called. `None` when no such target
/// exists.
pub fn build_cpi_detail(
    sol_signature: &str,
    result: &Value,
    lines: &[&str],
    program_labels: &HashMap<String, String>,
    plumbing: &HashSet<String>,
) -> Option<CpiDetail> {
    build_cpi_detail_in(sol_signature, result, lines, program_labels, plumbing, None)
}

/// `build_cpi_detail` limited to the log lines `own` of one instruction of a Solana tx
/// that other EVM txs share: the call tree is that instruction's, and there are no token
/// movements (the balances cover the whole tx and cannot be split).
pub fn build_cpi_detail_in(
    sol_signature: &str,
    result: &Value,
    lines: &[&str],
    program_labels: &HashMap<String, String>,
    plumbing: &HashSet<String>,
    own: Option<Range<usize>>,
) -> Option<CpiDetail> {
    let frames = parse_log_frames(lines);
    // The frames of `own`: one frame per invoke line, in line order.
    let (lo, hi) = match &own {
        Some(r) => {
            let before = lines[..r.start].iter().filter(|l| parse_invoke(l).is_some()).count();
            let within = lines[r.clone()].iter().filter(|l| parse_invoke(l).is_some()).count();
            (before, before + within)
        }
        None => (0, frames.len()),
    };
    let target = lo
        + frames[lo..hi]
            .iter()
            .position(|f| f.depth >= 2 && !plumbing.contains(&f.program))?;

    // Instruction names from the data of the standard programs, but only when the
    // executed-instruction order lines up one-to-one with the log frames (a
    // precompile instruction logs no `invoke` line and would shift the mapping).
    let keys = account_keys(result);
    let generic: Vec<Option<String>> = match executed_instructions(result, &keys) {
        Some(exec)
            if exec.len() == frames.len()
                && exec.iter().zip(&frames).all(|(e, f)| {
                    e.program == f.program && e.depth.is_none_or(|d| d == f.depth)
                }) =>
        {
            exec.iter()
                .map(|e| generic_instruction_name(&e.program, &e.data))
                .collect()
        }
        _ => vec![None; frames.len()],
    };

    // Subtree: from the depth-1 frame at or before the target up to the next
    // depth-1 frame.
    let (root, end) = if own.is_some() {
        (lo, hi)
    } else {
        let root = frames[..=target].iter().rposition(|f| f.depth == 1).unwrap_or(0);
        let end = frames[target + 1..]
            .iter()
            .position(|f| f.depth == 1)
            .map_or(frames.len(), |p| target + 1 + p);
        (root, end)
    };

    let mut truncated = false;
    let mut calls: Vec<CallFrame> = Vec::new();
    for i in root..end {
        if calls.len() >= MAX_CALLS {
            truncated = true;
            break;
        }
        let f = &frames[i];
        calls.push(CallFrame {
            depth: f.depth,
            program: f.program.clone(),
            label: program_labels
                .get(&f.program)
                .cloned()
                .or_else(|| standard_label(&f.program).map(str::to_string)),
            instruction: generic[i].clone().or_else(|| f.instruction.clone()),
        });
    }

    let mut movements = if own.is_some() { Vec::new() } else { token_movements(result) };
    if movements.len() > MAX_MOVEMENTS {
        movements.truncate(MAX_MOVEMENTS);
        truncated = true;
    }

    Some(CpiDetail {
        version: DETAIL_VERSION,
        sol_signature: sol_signature.to_string(),
        calls,
        token_movements: movements,
        truncated,
    })
}

// ── one instruction's own log lines ─────────────────────────────────────────

/// Solana precompiles: the runtime runs them with no `invoke` line.
const PRECOMPILES: [&str; 3] = [
    "Ed25519SigVerify111111111111111111111111111",
    "KeccakSecp256k11111111111111111111111111111",
    "Secp256r1SigVerify1111111111111111111111111",
];
/// `instr_idx` of a CPI'd call is `CPI_BASE + top * CPI_STRIDE + inner`.
const CPI_BASE: u32 = 1 << 20;
const CPI_STRIDE: u32 = 1 << 10;

/// The scope of one row of `evm_tx_sol_tx` (`[features] scope_shared_sol_tx`): its `instr_idx`
/// when the switch is on and another EVM tx shares the Solana tx, else `None` (read the whole tx).
pub fn row_scope(enabled: bool, shared: bool, instr_idx: i32) -> Option<i32> {
    (enabled && shared).then_some(instr_idx)
}

/// `Program <id> invoke [<N>]` as (id, N); a `Program log: .. invoke [` message has an id ending in `:`.
fn invoke_ref(line: &str) -> Option<(&str, u32)> {
    let (id, tail) = line.strip_prefix("Program ")?.split_once(' ')?;
    let depth = tail.strip_prefix("invoke [")?.strip_suffix(']')?.parse().ok()?;
    (!id.ends_with(':')).then_some((id, depth))
}

/// `Program <id> success` / `failed..` as the id.
fn exit_ref(line: &str) -> Option<&str> {
    let (id, tail) = line.strip_prefix("Program ")?.split_once(' ')?;
    (!id.ends_with(':') && (tail == "success" || tail.starts_with("failed"))).then_some(id)
}

/// The log lines of the one instruction `instr_idx` names, by the SDK's rule
/// (rome-evm-client `instruction_log_ranges` / `nested_log_ranges`). A top-level
/// instruction runs from its `invoke [1]` line to the next one (precompiles skipped); a
/// CPI'd call from its `invoke [N]` line through its closing line. `None` when the
/// instructions and the log do not describe the same tx (or the log is truncated).
pub fn own_log_range(result: &Value, lines: &[&str], instr_idx: i32) -> Option<Range<usize>> {
    let idx = u32::try_from(instr_idx).ok()?;
    let (top, inner) = match idx.checked_sub(CPI_BASE) {
        None => (idx as usize, None),
        Some(v) => ((v / CPI_STRIDE) as usize, Some((v % CPI_STRIDE) as usize)),
    };
    if lines.contains(&"Log truncated") {
        return None;
    }
    let exec = executed_instructions(result, &account_keys(result))?;
    let precompile = |e: &ExecIx| e.inner.is_none() && PRECOMPILES.contains(&e.program.as_str());
    match inner {
        None => {
            let invokes: Vec<(usize, &str)> = lines
                .iter()
                .enumerate()
                .filter_map(|(n, l)| invoke_ref(l).filter(|(_, d)| *d == 1).map(|(id, _)| (n, id)))
                .collect();
            let mut next = 0;
            let mut found = None;
            for e in exec.iter().filter(|e| e.inner.is_none()) {
                if precompile(e) {
                    if e.top == top {
                        return None;
                    }
                    continue;
                }
                let (start, id) = invokes.get(next)?;
                if *id != e.program {
                    return None;
                }
                if e.top == top {
                    found = Some(*start..invokes.get(next + 1).map_or(lines.len(), |(n, _)| *n));
                }
                next += 1;
            }
            (next == invokes.len()).then_some(found?)
        }
        Some(inner) => {
            // (invoke line, program, depth, one past the closing line)
            let mut shown: Vec<(usize, &str, u32, usize)> = Vec::new();
            let mut open: Vec<usize> = Vec::new();
            for (n, line) in lines.iter().enumerate() {
                if let Some((id, depth)) = invoke_ref(line) {
                    if depth as usize != open.len() + 1 {
                        return None;
                    }
                    open.push(shown.len());
                    shown.push((n, id, depth, lines.len()));
                } else if let Some(id) = exit_ref(line) {
                    let at = open.pop()?;
                    if shown[at].1 != id {
                        return None;
                    }
                    shown[at].3 = n + 1;
                }
            }
            let expected: Vec<&ExecIx> = exec.iter().filter(|e| !precompile(*e)).collect();
            if !open.is_empty()
                || expected.len() != shown.len()
                || expected
                    .iter()
                    .zip(&shown)
                    .any(|(e, s)| e.program != s.1 || e.depth != Some(s.2))
            {
                return None;
            }
            let at = expected.iter().position(|e| (e.top, e.inner) == (top, Some(inner)))?;
            Some(shown[at].0..shown[at].3)
        }
    }
}

/// A `getTransaction` result of the given shape: program keys, the program of each top-level
/// instruction, and `(top, [(program, stack height)])` inner instructions, with `logs`.
#[cfg(test)]
pub(crate) fn test_tx(keys: &[&str], top: &[usize], inner: &[(usize, &[(usize, u32)])], logs: &[&str]) -> Value {
    let ix = |p: usize| serde_json::json!({"programIdIndex": p});
    serde_json::json!({
        "transaction": {"message": {"accountKeys": keys, "instructions": top.iter().map(|p| ix(*p)).collect::<Vec<_>>()}},
        "meta": {
            "logMessages": logs,
            "innerInstructions": inner.iter().map(|(t, list)| serde_json::json!({
                "index": t,
                "instructions": list.iter().map(|(p, h)| serde_json::json!({"programIdIndex": p, "stackHeight": h})).collect::<Vec<_>>(),
            })).collect::<Vec<_>>(),
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ROME_EVM: &str = "RomePq9X3iAoTr813HR7uRarafFDUJty6GdiEceYpzX";

    fn plumbing() -> HashSet<String> {
        [
            "ComputeBudget111111111111111111111111111111",
            SYSTEM,
            ATA,
            SPL_TOKEN,
            TOKEN_2022,
            ROME_EVM,
        ]
        .iter()
        .map(|s| s.to_string())
        .collect()
    }

    fn labels(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect()
    }

    fn lines(result: &Value) -> Vec<String> {
        result["meta"]["logMessages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| l.as_str().unwrap().to_string())
            .collect()
    }

    /// Real getTransaction `result` (mainnet-beta), fetched once by signature.
    fn fixture(name: &str) -> (String, Value) {
        let raw = match name {
            "kamino" => include_str!("../../tests/fixtures/cpi_detail/kamino_deposit.json"),
            "cctp_v2" => include_str!("../../tests/fixtures/cpi_detail/cctp_v2_burn.json"),
            "hadrian_direct" => include_str!("../../tests/fixtures/cpi_detail/hadrian_direct_invoke.json"),
            other => panic!("unknown fixture {other}"),
        };
        let v: Value = serde_json::from_str(raw).unwrap();
        (
            v["signature"].as_str().unwrap().to_string(),
            v["response"]["result"].clone(),
        )
    }

    #[test]
    fn base58_decodes_known_values() {
        assert_eq!(base58_decode("").unwrap(), Vec::<u8>::new());
        assert_eq!(base58_decode("2").unwrap(), vec![1]);
        assert_eq!(base58_decode("11").unwrap(), vec![0, 0]);
        assert_eq!(base58_decode("3Bxs4PckVVt51W8w").unwrap()[..4], [2, 0, 0, 0]);
        assert!(base58_decode("0OIl").is_none());
    }

    #[test]
    fn generic_tables_name_standard_programs() {
        assert_eq!(generic_instruction_name(SPL_TOKEN, &[12, 1, 2]).as_deref(), Some("TransferChecked"));
        assert_eq!(generic_instruction_name(TOKEN_2022, &[7]).as_deref(), Some("MintTo"));
        assert_eq!(generic_instruction_name(SYSTEM, &[2, 0, 0, 0, 9]).as_deref(), Some("Transfer"));
        assert_eq!(generic_instruction_name(ATA, &[]).as_deref(), Some("Create"));
        assert_eq!(generic_instruction_name(ATA, &[1]).as_deref(), Some("CreateIdempotent"));
        // Unknown tag / other program → no name.
        assert_eq!(generic_instruction_name(SPL_TOKEN, &[200]), None);
        assert_eq!(generic_instruction_name(SYSTEM, &[2, 0]), None);
        assert_eq!(generic_instruction_name("KLend2g3cP87fffoy8q1mQqGKjrxjC8boSyAYavgmjD", &[1; 8]), None);
    }

    #[test]
    fn log_frames_attribute_instruction_to_the_right_frame() {
        let l = [
            "Program A invoke [1]",
            "Program log: Instruction: Outer",
            "Program B invoke [2]",
            "Program log: Instruction: Inner",
            "Program B success",
            // After the child returned, a later Instruction line must not
            // overwrite the parent.
            "Program log: Instruction: Late",
            "Program A success",
        ];
        let f = parse_log_frames(&l);
        assert_eq!(f.len(), 2);
        assert_eq!(f[0].instruction.as_deref(), Some("Outer"));
        assert_eq!(f[1].instruction.as_deref(), Some("Inner"));
        assert_eq!((f[0].depth, f[1].depth), (1, 2));
    }

    #[test]
    fn no_target_means_no_detail() {
        let result = json!({"meta": {"logMessages": []}, "transaction": {"message": {"accountKeys": [], "instructions": []}}});
        let l = [
            "Program Rome invoke [1]",
            "Program TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA invoke [2]",
            "Program TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA success",
            "Program Rome success",
        ];
        assert!(build_cpi_detail("sig", &result, &l, &HashMap::new(), &plumbing()).is_none());
    }

    #[test]
    fn kamino_deposit_tree_and_movements() {
        let (sig, result) = fixture("kamino");
        let owned = lines(&result);
        let l: Vec<&str> = owned.iter().map(String::as_str).collect();
        let d = build_cpi_detail(
            &sig,
            &result,
            &l,
            &labels(&[("KLend2g3cP87fffoy8q1mQqGKjrxjC8boSyAYavgmjD", "kaminoLend")]),
            &plumbing(),
        )
        .expect("kamino deposit has a CPI target");
        assert_eq!(d.sol_signature, sig);
        assert!(!d.truncated);
        let tree: Vec<(u32, &str, Option<&str>, Option<&str>)> = d
            .calls
            .iter()
            .map(|c| (c.depth, c.program.as_str(), c.label.as_deref(), c.instruction.as_deref()))
            .collect();
        assert_eq!(
            tree,
            vec![
                (1, ROME_EVM, None, Some("Atomic transaction")),
                (2, "KLend2g3cP87fffoy8q1mQqGKjrxjC8boSyAYavgmjD", Some("kaminoLend"), Some("DepositReserveLiquidity")),
                (3, SPL_TOKEN, Some("SPL-Token"), Some("TransferChecked")),
                (3, SPL_TOKEN, Some("SPL-Token"), Some("MintTo")),
                (2, SYSTEM, Some("System"), Some("Transfer")),
            ]
        );
        // The Rome-side USDC account lost 11.067064, the cToken account gained
        // 9.147599 and the reserve vault gained 11.067064.
        let m: Vec<(&str, &str, &str)> = d
            .token_movements
            .iter()
            .map(|t| (t.owner.as_deref().unwrap(), t.mint.as_str(), t.delta.as_str()))
            .collect();
        assert_eq!(
            m,
            vec![
                ("DUXAdpcXVreEFR9K14CuF8e2fxLpGbxbmsinSx6cGC3Z", "B8V6WVjPxW1UGwVDfxH2d2r8SyT4cqn7dQRK6XneVa7D", "9147599"),
                ("9DrvZvyWh1HuAoZxvYWMvkf2XCzryCpGgHqrMjyDWpmo", "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", "11067064"),
                ("DUXAdpcXVreEFR9K14CuF8e2fxLpGbxbmsinSx6cGC3Z", "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", "-11067064"),
            ]
        );
        assert!(d.token_movements.iter().all(|t| t.decimals == 6));
        // Token account addresses resolve through accountKeys.
        assert!(d.token_movements.iter().all(|t| t.token_account.is_some()));
    }

    #[test]
    fn cctp_v2_burn_has_a_tree_and_the_burned_amount() {
        let (sig, result) = fixture("cctp_v2");
        let owned = lines(&result);
        let l: Vec<&str> = owned.iter().map(String::as_str).collect();
        let d = build_cpi_detail(&sig, &result, &l, &HashMap::new(), &plumbing()).expect("target");
        // First call is the depth-1 holder of the CCTP call; an unlabelled CCTP
        // program still appears (name-only registry, never gates capture).
        assert_eq!(d.calls[0].depth, 1);
        assert!(d.calls.iter().any(|c| c.instruction.as_deref() == Some("DepositForBurn")));
        // Burning removes tokens: at least one negative delta.
        assert!(d.token_movements.iter().any(|t| t.delta.starts_with('-')));
        // The tree is a contiguous pre-order: depth never jumps by more than +1.
        for w in d.calls.windows(2) {
            assert!(w[1].depth <= w[0].depth + 1, "depth jump in {:?}", d.calls);
        }
    }

    #[test]
    fn hadrian_direct_invoke_tree() {
        let (sig, result) = fixture("hadrian_direct");
        let owned = lines(&result);
        let l: Vec<&str> = owned.iter().map(String::as_str).collect();
        let d = build_cpi_detail(&sig, &result, &l, &HashMap::new(), &plumbing()).expect("target");
        assert_eq!(d.calls[0].depth, 1);
        assert!(d.calls.len() >= 2);
        // The unnamed target is kept with no label and no invented name: the
        // data is not an Anchor discriminator, so nothing is shown as one.
        let target = &d.calls[1];
        assert!(target.depth >= 2);
        assert!(target.label.is_none());
        assert!(target.instruction.as_ref().is_none_or(|i| !i.starts_with("anchor:")));
    }

    #[test]
    fn misaligned_instruction_list_falls_back_to_log_names() {
        // Two log frames but the executed list is empty: no generic names, the
        // log names stay.
        let result = json!({
            "meta": {"innerInstructions": [], "logMessages": []},
            "transaction": {"message": {"accountKeys": [ROME_EVM], "instructions": []}}
        });
        let l = [
            "Program RomePq9X3iAoTr813HR7uRarafFDUJty6GdiEceYpzX invoke [1]",
            "Program Tgt1111111111111111111111111111111111111111 invoke [2]",
            "Program log: Instruction: Swap",
            "Program Tgt1111111111111111111111111111111111111111 success",
            "Program RomePq9X3iAoTr813HR7uRarafFDUJty6GdiEceYpzX success",
        ];
        let d = build_cpi_detail("s", &result, &l, &HashMap::new(), &plumbing()).unwrap();
        assert_eq!(d.calls.len(), 2);
        assert_eq!(d.calls[1].instruction.as_deref(), Some("Swap"));
    }

    #[test]
    fn only_the_target_subtree_is_kept() {
        let result = json!({"meta": {}, "transaction": {"message": {"accountKeys": [], "instructions": []}}});
        let l = [
            "Program Rome invoke [1]",
            "Program SPL invoke [2]",
            "Program SPL success",
            "Program Rome success",
            "Program Other invoke [1]",
            "Program Tgt invoke [2]",
            "Program Tgt success",
            "Program Other success",
            "Program Third invoke [1]",
            "Program Third success",
        ];
        let mut p = plumbing();
        p.insert("SPL".into());
        let d = build_cpi_detail("s", &result, &l, &HashMap::new(), &p).unwrap();
        let progs: Vec<&str> = d.calls.iter().map(|c| c.program.as_str()).collect();
        assert_eq!(progs, vec!["Other", "Tgt"]);
    }

    #[test]
    fn calls_are_capped_and_flagged() {
        let result = json!({"meta": {}, "transaction": {"message": {"accountKeys": [], "instructions": []}}});
        let mut l: Vec<String> = vec!["Program Rome invoke [1]".into()];
        for i in 0..(MAX_CALLS + 10) {
            l.push(format!("Program P{i} invoke [2]"));
            l.push(format!("Program P{i} success"));
        }
        l.push("Program Rome success".into());
        let refs: Vec<&str> = l.iter().map(String::as_str).collect();
        let d = build_cpi_detail("s", &result, &refs, &HashMap::new(), &plumbing()).unwrap();
        assert_eq!(d.calls.len(), MAX_CALLS);
        assert!(d.truncated);
    }

    #[test]
    fn token_movements_handle_new_closed_and_unchanged_accounts() {
        let result = json!({
            "transaction": {"message": {"accountKeys": ["a0", "a1", "a2", "a3"]}},
            "meta": {
                "preTokenBalances": [
                    {"accountIndex": 0, "mint": "M", "owner": "o0", "uiTokenAmount": {"amount": "100", "decimals": 6}},
                    {"accountIndex": 1, "mint": "M", "owner": "o1", "uiTokenAmount": {"amount": "50", "decimals": 6}},
                    {"accountIndex": 3, "mint": "M", "owner": "o3", "uiTokenAmount": {"amount": "7", "decimals": 6}}
                ],
                "postTokenBalances": [
                    {"accountIndex": 0, "mint": "M", "owner": "o0", "uiTokenAmount": {"amount": "100", "decimals": 6}},
                    {"accountIndex": 1, "mint": "M", "owner": "o1", "uiTokenAmount": {"amount": "30", "decimals": 6}},
                    {"accountIndex": 2, "mint": "M", "owner": "o2", "uiTokenAmount": {"amount": "20", "decimals": 6}}
                ]
            }
        });
        let m = token_movements(&result);
        let got: Vec<(Option<&str>, &str)> =
            m.iter().map(|t| (t.token_account.as_deref(), t.delta.as_str())).collect();
        // a0 unchanged → dropped; a1 -20; a2 new +20; a3 closed -7.
        assert_eq!(got, vec![(Some("a1"), "-20"), (Some("a2"), "20"), (Some("a3"), "-7")]);
    }

    #[test]
    fn token_movements_resolve_lookup_table_accounts() {
        let result = json!({
            "transaction": {"message": {"accountKeys": ["s0"]}},
            "meta": {
                "loadedAddresses": {"writable": ["w0"], "readonly": ["r0"]},
                "preTokenBalances": [],
                "postTokenBalances": [
                    {"accountIndex": 2, "mint": "M", "owner": "o", "uiTokenAmount": {"amount": "5", "decimals": 0}}
                ]
            }
        });
        assert_eq!(token_movements(&result)[0].token_account.as_deref(), Some("r0"));
    }

    #[test]
    fn serialized_shape_is_camel_case_and_omits_empty_options() {
        let d = CpiDetail {
            version: 1,
            sol_signature: "s".into(),
            calls: vec![CallFrame { depth: 2, program: "P".into(), label: None, instruction: None }],
            token_movements: vec![TokenMovement {
                token_account: None,
                owner: None,
                mint: "M".into(),
                decimals: 6,
                delta: "-1".into(),
            }],
            truncated: false,
        };
        assert_eq!(
            serde_json::to_value(&d).unwrap(),
            json!({
                "version": 1,
                "solSignature": "s",
                "calls": [{"depth": 2, "program": "P"}],
                "tokenMovements": [{"mint": "M", "decimals": 6, "delta": "-1"}]
            })
        );
    }

    // ── own_log_range ────────────────────────────────────────────────────────

    const TWO_TOP: [&str; 10] = [
        "Program Rome invoke [1]",
        "Program X invoke [2]",
        "Program X success",
        "Program Rome success",
        "Program Rome invoke [1]",
        "Program Y invoke [2]",
        "Program log: Instruction: Swap",
        "Program Y success",
        "Program Rome success",
        "Program log: end",
    ];

    #[test]
    fn own_range_of_top_level_instructions_skips_precompiles() {
        let keys = ["Ed25519SigVerify111111111111111111111111111", "Rome", "X", "Y"];
        let result = test_tx(&keys, &[0, 1, 1], &[(1, &[(2, 2)]), (2, &[(3, 2)])], &TWO_TOP);
        let at = |i| own_log_range(&result, &TWO_TOP, i);
        assert_eq!((at(0), at(1), at(2)), (None, Some(0..4), Some(4..10)));
    }

    #[test]
    fn own_range_of_a_cpid_call_runs_through_its_closing_line() {
        let logs = [
            "Program R invoke [1]",
            "Program Rome invoke [2]",
            "Program X invoke [3]",
            "Program X success",
            "Program Rome success",
            "Program Rome invoke [2]",
            "Program Y invoke [3]",
            "Program Y success",
            "Program Rome failed: custom program error: 0x1",
            "Program R success",
        ];
        let inner: &[(usize, u32)] = &[(1, 2), (2, 3), (1, 2), (3, 3)];
        let result = test_tx(&["R", "Rome", "X", "Y"], &[0], &[(0, inner)], &logs);
        let at = |i| own_log_range(&result, &logs, i);
        assert_eq!(at(CPI_BASE as i32), Some(1..5));
        assert_eq!(at(CPI_BASE as i32 + 2), Some(5..9));
        assert_eq!(at(0), Some(0..10));
        assert_eq!(at(CPI_BASE as i32 + 4), None);
    }

    #[test]
    fn own_range_is_none_when_the_log_does_not_line_up() {
        let keys = ["Rome", "X", "Y"];
        let inner: &[(usize, u32)] = &[(1, 2)];
        let at = |logs: &[&str], i: i32| own_log_range(&test_tx(&keys, &[0], &[(0, inner)], logs), logs, i);
        let cpi = CPI_BASE as i32;
        // Top-level: another program than the instruction names; an invoke no instruction has.
        assert_eq!(at(&["Program Y invoke [1]", "Program Y success"], 0), None);
        let extra = ["Program Rome invoke [1]", "Program Rome success", "Program Rome invoke [1]", "Program Rome success"];
        assert_eq!((at(&extra, 0), at(&extra, cpi)), (None, None));
        // CPI'd: another inner program than the instruction names.
        let wrong = ["Program Rome invoke [1]", "Program Y invoke [2]", "Program Y success", "Program Rome success"];
        assert_eq!((at(&wrong, 0), at(&wrong, cpi)), (Some(0..4), None));
        // A log the runtime cut.
        let cut = ["Program Rome invoke [1]", "Program X invoke [2]", "Log truncated"];
        assert_eq!((at(&cut, 0), at(&cut, cpi)), (None, None));
        assert_eq!(at(&wrong, -1), None);
        // A program message that looks like an invoke line is no invocation.
        assert_eq!(invoke_ref("Program log: a invoke [1]"), None);
        assert_eq!(invoke_ref("Program Rome invoke [3]"), Some(("Rome", 3)));
    }

    #[test]
    fn scoped_detail_has_the_own_tree_and_no_movements() {
        let result = {
            let mut r = test_tx(&["Rome", "X", "Y"], &[0, 0], &[(0, &[(1, 2)]), (1, &[(2, 2)])], &TWO_TOP);
            r["meta"]["preTokenBalances"] = json!([{"accountIndex": 1, "mint": "M", "owner": "o", "uiTokenAmount": {"amount": "5", "decimals": 6}}]);
            r["meta"]["postTokenBalances"] = json!([{"accountIndex": 1, "mint": "M", "owner": "o", "uiTokenAmount": {"amount": "9", "decimals": 6}}]);
            r
        };
        let p = plumbing();
        let whole = build_cpi_detail("s", &result, &TWO_TOP, &HashMap::new(), &p).unwrap();
        assert_eq!(whole.token_movements.len(), 1);
        let own = build_cpi_detail_in("s", &result, &TWO_TOP, &HashMap::new(), &p, Some(4..10)).unwrap();
        let progs: Vec<&str> = own.calls.iter().map(|c| c.program.as_str()).collect();
        assert_eq!(progs, vec!["Rome", "Y"]);
        assert!(own.token_movements.is_empty());
    }
}

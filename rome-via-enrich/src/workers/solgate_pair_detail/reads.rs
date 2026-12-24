//! JSON-RPC reads and their decoding. A URL here may carry a key, so nothing in this file logs
//! one or returns a transport error that carries it.

use crate::workers::solgate_bridge::{word_address, word_bool, words};
use ethers::types::U256;
use rome_via_classify::pair_detail::{EvmControl, MintFacts, Probe, ZERO_ADDRESS};
use serde_json::{json, Value};

const SEL_OWNER: &str = "0x8da5cb5b";
const SEL_GET_OWNER: &str = "0x893d20e8";
const SEL_PAUSED: &str = "0x5c975abb";
/// `isBlackListed(address)` and `isBlacklisted(address)`.
const BLACKLIST_SELECTORS: [&str; 2] = ["0xe47d6060", "0xfe575a87"];
/// The EIP-1967 admin and implementation slots.
const ADMIN_SLOT: &str = "0xb53127684a568b3173ae13b9f8a6016e243e63b6e8ee1178d6a717850b5d6103";
const IMPLEMENTATION_SLOT: &str =
    "0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc";

/// Token-2022 `ExtensionType` names, by number.
const EXTENSIONS: [(u32, &str); 19] = [
    (1, "TransferFeeConfig"),
    (3, "MintCloseAuthority"),
    (4, "ConfidentialTransferMint"),
    (6, "DefaultAccountState"),
    (9, "NonTransferable"),
    (10, "InterestBearingConfig"),
    (12, "PermanentDelegate"),
    (14, "TransferHook"),
    (16, "ConfidentialTransferFeeConfig"),
    (18, "MetadataPointer"),
    (19, "TokenMetadata"),
    (20, "GroupPointer"),
    (21, "TokenGroup"),
    (22, "GroupMemberPointer"),
    (23, "TokenGroupMember"),
    (24, "ConfidentialMintBurn"),
    (25, "ScaledUiAmountConfig"),
    (26, "PausableConfig"),
    (28, "PermissionedBurn"),
];

/// The longest on-chain string read, in bytes, and the most characters kept of it.
const TEXT_MAX_BYTES: usize = 256;
const TEXT_MAX_CHARS: usize = 64;

/// Words of `IMintReader.MintInfo`.
const MINT_INFO_WORDS: usize = 24;

/// What one call answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Answer {
    Value(Value),
    /// The call failed inside the EVM: an answer ("no such control"), not a failed read.
    Reverted,
    /// No answer; the last stored value stays.
    Failed,
}

pub fn classify_answer(json: &Value) -> Answer {
    if let Some(r) = json.get("result") {
        return Answer::Value(r.clone());
    }
    let Some(e) = json.get("error") else {
        return Answer::Failed;
    };
    let message = e.get("message").and_then(Value::as_str).unwrap_or_default().to_lowercase();
    let in_the_evm = ["revert", "invalid opcode", "invalid jump"]
        .iter()
        .any(|m| message.contains(m));
    if in_the_evm || e.get("code").and_then(Value::as_i64) == Some(3) {
        Answer::Reverted
    } else {
        Answer::Failed
    }
}

/// One JSON-RPC call. Every transport failure is [`Answer::Failed`], its error dropped.
pub async fn rpc(client: &reqwest::Client, url: &str, method: &str, params: Value) -> Answer {
    let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
    let Ok(resp) = client.post(url).json(&body).send().await else {
        return Answer::Failed;
    };
    match resp.json::<Value>().await {
        Ok(v) => classify_answer(&v),
        Err(_) => Answer::Failed,
    }
}

pub async fn eth_call(client: &reqwest::Client, url: &str, to: &str, data: &str) -> Answer {
    rpc(client, url, "eth_call", json!([{ "to": to, "data": data }, "latest"])).await
}

/// `data` with `address` as its next ABI word.
pub fn with_address(data: &str, address: &str) -> String {
    format!("{data}{:0>64}", address.trim_start_matches("0x"))
}

fn text(a: &Answer) -> Option<&str> {
    match a {
        Answer::Value(v) => v.as_str(),
        _ => None,
    }
}

/// A uint256 result (a word or a JSON-RPC quantity) as a decimal string.
pub fn uint(a: &Answer) -> Option<String> {
    let h = text(a)?.trim_start_matches("0x");
    if h.is_empty() || h.len() > 64 {
        return None;
    }
    U256::from_str_radix(h, 16).ok().map(|n| n.to_string())
}

/// The first word of a result as an address; the zero address included.
pub fn address(a: &Answer) -> Option<String> {
    word_address(words(text(a)?).first()?)
}

/// A one-word bool; `None` for anything else.
fn boolean(a: &Answer) -> Option<bool> {
    let hex = text(a)?;
    if hex.len() != 66 {
        return None;
    }
    word_bool(words(hex).first()?)
}

fn key(w: &[u8; 32]) -> Option<String> {
    w.iter().any(|&b| b != 0).then(|| bs58::encode(w).into_string())
}

/// `MintReader.read`'s result; `None` unless the mint was read (`status` 0).
pub fn decode_mint_info(hex: &str) -> Option<MintFacts> {
    let w = words(hex);
    if w.len() < MINT_INFO_WORDS || w[0].iter().any(|&b| b != 0) {
        return None;
    }
    let low = |i: usize| U256::from_big_endian(&w[i]).low_u32();
    let extensions = low(6);
    Some(MintFacts {
        decimals: w[2][31],
        supply: U256::from_big_endian(&w[3]).to_string(),
        mint_authority: key(&w[4]),
        freeze_authority: key(&w[5]),
        extensions: EXTENSIONS
            .iter()
            .filter(|(t, _)| extensions & (1 << t) != 0)
            .map(|(_, n)| (*n).to_string())
            .collect(),
        close_authority: key(&w[8]),
        permanent_delegate: key(&w[9]),
        hook_program: key(&w[10]),
        hook_authority: key(&w[11]),
        pause_authority: key(&w[12]),
        fee_authority: key(&w[16]),
        fee_bps: u16::try_from(low(18).max(low(19))).unwrap_or(u16::MAX),
        as_of: 0,
    })
}

/// The ABI string whose length is word `at`, as text Postgres takes: bounds-checked, control
/// characters (NUL included) dropped, capped. `None` when nothing is left.
fn abi_text(w: &[[u8; 32]], at: usize) -> Option<String> {
    let len = U256::from_big_endian(w.get(at)?);
    if len > U256::from(TEXT_MAX_BYTES) {
        return None;
    }
    let len = len.as_usize();
    let bytes: Vec<u8> = w.get(at + 1..at + 1 + len.div_ceil(32))?.concat();
    let text = std::str::from_utf8(bytes.get(..len)?).ok()?;
    let kept: String = text.chars().filter(|c| !c.is_control()).collect();
    let kept: String = kept.trim().chars().take(TEXT_MAX_CHARS).collect();
    (!kept.is_empty()).then_some(kept)
}

/// A token's `symbol()` result (offset word, then the string).
pub fn decode_symbol(hex: &str) -> Option<String> {
    abi_text(&words(hex), 1)
}

/// The name and symbol of `MintReader.inspect`'s result; empty ones are `None`.
pub fn decode_inspect_name(hex: &str) -> (Option<String>, Option<String>) {
    let w = words(hex);
    // Head: the MintInfo words, class, reason, then the offset of MintName.
    let name_at = |i: usize| -> Option<usize> {
        let n = U256::from_big_endian(w.get(i)?);
        (n <= U256::from(w.len() * 32)).then(|| n.as_usize() / 32)
    };
    let Some(base) = name_at(MINT_INFO_WORDS + 2) else {
        return (None, None);
    };
    let field = |i: usize| name_at(base + i).and_then(|o| abi_text(&w, base + o));
    (field(1), field(2))
}

/// One token account of an owner; `amount` in mint units.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenAccount {
    pub address: String,
    pub mint: String,
    pub amount: U256,
}

/// A `jsonParsed` `getTokenAccountsByOwner` result. `None` when it is not that shape, so an odd
/// answer is never read as "holds nothing".
pub fn decode_token_accounts(result: &Value) -> Option<Vec<TokenAccount>> {
    result
        .get("value")?
        .as_array()?
        .iter()
        .map(|a| {
            let info = &a["account"]["data"]["parsed"]["info"];
            Some(TokenAccount {
                address: a["pubkey"].as_str()?.to_string(),
                mint: info["mint"].as_str()?.to_string(),
                amount: U256::from_dec_str(info["tokenAmount"]["amount"].as_str()?).ok()?,
            })
        })
        .collect()
}

/// Best-effort controls of the EVM token at `token`. A probe whose call got no answer is `None`.
pub async fn probe_controls(client: &reqwest::Client, url: &str, token: &str, now: i64) -> EvmControl {
    let found = |detected: bool, holder: Option<String>| Some(Probe { detected, holder, as_of: now });
    let holder = |a: &Answer| address(a).filter(|x| x != ZERO_ADDRESS);

    let first = eth_call(client, url, token, SEL_OWNER).await;
    let owner = match (&first, holder(&first)) {
        (Answer::Failed, _) => None,
        (_, Some(o)) => found(true, Some(o)),
        _ => match eth_call(client, url, token, SEL_GET_OWNER).await {
            Answer::Failed => None,
            second => {
                let o = holder(&second);
                found(o.is_some(), o)
            }
        },
    };

    let pause = match eth_call(client, url, token, SEL_PAUSED).await {
        Answer::Failed => None,
        a => found(boolean(&a).is_some(), None),
    };

    let mut listed = false;
    let mut unanswered = false;
    for selector in BLACKLIST_SELECTORS {
        match eth_call(client, url, token, &with_address(selector, ZERO_ADDRESS)).await {
            Answer::Failed => unanswered = true,
            a => listed |= boolean(&a).is_some(),
        }
    }
    let blacklist = if listed || !unanswered { found(listed, None) } else { None };

    let slot = |slot: &'static str| async move {
        let a = rpc(client, url, "eth_getStorageAt", json!([token, slot, "latest"])).await;
        match a {
            Answer::Value(_) => Some(holder(&a)),
            _ => None,
        }
    };
    let proxy_admin = match slot(ADMIN_SLOT).await {
        None => None,
        Some(Some(admin)) => found(true, Some(admin)),
        Some(None) => match slot(IMPLEMENTATION_SLOT).await {
            None => None,
            Some(implementation) => found(implementation.is_some(), None),
        },
    };

    EvmControl { owner, pause, blacklist, proxy_admin }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ethers::abi::{encode, Token};
    use ethers::types::U256;
    use serde_json::json;

    fn hex(b: &[u8]) -> String {
        format!("0x{}", b.iter().map(|x| format!("{x:02x}")).collect::<String>())
    }

    /// A `MintInfo` with each field set to a value that shows where it lands.
    fn info(status: u64) -> String {
        let u = |n: u64| Token::Uint(U256::from(n));
        let k = |n: u8| Token::FixedBytes(vec![n; 32]);
        let extensions = (1u64 << 12) | (1 << 14) | (1 << 26);
        hex(&encode(&[
            u(status),
            Token::Bool(true),
            u(9),
            u(12_008_100),
            k(1),
            k(2),
            u(extensions),
            u(0),
            k(3),
            k(4),
            k(5),
            k(6),
            k(7),
            Token::Bool(false),
            u(0),
            k(0),
            k(8),
            k(9),
            u(25),
            u(10),
            u(0),
            u(0),
            u(0),
            u(0),
        ]))
    }

    fn key(n: u8) -> Option<String> {
        Some(bs58::encode([n; 32]).into_string())
    }

    #[test]
    fn mint_info_decodes_every_power() {
        let m = decode_mint_info(&info(0)).unwrap();
        assert_eq!((m.supply.as_str(), m.decimals), ("12008100", 9));
        assert_eq!((m.mint_authority, m.freeze_authority), (key(1), key(2)));
        assert_eq!((m.close_authority, m.permanent_delegate), (key(3), key(4)));
        assert_eq!((m.hook_program, m.hook_authority, m.pause_authority), (key(5), key(6), key(7)));
        assert_eq!((m.fee_authority, m.fee_bps), (key(8), 25));
        assert_eq!(m.extensions, vec!["PermanentDelegate", "TransferHook", "PausableConfig"]);
    }

    #[test]
    fn a_zero_key_is_no_power_and_an_unread_mint_is_nothing() {
        let zeros = hex(&[0u8; 768]);
        let m = decode_mint_info(&zeros).unwrap();
        assert_eq!((m.mint_authority, m.freeze_authority, m.fee_authority), (None, None, None));
        assert_eq!(decode_mint_info(&info(1)), None, "status Unreadable");
        assert_eq!(decode_mint_info(&hex(&[0u8; 736])), None, "short");
        assert_eq!(decode_mint_info("0x"), None);
    }

    #[test]
    fn a_symbol_is_bounds_checked_cleaned_and_capped() {
        let answer = |len: U256, data: &[u8]| {
            let mut b = [0u8; 64];
            b[31] = 32;
            len.to_big_endian(&mut b[32..]);
            let mut data = data.to_vec();
            data.resize(data.len().div_ceil(32) * 32, 0);
            hex(&[&b[..], &data].concat())
        };
        let of = |s: &str| decode_symbol(&answer(U256::from(s.len()), s.as_bytes()));
        for len in [U256::from(u64::MAX), U256::from(u64::MAX / 2 + 1), U256::MAX, U256::from(33)] {
            assert_eq!(decode_symbol(&answer(len, b"abc")), None, "{len}");
        }
        for short in ["0x", "0x1234", "nonsense"] {
            assert_eq!(decode_symbol(short), None);
        }
        assert_eq!(of("a\u{0}U\u{7}SD\u{9b}"), Some("aUSD".to_string()));
        assert_eq!(of("\u{0} \u{0}"), None);
        assert_eq!(of(&"é".repeat(100)), Some("é".repeat(64)));
        assert_eq!(of(&"x".repeat(257)), None);
    }

    #[test]
    fn token_accounts_are_decoded_or_nothing_is() {
        let account = |mint: &str, amount: &str| {
            json!({"pubkey": "Acc", "account": {"data": {"parsed": {"info": {
                "mint": mint, "tokenAmount": {"amount": amount}}}}}})
        };
        let got = decode_token_accounts(&json!({"value": [account("MintA", "42")]})).unwrap();
        assert_eq!(got, vec![TokenAccount { address: "Acc".into(), mint: "MintA".into(), amount: U256::from(42) }]);
        assert_eq!(decode_token_accounts(&json!({"value": []})), Some(vec![]));
        // An answer that is not the parsed shape is no answer: never read as "holds nothing".
        for bad in [
            json!(null),
            json!({}),
            json!({"value": [{"pubkey": "Acc", "account": {"data": ["", "base64"]}}]}),
            json!({"value": [account("MintA", "-1")]}),
        ] {
            assert_eq!(decode_token_accounts(&bad), None, "{bad}");
        }
    }

    #[test]
    fn an_execution_failure_is_an_answer_and_a_server_error_is_not() {
        assert_eq!(classify_answer(&json!({"result": "0x01"})), Answer::Value(json!("0x01")));
        for e in [
            json!({"code": 3, "message": "x"}),
            json!({"code": -32000, "message": "execution reverted"}),
            json!({"code": -32000, "message": "invalid opcode: INVALID"}),
            json!({"code": -32000, "message": "invalid jump destination"}),
        ] {
            assert_eq!(classify_answer(&json!({"error": e})), Answer::Reverted, "{e}");
        }
        for v in [
            json!({"error": {"code": -32005, "message": "rate limited"}}),
            json!({"message": "unauthorized"}),
            json!(null),
        ] {
            assert_eq!(classify_answer(&v), Answer::Failed, "{v}");
        }
    }
}

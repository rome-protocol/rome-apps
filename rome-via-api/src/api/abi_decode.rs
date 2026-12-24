//! ABI decoding of event logs and call input for the transaction page. Pure functions: no I/O.
//!
//! Where a name and a layout come from is decided by the callers (`tx_decode`): this chain's
//! verified ABIs first, then a signature from a lookup. This module only decodes, and only what
//! decodes cleanly:
//! - every decoded value must re-encode to the bytes it came from (no excess data, no dirty
//!   padding) and fit its declared width;
//! - an event known only by its text signature (no indexed flags) decodes only when exactly one
//!   assignment of the topics to the parameters fits and decodes cleanly;
//! - anything else is reported as not decoded, and the caller shows the name with raw data.
use ethers::abi::{
    self,
    ethabi::{Event, EventParam, Function, Param},
    ParamType, Token,
};
use ethers::types::{I256, U256};
use serde::Serialize;
use serde_json::Value;
use utoipa::ToSchema;

/// Logs decoded per response; the rest are returned raw.
pub const MAX_LOGS_DECODED: usize = 100;
/// Calldata longer than this is not decoded.
pub const MAX_INPUT_BYTES: usize = 16 * 1024;
/// A text-only event with more parameters than this is not decoded (subsets are tried).
const MAX_TEXT_PARAMS: usize = 12;
/// Array elements shown per parameter.
const MAX_ARRAY_ITEMS: usize = 100;
/// Hex characters shown per `bytes` value.
const MAX_HEX_CHARS: usize = 4096;
/// Characters shown per `string` value.
const MAX_STRING_CHARS: usize = 2048;

/// One decoded parameter of an event or a call.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DecodedParam {
    /// Parameter name from a verified ABI; absent when only the signature is known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Solidity type, e.g. `uint256` or `(address,uint256)[]`.
    #[serde(rename = "type")]
    pub ty: String,
    /// Events only: whether the parameter is indexed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub indexed: Option<bool>,
    /// Numbers are decimal strings, addresses and bytes lowercase hex, tuples and arrays arrays.
    #[schema(value_type = Object)]
    pub value: Value,
    /// An indexed dynamic value (string, bytes, array, tuple): `value` is its topic hash.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub hashed: bool,
    /// The value was cut (long array, bytes or string).
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
    /// Calls only: the names of a tuple's components (of the element tuple for a tuple array),
    /// position by position with the tuple's `value`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub components: Vec<ParamComponent>,
}

/// One named component of a tuple parameter, from the verified ABI.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ParamComponent {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Solidity type; a tuple is written `(address,uint256)`.
    #[serde(rename = "type")]
    pub ty: String,
    /// Nested components, same shape (left open in the schema: it is recursive).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[schema(value_type = Vec<Object>)]
    pub components: Vec<ParamComponent>,
}

/// One parameter slot of an event: where it sits, its type, and whether it is indexed.
#[derive(Debug, Clone)]
pub struct Slot {
    pub name: Option<String>,
    pub kind: ParamType,
    pub indexed: bool,
}

pub fn slots_of_event(e: &Event) -> Vec<Slot> {
    e.inputs
        .iter()
        .map(|p: &EventParam| Slot {
            name: Some(p.name.clone()).filter(|n| !n.is_empty()),
            kind: p.kind.clone(),
            indexed: p.indexed,
        })
        .collect()
}

/// `name(type,type)` as the event's canonical text signature.
pub fn event_signature(e: &Event) -> String {
    format!(
        "{}({})",
        e.name,
        e.inputs
            .iter()
            .map(|p| p.kind.to_string())
            .collect::<Vec<_>>()
            .join(",")
    )
}

/// The identifier before the first `(`.
pub fn name_of_signature(sig: &str) -> &str {
    sig.split_once('(').map_or(sig, |(n, _)| n)
}

// ── text signatures ──────────────────────────────────────────────────────────

/// Split a parameter list at the commas that are not inside parentheses or brackets.
fn split_top_level(s: &str) -> Option<Vec<&str>> {
    let mut out = Vec::new();
    let (mut depth, mut start) = (0i32, 0usize);
    for (i, c) in s.char_indices() {
        match c {
            '(' | '[' => depth += 1,
            ')' | ']' => {
                depth -= 1;
                if depth < 0 {
                    return None;
                }
            }
            ',' if depth == 0 => {
                out.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    if depth != 0 {
        return None;
    }
    if !s.is_empty() {
        out.push(&s[start..]);
    }
    Some(out)
}

/// One Solidity type as text, strictly: elementary types, tuples `(..)` and `[]` / `[n]` suffixes.
/// (ethabi's reader accepts any word as an enum, which would turn a junk signature into a call.)
fn parse_type(s: &str) -> Option<ParamType> {
    if let Some(inner) = s.strip_suffix(']') {
        let open = inner.rfind('[')?;
        let (elem, n) = (&inner[..open], &inner[open + 1..]);
        let elem = Box::new(parse_type(elem)?);
        return if n.is_empty() {
            Some(ParamType::Array(elem))
        } else if n.bytes().all(|b| b.is_ascii_digit()) {
            // `T[0]` has no encoding to walk (and ethabi would loop on it).
            Some(ParamType::FixedArray(
                elem,
                n.parse().ok().filter(|n| *n > 0)?,
            ))
        } else {
            None
        };
    }
    if let Some(inner) = s.strip_prefix('(') {
        let inner = inner.strip_suffix(')')?;
        let parts = split_top_level(inner)?;
        if parts.is_empty() {
            return None;
        }
        return parts
            .into_iter()
            .map(|p| parse_type(p.trim()))
            .collect::<Option<Vec<_>>>()
            .map(ParamType::Tuple);
    }
    let width = |prefix: &str| -> Option<usize> {
        let n = s.strip_prefix(prefix)?;
        if n.is_empty() {
            return Some(256);
        }
        if !n.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        n.parse().ok()
    };
    match s {
        "address" => Some(ParamType::Address),
        "bool" => Some(ParamType::Bool),
        "string" => Some(ParamType::String),
        "bytes" => Some(ParamType::Bytes),
        _ if s.starts_with("uint") => width("uint")
            .filter(|n| n % 8 == 0 && (8..=256).contains(n))
            .map(ParamType::Uint),
        _ if s.starts_with("int") => width("int")
            .filter(|n| n % 8 == 0 && (8..=256).contains(n))
            .map(ParamType::Int),
        _ if s.starts_with("bytes") => {
            let n: usize = s[5..]
                .parse()
                .ok()
                .filter(|_| s[5..].bytes().all(|b| b.is_ascii_digit()))?;
            (1..=32).contains(&n).then_some(ParamType::FixedBytes(n))
        }
        _ => None,
    }
}

/// `name(type,..)` into the name and its parameter types. `None` for anything else.
pub fn parse_signature(sig: &str) -> Option<(String, Vec<ParamType>)> {
    if !sig.is_ascii() || sig.len() > 1024 {
        return None;
    }
    let (name, rest) = sig.split_once('(')?;
    let inner = rest.strip_suffix(')')?;
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '$')
    {
        return None;
    }
    let types = split_top_level(inner)?
        .into_iter()
        .map(|t| parse_type(t.trim()))
        .collect::<Option<Vec<_>>>()?;
    Some((name.to_string(), types))
}

// ── cleanliness ──────────────────────────────────────────────────────────────

/// A decoded token respects the width of its declared type, all the way down.
fn fits(token: &Token, kind: &ParamType) -> bool {
    match (token, kind) {
        (Token::Uint(v), ParamType::Uint(n)) => *n >= 256 || (*v >> *n).is_zero(),
        (Token::Int(v), ParamType::Int(n)) => {
            *n >= 256 || {
                let top = *v >> (*n - 1);
                top.is_zero() || top == (U256::MAX >> (*n - 1))
            }
        }
        (Token::Array(items), ParamType::Array(inner))
        | (Token::FixedArray(items), ParamType::FixedArray(inner, _)) => {
            items.iter().all(|t| fits(t, inner))
        }
        (Token::Tuple(items), ParamType::Tuple(kinds)) => {
            items.len() == kinds.len() && items.iter().zip(kinds).all(|(t, k)| fits(t, k))
        }
        _ => true,
    }
}

/// Tokens one decode may produce.
const MAX_TOKENS: usize = 4096;
/// Nesting of types the decoder follows.
const MAX_DEPTH: usize = 16;
/// Largest total of the text-signature attempts of one response (bytes of data times masks).
pub const MAX_TEXT_WORK: usize = 8 * 1024 * 1024;

fn is_dynamic(k: &ParamType) -> bool {
    match k {
        ParamType::Bytes | ParamType::String | ParamType::Array(_) => true,
        ParamType::FixedArray(e, _) => is_dynamic(e),
        ParamType::Tuple(ts) => ts.iter().any(is_dynamic),
        _ => false,
    }
}

/// Bytes a static type takes inline; `None` for a zero-size or oversized one.
fn static_size(k: &ParamType) -> Option<usize> {
    let n = match k {
        ParamType::FixedArray(e, n) => static_size(e)?.checked_mul(*n)?,
        ParamType::Tuple(ts) => ts
            .iter()
            .try_fold(0usize, |a, t| a.checked_add(static_size(t)?))?,
        _ => 32,
    };
    (1..=MAX_INPUT_BYTES).contains(&n).then_some(n)
}

fn static_tokens(k: &ParamType) -> usize {
    match k {
        ParamType::FixedArray(e, n) => 1 + n.saturating_mul(static_tokens(e)),
        ParamType::Tuple(ts) => 1 + ts.iter().map(static_tokens).sum::<usize>(),
        _ => 1,
    }
}

fn word_usize(w: &[u8]) -> Option<usize> {
    let w: [u8; 32] = w.get(..32)?.try_into().ok()?;
    if w[..24].iter().any(|b| *b != 0) {
        return None;
    }
    usize::try_from(u64::from_be_bytes(w[24..].try_into().ok()?)).ok()
}

/// Walk a sequence (top level, tuple members, array elements) in the one layout the encoder
/// writes: tails follow the heads, each at the end of the one before. Returns where the last tail
/// ends. Anything else (offsets pointing back or at a shared tail, lengths beyond the data) is
/// `None`, which loses nothing that re-encodes to its own bytes, and it keeps ethabi from
/// expanding aliased offsets into more values than the data has words.
fn walk_seq<'a, I>(kinds: I, seq: &[u8], tokens: &mut usize, depth: usize) -> Option<usize>
where
    I: Iterator<Item = &'a ParamType> + Clone,
{
    if depth > MAX_DEPTH {
        return None;
    }
    let mut head = 0usize;
    for k in kinds.clone() {
        let size = if is_dynamic(k) { 32 } else { static_size(k)? };
        head = head.checked_add(size)?;
        if head > seq.len() {
            return None;
        }
    }
    let (mut pos, mut tail) = (0usize, head);
    for k in kinds {
        if is_dynamic(k) {
            if word_usize(seq.get(pos..)?)? != tail {
                return None;
            }
            tail = walk_tail(k, seq, tail, tokens, depth)?;
            pos += 32;
        } else {
            *tokens = tokens.saturating_add(static_tokens(k));
            pos += static_size(k)?;
        }
        if *tokens > MAX_TOKENS {
            return None;
        }
    }
    Some(tail)
}

/// The dynamic value of type `k` that starts at `off`; returns where it ends.
fn walk_tail(
    k: &ParamType,
    seq: &[u8],
    off: usize,
    tokens: &mut usize,
    depth: usize,
) -> Option<usize> {
    *tokens += 1;
    match k {
        ParamType::Bytes | ParamType::String => {
            let len = word_usize(seq.get(off..)?)?;
            let end = off
                .checked_add(32)?
                .checked_add(len.checked_add(31)? / 32 * 32)?;
            (end <= seq.len()).then_some(end)
        }
        ParamType::Array(e) => {
            let n = word_usize(seq.get(off..)?)?;
            let start = off.checked_add(32)?;
            let head = if is_dynamic(e) { 32 } else { static_size(e)? };
            if n.checked_mul(head)? > seq.len().checked_sub(start)? {
                return None;
            }
            let rel = walk_seq(
                std::iter::repeat_n(&**e, n),
                seq.get(start..)?,
                tokens,
                depth + 1,
            )?;
            Some(start + rel)
        }
        ParamType::FixedArray(e, n) if *n > 0 => {
            let rel = walk_seq(
                std::iter::repeat_n(&**e, *n),
                seq.get(off..)?,
                tokens,
                depth + 1,
            )?;
            Some(off + rel)
        }
        ParamType::Tuple(ts) if !ts.is_empty() => {
            let rel = walk_seq(ts.iter(), seq.get(off..)?, tokens, depth + 1)?;
            Some(off + rel)
        }
        _ => None,
    }
}

/// Decode `data` as exactly `kinds`: it must be laid out canonically (checked before ethabi runs,
/// so untrusted types and bytes cannot make it build more than `MAX_TOKENS` values), decode, fit,
/// and re-encode to the same bytes. Data over `MAX_INPUT_BYTES` is not decoded.
fn decode_clean(kinds: &[ParamType], data: &[u8]) -> Option<Vec<Token>> {
    if data.len() > MAX_INPUT_BYTES {
        return None;
    }
    let mut tokens = 0usize;
    if walk_seq(kinds.iter(), data, &mut tokens, 0)? != data.len() {
        return None;
    }
    let tokens = abi::decode(kinds, data).ok()?;
    if tokens.len() != kinds.len()
        || !tokens.iter().zip(kinds).all(|(t, k)| fits(t, k))
        || abi::encode(&tokens) != data
    {
        return None;
    }
    Some(tokens)
}

/// Types an indexed parameter stores as the value itself; any other is stored as a hash.
fn is_value_type(kind: &ParamType) -> bool {
    matches!(
        kind,
        ParamType::Address
            | ParamType::Bool
            | ParamType::Uint(_)
            | ParamType::Int(_)
            | ParamType::FixedBytes(_)
    )
}

// ── values ───────────────────────────────────────────────────────────────────

fn hex_of(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(bytes))
}

fn token_json(token: &Token, cut: &mut bool) -> Value {
    match token {
        Token::Address(a) => Value::String(format!("{a:?}")),
        Token::Uint(v) => Value::String(v.to_string()),
        Token::Int(v) => Value::String(I256::from_raw(*v).to_string()),
        Token::Bool(b) => Value::Bool(*b),
        Token::FixedBytes(b) => Value::String(hex_of(b)),
        Token::Bytes(b) => {
            let full = hex_of(b);
            if full.len() > MAX_HEX_CHARS + 2 {
                *cut = true;
                Value::String(full[..MAX_HEX_CHARS + 2].to_string())
            } else {
                Value::String(full)
            }
        }
        Token::String(s) => {
            if s.chars().count() > MAX_STRING_CHARS {
                *cut = true;
                Value::String(s.chars().take(MAX_STRING_CHARS).collect())
            } else {
                Value::String(s.clone())
            }
        }
        Token::Array(items) | Token::FixedArray(items) => {
            if items.len() > MAX_ARRAY_ITEMS {
                *cut = true;
            }
            Value::Array(
                items
                    .iter()
                    .take(MAX_ARRAY_ITEMS)
                    .map(|t| token_json(t, cut))
                    .collect(),
            )
        }
        Token::Tuple(items) => Value::Array(items.iter().map(|t| token_json(t, cut)).collect()),
    }
}

fn param(
    name: Option<String>,
    kind: &ParamType,
    indexed: Option<bool>,
    token: &Token,
) -> DecodedParam {
    let mut truncated = false;
    let value = token_json(token, &mut truncated);
    DecodedParam {
        name,
        ty: kind.to_string(),
        indexed,
        value,
        hashed: false,
        truncated,
        components: Vec::new(),
    }
}

// ── events ───────────────────────────────────────────────────────────────────

/// Decode a log against a full layout. `topics` are the indexed topics (without topic 0).
/// `None` when the count does not match or anything does not decode cleanly.
pub fn decode_event_layout(
    slots: &[Slot],
    topics: &[[u8; 32]],
    data: &[u8],
) -> Option<Vec<DecodedParam>> {
    if slots.iter().filter(|s| s.indexed).count() != topics.len() {
        return None;
    }
    let data_kinds: Vec<ParamType> = slots
        .iter()
        .filter(|s| !s.indexed)
        .map(|s| s.kind.clone())
        .collect();
    let mut data_tokens = decode_clean(&data_kinds, data)?.into_iter();
    let mut topic_iter = topics.iter();
    let mut out = Vec::with_capacity(slots.len());
    for s in slots {
        if s.indexed {
            let topic = topic_iter.next()?;
            if is_value_type(&s.kind) {
                let token = decode_clean(std::slice::from_ref(&s.kind), topic)?.remove(0);
                out.push(param(s.name.clone(), &s.kind, Some(true), &token));
            } else {
                out.push(DecodedParam {
                    name: s.name.clone(),
                    ty: s.kind.to_string(),
                    indexed: Some(true),
                    value: Value::String(hex_of(topic)),
                    hashed: true,
                    truncated: false,
                    components: Vec::new(),
                });
            }
        } else {
            let token = data_tokens.next()?;
            out.push(param(s.name.clone(), &s.kind, Some(false), &token));
        }
    }
    Some(out)
}

/// Decode a log known only by its parameter types. Every way of choosing which parameters are
/// indexed (as many as there are topics) is tried; the result stands only when exactly one way
/// decodes cleanly. `work` bounds the effort across a response (see `MAX_TEXT_WORK`).
pub fn decode_event_text(
    types: &[ParamType],
    topics: &[[u8; 32]],
    data: &[u8],
    work: &mut usize,
) -> Option<Vec<DecodedParam>> {
    let (p, k) = (types.len(), topics.len());
    if k > p || p > MAX_TEXT_PARAMS {
        return None;
    }
    // `work` is what is left of the response's budget: masks tried times bytes of data.
    let masks = (0u32..(1u32 << p))
        .filter(|m| m.count_ones() as usize == k)
        .count();
    let cost = masks.saturating_mul(data.len() + 32);
    if cost > *work {
        return None;
    }
    *work -= cost;
    let mut found: Option<Vec<DecodedParam>> = None;
    for mask in 0u32..(1u32 << p) {
        if mask.count_ones() as usize != k {
            continue;
        }
        let slots: Vec<Slot> = types
            .iter()
            .enumerate()
            .map(|(i, kind)| Slot {
                name: None,
                kind: kind.clone(),
                indexed: mask & (1 << i) != 0,
            })
            .collect();
        if let Some(decoded) = decode_event_layout(&slots, topics, data) {
            if found.is_some() {
                return None;
            }
            found = Some(decoded);
        }
    }
    found
}

/// `0x` + 64 hex characters as 32 bytes.
pub fn topic_bytes(t: &str) -> Option<[u8; 32]> {
    let h = t.strip_prefix("0x")?;
    if h.len() != 64 {
        return None;
    }
    hex::decode(h).ok()?.try_into().ok()
}

/// `0x` hex of any length as bytes (`0x` alone is empty).
pub fn data_bytes(d: &str) -> Option<Vec<u8>> {
    hex::decode(d.strip_prefix("0x").unwrap_or(d)).ok()
}

// ── ABI items as stored by rome-via-enrich ───────────────────────────────────

/// The events of a stored `abi_items` array (the extra `topic0` / `signature` keys are ignored).
pub fn events_of_items(items: &Value) -> Vec<Event> {
    items
        .as_array()
        .map(|a| {
            a.iter()
                .filter(|i| i.get("type").and_then(Value::as_str) == Some("event"))
                .filter_map(|i| serde_json::from_value::<Event>(i.clone()).ok())
                .collect()
        })
        .unwrap_or_default()
}

/// The functions of a stored `abi_items` array.
pub fn functions_of_items(items: &Value) -> Vec<Function> {
    items
        .as_array()
        .map(|a| {
            a.iter()
                .filter(|i| i.get("type").and_then(Value::as_str) == Some("function"))
                .filter_map(|i| {
                    // ethabi wants `outputs`; a stored item may omit the empty list.
                    let mut i = i.clone();
                    i.as_object_mut()?
                        .entry("outputs")
                        .or_insert_with(|| Value::Array(Vec::new()));
                    serde_json::from_value::<Function>(i).ok()
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Nesting followed when reading tuple component names.
const MAX_COMPONENT_DEPTH: usize = 8;

/// The Solidity type of a JSON ABI parameter; a `tuple` is spelled from its components.
fn type_of_param(p: &Value, depth: usize) -> String {
    let ty = p.get("type").and_then(Value::as_str).unwrap_or_default();
    match (
        ty.strip_prefix("tuple"),
        p.get("components").and_then(Value::as_array),
    ) {
        (Some(suffix), Some(cs)) if depth < MAX_COMPONENT_DEPTH => format!(
            "({}){suffix}",
            cs.iter()
                .map(|c| type_of_param(c, depth + 1))
                .collect::<Vec<_>>()
                .join(",")
        ),
        _ => ty.to_string(),
    }
}

/// The named components of a JSON ABI tuple parameter; empty for any other type.
pub fn components_of_param(p: &Value) -> Vec<ParamComponent> {
    fn walk(p: &Value, depth: usize) -> Vec<ParamComponent> {
        if depth >= MAX_COMPONENT_DEPTH {
            return Vec::new();
        }
        p.get("components")
            .and_then(Value::as_array)
            .map(|cs| {
                cs.iter()
                    .map(|c| ParamComponent {
                        name: c
                            .get("name")
                            .and_then(Value::as_str)
                            .filter(|n| !n.is_empty())
                            .map(str::to_string),
                        ty: type_of_param(c, depth + 1),
                        components: walk(c, depth + 1),
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
    walk(p, 0)
}

/// A verified function with the component names of its tuple parameters (ethabi drops them).
#[derive(Debug, Clone)]
pub struct AbiFn {
    pub function: Function,
    /// Per input: the component names, empty for a non-tuple.
    pub components: Vec<Vec<ParamComponent>>,
}

impl AbiFn {
    /// One stored `abi_items` function item; `None` when it does not parse.
    pub fn from_item(item: &Value) -> Option<AbiFn> {
        if item.get("type").and_then(Value::as_str) != Some("function") {
            return None;
        }
        // ethabi wants `outputs`; a stored item may omit the empty list.
        let mut i = item.clone();
        i.as_object_mut()?
            .entry("outputs")
            .or_insert_with(|| Value::Array(Vec::new()));
        let function: Function = serde_json::from_value(i).ok()?;
        let components = item
            .get("inputs")
            .and_then(Value::as_array)
            .map(|a| a.iter().map(components_of_param).collect())
            .unwrap_or_default();
        Some(AbiFn {
            function,
            components,
        })
    }

    /// `name(type,type)`, the form the selector hashes.
    pub fn signature(&self) -> String {
        let f = &self.function;
        format!(
            "{}({})",
            f.name,
            f.inputs
                .iter()
                .map(|p| p.kind.to_string())
                .collect::<Vec<_>>()
                .join(",")
        )
    }
}

/// The first four bytes of keccak(signature).
pub fn selector_of(f: &Function) -> [u8; 4] {
    let sig = format!(
        "{}({})",
        f.name,
        f.inputs
            .iter()
            .map(|p| p.kind.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    let h = ethers::utils::keccak256(sig.as_bytes());
    [h[0], h[1], h[2], h[3]]
}

// ── call input ───────────────────────────────────────────────────────────────

/// Decode calldata (after the 4-byte selector) against parameter slots `(name, type)`.
pub fn decode_call(
    params: &[(Option<String>, ParamType)],
    args: &[u8],
) -> Option<Vec<DecodedParam>> {
    let kinds: Vec<ParamType> = params.iter().map(|(_, k)| k.clone()).collect();
    let tokens = decode_clean(&kinds, args)?;
    Some(
        params
            .iter()
            .zip(&tokens)
            .map(|((name, kind), token)| param(name.clone(), kind, None, token))
            .collect(),
    )
}

pub fn params_of_function(f: &Function) -> Vec<(Option<String>, ParamType)> {
    f.inputs
        .iter()
        .map(|p: &Param| {
            (
                Some(p.name.clone()).filter(|n| !n.is_empty()),
                p.kind.clone(),
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    use ethers::types::Address;

    fn work() -> usize {
        MAX_TEXT_WORK
    }

    fn word(n: u64) -> [u8; 32] {
        let mut w = [0u8; 32];
        w[24..].copy_from_slice(&n.to_be_bytes());
        w
    }

    fn addr_word(a: u8) -> [u8; 32] {
        let mut w = [0u8; 32];
        w[31] = a;
        w
    }

    fn transfer_slots(indexed: [bool; 3]) -> Vec<Slot> {
        [
            ("from", ParamType::Address),
            ("to", ParamType::Address),
            ("value", ParamType::Uint(256)),
        ]
        .into_iter()
        .zip(indexed)
        .map(|((n, k), i)| Slot {
            name: Some(n.into()),
            kind: k,
            indexed: i,
        })
        .collect()
    }

    #[test]
    fn a_verified_layout_decodes_erc20_and_erc721_transfers_by_their_own_indexing() {
        // ERC-20: from and to indexed, value in the data.
        let d = decode_event_layout(
            &transfer_slots([true, true, false]),
            &[addr_word(1), addr_word(2)],
            &word(500),
        )
        .expect("clean");
        assert_eq!(
            d[0].value,
            Value::String(format!("{:?}", Address::from_low_u64_be(1)))
        );
        assert_eq!(d[2].value, Value::String("500".into()));
        assert_eq!(d[2].indexed, Some(false));
        // ERC-721: all three indexed, no data.
        let d = decode_event_layout(
            &transfer_slots([true, true, true]),
            &[addr_word(1), addr_word(2), word(7)],
            &[],
        )
        .expect("clean");
        assert_eq!(d[2].value, Value::String("7".into()));
        assert_eq!(d[2].indexed, Some(true));
    }

    #[test]
    fn a_topic_count_that_does_not_match_the_layout_is_not_decoded() {
        assert!(decode_event_layout(
            &transfer_slots([true, true, false]),
            &[addr_word(1)],
            &word(1)
        )
        .is_none());
    }

    #[test]
    fn excess_data_and_dirty_padding_are_not_clean() {
        let slots = transfer_slots([true, true, false]);
        let mut long = word(5).to_vec();
        long.extend_from_slice(&[0u8; 32]);
        assert!(decode_event_layout(&slots, &[addr_word(1), addr_word(2)], &long).is_none());
        // An address topic with a non-zero upper half.
        let mut dirty = addr_word(1);
        dirty[0] = 9;
        assert!(decode_event_layout(&slots, &[dirty, addr_word(2)], &word(5)).is_none());
    }

    #[test]
    fn a_value_wider_than_its_type_is_not_clean() {
        let kinds = [ParamType::Uint(8)];
        assert!(decode_clean(&kinds, &word(255)).is_some());
        assert!(decode_clean(&kinds, &word(256)).is_none());
        // int8: -1 is sign-extended, 255 is not a valid int8 word.
        let kinds = [ParamType::Int(8)];
        assert!(decode_clean(&kinds, &[0xffu8; 32]).is_some());
        assert!(decode_clean(&kinds, &word(255)).is_none());
        assert!(decode_clean(&kinds, &word(127)).is_some());
    }

    #[test]
    fn a_negative_int_prints_signed() {
        let d = decode_call(&[(None, ParamType::Int(256))], &[0xffu8; 32]).unwrap();
        assert_eq!(d[0].value, Value::String("-1".into()));
    }

    #[test]
    fn a_text_signature_decodes_only_when_one_assignment_fits() {
        let types = parse_signature("Transfer(address,address,uint256)")
            .unwrap()
            .1;
        // Three topics: only the all-indexed assignment exists.
        let d = decode_event_text(
            &types,
            &[addr_word(1), addr_word(2), word(7)],
            &[],
            &mut work(),
        )
        .expect("one way");
        assert_eq!(d.iter().filter(|p| p.indexed == Some(true)).count(), 3);
        // Two topics and a small amount: (from,to | value), (from,value | to) and (to,value | from)
        // all decode cleanly, so nothing is decoded.
        assert!(decode_event_text(
            &types,
            &[addr_word(1), addr_word(2)],
            &word(5),
            &mut work()
        )
        .is_none());
        // The same two topics with an amount that is no address: one way is left.
        let mut big = [0u8; 32];
        big[0] = 1;
        let d = decode_event_text(
            &types,
            &[addr_word(1), addr_word(2)],
            &big,
            &mut work(),
        )
        .expect("one way");
        assert_eq!(d[0].indexed, Some(true));
        assert_eq!(d[1].indexed, Some(true));
        assert_eq!(d[2].indexed, Some(false));
        // More topics than parameters.
        assert!(decode_event_text(&types, &[[0; 32]; 4], &[], &mut work()).is_none());
    }

    /// Nested dynamic arrays whose every element offset points at the one tail after the heads.
    fn aliased_arrays(levels: usize, n: usize) -> Vec<u8> {
        let mut inner = word(0).to_vec(); // innermost array: length 0
        for _ in 1..levels {
            let mut b = word(n as u64).to_vec();
            for _ in 0..n {
                b.extend_from_slice(&word((n * 32) as u64));
            }
            b.extend_from_slice(&inner);
            inner = b;
        }
        let mut out = word(32).to_vec();
        out.extend_from_slice(&inner);
        out
    }

    fn nested_array(depth: usize) -> ParamType {
        (0..depth).fold(ParamType::Uint(256), |t, _| ParamType::Array(Box::new(t)))
    }

    #[test]
    fn aliased_offsets_are_refused_before_ethabi_expands_them() {
        // `uint256[][][][]`, 120 elements per level, all pointing at the same tail: ethabi would
        // build about 120^3 arrays from under 16 KiB.
        let data = aliased_arrays(4, 120);
        assert!(data.len() <= MAX_INPUT_BYTES);
        assert!(decode_clean(&[nested_array(4)], &data).is_none());
        // The same shape written canonically (each element its own tail) decodes.
        let tokens = vec![Token::Array(vec![
            Token::Array(vec![Token::Uint(
                1u64.into()
            )]);
            3
        ])];
        let canonical = abi::encode(&tokens);
        assert!(decode_clean(&[nested_array(2)], &canonical).is_some());
    }

    #[test]
    fn zero_size_types_and_huge_lengths_are_refused() {
        for sig in ["f(()[])", "f(uint256[0][])", "f(())", "f(uint256[0])"] {
            assert!(parse_signature(sig).is_none(), "{sig}");
        }
        // The same types from a stored ABI, with a length of 2^32-1 over 64 bytes.
        let mut data = word(32).to_vec();
        data.extend_from_slice(&word(u64::from(u32::MAX)));
        for kind in [
            ParamType::Array(Box::new(ParamType::Tuple(vec![]))),
            ParamType::Array(Box::new(ParamType::FixedArray(
                Box::new(ParamType::Uint(256)),
                0,
            ))),
            ParamType::Array(Box::new(ParamType::Uint(256))),
        ] {
            assert!(decode_clean(&[kind], &data).is_none());
        }
    }

    #[test]
    fn canonical_layouts_with_dynamic_members_still_decode() {
        let kinds = vec![
            ParamType::Tuple(vec![
                ParamType::String,
                ParamType::Array(Box::new(ParamType::Bytes)),
            ]),
            ParamType::FixedArray(Box::new(ParamType::String), 2),
            ParamType::Array(Box::new(ParamType::Tuple(vec![
                ParamType::Address,
                ParamType::Bytes,
            ]))),
            ParamType::Uint(8),
        ];
        let tokens = vec![
            Token::Tuple(vec![
                Token::String("hi".into()),
                Token::Array(vec![Token::Bytes(vec![1; 40]), Token::Bytes(vec![])]),
            ]),
            Token::FixedArray(vec![Token::String("a".into()), Token::String("".into())]),
            Token::Array(vec![
                Token::Tuple(vec![
                    Token::Address(Default::default()),
                    Token::Bytes(vec![7; 3]),
                ]),
                Token::Tuple(vec![
                    Token::Address(Default::default()),
                    Token::Bytes(vec![]),
                ]),
            ]),
            Token::Uint(5u64.into()),
        ];
        let data = abi::encode(&tokens);
        assert_eq!(decode_clean(&kinds, &data), Some(tokens));
    }

    #[test]
    fn data_over_the_input_cap_and_types_nested_too_deep_are_not_decoded() {
        let kinds = [ParamType::Bytes];
        let mut data = word(32).to_vec();
        data.extend_from_slice(&word(MAX_INPUT_BYTES as u64));
        data.extend_from_slice(&vec![0u8; MAX_INPUT_BYTES]);
        assert!(decode_clean(&kinds, &data).is_none());
        let deep = (0..MAX_DEPTH + 2).fold(Token::Uint(1u64.into()), |t, _| Token::Array(vec![t]));
        let deep_data = abi::encode(&[deep]);
        assert!(decode_clean(&[nested_array(MAX_DEPTH + 2)], &deep_data).is_none());
        let ok = (0..3).fold(Token::Uint(1u64.into()), |t, _| Token::Array(vec![t]));
        assert!(decode_clean(&[nested_array(3)], &abi::encode(&[ok])).is_some());
    }

    #[test]
    fn text_signature_attempts_stop_at_the_response_budget() {
        let types = parse_signature("Transfer(address,address,uint256)")
            .unwrap()
            .1;
        let topics = [addr_word(1), addr_word(2), word(7)];
        let mut left = 1;
        assert!(decode_event_text(&types, &topics, &[], &mut left).is_none());
        assert_eq!(left, 1);
        let mut left = work();
        assert!(decode_event_text(&types, &topics, &[], &mut left).is_some());
        assert!(left < MAX_TEXT_WORK);
    }

    #[test]
    fn a_dynamic_indexed_parameter_shows_its_hash() {
        let slots = vec![
            Slot {
                name: Some("key".into()),
                kind: ParamType::String,
                indexed: true,
            },
            Slot {
                name: Some("n".into()),
                kind: ParamType::Uint(256),
                indexed: false,
            },
        ];
        let topic = [0xabu8; 32];
        let d = decode_event_layout(&slots, &[topic], &word(3)).unwrap();
        assert!(d[0].hashed);
        assert_eq!(d[0].value, Value::String(hex_of(&topic)));
        assert_eq!(d[1].value, Value::String("3".into()));
    }

    #[test]
    fn signatures_parse_with_nested_types_and_refuse_junk() {
        let (name, types) = parse_signature("swap((address,uint256)[],bytes,address[3])").unwrap();
        assert_eq!(name, "swap");
        assert_eq!(types.len(), 3);
        assert_eq!(types[0].to_string(), "(address,uint256)[]");
        assert_eq!(parse_signature("ping()").unwrap().1.len(), 0);
        for bad in [
            "",
            "ping",
            "(uint256)",
            "a b(uint256)",
            "f(uint256",
            "f(nope)",
            "f(uint256))",
            "f(uint256,,uint8)",
            "f(uint7)",
            "f(bytes33)",
            "f(uint256[x])",
            "f(uint8 )x",
        ] {
            assert!(parse_signature(bad).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn long_values_are_cut_and_marked() {
        let long = Token::Array((0..150).map(|i| Token::Uint(U256::from(i))).collect());
        let p = param(
            None,
            &ParamType::Array(Box::new(ParamType::Uint(256))),
            None,
            &long,
        );
        assert!(p.truncated);
        assert_eq!(p.value.as_array().unwrap().len(), MAX_ARRAY_ITEMS);
        let bytes = Token::Bytes(vec![1u8; 4000]);
        let p = param(None, &ParamType::Bytes, None, &bytes);
        assert!(p.truncated);
        assert_eq!(p.value.as_str().unwrap().len(), MAX_HEX_CHARS + 2);
    }

    #[test]
    fn a_call_decodes_with_names_and_refuses_unclean_args() {
        let f: Function = serde_json::from_value(serde_json::json!({
            "type": "function", "name": "transfer", "stateMutability": "nonpayable",
            "inputs": [{"name": "to", "type": "address"}, {"name": "amount", "type": "uint256"}],
            "outputs": []
        }))
        .unwrap();
        assert_eq!(selector_of(&f), [0xa9, 0x05, 0x9c, 0xbb]);
        let mut args = addr_word(9).to_vec();
        args.extend_from_slice(&word(1000));
        let d = decode_call(&params_of_function(&f), &args).unwrap();
        assert_eq!(
            (d[0].name.as_deref(), d[1].name.as_deref()),
            (Some("to"), Some("amount"))
        );
        assert_eq!(d[1].value, Value::String("1000".into()));
        args.push(0);
        assert!(decode_call(&params_of_function(&f), &args).is_none());
        assert!(decode_call(&params_of_function(&f), &args[..40]).is_none());
    }

    #[test]
    fn stored_items_read_back_as_events_and_functions() {
        let items = serde_json::json!([
            {"type": "event", "name": "Transfer", "anonymous": false, "topic0": "0xdd", "signature": "Transfer(address,address,uint256)",
             "inputs": [{"name": "from", "type": "address", "indexed": true}, {"name": "to", "type": "address", "indexed": true}, {"name": "value", "type": "uint256", "indexed": false}]},
            {"type": "function", "name": "swap", "selector": "0x00", "outputs": [], "inputs": [
                {"name": "legs", "type": "tuple[]", "components": [{"name": "a", "type": "address"}, {"name": "n", "type": "uint256"}]}]},
        ]);
        let events = events_of_items(&items);
        assert_eq!(events.len(), 1);
        assert_eq!(
            event_signature(&events[0]),
            "Transfer(address,address,uint256)"
        );
        assert_eq!(
            slots_of_event(&events[0])
                .iter()
                .filter(|s| s.indexed)
                .count(),
            2
        );
        let functions = functions_of_items(&items);
        assert_eq!(functions.len(), 1);
        assert_eq!(
            functions[0].inputs[0].kind.to_string(),
            "(address,uint256)[]"
        );
        assert_eq!(
            name_of_signature("Transfer(address,address,uint256)"),
            "Transfer"
        );
    }
}

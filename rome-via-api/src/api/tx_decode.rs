//! Decoded event logs and call input of one transaction, read lazily (own endpoints, so the main
//! tx response is unchanged).
//!
//! - `GET /txs/:hash/logs` (`[features] tx_decoded_logs`): names and parameters come from this
//!   chain's verified ABIs first (the emitter's own ABI, then the event signature every verified ABI
//!   agrees on), then from a signature a lookup found (rome-via-enrich `event_decoder`). Unknown
//!   stays raw. At most `MAX_LOGS_DECODED` logs are decoded; the rest are returned raw.
//! - `GET /txs/:hash/input` (`[features] tx_decoded_input`): the input of the tx, from the verified
//!   ABI of the contract it calls, else the function every verified ABI of the chain agrees on for
//!   the selector (`function_signatures`, filled by rome-via-enrich; kept only when it does not
//!   contradict a seed or manual signature), else the stored method signature. Both reads are by
//!   primary key. Over `MAX_INPUT_BYTES` it is not read at all.
//!
//! Only the requested tx is decoded; nothing here scans history. The topic0s of a page that has no
//! signature are queued (best effort, a bounded number, once per process and hour) for the
//! `event_decoder` worker; a read-only database role makes that a no-op.
use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use axum::{
    extract::{Path, State},
    response::IntoResponse,
    Json,
};
use ethers::abi::ethabi::Event;
use serde::Serialize;
use serde_json::Value;
use sqlx::Row;
use utoipa::ToSchema;

use crate::api::abi_decode::{
    self as dec, data_bytes, topic_bytes, DecodedParam, MAX_INPUT_BYTES, MAX_LOGS_DECODED,
};
use crate::{error::AppError, state::AppState};

/// Distinct emitters looked up per response.
const MAX_EMITTERS: usize = 20;
/// Topic0s queued per response.
const MAX_QUEUED: usize = 10;
/// A topic0 already queued by this process is not queued again for this long.
const QUEUE_QUIET: Duration = Duration::from_secs(3600);
/// Remembered topic0s; the map is cleared when it grows past this.
const QUEUE_MEMORY: usize = 4096;

/// The event a log was decoded as.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DecodedEvent {
    /// `Transfer`
    pub name: String,
    /// `Transfer(address,address,uint256)`
    pub signature: String,
    /// `verified_abi` (this chain's verified contracts) or `lookup` (4byte / openchain).
    pub source: String,
    /// False: the name is known but the data did not decode cleanly (or the indexed positions
    /// are not known); the raw topics and data are the log's own fields.
    pub decoded: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub params: Vec<DecodedParam>,
}

/// One log of the tx.
#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DecodedLog {
    /// Position among the tx's logs.
    pub index: usize,
    /// Emitting contract.
    pub address: String,
    /// The emitter's label, else its verified name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub emitter_name: Option<String>,
    /// Whether the emitter is a verified contract of this chain. Absent when it was not looked up
    /// (more than `MAX_EMITTERS` distinct emitters, or the lookup failed).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verified: Option<bool>,
    pub topics: Vec<String>,
    pub data: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event: Option<DecodedEvent>,
}

#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TxLogsDecoded {
    pub hash: String,
    /// All logs of the tx, in order.
    pub logs: Vec<DecodedLog>,
    /// True when there are more logs than `MAX_LOGS_DECODED`: the later ones carry no `event`.
    pub truncated: bool,
}

/// What is known about one emitter.
#[derive(Debug, Default, Clone)]
pub struct Emitter {
    pub name: Option<String>,
    pub verified: bool,
    pub events: Vec<Event>,
}

/// A signature from `event_signatures`.
#[derive(Debug, Clone)]
pub struct GlobalSig {
    pub signature: String,
    pub from_abi: bool,
    /// The one ABI layout every verified ABI agrees on, when there is one.
    pub item: Option<Event>,
    /// One layout per distinct indexed layout, when the verified ABIs differ (ERC-20 and ERC-721).
    pub layouts: Vec<Event>,
}

fn topic0_of(e: &Event) -> String {
    format!(
        "0x{}",
        hex::encode(ethers::utils::keccak256(dec::event_signature(e).as_bytes()))
    )
}

fn indexed_count(e: &Event) -> usize {
    e.inputs.iter().filter(|p| p.indexed).count()
}

fn decoded_event(e: &Event, params: Option<Vec<DecodedParam>>, source: &str) -> DecodedEvent {
    DecodedEvent {
        name: e.name.clone(),
        signature: dec::event_signature(e),
        source: source.to_string(),
        decoded: params.is_some(),
        params: params.unwrap_or_default(),
    }
}

/// Decode one log as far as the data allows. Pure.
pub fn decode_log(
    topics: &[String],
    data: &str,
    emitter: Option<&Emitter>,
    global: Option<&GlobalSig>,
    text_work: &mut usize,
) -> Option<DecodedEvent> {
    let topic0 = topics.first()?.to_ascii_lowercase();
    let rest: Option<Vec<[u8; 32]>> = topics[1..].iter().map(|t| topic_bytes(t)).collect();
    // Log data over the input cap is not decoded (the name stays, the raw data is the log's own).
    let data = Some(data)
        .filter(|d| d.len() <= 2 * MAX_INPUT_BYTES + 2)
        .and_then(data_bytes)
        .filter(|d| d.len() <= MAX_INPUT_BYTES);
    let decode_with = |e: &Event| match (&rest, &data) {
        (Some(r), Some(d)) => dec::decode_event_layout(&dec::slots_of_event(e), r, d),
        _ => None,
    };

    // 1. The emitter's own verified ABI: same topic0, same number of indexed topics.
    let mut candidates: Vec<&Event> = emitter
        .map(|em| {
            em.events
                .iter()
                .filter(|e| topic0_of(e) == topic0 && indexed_count(e) == topics.len() - 1)
                .collect()
        })
        .unwrap_or_default();
    candidates.dedup_by(|a, b| {
        a.inputs
            .iter()
            .map(|p| (&p.kind, p.indexed))
            .eq(b.inputs.iter().map(|p| (&p.kind, p.indexed)))
    });
    if let [only] = candidates[..] {
        return Some(decoded_event(only, decode_with(only), "verified_abi"));
    }

    // 2. A signature every verified ABI agrees on, else one a lookup found.
    let g = global?;
    let source = if g.from_abi { "verified_abi" } else { "lookup" };
    if let Some(e) = g
        .item
        .as_ref()
        .filter(|e| indexed_count(e) == topics.len() - 1)
    {
        return Some(decoded_event(e, decode_with(e), source));
    }
    // Verified layouts that differ by indexed flags: the one that fits the topic count, if just one.
    if let [e] = g
        .layouts
        .iter()
        .filter(|e| indexed_count(e) == topics.len() - 1)
        .collect::<Vec<_>>()[..]
    {
        return Some(decoded_event(e, decode_with(e), source));
    }
    let (name, types) = dec::parse_signature(&g.signature)?;
    let params = match (&rest, &data) {
        (Some(r), Some(d)) => dec::decode_event_text(&types, r, d, text_work),
        _ => None,
    };
    Some(DecodedEvent {
        name,
        signature: g.signature.clone(),
        source: source.to_string(),
        decoded: params.is_some(),
        params: params.unwrap_or_default(),
    })
}

/// Decode the logs of a tx (`logs` is the `tx_result.logs` array), at most `MAX_LOGS_DECODED`.
pub fn decode_logs(
    hash: &str,
    logs: &Value,
    emitters: &HashMap<String, Emitter>,
    globals: &HashMap<String, GlobalSig>,
) -> TxLogsDecoded {
    let arr = logs.as_array().map(Vec::as_slice).unwrap_or_default();
    let mut text_work = dec::MAX_TEXT_WORK;
    let out = arr
        .iter()
        .enumerate()
        .filter_map(|(index, l)| {
            let address = l.get("address")?.as_str()?.to_ascii_lowercase();
            let topics: Vec<String> = l
                .get("topics")?
                .as_array()?
                .iter()
                .filter_map(|t| t.as_str().map(str::to_string))
                .collect();
            let data = l
                .get("data")
                .and_then(Value::as_str)
                .unwrap_or("0x")
                .to_string();
            let em = emitters.get(&address);
            let event = if index < MAX_LOGS_DECODED {
                decode_log(
                    &topics,
                    &data,
                    em,
                    topics
                        .first()
                        .and_then(|t| globals.get(&t.to_ascii_lowercase())),
                    &mut text_work,
                )
            } else {
                None
            };
            Some(DecodedLog {
                index,
                emitter_name: em.and_then(|e| e.name.clone()),
                verified: em.map(|e| e.verified),
                address,
                topics,
                data,
                event,
            })
        })
        .collect();
    TxLogsDecoded {
        hash: hash.to_string(),
        logs: out,
        truncated: arr.len() > MAX_LOGS_DECODED,
    }
}

// ── database ─────────────────────────────────────────────────────────────────

const LOGS_SQL: &str = "SELECT et.tx_hash, etr.tx_result -> 'logs' AS logs
       FROM rome_via.evm_tx et
       LEFT JOIN rome_via.evm_tx_result etr
         ON etr.chain_id = et.chain_id AND etr.tx_hash = et.tx_hash
      WHERE et.chain_id = $1 AND et.tx_hash = $2
      LIMIT 1";

const EMITTERS_SQL: &str = "SELECT a.addr,
            cl.display_label,
            cv.name,
            (cv.address IS NOT NULL) AS verified,
            CASE WHEN cv.abi_items <> '[]'::jsonb THEN cv.abi_items END AS abi_items
       FROM unnest($2::text[]) AS a(addr)
       LEFT JOIN rome_via.contract_labels cl ON cl.chain_id = $1 AND cl.address = a.addr
       LEFT JOIN rome_via.contract_verification cv ON cv.chain_id = $1 AND cv.address = a.addr";

const GLOBALS_SQL: &str = "SELECT topic0, signature, source, abi_item, abi_layouts
       FROM rome_via.event_signatures
      WHERE chain_id = $1 AND topic0 = ANY($2) AND signature <> topic0";

const QUEUE_SQL: &str = "INSERT INTO rome_via.event_topic_queue (chain_id, topic0)
     SELECT $1, t FROM unnest($2::text[]) AS t
     ON CONFLICT DO NOTHING";

async fn load_emitters(state: &AppState, addrs: &[String]) -> HashMap<String, Emitter> {
    let rows = match sqlx::query(EMITTERS_SQL)
        .bind(state.chain_id)
        .bind(addrs)
        .fetch_all(&state.db)
        .await
    {
        Ok(r) => r,
        Err(e) => {
            tracing::debug!(error = %e, "tx logs: emitter names not read");
            return HashMap::new();
        }
    };
    rows.into_iter()
        .filter_map(|r| {
            let addr: String = r.try_get("addr").ok()?;
            let label: Option<String> = r.try_get("display_label").ok().flatten();
            let verified_name: Option<String> = r.try_get("name").ok().flatten();
            let items: Option<Value> = r.try_get("abi_items").ok().flatten();
            Some((
                addr,
                Emitter {
                    name: label.or(verified_name),
                    verified: r.try_get("verified").unwrap_or(false),
                    events: items.as_ref().map(dec::events_of_items).unwrap_or_default(),
                },
            ))
        })
        .collect()
}

async fn load_globals(state: &AppState, topics: &[String]) -> HashMap<String, GlobalSig> {
    let rows = match sqlx::query(GLOBALS_SQL)
        .bind(state.chain_id)
        .bind(topics)
        .fetch_all(&state.db)
        .await
    {
        Ok(r) => r,
        Err(e) => {
            tracing::debug!(error = %e, "tx logs: event signatures not read");
            return HashMap::new();
        }
    };
    rows.into_iter()
        .filter_map(|r| {
            let item: Option<Value> = r.try_get("abi_item").ok().flatten();
            let layouts: Option<Value> = r.try_get("abi_layouts").ok().flatten();
            Some((
                r.try_get::<String, _>("topic0").ok()?,
                GlobalSig {
                    signature: r.try_get("signature").ok()?,
                    from_abi: r.try_get::<String, _>("source").ok()? == "abi",
                    item: item.and_then(|v| serde_json::from_value(v).ok()),
                    layouts: layouts
                        .and_then(|v| serde_json::from_value(v).ok())
                        .unwrap_or_default(),
                },
            ))
        })
        .collect()
}

fn queue_memory() -> &'static Mutex<HashMap<String, Instant>> {
    static M: OnceLock<Mutex<HashMap<String, Instant>>> = OnceLock::new();
    M.get_or_init(Default::default)
}

/// Topic0s this process has not queued in the last hour, at most `MAX_QUEUED`, remembered as queued.
fn fresh_for_queue(topics: Vec<String>) -> Vec<String> {
    let mut mem = queue_memory().lock().unwrap_or_else(|p| p.into_inner());
    if mem.len() > QUEUE_MEMORY {
        mem.clear();
    }
    let now = Instant::now();
    let mut out = Vec::new();
    for t in topics {
        if out.len() >= MAX_QUEUED {
            break;
        }
        if mem
            .get(&t)
            .is_some_and(|at| now.duration_since(*at) < QUEUE_QUIET)
        {
            continue;
        }
        mem.insert(t.clone(), now);
        out.push(t);
    }
    out
}

async fn queue_unknown(state: &AppState, topics: Vec<String>) {
    let fresh = fresh_for_queue(topics);
    if fresh.is_empty() {
        return;
    }
    if let Err(e) = sqlx::query(QUEUE_SQL)
        .bind(state.chain_id)
        .bind(&fresh)
        .execute(&state.db)
        .await
    {
        tracing::debug!(error = %e, "tx logs: unknown topics not queued");
    }
}

/// The decoded logs of one tx. `NotFound` when the tx is unknown.
pub async fn tx_logs_decoded(state: &AppState, hash: &str) -> Result<TxLogsDecoded, AppError> {
    let row = sqlx::query(LOGS_SQL)
        .bind(state.chain_id)
        .bind(hash)
        .fetch_optional(&state.db)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("transaction {hash} not found")))?;
    let logs: Value = row
        .try_get::<Option<Value>, _>("logs")
        .ok()
        .flatten()
        .unwrap_or(Value::Null);
    let arr = logs.as_array().map(Vec::as_slice).unwrap_or_default();

    let mut addrs: Vec<String> = Vec::new();
    let mut topics: Vec<String> = Vec::new();
    for l in arr.iter().take(MAX_LOGS_DECODED) {
        if let Some(a) = l.get("address").and_then(Value::as_str) {
            let a = a.to_ascii_lowercase();
            if !addrs.contains(&a) && addrs.len() < MAX_EMITTERS {
                addrs.push(a);
            }
        }
        if let Some(t) = l.pointer("/topics/0").and_then(Value::as_str) {
            let t = t.to_ascii_lowercase();
            if !topics.contains(&t) {
                topics.push(t);
            }
        }
    }
    let emitters = if addrs.is_empty() {
        HashMap::new()
    } else {
        load_emitters(state, &addrs).await
    };
    let globals = if topics.is_empty() {
        HashMap::new()
    } else {
        load_globals(state, &topics).await
    };
    let result = decode_logs(hash, &logs, &emitters, &globals);

    // Topic0s no emitter ABI and no stored signature explains: ask the lookup worker.
    let unknown: Vec<String> = result
        .logs
        .iter()
        .filter(|l| l.index < MAX_LOGS_DECODED && l.event.is_none())
        .filter_map(|l| l.topics.first().map(|t| t.to_ascii_lowercase()))
        .collect::<HashSet<_>>()
        .into_iter()
        .filter(|t| !globals.contains_key(t))
        .collect();
    if !unknown.is_empty() {
        queue_unknown(state, unknown).await;
    }
    Ok(result)
}

#[utoipa::path(
    get,
    path = "/api/v1/txs/{hash}/logs",
    params(("hash" = String, Path, description = "Transaction hash (0x-prefixed)")),
    responses(
        (status = 200, description = "The tx's logs with decoded events", body = TxLogsDecoded),
        (status = 404, description = "Unknown tx, or the switch is off", body = crate::error::ProblemJson)
    ),
    tag = "txs"
)]
pub async fn get_tx_logs(
    State(state): State<AppState>,
    Path(hash): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    if !state.features.tx_decoded_logs {
        return Err(AppError::NotFound("not found".into()));
    }
    Ok(Json(tx_logs_decoded(&state, &hash).await?))
}

// ── input ────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DecodedInput {
    pub hash: String,
    /// `0x` + the first four bytes of the input; absent when there is no input.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selector: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    /// `verified_abi` or `method_signature`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    pub decoded: bool,
    /// Why nothing was decoded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub params: Vec<DecodedParam>,
}

impl DecodedInput {
    fn none(hash: &str, selector: Option<String>, reason: &str) -> Self {
        DecodedInput {
            hash: hash.to_string(),
            selector,
            name: None,
            signature: None,
            source: None,
            decoded: false,
            reason: Some(reason.to_string()),
            params: vec![],
        }
    }
}

/// Decode `input` against a verified ABI function, else the stored signature. A seed or manual
/// signature (`text_protected`) is kept over a verified function that spells the call differently.
/// Pure.
pub fn decode_input(
    hash: &str,
    input: &[u8],
    abi_fn: Option<&dec::AbiFn>,
    method_signature: Option<&str>,
    text_protected: bool,
) -> DecodedInput {
    if input.len() < 4 {
        return DecodedInput::none(hash, None, "no input");
    }
    let selector = format!("0x{}", hex::encode(&input[..4]));
    let args = &input[4..];
    // The stored signature must hash to this selector, or it names another call.
    let text = method_signature
        .filter(|sig| ethers::utils::keccak256(sig.as_bytes())[..4] == input[..4])
        .and_then(|sig| dec::parse_signature(sig).map(|(name, types)| (sig, name, types)));
    if let Some(a) = abi_fn.filter(|a| dec::selector_of(&a.function)[..] == input[..4]) {
        let sig = a.signature();
        let protected_text = text_protected && text.as_ref().is_some_and(|(t, _, _)| *t != sig);
        if !protected_text {
            let params =
                dec::decode_call(&dec::params_of_function(&a.function), args).map(|mut ps| {
                    for (p, c) in ps.iter_mut().zip(&a.components) {
                        p.components = c.clone();
                    }
                    ps
                });
            return DecodedInput {
                hash: hash.to_string(),
                selector: Some(selector),
                name: Some(a.function.name.clone()),
                signature: Some(sig),
                source: Some("verified_abi".into()),
                decoded: params.is_some(),
                reason: params
                    .is_none()
                    .then(|| "input does not decode against the ABI".to_string()),
                params: params.unwrap_or_default(),
            };
        }
    }
    if let Some((sig, name, types)) = text {
        let params = dec::decode_call(
            &types.iter().map(|t| (None, t.clone())).collect::<Vec<_>>(),
            args,
        );
        return DecodedInput {
            hash: hash.to_string(),
            selector: Some(selector),
            name: Some(name),
            signature: Some(sig.to_string()),
            source: Some("method_signature".into()),
            decoded: params.is_some(),
            reason: params
                .is_none()
                .then(|| "input does not decode against the signature".to_string()),
            params: params.unwrap_or_default(),
        };
    }
    DecodedInput::none(hash, Some(selector), "unknown selector")
}

/// The called contract's own verified function for the selector (primary key), else the chain-wide
/// one the enrich worker filled (primary key).
const ABI_FN_SQL: &str = "SELECT item FROM (
        SELECT true AS own, i AS item
          FROM rome_via.contract_verification cv, jsonb_array_elements(cv.abi_items) i
         WHERE cv.chain_id = $1 AND cv.address = $3 AND i ->> 'selector' = $2
        UNION ALL
        SELECT false, fs.abi_item
          FROM rome_via.function_signatures fs
         WHERE fs.chain_id = $1 AND fs.selector = $2) u
      ORDER BY own DESC
      LIMIT 1";

pub async fn tx_input_decoded(state: &AppState, hash: &str) -> Result<DecodedInput, AppError> {
    let row = sqlx::query(
        "SELECT et.to_addr, et.input_len, ms.signature AS method_signature, ms.source AS method_source,
                CASE WHEN COALESCE(et.input_len, 0) BETWEEN 1 AND $3 THEN et.rlp END AS rlp
           FROM rome_via.evm_tx et
           LEFT JOIN rome_via.method_signatures ms ON ms.selector = et.method_id
          WHERE et.chain_id = $1 AND et.tx_hash = $2
          LIMIT 1",
    )
    .bind(state.chain_id)
    .bind(hash)
    .bind(MAX_INPUT_BYTES as i32)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound(format!("transaction {hash} not found")))?;

    let to: Option<String> = row.try_get("to_addr").ok().flatten();
    let input_len: i32 = row
        .try_get::<Option<i32>, _>("input_len")
        .ok()
        .flatten()
        .unwrap_or(0);
    if input_len == 0 {
        return Ok(DecodedInput::none(hash, None, "no input"));
    }
    let Some(to) = to else {
        return Ok(DecodedInput::none(hash, None, "contract creation"));
    };
    if input_len as usize > MAX_INPUT_BYTES {
        return Ok(DecodedInput::none(hash, None, "input too large to decode"));
    }
    let rlp: Option<Vec<u8>> = row.try_get("rlp").ok().flatten();
    let Some(input) = rlp.and_then(|b| {
        ethers::utils::rlp::decode::<ethers::types::Transaction>(&b)
            .ok()
            .map(|t| t.input.to_vec())
    }) else {
        return Ok(DecodedInput::none(hash, None, "input not stored"));
    };
    let method_signature: Option<String> = row
        .try_get::<Option<String>, _>("method_signature")
        .ok()
        .flatten()
        .filter(|s| !s.starts_with("0x"));
    let text_protected = matches!(
        row.try_get::<Option<String>, _>("method_source")
            .ok()
            .flatten()
            .as_deref(),
        Some("seed" | "manual")
    );

    let abi_fn = if input.len() >= 4 {
        let selector = format!("0x{}", hex::encode(&input[..4]));
        sqlx::query_scalar::<_, Value>(ABI_FN_SQL)
            .bind(state.chain_id)
            .bind(&selector)
            .bind(to.to_ascii_lowercase())
            .fetch_optional(&state.db)
            .await
            .unwrap_or_else(|e| {
                tracing::debug!(error = %e, "tx input: verified ABIs not read");
                None
            })
            .and_then(|item| dec::AbiFn::from_item(&item))
    } else {
        None
    };
    Ok(decode_input(
        hash,
        &input,
        abi_fn.as_ref(),
        method_signature.as_deref(),
        text_protected,
    ))
}

#[utoipa::path(
    get,
    path = "/api/v1/txs/{hash}/input",
    params(("hash" = String, Path, description = "Transaction hash (0x-prefixed)")),
    responses(
        (status = 200, description = "The tx's input, decoded when it can be", body = DecodedInput),
        (status = 404, description = "Unknown tx, or the switch is off", body = crate::error::ProblemJson)
    ),
    tag = "txs"
)]
pub async fn get_tx_input(
    State(state): State<AppState>,
    Path(hash): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    if !state.features.tx_decoded_input {
        return Err(AppError::NotFound("not found".into()));
    }
    Ok(Json(tx_input_decoded(&state, &hash).await?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn work() -> usize {
        dec::MAX_TEXT_WORK
    }

    fn word(n: u64) -> String {
        format!("{n:064x}")
    }

    fn transfer_event(indexed: [bool; 3]) -> Event {
        serde_json::from_value(json!({
            "type": "event", "name": "Transfer", "anonymous": false,
            "inputs": [
                {"name": "from", "type": "address", "indexed": indexed[0]},
                {"name": "to", "type": "address", "indexed": indexed[1]},
                {"name": "value", "type": "uint256", "indexed": indexed[2]},
            ]
        }))
        .unwrap()
    }

    fn t0(e: &Event) -> String {
        topic0_of(e)
    }

    #[test]
    fn the_emitters_own_abi_decodes_with_names() {
        let e = transfer_event([true, true, false]);
        let em = Emitter {
            name: Some("Token".into()),
            verified: true,
            events: vec![e.clone()],
        };
        let topics = vec![t0(&e), format!("0x{}", word(1)), format!("0x{}", word(2))];
        let d = decode_log(
            &topics,
            &format!("0x{}", word(500)),
            Some(&em),
            None,
            &mut work(),
        )
        .unwrap();
        assert_eq!(
            (d.name.as_str(), d.source.as_str(), d.decoded),
            ("Transfer", "verified_abi", true)
        );
        assert_eq!(d.params[2].name.as_deref(), Some("value"));
        assert_eq!(d.params[2].value, json!("500"));
    }

    #[test]
    fn an_erc721_shaped_log_picks_the_event_with_that_many_indexed_topics() {
        let e20 = transfer_event([true, true, false]);
        let e721 = transfer_event([true, true, true]);
        let em = Emitter {
            name: None,
            verified: true,
            events: vec![e20.clone(), e721],
        };
        let topics = vec![
            t0(&e20),
            format!("0x{}", word(1)),
            format!("0x{}", word(2)),
            format!("0x{}", word(9)),
        ];
        let d = decode_log(&topics, "0x", Some(&em), None, &mut work()).unwrap();
        assert!(d.decoded);
        assert_eq!(d.params[2].indexed, Some(true));
        assert_eq!(d.params[2].value, json!("9"));
    }

    #[test]
    fn without_the_emitter_the_agreed_layout_then_the_text_signature_decide() {
        let e = transfer_event([true, true, false]);
        let topics = vec![t0(&e), format!("0x{}", word(1)), format!("0x{}", word(2))];
        let data = format!("0x{}", word(5));
        // The agreed layout of the verified ABIs.
        let g = GlobalSig {
            signature: dec::event_signature(&e),
            from_abi: true,
            item: Some(e.clone()),
            layouts: vec![],
        };
        let d = decode_log(&topics, &data, None, Some(&g), &mut work()).unwrap();
        assert_eq!((d.source.as_str(), d.decoded), ("verified_abi", true));
        // A lookup: text only, two topics and a small amount fit three ways, so the name stays raw.
        let g = GlobalSig {
            signature: dec::event_signature(&e),
            from_abi: false,
            item: None,
            layouts: vec![],
        };
        let d = decode_log(&topics, &data, None, Some(&g), &mut work()).unwrap();
        assert_eq!(
            (d.name.as_str(), d.source.as_str(), d.decoded),
            ("Transfer", "lookup", false)
        );
        assert!(d.params.is_empty());
        // An unknown topic0 gives no event at all.
        assert!(decode_log(&topics, &data, None, None, &mut work()).is_none());
    }

    #[test]
    fn differing_verified_layouts_pick_the_one_that_fits_the_topic_count() {
        let erc20 = transfer_event([true, true, false]);
        let erc721 = transfer_event([true, true, true]);
        let g = GlobalSig {
            signature: dec::event_signature(&erc20),
            from_abi: true,
            item: None,
            layouts: vec![erc20.clone(), erc721.clone()],
        };
        // Two indexed topics: the ERC-20 layout, the value from the data.
        let topics = vec![
            t0(&erc20),
            format!("0x{}", word(1)),
            format!("0x{}", word(2)),
        ];
        let d = decode_log(
            &topics,
            &format!("0x{}", word(5)),
            None,
            Some(&g),
            &mut work(),
        )
        .unwrap();
        assert_eq!((d.source.as_str(), d.decoded), ("verified_abi", true));
        assert_eq!(d.params[2].indexed, Some(false));
        assert_eq!(d.params[2].value, json!("5"));
        // Three indexed topics: the ERC-721 layout, the token id indexed.
        let topics = vec![
            t0(&erc20),
            format!("0x{}", word(1)),
            format!("0x{}", word(2)),
            format!("0x{}", word(7)),
        ];
        let d = decode_log(&topics, "0x", None, Some(&g), &mut work()).unwrap();
        assert!(d.decoded);
        assert_eq!(d.params[2].indexed, Some(true));
        assert_eq!(d.params[2].value, json!("7"));
        // No layout fits (one topic): the text signature, as before.
        let d = decode_log(&topics[..1], "0x", None, Some(&g), &mut work()).unwrap();
        assert_eq!(d.source, "verified_abi");
        assert!(!d.decoded);
    }

    #[test]
    fn data_that_does_not_decode_keeps_the_name() {
        let e = transfer_event([true, true, false]);
        let em = Emitter {
            name: None,
            verified: true,
            events: vec![e.clone()],
        };
        let topics = vec![t0(&e), format!("0x{}", word(1)), format!("0x{}", word(2))];
        let d = decode_log(&topics, "0x1234", Some(&em), None, &mut work()).unwrap();
        assert_eq!((d.name.as_str(), d.decoded), ("Transfer", false));
    }

    #[test]
    fn only_the_first_hundred_logs_are_decoded() {
        let e = transfer_event([true, true, false]);
        let log = json!({
            "address": "0xAA00000000000000000000000000000000000001",
            "topics": [t0(&e), format!("0x{}", word(1)), format!("0x{}", word(2))],
            "data": format!("0x{}", word(5)),
        });
        let logs = Value::Array(vec![log; MAX_LOGS_DECODED + 5]);
        let em = Emitter {
            name: Some("T".into()),
            verified: true,
            events: vec![e],
        };
        let emitters =
            HashMap::from([("0xaa00000000000000000000000000000000000001".to_string(), em)]);
        let r = decode_logs("0xh", &logs, &emitters, &HashMap::new());
        assert_eq!(r.logs.len(), MAX_LOGS_DECODED + 5);
        assert!(r.truncated);
        assert!(r.logs[MAX_LOGS_DECODED - 1].event.is_some());
        assert!(
            r.logs[MAX_LOGS_DECODED].event.is_none(),
            "beyond the cap stays raw"
        );
        assert_eq!(r.logs[0].emitter_name.as_deref(), Some("T"));
        assert_eq!(r.logs[0].verified, Some(true));
        assert_eq!(
            r.logs[0].address,
            "0xaa00000000000000000000000000000000000001"
        );
    }

    #[test]
    fn log_data_over_the_input_cap_keeps_the_name_and_is_not_decoded() {
        let e = transfer_event([true, true, false]);
        let em = Emitter {
            name: None,
            verified: true,
            events: vec![e.clone()],
        };
        let topics = [t0(&e), format!("0x{}", word(1)), format!("0x{}", word(2))];
        let big = format!("0x{}", "00".repeat(MAX_INPUT_BYTES + 32));
        let d = decode_log(&topics, &big, Some(&em), None, &mut work()).unwrap();
        assert_eq!((d.name.as_str(), d.decoded), ("Transfer", false));
        // A text-only event over the cap is named from its signature and not decoded either.
        let g = GlobalSig {
            signature: "Transfer(address,address,uint256)".into(),
            from_abi: false,
            item: None,
            layouts: vec![],
        };
        let d = decode_log(&topics, &big, None, Some(&g), &mut work()).unwrap();
        assert_eq!((d.name.as_str(), d.decoded), ("Transfer", false));
    }

    #[test]
    fn an_emitter_that_was_not_looked_up_reports_no_verified_flag() {
        let e = transfer_event([true, true, false]);
        let log = |a: &str| {
            json!({
                "address": a,
                "topics": [t0(&e), format!("0x{}", word(1)), format!("0x{}", word(2))],
                "data": format!("0x{}", word(5)),
            })
        };
        let logs = Value::Array(vec![
            log("0xaa00000000000000000000000000000000000001"),
            log("0xbb00000000000000000000000000000000000002"),
        ]);
        let em = Emitter {
            name: None,
            verified: false,
            events: vec![],
        };
        let emitters =
            HashMap::from([("0xaa00000000000000000000000000000000000001".to_string(), em)]);
        let r = decode_logs("0xh", &logs, &emitters, &HashMap::new());
        assert_eq!(r.logs[0].verified, Some(false));
        assert_eq!(r.logs[1].verified, None);
        let j = serde_json::to_value(&r).unwrap();
        assert_eq!(j["logs"][0]["verified"], json!(false));
        assert!(j["logs"][1].get("verified").is_none());
    }

    fn call(sig: &str, args: &[u8]) -> Vec<u8> {
        let mut v = ethers::utils::keccak256(sig.as_bytes())[..4].to_vec();
        v.extend_from_slice(args);
        v
    }

    fn abi_fn(item: serde_json::Value) -> dec::AbiFn {
        dec::AbiFn::from_item(&item).unwrap()
    }

    fn transfer_fn(to_name: &str) -> dec::AbiFn {
        abi_fn(json!({
            "type": "function", "name": "transfer",
            "inputs": [{"name": to_name, "type": "address"}, {"name": "amount", "type": "uint256"}]
        }))
    }

    #[test]
    fn input_decodes_by_the_verified_abi_then_by_the_stored_signature() {
        let f = transfer_fn("to");
        let mut args = hex::decode(word(9)).unwrap();
        args.extend(hex::decode(word(1000)).unwrap());
        let input = call("transfer(address,uint256)", &args);
        let d = decode_input(
            "0xh",
            &input,
            Some(&f),
            Some("transfer(address,uint256)"),
            false,
        );
        assert_eq!(
            (d.source.as_deref(), d.decoded),
            (Some("verified_abi"), true)
        );
        assert_eq!(d.params[0].name.as_deref(), Some("to"));
        assert_eq!(d.params[1].name.as_deref(), Some("amount"));
        let d = decode_input(
            "0xh",
            &input,
            None,
            Some("transfer(address,uint256)"),
            false,
        );
        assert_eq!(
            (d.source.as_deref(), d.decoded),
            (Some("method_signature"), true)
        );
        assert_eq!(d.params[1].value, json!("1000"));
        assert!(d.params[0].name.is_none());
        // A stored signature that is not this selector's is not used.
        let d = decode_input("0xh", &input, None, Some("approve(address,uint256)"), false);
        assert_eq!(
            (d.decoded, d.reason.as_deref()),
            (false, Some("unknown selector"))
        );
        assert_eq!(d.selector.as_deref(), Some("0xa9059cbb"));
        // A verified function of another selector is not used either.
        let other = abi_fn(json!({"type": "function", "name": "approve",
            "inputs": [{"name": "s", "type": "address"}, {"name": "a", "type": "uint256"}]}));
        let d = decode_input("0xh", &input, Some(&other), None, false);
        assert_eq!(d.reason.as_deref(), Some("unknown selector"));
        // Bad args keep the name.
        let d = decode_input(
            "0xh",
            &call("transfer(address,uint256)", &[1, 2, 3]),
            None,
            Some("transfer(address,uint256)"),
            false,
        );
        assert_eq!((d.name.as_deref(), d.decoded), (Some("transfer"), false));
        assert_eq!(
            decode_input("0xh", &[1, 2], None, None, false)
                .reason
                .as_deref(),
            Some("no input")
        );
    }

    #[test]
    fn a_tuple_parameter_carries_its_component_names() {
        let f = abi_fn(json!({
            "type": "function", "name": "exactInputSingle",
            "inputs": [{"name": "params", "type": "tuple", "components": [
                {"name": "tokenIn", "type": "address"},
                {"name": "fee", "type": "uint24"},
                {"name": "path", "type": "tuple[]", "components": [
                    {"name": "a", "type": "uint256"}, {"name": "", "type": "bool"}]},
            ]}]
        }));
        assert_eq!(
            f.signature(),
            "exactInputSingle((address,uint24,(uint256,bool)[]))"
        );
        // head: offset to the tuple; tuple: address, uint24, offset to the array (dynamic); array: 0 items.
        let mut args = Vec::new();
        for w in [0x20, 7, 3000, 0x60, 0] {
            args.extend(hex::decode(word(w)).unwrap());
        }
        let input = call(&f.signature(), &args);
        let d = decode_input("0xh", &input, Some(&f), None, false);
        assert!(d.decoded, "{d:?}");
        let c = &d.params[0].components;
        assert_eq!(
            c.iter().map(|c| c.name.as_deref()).collect::<Vec<_>>(),
            vec![Some("tokenIn"), Some("fee"), Some("path")]
        );
        assert_eq!(c[2].ty, "(uint256,bool)[]");
        assert_eq!(c[2].components[0].name.as_deref(), Some("a"));
        assert_eq!(c[2].components[1].name, None);
        // Plain parameters carry none, and the field is left out of the JSON.
        let j = serde_json::to_value(decode_input(
            "0xh",
            &call("transfer(address,uint256)", &[0; 64]),
            Some(&transfer_fn("to")),
            None,
            false,
        ))
        .unwrap();
        assert!(j["params"][0].get("components").is_none());
    }

    #[test]
    fn a_seed_or_manual_signature_is_kept_over_a_verified_function_that_spells_the_call_differently(
    ) {
        // The well-known 4-byte collision with transfer(address,uint256).
        let clash = "join_tg_invmru_haha_fd06787(address,bool)";
        let input = call(
            clash,
            &[hex::decode(word(9)).unwrap(), hex::decode(word(1)).unwrap()].concat(),
        );
        assert_eq!(
            ethers::utils::keccak256(clash.as_bytes())[..4],
            ethers::utils::keccak256(b"transfer(address,uint256)")[..4]
        );
        let f = abi_fn(
            json!({"type": "function", "name": "join_tg_invmru_haha_fd06787",
            "inputs": [{"name": "who", "type": "address"}, {"name": "on", "type": "bool"}]}),
        );
        let text = Some("transfer(address,uint256)");
        let d = decode_input("0xh", &input, Some(&f), text, true);
        assert_eq!(
            (d.source.as_deref(), d.name.as_deref()),
            (Some("method_signature"), Some("transfer"))
        );
        // A looked-up (4byte or openchain) signature loses to the verified function.
        let d = decode_input("0xh", &input, Some(&f), text, false);
        assert_eq!(
            (d.source.as_deref(), d.name.as_deref()),
            (Some("verified_abi"), Some("join_tg_invmru_haha_fd06787"))
        );
        // The same spelling keeps the verified function, which adds the names.
        let tf = transfer_fn("to");
        let d = decode_input(
            "0xh",
            &call("transfer(address,uint256)", &[0; 64]),
            Some(&tf),
            text,
            true,
        );
        assert_eq!(d.source.as_deref(), Some("verified_abi"));
    }

    #[test]
    fn the_queue_memory_lets_a_topic_through_once() {
        let t = format!("0xqueue-test-{}", std::process::id());
        assert_eq!(fresh_for_queue(vec![t.clone()]), vec![t.clone()]);
        assert!(fresh_for_queue(vec![t]).is_empty());
        let many: Vec<String> = (0..30)
            .map(|i| format!("0xcap-{}-{i}", std::process::id()))
            .collect();
        assert_eq!(fresh_for_queue(many).len(), MAX_QUEUED);
    }
}

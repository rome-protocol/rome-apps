//! A bounded, cached `eth_getCode` read for the address detail (`GET /addresses/:address`).
//!
//! Via stores no row for a contract that another contract created: its creation tx has no
//! `contractAddress`, and the label worker only walks top-level `to` addresses. So an EIP-1167
//! minimal proxy ("clone") made inside a factory call, and only ever read by `staticcall`, is
//! reported as a wallet. This module asks the node for the code instead, on demand.
//!
//! Two switches read it, both default off: `[features] address_code_probe` (the code makes the
//! address a contract) and `[features] minimal_proxy_detect` (an exact 45-byte EIP-1167 code adds
//! `proxy: {kind: "eip1167", implementation}` to the answer). With both off no call is made.
//!
//! The probe never fails a request: a malformed address, a saturated cap, a timeout or any error
//! gives `None` and the answer is what it was without the switch. Nothing is written to Postgres.
//! The verdict (never the code) is cached in Redis when there is one.

use std::time::Duration;

use crate::api::address_kind::intrinsic_kind_addresses;
use crate::state::AppState;

/// Concurrent `eth_getCode` reads the API allows itself (one permit per read in flight).
pub const CODE_PROBE_MAX_IN_FLIGHT: usize = 8;
/// Timeout of one `eth_getCode` read.
pub const CODE_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
/// Cache time of "this address has code" (code rarely goes away).
pub const CODE_PRESENT_TTL_SECS: u64 = 24 * 60 * 60;
/// Cache time of "no code here", short so a fresh deploy shows quickly.
pub const CODE_EMPTY_TTL_SECS: u64 = 60;

/// What the node says is at an address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodeProbe {
    /// No code (`0x`).
    None,
    /// Code that is not a minimal proxy.
    Code,
    /// Exactly the 45-byte EIP-1167 code; the implementation address, lowercase `0x`.
    Eip1167(String),
}

impl CodeProbe {
    /// True when there is code of any kind.
    pub fn has_code(&self) -> bool {
        !matches!(self, CodeProbe::None)
    }

    /// The cached form: `none`, `code` or `1167:0x<impl>`. Never the code itself.
    pub fn encode(&self) -> String {
        match self {
            CodeProbe::None => "none".to_string(),
            CodeProbe::Code => "code".to_string(),
            CodeProbe::Eip1167(imp) => format!("1167:{imp}"),
        }
    }

    /// Inverse of [`encode`](Self::encode); `None` for anything it did not write.
    pub fn decode(s: &str) -> Option<CodeProbe> {
        match s {
            "none" => Some(CodeProbe::None),
            "code" => Some(CodeProbe::Code),
            other => {
                let imp = other.strip_prefix("1167:")?;
                if is_address(imp) {
                    Some(CodeProbe::Eip1167(imp.to_string()))
                } else {
                    None
                }
            }
        }
    }

    /// How long the verdict may be cached.
    pub fn ttl_secs(&self) -> u64 {
        match self {
            CodeProbe::None => CODE_EMPTY_TTL_SECS,
            _ => CODE_PRESENT_TTL_SECS,
        }
    }
}

/// `0x` plus 40 lowercase hex characters.
fn is_address(s: &str) -> bool {
    s.len() == 42
        && s.starts_with("0x")
        && s[2..]
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

const EIP1167_PREFIX: [u8; 10] = [0x36, 0x3d, 0x3d, 0x37, 0x3d, 0x3d, 0x3d, 0x36, 0x3d, 0x73];
const EIP1167_SUFFIX: [u8; 15] = [
    0x5a, 0xf4, 0x3d, 0x82, 0x80, 0x3e, 0x90, 0x3d, 0x91, 0x60, 0x2b, 0x57, 0xfd, 0x5b, 0xf3,
];

/// The implementation of an EIP-1167 minimal proxy, from the hex code `eth_getCode` returned.
///
/// Exactly 45 bytes: `363d3d373d3d3d363d73` + 20-byte implementation + `5af43d82803e903d91602b57fd5bf3`,
/// with a non-zero implementation. Anything else is `None`. Case-insensitive; the `0x` prefix is
/// optional.
pub fn parse_eip1167(code_hex: &str) -> Option<String> {
    let hex_part = code_hex
        .strip_prefix("0x")
        .or_else(|| code_hex.strip_prefix("0X"))
        .unwrap_or(code_hex);
    if hex_part.len() != 90 {
        return None;
    }
    let bytes = hex::decode(hex_part).ok()?;
    if bytes.len() != 45 || bytes[..10] != EIP1167_PREFIX || bytes[30..] != EIP1167_SUFFIX {
        return None;
    }
    let imp = &bytes[10..30];
    if imp.iter().all(|b| *b == 0) {
        return None;
    }
    Some(format!("0x{}", hex::encode(imp)))
}

/// The verdict for the hex code `eth_getCode` returned; `None` when it is not hex.
pub fn classify_code(code_hex: &str) -> Option<CodeProbe> {
    let body = code_hex
        .strip_prefix("0x")
        .or_else(|| code_hex.strip_prefix("0X"))?;
    if !body.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    if body.is_empty() {
        return Some(CodeProbe::None);
    }
    Some(match parse_eip1167(code_hex) {
        Some(imp) => CodeProbe::Eip1167(imp),
        None => CodeProbe::Code,
    })
}

/// Whether the detail endpoint should ask the node for this address.
///
/// Only with a switch on, only for a well-formed address (`0x` + 40 hex: no junk path becomes an
/// RPC call or a Redis key), and not for what the database already answers: a known EOA
/// (`has_code = false`), the burn address and the precompiles. With `minimal_proxy_detect` on an
/// address already known to be a contract is still read, for the pattern.
pub fn wants_probe(
    state: &AppState,
    addr: &str,
    is_contract: bool,
    has_code: Option<bool>,
) -> bool {
    let f = &state.features;
    if !f.address_code_probe && !f.minimal_proxy_detect {
        return false;
    }
    if !crate::api::addresses::is_cacheable_address(addr) {
        return false;
    }
    if has_code == Some(false) {
        return false;
    }
    if intrinsic_kind_addresses().iter().any(|a| a == addr) {
        return false;
    }
    // Already a contract: only the proxy pattern is left to learn.
    if is_contract && !f.minimal_proxy_detect {
        return false;
    }
    true
}

fn cache_key(chain_id: i64, addr: &str) -> String {
    format!("rome_via:code:{chain_id}:{addr}")
}

/// The code verdict of `addr` (lowercase, well-formed): from Redis, else one `eth_getCode`
/// through the proxy URL, capped, with a 3 s timeout. `None` on any problem (never cached).
pub async fn probe_code(state: &AppState, addr: &str) -> Option<CodeProbe> {
    let key = cache_key(state.chain_id, addr);
    if let Some(mut redis) = state.redis.clone() {
        let cached: Result<Option<String>, _> = redis::AsyncCommands::get(&mut redis, &key).await;
        if let Ok(Some(v)) = cached {
            if let Some(p) = CodeProbe::decode(&v) {
                return Some(p);
            }
        }
    }
    let _permit = match state.code_probe_permits.clone().try_acquire_owned() {
        Ok(p) => p,
        Err(_) => {
            tracing::debug!(address = addr, "code probe skipped: too many in flight");
            return None;
        }
    };
    let verdict = read_code(state, addr).await?;
    if let Some(mut redis) = state.redis.clone() {
        let _: Result<String, _> =
            redis::AsyncCommands::set_ex(&mut redis, &key, verdict.encode(), verdict.ttl_secs())
                .await;
    }
    Some(verdict)
}

/// One `eth_getCode(addr, "latest")` through `proxy_url`.
async fn read_code(state: &AppState, addr: &str) -> Option<CodeProbe> {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "eth_getCode",
        "params": [addr, "latest"]
    });
    let resp = state
        .http
        .post(&state.proxy_url)
        .timeout(CODE_PROBE_TIMEOUT)
        .json(&body)
        .send()
        .await
        .map_err(|e| tracing::debug!(address = addr, error = %e, "eth_getCode failed; not probed"))
        .ok()?;
    let json: serde_json::Value = resp.json().await.ok()?;
    if json.get("error").is_some() {
        return None;
    }
    classify_code(json.get("result")?.as_str()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    // The real Atlas clone 0xbf48...6774 on Hadrian (200010): impl AtlasFeedAdapter 0x0b97...5585.
    const ATLAS_CLONE_CODE: &str =
        "0x363d3d373d3d3d363d730b97657ddb31c6e0bc21d826e85a8b7663ef55855af43d82803e903d91602b57fd5bf3";
    const ATLAS_IMPL: &str = "0x0b97657ddb31c6e0bc21d826e85a8b7663ef5585";

    #[test]
    fn parses_the_real_atlas_clone() {
        assert_eq!(parse_eip1167(ATLAS_CLONE_CODE).as_deref(), Some(ATLAS_IMPL));
        assert_eq!(
            classify_code(ATLAS_CLONE_CODE),
            Some(CodeProbe::Eip1167(ATLAS_IMPL.to_string()))
        );
    }

    #[test]
    fn parses_without_prefix_and_in_any_case() {
        let upper = ATLAS_CLONE_CODE.to_uppercase().replace("0X", "0x");
        assert_eq!(parse_eip1167(&upper).as_deref(), Some(ATLAS_IMPL));
        assert_eq!(
            parse_eip1167(&ATLAS_CLONE_CODE[2..]).as_deref(),
            Some(ATLAS_IMPL)
        );
    }

    #[test]
    fn a_non_clone_of_45_bytes_is_not_a_clone() {
        // Same length, wrong prefix (first byte changed).
        let wrong_prefix = ATLAS_CLONE_CODE.replacen("0x36", "0x37", 1);
        assert_eq!(wrong_prefix.len(), ATLAS_CLONE_CODE.len());
        assert_eq!(parse_eip1167(&wrong_prefix), None);
        assert_eq!(classify_code(&wrong_prefix), Some(CodeProbe::Code));
        // Same length, wrong suffix (last byte changed).
        let wrong_suffix = format!("{}f4", &ATLAS_CLONE_CODE[..ATLAS_CLONE_CODE.len() - 2]);
        assert_eq!(parse_eip1167(&wrong_suffix), None);
        // 45 bytes of arbitrary code.
        let arbitrary = format!("0x{}", "60".repeat(45));
        assert_eq!(parse_eip1167(&arbitrary), None);
        assert_eq!(classify_code(&arbitrary), Some(CodeProbe::Code));
    }

    #[test]
    fn a_44_or_46_byte_code_is_not_a_clone() {
        let short = &ATLAS_CLONE_CODE[..ATLAS_CLONE_CODE.len() - 2];
        assert_eq!(parse_eip1167(short), None);
        let long = format!("{ATLAS_CLONE_CODE}00");
        assert_eq!(parse_eip1167(&long), None);
    }

    #[test]
    fn a_zero_implementation_is_not_a_clone() {
        let zero = format!(
            "0x363d3d373d3d3d363d73{}5af43d82803e903d91602b57fd5bf3",
            "00".repeat(20)
        );
        assert_eq!(parse_eip1167(&zero), None);
        assert_eq!(classify_code(&zero), Some(CodeProbe::Code));
    }

    #[test]
    fn empty_and_malformed_code() {
        assert_eq!(parse_eip1167("0x"), None);
        assert_eq!(parse_eip1167(""), None);
        assert_eq!(classify_code("0x"), Some(CodeProbe::None));
        assert_eq!(classify_code("0x60806040"), Some(CodeProbe::Code));
        assert_eq!(classify_code("nothex"), None);
        assert_eq!(classify_code("0xzz"), None);
    }

    #[test]
    fn verdict_round_trips_and_never_holds_the_code() {
        for p in [
            CodeProbe::None,
            CodeProbe::Code,
            CodeProbe::Eip1167(ATLAS_IMPL.to_string()),
        ] {
            assert_eq!(CodeProbe::decode(&p.encode()), Some(p.clone()));
        }
        assert_eq!(
            CodeProbe::Eip1167(ATLAS_IMPL.to_string()).encode(),
            format!("1167:{ATLAS_IMPL}")
        );
        assert_eq!(CodeProbe::decode("1167:0xnothex"), None);
        assert_eq!(
            CodeProbe::decode("1167:0xABCDEFABCDEFABCDEFABCDEFABCDEFABCDEFABCD"),
            None,
            "stored lowercase only"
        );
        assert_eq!(CodeProbe::decode("garbage"), None);
    }

    #[test]
    fn ttl_is_short_for_empty_and_long_for_code() {
        assert_eq!(CodeProbe::None.ttl_secs(), 60);
        assert_eq!(CodeProbe::Code.ttl_secs(), 86_400);
        assert_eq!(
            CodeProbe::Eip1167(ATLAS_IMPL.to_string()).ttl_secs(),
            86_400
        );
    }

    // ---- probe against an in-process JSON-RPC node ------------------------------------------

    use crate::config::Features;
    use axum::{routing::post, Json, Router};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    const ADDR: &str = "0xbf48000000000000000000000000000000006774";

    #[derive(Clone)]
    enum Mode {
        Result(String),
        RpcError,
        NotJson,
        Slow,
    }

    /// A node that answers every `eth_getCode` the same way and counts the calls.
    async fn mock_node(mode: Mode) -> (String, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let c = calls.clone();
        let app = Router::new().route(
            "/",
            post(move |Json(req): Json<serde_json::Value>| {
                let mode = mode.clone();
                let c = c.clone();
                async move {
                    assert_eq!(req["method"], "eth_getCode");
                    assert_eq!(req["params"][1], "latest");
                    c.fetch_add(1, Ordering::SeqCst);
                    match mode {
                        Mode::Result(code) => {
                            (axum::http::StatusCode::OK, Json(serde_json::json!({"jsonrpc":"2.0","id":1,"result":code})))
                        }
                        Mode::RpcError => (
                            axum::http::StatusCode::OK,
                            Json(serde_json::json!({"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"boom"}})),
                        )
                            ,
                        Mode::NotJson => (axum::http::StatusCode::OK, Json(serde_json::json!("x"))),
                        Mode::Slow => {
                            tokio::time::sleep(Duration::from_secs(CODE_PROBE_TIMEOUT.as_secs() + 2)).await;
                            (axum::http::StatusCode::OK, Json(serde_json::json!({"result":"0x6000"})))
                        }
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
        (url, calls)
    }

    fn state(url: &str, features: Features) -> AppState {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://nobody@127.0.0.1:1/none")
            .unwrap();
        let mut st = AppState::new(
            pool,
            200010,
            vec![0u8; 32],
            url.to_string(),
            None,
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
        )
        .with_features(features);
        st.proxy_url = url.to_string();
        st
    }

    fn on() -> Features {
        Features {
            address_code_probe: true,
            minimal_proxy_detect: true,
            ..Features::default()
        }
    }

    #[tokio::test]
    async fn a_clone_is_recognised_with_its_implementation() {
        let (url, calls) = mock_node(Mode::Result(ATLAS_CLONE_CODE.to_string())).await;
        let st = state(&url, on());
        assert_eq!(
            probe_code(&st, ADDR).await,
            Some(CodeProbe::Eip1167(ATLAS_IMPL.to_string()))
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn an_internally_created_contract_with_ordinary_code_is_a_contract() {
        let (url, _) = mock_node(Mode::Result(format!("0x{}", "60".repeat(45)))).await;
        let st = state(&url, on());
        assert_eq!(probe_code(&st, ADDR).await, Some(CodeProbe::Code));
    }

    #[tokio::test]
    async fn empty_code_is_none() {
        let (url, _) = mock_node(Mode::Result("0x".to_string())).await;
        let st = state(&url, on());
        assert_eq!(probe_code(&st, ADDR).await, Some(CodeProbe::None));
    }

    #[tokio::test]
    async fn an_rpc_error_or_garbage_fails_open() {
        for mode in [
            Mode::RpcError,
            Mode::NotJson,
            Mode::Result("nothex".to_string()),
        ] {
            let (url, calls) = mock_node(mode).await;
            let st = state(&url, on());
            assert_eq!(probe_code(&st, ADDR).await, None);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
        // Node down: connection refused.
        let st = state("http://127.0.0.1:1", on());
        assert_eq!(probe_code(&st, ADDR).await, None);
    }

    #[tokio::test]
    async fn a_slow_node_times_out_and_fails_open() {
        let (url, _) = mock_node(Mode::Slow).await;
        let st = state(&url, on());
        let started = std::time::Instant::now();
        assert_eq!(probe_code(&st, ADDR).await, None);
        assert!(started.elapsed() < CODE_PROBE_TIMEOUT + Duration::from_secs(1));
    }

    #[tokio::test]
    async fn a_saturated_cap_skips_the_call() {
        let (url, calls) = mock_node(Mode::Result(ATLAS_CLONE_CODE.to_string())).await;
        let st = state(&url, on());
        let held: Vec<_> = (0..CODE_PROBE_MAX_IN_FLIGHT)
            .map(|_| {
                st.code_probe_permits
                    .clone()
                    .try_acquire_owned()
                    .expect("free permit")
            })
            .collect();
        assert_eq!(probe_code(&st, ADDR).await, None);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "no call when no permit is free"
        );
        drop(held);
        assert!(probe_code(&st, ADDR).await.is_some(), "permits come back");
    }

    #[tokio::test]
    async fn the_permit_is_released_after_a_read() {
        let (url, _) = mock_node(Mode::Result("0x".to_string())).await;
        let st = state(&url, on());
        for _ in 0..(CODE_PROBE_MAX_IN_FLIGHT * 3) {
            assert!(probe_code(&st, ADDR).await.is_some());
        }
        assert_eq!(
            st.code_probe_permits.available_permits(),
            CODE_PROBE_MAX_IN_FLIGHT
        );
    }

    #[tokio::test]
    async fn wants_probe_follows_the_switches_and_what_the_database_knows() {
        let off = state("http://127.0.0.1:1", Features::default());
        assert!(!wants_probe(&off, ADDR, false, None), "both off: never");
        assert!(!wants_probe(&off, ADDR, true, None));

        let only_code = state(
            "http://127.0.0.1:1",
            Features {
                address_code_probe: true,
                ..Features::default()
            },
        );
        assert!(wants_probe(&only_code, ADDR, false, None));
        assert!(wants_probe(&only_code, ADDR, false, Some(true)));
        assert!(
            !wants_probe(&only_code, ADDR, false, Some(false)),
            "known EOA"
        );
        assert!(
            !wants_probe(&only_code, ADDR, true, Some(true)),
            "already a contract, no pattern wanted"
        );

        let only_proxy = state(
            "http://127.0.0.1:1",
            Features {
                minimal_proxy_detect: true,
                ..Features::default()
            },
        );
        assert!(
            wants_probe(&only_proxy, ADDR, true, Some(true)),
            "a known contract is read for the pattern"
        );
        assert!(!wants_probe(&only_proxy, ADDR, true, Some(false)));

        let both = state("http://127.0.0.1:1", on());
        // Malformed paths never become a call or a Redis key.
        for bad in [
            "0x12",
            "hello",
            "0xzz00000000000000000000000000000000006774",
            "",
        ] {
            assert!(!wants_probe(&both, bad, false, None), "{bad}");
        }
        // Burn, Rome precompiles, Ethereum precompiles.
        for a in intrinsic_kind_addresses() {
            assert!(!wants_probe(&both, &a, false, None), "{a}");
        }
    }

    // ---- Redis (skips when ROME_TEST_REDIS_URL is not set) -----------------------------------

    async fn redis_conn() -> Option<redis::aio::ConnectionManager> {
        let url = std::env::var("ROME_TEST_REDIS_URL").ok()?;
        let client = redis::Client::open(url).ok()?;
        redis::aio::ConnectionManager::new(client).await.ok()
    }

    #[tokio::test]
    async fn redis_miss_then_hit_with_the_right_ttls() {
        let Some(conn) = redis_conn().await else {
            eprintln!("SKIP: ROME_TEST_REDIS_URL not set");
            return;
        };
        for (code, ttl) in [
            (ATLAS_CLONE_CODE.to_string(), CODE_PRESENT_TTL_SECS),
            ("0x6080".to_string(), CODE_PRESENT_TTL_SECS),
            ("0x".to_string(), CODE_EMPTY_TTL_SECS),
        ] {
            let (url, calls) = mock_node(Mode::Result(code.clone())).await;
            let mut st = state(&url, on());
            st.chain_id = 990_000 + (ttl as i64 % 1000) + code.len() as i64;
            st.redis = Some(conn.clone());
            let key = cache_key(st.chain_id, ADDR);
            let mut r = conn.clone();
            let _: () = redis::AsyncCommands::del(&mut r, &key).await.unwrap();

            let first = probe_code(&st, ADDR).await.unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 1, "miss reads the node");
            let stored: String = redis::AsyncCommands::get(&mut r, &key).await.unwrap();
            assert_eq!(
                stored,
                first.encode(),
                "the verdict is stored, never the code"
            );
            assert!(!stored.contains("363d3d37"));
            let left: i64 = redis::cmd("TTL")
                .arg(&key)
                .query_async(&mut r)
                .await
                .unwrap();
            assert!(left > 0 && left <= ttl as i64, "ttl {left} vs {ttl}");
            assert!(left > ttl as i64 - 5, "ttl {left} close to {ttl}");

            assert_eq!(probe_code(&st, ADDR).await.unwrap(), first);
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "hit does not read the node"
            );
            let _: () = redis::AsyncCommands::del(&mut r, &key).await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_failed_read_is_not_cached() {
        let Some(conn) = redis_conn().await else {
            eprintln!("SKIP: ROME_TEST_REDIS_URL not set");
            return;
        };
        let (url, calls) = mock_node(Mode::RpcError).await;
        let mut st = state(&url, on());
        st.chain_id = 989_999;
        st.redis = Some(conn.clone());
        let key = cache_key(st.chain_id, ADDR);
        let mut r = conn.clone();
        let _: () = redis::AsyncCommands::del(&mut r, &key).await.unwrap();
        assert_eq!(probe_code(&st, ADDR).await, None);
        assert_eq!(probe_code(&st, ADDR).await, None);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let stored: Option<String> = redis::AsyncCommands::get(&mut r, &key).await.unwrap();
        assert_eq!(stored, None);
    }
}

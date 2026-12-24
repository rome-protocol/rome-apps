// The three Via naming rules against recorded data, with no database: proxy
// resolution (a lending app's LenderV2 and Compound's Comet proxy on Hadrian 200010,
// read from recorded RPC answers), the Arena gallery (two synthetic pages in the
// shape it publishes) and tokens that keep their symbol over SPL_ERC20_cached.
//
// A local axum server stands in for the RPC, Sourcify and Arena; nothing leaves
// the machine.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use rome_via_enrich::workers::arena_apps::{fetch_gallery, parse_page, MAX_PAGES};
use rome_via_enrich::workers::metadata::eth_call_string_public;
use rome_via_enrich::workers::proxy_names::{
    implementation_name, proxy_label, read_proxy, ImplName, ProxyRead, SLOT_BEACON,
    SLOT_IMPLEMENTATION,
};
use rome_via_enrich::workers::verified_labels::own_label_over_verified;
use serde_json::{json, Value};

const LENDER_V2: &str = "0x6861f568a7974860b6c90e76d16656e6fbbb8f14";
const LENDER_V2_IMPL: &str = "0x56cc14735053405d202b8f9b2ff321cdd4119e14";
const COMET_PROXY: &str = "0xfc322489d4089adcc79074c8058fd257c63622d8";
const COMET_IMPL: &str = "0xfa2f8dbf0d9ad99f11b900cb469b7867d9284364";
const WRAPPER: &str = "0xd4cc34b67c805d472b5a709a22a1037f6b16ef28";
const CHAIN_ID: i64 = 200010;

fn fixture(name: &str) -> Value {
    let path = format!("{}/tests/fixtures/via_names/{name}", env!("CARGO_MANIFEST_DIR"));
    serde_json::from_str(&std::fs::read_to_string(path).expect("fixture")).expect("fixture json")
}

/// JSON-RPC answers keyed by the exact `(method, params)` that was recorded.
#[derive(Clone)]
struct Rpc(Arc<Vec<Value>>);

async fn rpc_handler(State(rpc): State<Rpc>, Json(req): Json<Value>) -> Json<Value> {
    let hit = rpc
        .0
        .iter()
        .find(|e| e["method"] == req["method"] && e["params"] == req["params"]);
    Json(match hit {
        Some(e) if e.get("error").is_some() => json!({"jsonrpc":"2.0","id":1,"error":e["error"]}),
        Some(e) => json!({"jsonrpc":"2.0","id":1,"result":e["result"]}),
        None => json!({"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"not recorded"}}),
    })
}

/// Sourcify: `verified` maps an address to its compilation name; anything else is a 404.
async fn sourcify_handler(
    State(verified): State<Arc<HashMap<String, String>>>,
    Path((_chain, addr)): Path<(String, String)>,
) -> (StatusCode, Json<Value>) {
    match verified.get(&addr.to_lowercase()) {
        Some(name) => (
            StatusCode::OK,
            Json(json!({"match":"exact_match","compilation":{"name":name}})),
        ),
        None => (StatusCode::NOT_FOUND, Json(json!({"error":"not found"}))),
    }
}

async fn serve(app: Router) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

/// An RPC (recorded entries + `extra`) and a Sourcify that has verified `verified`.
async fn stack(extra: Vec<Value>, verified: &[(&str, &str)]) -> (String, String) {
    let mut entries = fixture("hadrian_rpc.json")["entries"].as_array().unwrap().clone();
    entries.extend(extra);
    let rpc = serve(
        Router::new().route("/", post(rpc_handler)).with_state(Rpc(Arc::new(entries))),
    )
    .await;
    let map: HashMap<String, String> =
        verified.iter().map(|(a, n)| (a.to_string(), n.to_string())).collect();
    let sourcify = serve(
        Router::new()
            .route("/v2/contract/:chain/:addr", get(sourcify_handler))
            .with_state(Arc::new(map)),
    )
    .await;
    (format!("http://{rpc}"), format!("http://{sourcify}"))
}

fn client() -> reqwest::Client {
    reqwest::Client::new()
}

// ── proxy resolution ────────────────────────────────────────────────────

#[tokio::test]
async fn lender_v2_is_a_proxy_of_the_recorded_implementation() {
    let (rpc, _) = stack(vec![], &[]).await;
    assert_eq!(
        read_proxy(&client(), &rpc, LENDER_V2).await,
        ProxyRead::Proxy(LENDER_V2_IMPL.to_string())
    );
}

/// Lender has not verified on Rome's Sourcify (all 404), and LenderV2's implementation has no
/// `name()`: nothing to name the proxy after yet, so it stays unnamed and is re-read in 24 h.
#[tokio::test]
async fn an_unverified_unnamed_implementation_names_nothing() {
    let (rpc, sourcify) = stack(vec![], &[]).await;
    assert_eq!(
        implementation_name(&client(), &rpc, Some(&sourcify), CHAIN_ID, LENDER_V2_IMPL).await,
        ImplName::Unnamed
    );
}

/// Once Lender verifies the implementation, LenderV2 is named after it. (The verified body is
/// the documented Sourcify shape.)
#[tokio::test]
async fn a_verified_implementation_names_the_proxy_after_itself() {
    let (rpc, sourcify) = stack(vec![], &[(LENDER_V2_IMPL, "LenderV2")]).await;
    match implementation_name(&client(), &rpc, Some(&sourcify), CHAIN_ID, LENDER_V2_IMPL).await {
        ImplName::Name(n) => assert_eq!(proxy_label(&n), "LenderV2 (proxy)"),
        other => panic!("{other:?}"),
    }
}

/// Compound's Comet proxy: the implementation is unverified but has an on-chain name, which names it
/// (the proxy itself is excluded from the worker by its own `name()`; the read still resolves).
#[tokio::test]
async fn comet_proxy_resolves_to_an_implementation_named_on_chain() {
    let (rpc, sourcify) = stack(vec![], &[]).await;
    assert_eq!(
        read_proxy(&client(), &rpc, COMET_PROXY).await,
        ProxyRead::Proxy(COMET_IMPL.to_string())
    );
    assert_eq!(
        implementation_name(&client(), &rpc, Some(&sourcify), CHAIN_ID, COMET_IMPL).await,
        ImplName::Name("cwUSDC-canonical".to_string())
    );
}

/// Without a Sourcify URL the implementation is still named from the chain.
#[tokio::test]
async fn no_verifier_falls_back_to_the_on_chain_name() {
    let (rpc, _) = stack(vec![], &[]).await;
    assert_eq!(
        implementation_name(&client(), &rpc, None, CHAIN_ID, COMET_IMPL).await,
        ImplName::Name("cwUSDC-canonical".to_string())
    );
}

#[tokio::test]
async fn a_contract_with_empty_slots_is_not_a_proxy() {
    let (rpc, _) = stack(vec![], &[]).await;
    assert_eq!(read_proxy(&client(), &rpc, WRAPPER).await, ProxyRead::NotProxy);
    assert_eq!(read_proxy(&client(), &rpc, LENDER_V2_IMPL).await, ProxyRead::NotProxy);
}

#[tokio::test]
async fn an_rpc_that_is_down_is_transient_not_a_verdict() {
    // Nothing listens on port 9 of loopback.
    assert_eq!(
        read_proxy(&client(), "http://127.0.0.1:9", LENDER_V2).await,
        ProxyRead::Transient
    );
}

/// An RPC error on the slot read (as opposed to a zero word) is not "not a proxy".
#[tokio::test]
async fn an_rpc_error_on_the_slot_is_transient() {
    let (rpc, _) = stack(vec![], &[]).await;
    assert_eq!(
        read_proxy(&client(), &rpc, "0x0000000000000000000000000000000000000001").await,
        ProxyRead::Transient
    );
}

/// A beacon proxy: empty implementation slot, a beacon in the beacon slot, and the beacon's
/// `implementation()`.
#[tokio::test]
async fn a_beacon_proxy_resolves_through_its_beacon() {
    let proxy = "0x00000000000000000000000000000000000000b1";
    let beacon = "0x00000000000000000000000000000000000000b2";
    let implementation = "0x00000000000000000000000000000000000000b3";
    let zero = format!("0x{}", "0".repeat(64));
    let word = |a: &str| format!("0x{:0>64}", a.trim_start_matches("0x"));
    let extra = vec![
        json!({"method":"eth_getStorageAt","params":[proxy, SLOT_IMPLEMENTATION, "latest"],"result": zero}),
        json!({"method":"eth_getStorageAt","params":[proxy, SLOT_BEACON, "latest"],"result": word(beacon)}),
        json!({"method":"eth_call","params":[{"to": beacon, "data": "0x5c60da1b"}, "latest"],"result": word(implementation)}),
    ];
    let (rpc, _) = stack(extra, &[]).await;
    assert_eq!(
        read_proxy(&client(), &rpc, proxy).await,
        ProxyRead::Proxy(implementation.to_string())
    );
}

// ── token symbol over a generic verified name ───────────────────────────

/// SPL_ERC20_cached is what Sourcify says for every Rome wrapper; the wrapper's own name and symbol
/// (read from the recorded chain answers) win, and the verified name moves to the detail.
#[tokio::test]
async fn a_wrapper_keeps_its_symbol_over_spl_erc20_cached() {
    let (rpc, _) = stack(vec![], &[]).await;
    let name = eth_call_string_public(&client(), &rpc, WRAPPER, "0x06fdde03").await;
    let symbol = eth_call_string_public(&client(), &rpc, WRAPPER, "0x95d89b41").await;
    assert_eq!(name.as_deref(), Some("Rome Wrapped USDC"));
    assert_eq!(symbol.as_deref(), Some("wUSDC"));
    assert_eq!(
        own_label_over_verified("SPL_ERC20_cached", name.as_deref(), symbol.as_deref()),
        Some(("wUSDC".to_string(), "SPL_ERC20_cached".to_string()))
    );
}

/// The Comet proxy's verified name is the proxy contract's own; it has a symbol, so the token rule
/// gives it its own label.
#[tokio::test]
async fn compound_proxy_keeps_its_symbol_over_transparent_upgradeable_proxy() {
    let (rpc, _) = stack(vec![], &[]).await;
    let name = eth_call_string_public(&client(), &rpc, COMET_PROXY, "0x06fdde03").await;
    let symbol = eth_call_string_public(&client(), &rpc, COMET_PROXY, "0x95d89b41").await;
    assert_eq!(
        own_label_over_verified("TransparentUpgradeableProxy", name.as_deref(), symbol.as_deref()),
        Some(("cwUSDC-canonical".to_string(), "TransparentUpgradeableProxy".to_string()))
    );
}

/// LenderV2 reverts `name()` and `symbol()`: not a token, a verified name stays.
#[tokio::test]
async fn a_contract_without_symbol_keeps_its_verified_name() {
    let (rpc, _) = stack(vec![], &[]).await;
    let name = eth_call_string_public(&client(), &rpc, LENDER_V2, "0x06fdde03").await;
    let symbol = eth_call_string_public(&client(), &rpc, LENDER_V2, "0x95d89b41").await;
    assert_eq!(own_label_over_verified("LenderV2", name.as_deref(), symbol.as_deref()), None);
}

// ── Arena gallery ───────────────────────────────────────────────────────

fn hadrian_names(pages: &[&str]) -> Vec<(String, String)> {
    let mut all = Vec::new();
    for p in pages {
        all.extend(parse_page(&fixture(p), "hadrian").expect("a gallery page").0);
    }
    all
}

#[test]
fn the_recorded_gallery_names_the_visible_deployer_proven_hadrian_contracts() {
    let named = hadrian_names(&["arena_apps_page1.json", "arena_apps_page2.json"]);
    let get = |addr: &str| named.iter().find(|(a, _)| a == addr).map(|(_, n)| n.as_str());
    // Lender linked one contract; the gallery shows its app name for it.
    assert_eq!(get("0x000000000000000000000000000000000000a01c"), Some("Lender"));
    assert_eq!(get("0x000000000000000000000000000000000000a002"), Some("Ticketing"));
    assert_eq!(get("0x000000000000000000000000000000000000a003"), Some("Vault App"));
    assert_eq!(get("0x000000000000000000000000000000000000a019"), Some("Yield App"));
    // Payment App's website review is pending: not named.
    assert_eq!(get("0x000000000000000000000000000000000000a001"), None);
    // 15 apps linked a contract on hadrian, minus Payment App's; the Solana program is not an address.
    assert_eq!(named.len(), 15);
    assert!(named.iter().all(|(a, _)| a.len() == 42 && a.starts_with("0x")));
}

#[test]
fn another_chain_slug_names_nothing_of_hadrian() {
    for p in ["arena_apps_page1.json", "arena_apps_page2.json"] {
        let (pairs, ..) = parse_page(&fixture(p), "rubicon").unwrap();
        assert!(pairs.is_empty());
    }
}

#[derive(Clone)]
struct Arena {
    pages: Arc<Vec<Value>>,
    hits: Arc<std::sync::atomic::AtomicUsize>,
}

async fn arena_handler(
    State(a): State<Arena>,
    Query(q): Query<HashMap<String, String>>,
) -> (StatusCode, Json<Value>) {
    a.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let page: usize = q.get("page").and_then(|p| p.parse().ok()).unwrap_or(1);
    match a.pages.get(page - 1) {
        Some(p) => (StatusCode::OK, Json(p.clone())),
        None => (StatusCode::NOT_FOUND, Json(json!({}))),
    }
}

/// One pass over the recorded gallery is two requests, the pages in order, and is complete.
#[tokio::test]
async fn a_pass_reads_two_pages_for_the_recorded_gallery() {
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let arena = Arena {
        pages: Arc::new(vec![fixture("arena_apps_page1.json"), fixture("arena_apps_page2.json")]),
        hits: hits.clone(),
    };
    let addr = serve(Router::new().route("/apps", get(arena_handler)).with_state(arena)).await;
    let g = fetch_gallery(&client(), &format!("http://{addr}/apps"), "hadrian").await.unwrap();
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert!(g.complete);
    assert_eq!(g.names.len(), 15);
    assert_eq!(
        g.names.get("0x000000000000000000000000000000000000a01c").map(String::as_str),
        Some("Lender")
    );
}

/// A gallery that never ends is cut at MAX_PAGES and is not complete (so nothing is cleared).
#[tokio::test]
async fn an_endless_gallery_is_cut_and_incomplete() {
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let page1 = fixture("arena_apps_page1.json");
    let arena = Arena {
        pages: Arc::new(vec![page1; MAX_PAGES as usize + 5]),
        hits: hits.clone(),
    };
    let addr = serve(Router::new().route("/apps", get(arena_handler)).with_state(arena)).await;
    let g = fetch_gallery(&client(), &format!("http://{addr}/apps"), "hadrian").await.unwrap();
    assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), MAX_PAGES as usize);
    assert!(!g.complete);
}

/// A failed page fails the pass: no partial gallery is returned.
#[tokio::test]
async fn a_failed_page_fails_the_pass() {
    let arena = Arena {
        // page 1 says has_more, page 2 does not exist (404)
        pages: Arc::new(vec![fixture("arena_apps_page1.json")]),
        hits: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let addr = serve(Router::new().route("/apps", get(arena_handler)).with_state(arena)).await;
    assert!(fetch_gallery(&client(), &format!("http://{addr}/apps"), "hadrian").await.is_err());
    assert!(fetch_gallery(&client(), "http://127.0.0.1:9/apps", "hadrian").await.is_err());
}

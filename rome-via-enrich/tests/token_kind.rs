// Token kind of a wrapper whose mint owner is read at probe time
// (`[features] wrapper_kind_no_guess`), against a local stand-in for the Solana
// RPC; no database and nothing leaves the machine.
//
// The failure this covers: a Token-2022 wrapper probed within seconds of its
// creation got `value: null` from `getAccountInfo` (the mint was not yet
// readable), the owner was `None`, and the worker stored `SPL` for good. Two
// indexers that probe at different moments then disagree on the token's kind.

use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use rome_via_enrich::workers::metadata::{classify_kind, classify_kind_strict, fetch_mint_owner_b58};
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

const TOKEN_2022: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
const SPL: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
// A wrapper's mint_id() word, and a base58 mint to ask the stand-in RPC about.
const MINT_WORD: &str = "0x3b442cb3912157f13a933d0134282d032b5ffecd01a2dbf1b7790608df002ea7";
const MINT_B58: &str = "5XDYZf7jGWQ4joBjPAuL2Y21ZtD31utViik4t81fxQEM";

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

/// The first `null_first` calls answer `value: null` (mint not yet readable), then the owner.
async fn rpc(null_first: usize, owner: &'static str) -> String {
    let calls = Arc::new(AtomicUsize::new(0));
    serve(Router::new().route(
        "/",
        post(move |Json(_): Json<Value>| {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                let value = if n < null_first { Value::Null } else { json!({ "owner": owner }) };
                Json(json!({"jsonrpc":"2.0","id":1,"result":{"context":{"slot":1},"value":value}}))
            }
        }),
    ))
    .await
}

fn client() -> reqwest::Client {
    reqwest::Client::new()
}

/// The probe-time race: the first read is null, the second shows the real owner.
#[tokio::test]
async fn an_unreadable_mint_is_not_stored_as_spl_and_resolves_on_the_retry() {
    let url = rpc(1, TOKEN_2022).await;

    let first = fetch_mint_owner_b58(&client(), &url, MINT_B58).await;
    assert_eq!(first, None);
    // Today: SPL is stored and never revisited. With the switch: nothing is stored.
    assert_eq!(classify_kind(Some(MINT_WORD), first.as_deref()), "SPL");
    assert_eq!(classify_kind_strict(Some(MINT_WORD), first.as_deref()), None);

    let second = fetch_mint_owner_b58(&client(), &url, MINT_B58).await;
    assert_eq!(second.as_deref(), Some(TOKEN_2022));
    assert_eq!(classify_kind_strict(Some(MINT_WORD), second.as_deref()), Some("Token-2022"));
}

#[tokio::test]
async fn a_readable_spl_mint_is_spl() {
    let url = rpc(0, SPL).await;
    let owner = fetch_mint_owner_b58(&client(), &url, MINT_B58).await;
    assert_eq!(classify_kind_strict(Some(MINT_WORD), owner.as_deref()), Some("SPL"));
}

/// An RPC error object, a non-JSON failure page and a dead endpoint all read as "unknown".
#[tokio::test]
async fn rpc_errors_read_as_unknown_owner() {
    let err = serve(Router::new().route(
        "/",
        post(|| async { Json(json!({"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"busy"}})) }),
    ))
    .await;
    assert_eq!(fetch_mint_owner_b58(&client(), &err, MINT_B58).await, None);

    let limited = serve(Router::new().route(
        "/",
        post(|| async { (StatusCode::TOO_MANY_REQUESTS, "slow down") }),
    ))
    .await;
    assert_eq!(fetch_mint_owner_b58(&client(), &limited, MINT_B58).await, None);

    assert_eq!(fetch_mint_owner_b58(&client(), "http://127.0.0.1:1", MINT_B58).await, None);
}

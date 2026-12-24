// Integration test for the `address_code_probe` and `minimal_proxy_detect` switches.
//
// A contract created inside another contract's call (an EIP-1167 clone) has no address_stats or
// contract_labels row, so GET /addresses/:a said "eoa". With the switches on, the API asks the
// node for the code. With both off, the answer is what it was and no eth_getCode is sent.
//
// Each test gets its own throwaway database (tests/support); skips when no Postgres answers.

mod support;

use axum::extract::{Path, State};
use axum::routing::post;
use axum::{Json, Router};
use rome_via_api::api::addresses::get_address;
use rome_via_api::config::Features;
use rome_via_api::state::AppState;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use support::TestDb;

const CHAIN: i64 = 990061;

const CLONE: &str = "0xbf48000000000000000000000000000000006774"; // clone, no rows
const CLONE_CODE: &str =
    "0x363d3d373d3d3d363d730b97657ddb31c6e0bc21d826e85a8b7663ef55855af43d82803e903d91602b57fd5bf3";
const IMPL: &str = "0x0b97657ddb31c6e0bc21d826e85a8b7663ef5585";
const PLAIN_CONTRACT: &str = "0x000000000000000000000000000000000000d101"; // code, no rows
const LABELLED_CLONE: &str = "0x000000000000000000000000000000000000d102"; // registry label, has_code = true
const KNOWN_EOA: &str = "0x000000000000000000000000000000000000d103"; // label row, has_code = false
const NO_CODE: &str = "0x000000000000000000000000000000000000d104"; // nothing there
const PRECOMPILE: &str = "0xff00000000000000000000000000000000000008";

/// A node: `eth_getCode` by address, `eth_getBalance` always zero; counts the code reads.
async fn node() -> (String, Arc<AtomicUsize>) {
    let code_calls = Arc::new(AtomicUsize::new(0));
    let c = code_calls.clone();
    let app = Router::new().route(
        "/",
        post(move |Json(req): Json<serde_json::Value>| {
            let c = c.clone();
            async move {
                let result = match req["method"].as_str().unwrap() {
                    "eth_getBalance" => "0x0".to_string(),
                    "eth_getCode" => {
                        c.fetch_add(1, Ordering::SeqCst);
                        match req["params"][0].as_str().unwrap() {
                            CLONE | LABELLED_CLONE => CLONE_CODE.to_string(),
                            PLAIN_CONTRACT | PRECOMPILE | KNOWN_EOA => {
                                format!("0x{}", "60".repeat(45))
                            }
                            _ => "0x".to_string(),
                        }
                    }
                    m => panic!("unexpected {m}"),
                };
                Json(serde_json::json!({"jsonrpc":"2.0","id":1,"result":result}))
            }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(l, app).await.ok();
    });
    (url, code_calls)
}

async fn seed(pool: &sqlx::PgPool) {
    sqlx::query(
        "INSERT INTO rome_via.contract_labels (chain_id, address, display_label, provenance, has_code)
         VALUES ($1,$2,'PAIR-ATLAS','registry',true)",
    )
    .bind(CHAIN)
    .bind(LABELLED_CLONE)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rome_via.contract_labels (chain_id, address, has_code) VALUES ($1,$2,false)",
    )
    .bind(CHAIN)
    .bind(KNOWN_EOA)
    .execute(pool)
    .await
    .unwrap();
}

fn state(pool: sqlx::PgPool, url: &str, features: Features) -> AppState {
    AppState::new(
        pool,
        CHAIN,
        vec![0u8; 32],
        url.to_string(),
        None,
        Arc::new(HashMap::new()),
        Arc::new(HashMap::new()),
    )
    .with_features(features)
}

async fn get(s: &AppState, addr: &str) -> serde_json::Value {
    let d = get_address(State(s.clone()), Path(addr.to_string()))
        .await
        .unwrap()
        .0;
    serde_json::to_value(&d).unwrap()
}

fn both() -> Features {
    Features {
        address_code_probe: true,
        minimal_proxy_detect: true,
        ..Features::default()
    }
}

#[tokio::test]
async fn switches_off_change_nothing_and_send_no_eth_get_code() {
    let Some(db) = TestDb::new("codeprobe_off").await else {
        return;
    };
    seed(&db.pool).await;
    let (url, calls) = node().await;
    let s = state(db.pool.clone(), &url, Features::default());
    for a in [
        CLONE,
        PLAIN_CONTRACT,
        LABELLED_CLONE,
        KNOWN_EOA,
        NO_CODE,
        PRECOMPILE,
    ] {
        let j = get(&s, a).await;
        assert!(j.get("proxy").is_none(), "{a}: {j}");
    }
    let j = get(&s, CLONE).await;
    assert_eq!(j["isContract"], false);
    assert_eq!(j["kind"], "eoa");
    assert_eq!(
        get(&s, LABELLED_CLONE).await["isContract"],
        false,
        "address_kind_from_code is a separate switch"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "no eth_getCode with both switches off"
    );
}

#[tokio::test]
async fn a_clone_with_no_row_is_a_contract_with_its_implementation() {
    let Some(db) = TestDb::new("codeprobe_clone").await else {
        return;
    };
    seed(&db.pool).await;
    let (url, _) = node().await;
    let s = state(db.pool.clone(), &url, both());
    assert!(
        !s.address_kind_from_code,
        "independent of address_kind_from_code"
    );
    let j = get(&s, CLONE).await;
    assert_eq!(j["isContract"], true, "{j}");
    assert_eq!(j["kind"], "contract");
    assert_eq!(
        j["proxy"],
        serde_json::json!({"kind": "eip1167", "implementation": IMPL})
    );
}

#[tokio::test]
async fn ordinary_code_is_a_contract_without_a_proxy_field() {
    let Some(db) = TestDb::new("codeprobe_plain").await else {
        return;
    };
    seed(&db.pool).await;
    let (url, _) = node().await;
    let s = state(db.pool.clone(), &url, both());
    let j = get(&s, PLAIN_CONTRACT).await;
    assert_eq!(j["isContract"], true, "{j}");
    assert_eq!(j["kind"], "contract");
    assert!(
        j.get("proxy").is_none(),
        "a 45-byte non-clone is not a clone: {j}"
    );
    let j = get(&s, NO_CODE).await;
    assert_eq!(j["isContract"], false);
    assert_eq!(j["kind"], "eoa");
}

#[tokio::test]
async fn the_database_answers_first_known_eoas_precompiles_and_junk_are_not_probed() {
    let Some(db) = TestDb::new("codeprobe_skip").await else {
        return;
    };
    seed(&db.pool).await;
    let (url, calls) = node().await;
    let s = state(
        db.pool.clone(),
        &url,
        Features {
            address_code_probe: true,
            ..Features::default()
        },
    );
    // A known EOA stays one (the node would say "code" for it).
    assert_eq!(get(&s, KNOWN_EOA).await["isContract"], false);
    // A precompile keeps its kind.
    let j = get(&s, PRECOMPILE).await;
    assert_eq!(j["kind"], "precompile_rome");
    assert_eq!(j["isContract"], false);
    // A malformed path is no RPC call.
    let _ = get(&s, "0xnothex").await;
    let _ = get(&s, "hello").await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn proxy_detect_alone_adds_the_field_and_leaves_is_contract() {
    let Some(db) = TestDb::new("codeprobe_proxyonly").await else {
        return;
    };
    seed(&db.pool).await;
    let (url, _) = node().await;
    let s = state(
        db.pool.clone(),
        &url,
        Features {
            minimal_proxy_detect: true,
            ..Features::default()
        },
    );
    let j = get(&s, CLONE).await;
    assert_eq!(j["proxy"]["implementation"], IMPL);
    assert_eq!(j["isContract"], false, "isContract is address_code_probe's");
    // A registry-labelled clone is read for the pattern even though the database knows it.
    let s2 = state(
        db.pool.clone(),
        &url,
        Features {
            minimal_proxy_detect: true,
            ..Features::default()
        },
    )
    .with_address_kind_from_code(true);
    let j = get(&s2, LABELLED_CLONE).await;
    assert_eq!(j["isContract"], true);
    assert_eq!(j["label"], "PAIR-ATLAS");
    assert_eq!(j["proxy"]["kind"], "eip1167");
}

#[tokio::test]
async fn code_probe_alone_makes_a_clone_a_contract_without_a_proxy_field() {
    let Some(db) = TestDb::new("codeprobe_probeonly").await else {
        return;
    };
    seed(&db.pool).await;
    let (url, _) = node().await;
    let s = state(
        db.pool.clone(),
        &url,
        Features {
            address_code_probe: true,
            ..Features::default()
        },
    );
    let j = get(&s, CLONE).await;
    assert_eq!(j["isContract"], true, "{j}");
    assert_eq!(j["kind"], "contract");
    assert!(j.get("proxy").is_none(), "minimal_proxy_detect is off: {j}");
}

#[tokio::test]
async fn a_dead_node_changes_nothing() {
    let Some(db) = TestDb::new("codeprobe_dead").await else {
        return;
    };
    seed(&db.pool).await;
    let s = state(db.pool.clone(), "http://127.0.0.1:1", both());
    let j = get(&s, CLONE).await;
    assert_eq!(j["isContract"], false);
    assert_eq!(j["kind"], "eoa");
    assert!(j.get("proxy").is_none());
}

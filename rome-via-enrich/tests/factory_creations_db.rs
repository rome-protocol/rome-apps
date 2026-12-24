// The factory_creations worker against a real Postgres: a creation is written only for a listed
// emitter's event in a successful tx and only when the address has code; an existing creator is
// never overwritten and `has_code` / `display_label` are never touched; a failed code read holds
// the cursor; the Create2Deployer's txs are read from the stored signed tx.
//
// Needs a Postgres (see tests/support); skips without one outside CI.

mod support;

use axum::routing::post;
use axum::{Json, Router};
use ethers::types::{Address, Bytes, Signature, TransactionRequest, U256};
use rome_via_enrich::config::CreationFactory;
use rome_via_enrich::workers::factory_creations::{
    create2_address, poll_batch, topic0, Factories, Polled, Settings, Source,
};
use rome_via_enrich::workers::rpc_verdict::HoldState;
use serde_json::json;
use sqlx::PgPool;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

const CHAIN: i64 = 5252;
const V2: &str = "0xbfbcc5601a55582093df98ea555265bdc9421ea9";
const DEPLOYER: &str = "0x074de773b42d9274a2dbbe422d2e226d820bcf3f";
const OTHER_EMITTER: &str = "0x6666666666666666666666666666666666666666";
const PAIR_1: &str = "0x00000000000000000000000000000000000000a1";
const PAIR_EOA: &str = "0x00000000000000000000000000000000000000a2";
const PAIR_OLD: &str = "0x00000000000000000000000000000000000000a3";
const PAIR_LABELLED: &str = "0x00000000000000000000000000000000000000a4";
const PAIR_FAILED: &str = "0x00000000000000000000000000000000000000a5";
const PAIR_OTHER_EMITTER: &str = "0x00000000000000000000000000000000000000a6";
const OLD_CREATOR: &str = "0x00000000000000000000000000000000000000c0";

fn word(a: &str) -> String {
    format!("{:0>64}", a.trim_start_matches("0x"))
}

fn pair_log(emitter: &str, pair: &str) -> serde_json::Value {
    json!({
        "address": emitter,
        "topics": [topic0("PairCreated(address,address,address,uint256)"), format!("0x{}", word("0x01")), format!("0x{}", word("0x02"))],
        "data": format!("0x{}{}", word(pair), word("0x07")),
    })
}

fn result(code: i64, logs: Vec<serde_json::Value>) -> serde_json::Value {
    json!({ "exit_reason": { "code": code, "reason": "x" }, "logs": logs })
}

fn hash(n: u64) -> String {
    format!("0x{n:064x}")
}

/// A proxy that answers `eth_getCode`: code for every address but `PAIR_EOA`; an error while `down`.
async fn proxy(down: Arc<AtomicBool>) -> String {
    let app = Router::new().route(
        "/",
        post(move |Json(body): Json<serde_json::Value>| {
            let down = down.clone();
            async move {
                if down.load(Ordering::SeqCst) {
                    return Json(json!({"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"down"}}));
                }
                let addr = body["params"][0].as_str().unwrap_or_default();
                let code = if addr == PAIR_EOA { "0x" } else { "0x6080" };
                Json(json!({"jsonrpc":"2.0","id":1,"result":code}))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

fn settings(proxy_url: String, batch_size: i64) -> Settings {
    let cf = |a: &str, k: &str| CreationFactory { address: a.into(), kind: k.into() };
    Settings {
        proxy_url,
        batch_size,
        factories: Factories::from_config(&[cf(V2, "uniswap_v2"), cf(DEPLOYER, "create2_deployer")]),
    }
}

async fn tx(pool: &PgPool, slot: i64, h: &str, res: serde_json::Value) {
    support::seed_block(pool, CHAIN, slot, 0, slot, 1_700_000_000 + slot).await;
    support::seed_tx(pool, CHAIN, slot, 0, 0, h, Some("0x00000000000000000000000000000000000000f0"), None).await;
    support::seed_result(pool, CHAIN, slot, h, &res).await;
}

async fn label(pool: &PgPool, addr: &str) -> Option<(Option<String>, Option<String>, Option<bool>, Option<String>)> {
    sqlx::query_as(
        "SELECT creator, creation_tx, has_code, display_label FROM rome_via.contract_labels
         WHERE chain_id = $1 AND address = $2",
    )
    .bind(CHAIN)
    .bind(addr)
    .fetch_optional(pool)
    .await
    .unwrap()
}

async fn cursor(pool: &PgPool, worker: &str) -> Option<i64> {
    sqlx::query_scalar("SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2")
        .bind(CHAIN)
        .bind(worker)
        .fetch_optional(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn logs_write_only_listed_successful_creations_with_code_and_never_overwrite() {
    let Some(db) = support::TestDb::new("via_fc_logs").await else { return };
    let pool = &db.pool;
    let down = Arc::new(AtomicBool::new(false));
    let s = settings(proxy(down.clone()).await, 100);
    let client = reqwest::Client::new();

    // A row the label worker has resolved, and a row a direct deploy wrote earlier.
    sqlx::query(
        "INSERT INTO rome_via.contract_labels (chain_id, address, has_code, display_label) VALUES ($1, $2, true, 'Pair LP')",
    )
    .bind(CHAIN)
    .bind(PAIR_LABELLED)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rome_via.contract_labels (chain_id, address, creator, creation_tx) VALUES ($1, $2, $3, '0xold')",
    )
    .bind(CHAIN)
    .bind(PAIR_OLD)
    .bind(OLD_CREATOR)
    .execute(pool)
    .await
    .unwrap();

    tx(pool, 1001, &hash(1), result(0, vec![pair_log(V2, PAIR_1), pair_log(V2, PAIR_EOA)])).await;
    tx(pool, 1002, &hash(2), result(0, vec![pair_log(V2, PAIR_OLD), pair_log(V2, PAIR_LABELLED)])).await;
    tx(pool, 1003, &hash(3), result(1, vec![pair_log(V2, PAIR_FAILED)])).await;
    tx(pool, 1004, &hash(4), result(0, vec![pair_log(OTHER_EMITTER, PAIR_OTHER_EMITTER)])).await;

    let mut hold = HoldState::clear();
    let polled = poll_batch(pool, &client, CHAIN, &s, Source::Logs, &mut hold).await.unwrap();
    assert!(matches!(polled, Polled::Batch { held: false, .. }), "{polled:?}");

    // Written: contract with code, creator = the factory, creation_tx = the tx; has_code untouched.
    assert_eq!(
        label(pool, PAIR_1).await,
        Some((Some(V2.into()), Some(hash(1)), None, None))
    );
    // Never written: no code, a failed tx, an unlisted emitter.
    for a in [PAIR_EOA, PAIR_FAILED, PAIR_OTHER_EMITTER] {
        assert_eq!(label(pool, a).await, None, "{a}");
    }
    // An existing creator is kept.
    assert_eq!(
        label(pool, PAIR_OLD).await,
        Some((Some(OLD_CREATOR.into()), Some("0xold".into()), None, None))
    );
    // A resolved row gets its creator, and has_code / display_label stay as the label worker left them.
    assert_eq!(
        label(pool, PAIR_LABELLED).await,
        Some((Some(V2.into()), Some(hash(2)), Some(true), Some("Pair LP".into())))
    );
    assert_eq!(cursor(pool, "factory_creations").await, Some(1004));

    // A second poll finds nothing new and writes nothing.
    let again = poll_batch(pool, &client, CHAIN, &s, Source::Logs, &mut hold).await.unwrap();
    assert_eq!(again, Polled::Idle);
}

#[tokio::test]
async fn a_failed_code_read_holds_the_cursor_and_the_next_poll_writes() {
    let Some(db) = support::TestDb::new("via_fc_hold").await else { return };
    let pool = &db.pool;
    let down = Arc::new(AtomicBool::new(true));
    let s = settings(proxy(down.clone()).await, 100);
    let client = reqwest::Client::new();
    tx(pool, 2001, &hash(10), result(0, vec![pair_log(V2, PAIR_1)])).await;

    let mut hold = HoldState::clear();
    let polled = poll_batch(pool, &client, CHAIN, &s, Source::Logs, &mut hold).await.unwrap();
    assert!(matches!(polled, Polled::Batch { held: true, written: 0, .. }), "{polled:?}");
    assert_eq!(cursor(pool, "factory_creations").await, Some(2000), "held just below the slot");
    assert_eq!(label(pool, PAIR_1).await, None);

    down.store(false, Ordering::SeqCst);
    let polled = poll_batch(pool, &client, CHAIN, &s, Source::Logs, &mut hold).await.unwrap();
    assert!(matches!(polled, Polled::Batch { held: false, written: 1, .. }), "{polled:?}");
    assert_eq!(cursor(pool, "factory_creations").await, Some(2001));
    assert!(label(pool, PAIR_1).await.is_some());
}

#[tokio::test]
async fn the_create2_deployer_is_read_from_the_stored_signed_tx() {
    let Some(db) = support::TestDb::new("via_fc_create2").await else { return };
    let pool = &db.pool;
    let s = settings(proxy(Arc::new(AtomicBool::new(false))).await, 100);
    let client = reqwest::Client::new();

    let mut input = vec![9u8; 32];
    input.extend_from_slice(&[0x60, 0x80, 0x60, 0x40, 0x52]);
    let rlp = TransactionRequest::new()
        .to(DEPLOYER.parse::<Address>().unwrap())
        .data(Bytes::from(input.clone()))
        .nonce(1)
        .gas(100_000)
        .gas_price(1)
        .chain_id(CHAIN as u64)
        .rlp_signed(&Signature { r: U256::from(1), s: U256::from(1), v: 35 + 2 * CHAIN as u64 });
    let want = create2_address(DEPLOYER, &input).unwrap();

    let insert = |h: String, slot: i64, rlp: Option<Vec<u8>>, len: i32, code: i64| {
        let pool = pool.clone();
        async move {
            support::seed_block(&pool, CHAIN, slot, 0, slot, 1_700_000_000 + slot).await;
            sqlx::query(
                "INSERT INTO rome_via.evm_tx (chain_id, tx_hash, rlp, to_addr, input_len) VALUES ($1, $2, $3, $4, $5)",
            )
            .bind(CHAIN)
            .bind(&h)
            .bind(rlp)
            .bind(DEPLOYER)
            .bind(len)
            .execute(&pool)
            .await
            .unwrap();
            support::seed_result(&pool, CHAIN, slot, &h, &result(code, vec![])).await;
        }
    };
    insert(hash(20), 3001, Some(rlp.to_vec()), input.len() as i32, 0).await;
    // Failed, no stored tx, and a call with only the salt: none of them creates anything.
    insert(hash(21), 3002, Some(rlp.to_vec()), input.len() as i32, 1).await;
    insert(hash(22), 3003, None, 400, 0).await;
    insert(hash(23), 3004, Some(rlp.to_vec()), 32, 0).await;

    let mut hold = HoldState::clear();
    let polled = poll_batch(pool, &client, CHAIN, &s, Source::Create2, &mut hold).await.unwrap();
    assert!(matches!(polled, Polled::Batch { held: false, written: 1, .. }), "{polled:?}");
    assert_eq!(label(pool, &want).await, Some((Some(DEPLOYER.into()), Some(hash(20)), None, None)));
    assert_eq!(cursor(pool, "factory_creations_create2").await, Some(3003), "the salt-only call is not a candidate");
    assert_eq!(cursor(pool, "factory_creations").await, None, "the two workers keep their own cursors");
}

#[tokio::test]
async fn a_full_batch_defers_its_top_slot() {
    let Some(db) = support::TestDb::new("via_fc_batch").await else { return };
    let pool = &db.pool;
    let s = settings(proxy(Arc::new(AtomicBool::new(false))).await, 2);
    let client = reqwest::Client::new();
    tx(pool, 4001, &hash(30), result(0, vec![pair_log(V2, PAIR_1)])).await;
    tx(pool, 4002, &hash(31), result(0, vec![pair_log(V2, PAIR_OLD)])).await;
    let mut hold = HoldState::clear();
    let polled = poll_batch(pool, &client, CHAIN, &s, Source::Logs, &mut hold).await.unwrap();
    assert!(matches!(polled, Polled::Batch { rows: 1, written: 1, .. }), "{polled:?}");
    assert_eq!(cursor(pool, "factory_creations").await, Some(4001));
    let polled = poll_batch(pool, &client, CHAIN, &s, Source::Logs, &mut hold).await.unwrap();
    assert!(matches!(polled, Polled::Batch { rows: 1, written: 1, .. }), "{polled:?}");
    assert_eq!(cursor(pool, "factory_creations").await, Some(4002));
}

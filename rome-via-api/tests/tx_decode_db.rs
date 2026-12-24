// Decoded logs and input of one tx (`tx_decoded_logs`, `tx_decoded_input`) and the switch-off
// contract of `tx_balance_changes`: 404 while off, a bounded read when on. Each test has its own
// database (tests/support).

mod support;

use axum::extract::{Path, State};
use rome_via_api::api::abi_decode::MAX_LOGS_DECODED;
use rome_via_api::api::balance_changes::get_balance_changes;
use rome_via_api::api::tx_decode::{get_tx_input, get_tx_logs, tx_input_decoded, tx_logs_decoded};
use rome_via_api::config::Features;
use rome_via_api::error::AppError;
use serde_json::json;
use support::{state, TestDb};

const CHAIN: i64 = 991050;
const HASH: &str = "0x00000000000000000000000000000000000000000000000000000000000000a1";
const EMITTER: &str = "0x00000000000000000000000000000000000000e1";
const OTHER: &str = "0x00000000000000000000000000000000000000e2";

fn word(n: u64) -> String {
    format!("{n:064x}")
}

fn topic0(sig: &str) -> String {
    format!(
        "0x{}",
        hex::encode(ethers::utils::keccak256(sig.as_bytes()))
    )
}

fn transfer_item() -> serde_json::Value {
    json!({
        "type": "event", "name": "Transfer", "anonymous": false,
        "inputs": [
            {"name": "from", "type": "address", "indexed": true},
            {"name": "to", "type": "address", "indexed": true},
            {"name": "value", "type": "uint256", "indexed": false},
        ],
        "topic0": topic0("Transfer(address,address,uint256)"),
        "signature": "Transfer(address,address,uint256)",
    })
}

async fn seed_tx(
    pool: &sqlx::PgPool,
    logs: serde_json::Value,
    to: Option<&str>,
    input_len: i32,
    rlp: Option<Vec<u8>>,
) {
    sqlx::query(
        "INSERT INTO rome_via.evm_tx (chain_id, tx_hash, to_addr, input_len, rlp) VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(CHAIN)
    .bind(HASH)
    .bind(to)
    .bind(input_len)
    .bind(rlp)
    .execute(pool)
    .await
    .expect("seed evm_tx");
    sqlx::query("INSERT INTO rome_via.evm_tx_result (chain_id, slot_number, tx_hash, tx_result) VALUES ($1, 1, $2, $3)")
        .bind(CHAIN)
        .bind(HASH)
        .bind(json!({"logs": logs}))
        .execute(pool)
        .await
        .expect("seed result");
}

async fn seed_verified(pool: &sqlx::PgPool, items: serde_json::Value) {
    sqlx::query(
        "INSERT INTO rome_via.contract_verification (chain_id, address, match_kind, match_id, name, abi_items)
         VALUES ($1, $2, 'exact_match', 1, 'Token', $3)",
    )
    .bind(CHAIN)
    .bind(EMITTER)
    .bind(items)
    .execute(pool)
    .await
    .expect("seed verification");
}

#[tokio::test]
async fn every_endpoint_is_404_while_its_switch_is_off() {
    let Some(db) = TestDb::new("txdec_off").await else {
        return;
    };
    let st = state(db.pool.clone(), CHAIN);
    seed_tx(&db.pool, json!([]), Some(EMITTER), 0, None).await;
    assert!(matches!(
        get_tx_logs(State(st.clone()), Path(HASH.into())).await,
        Err(AppError::NotFound(_))
    ));
    assert!(matches!(
        get_tx_input(State(st.clone()), Path(HASH.into())).await,
        Err(AppError::NotFound(_))
    ));
    assert!(matches!(
        get_balance_changes(State(st), Path(HASH.into())).await,
        Err(AppError::NotFound(_))
    ));
}

#[tokio::test]
async fn logs_decode_from_the_emitters_abi_and_the_stored_signatures() {
    let Some(db) = TestDb::new("txdec_logs").await else {
        return;
    };
    let st = state(db.pool.clone(), CHAIN);
    let transfer_topics = json!([
        topic0("Transfer(address,address,uint256)"),
        format!("0x{}", word(1)),
        format!("0x{}", word(2))
    ]);
    let swap = topic0("Swap(uint256,uint256)");
    let mystery = topic0("Mystery(uint8)");
    seed_tx(
        &db.pool,
        json!([
            {"address": EMITTER.to_uppercase().replace("0X", "0x"), "topics": transfer_topics, "data": format!("0x{}", word(500))},
            {"address": OTHER, "topics": [swap.clone()], "data": format!("0x{}{}", word(3), word(4))},
            {"address": OTHER, "topics": [mystery.clone()], "data": format!("0x{}", word(1))},
        ]),
        Some(EMITTER),
        0,
        None,
    )
    .await;
    seed_verified(&db.pool, json!([transfer_item()])).await;
    sqlx::query("INSERT INTO rome_via.contract_labels (chain_id, address, display_label) VALUES ($1, $2, 'Router')")
        .bind(CHAIN)
        .bind(OTHER)
        .execute(&db.pool)
        .await
        .ok();
    sqlx::query("INSERT INTO rome_via.event_signatures (chain_id, topic0, signature, source) VALUES ($1, $2, 'Swap(uint256,uint256)', 'openchain')")
        .bind(CHAIN)
        .bind(&swap)
        .execute(&db.pool)
        .await
        .unwrap();

    let r = tx_logs_decoded(&st, HASH).await.expect("decoded");
    assert_eq!(r.logs.len(), 3);
    assert!(!r.truncated);
    // The verified emitter: names and typed values.
    let a = &r.logs[0];
    assert_eq!(
        (a.emitter_name.as_deref(), a.verified),
        (Some("Token"), Some(true))
    );
    let ev = a.event.as_ref().unwrap();
    assert_eq!((ev.source.as_str(), ev.decoded), ("verified_abi", true));
    assert_eq!(ev.params[2].name.as_deref(), Some("value"));
    assert_eq!(ev.params[2].value, json!("500"));
    // A looked-up signature with no indexed topics: one assignment fits, so it decodes, unnamed.
    let b = r.logs[1].event.as_ref().unwrap();
    assert_eq!(
        (b.name.as_str(), b.source.as_str(), b.decoded),
        ("Swap", "lookup", true)
    );
    assert!(b.params.iter().all(|p| p.name.is_none()));
    assert_eq!(r.logs[1].emitter_name.as_deref(), Some("Router"));
    // Nothing explains the third topic0: raw.
    assert!(r.logs[2].event.is_none());

    // The unknown topic0 is queued once for the lookup worker; known ones are not.
    let queued: Vec<String> =
        sqlx::query_scalar("SELECT topic0 FROM rome_via.event_topic_queue WHERE chain_id = $1")
            .bind(CHAIN)
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert_eq!(queued, vec![mystery]);

    // A tx that does not exist is a 404.
    assert!(matches!(
        tx_logs_decoded(&st, "0xdead").await,
        Err(AppError::NotFound(_))
    ));
}

#[tokio::test]
async fn an_unverified_emitters_transfer_decodes_by_the_layout_that_fits_its_topics() {
    let Some(db) = TestDb::new("txdec_layouts").await else {
        return;
    };
    let st = state(db.pool.clone(), CHAIN);
    let sig = "Transfer(address,address,uint256)";
    let erc20 = transfer_item();
    let mut erc721 = transfer_item();
    erc721["inputs"][2] = json!({"name": "tokenId", "type": "uint256", "indexed": true});
    // The ERC-20 and ERC-721 layouts disagree: no single abi_item, both layouts kept.
    sqlx::query("INSERT INTO rome_via.event_signatures (chain_id, topic0, signature, source, abi_layouts) VALUES ($1, $2, $3, 'abi', $4)")
        .bind(CHAIN)
        .bind(topic0(sig))
        .bind(sig)
        .bind(json!([erc20, erc721]))
        .execute(&db.pool)
        .await
        .unwrap();
    seed_tx(
        &db.pool,
        json!([
            {"address": OTHER, "topics": [topic0(sig), format!("0x{}", word(1)), format!("0x{}", word(2))], "data": format!("0x{}", word(500))},
            {"address": OTHER, "topics": [topic0(sig), format!("0x{}", word(1)), format!("0x{}", word(2)), format!("0x{}", word(9))], "data": "0x"},
        ]),
        None,
        0,
        None,
    )
    .await;
    let r = tx_logs_decoded(&st, HASH).await.expect("decoded");
    let a = r.logs[0].event.as_ref().unwrap();
    assert_eq!((a.source.as_str(), a.decoded), ("verified_abi", true));
    assert_eq!(a.params[2].name.as_deref(), Some("value"));
    assert_eq!(a.params[2].value, json!("500"));
    let b = r.logs[1].event.as_ref().unwrap();
    assert_eq!((b.source.as_str(), b.decoded), ("verified_abi", true));
    assert_eq!(b.params[2].name.as_deref(), Some("tokenId"));
    assert_eq!(b.params[2].indexed, Some(true));
    assert_eq!(b.params[2].value, json!("9"));
}

#[tokio::test]
async fn at_most_a_hundred_logs_are_decoded_per_response() {
    let Some(db) = TestDb::new("txdec_cap").await else {
        return;
    };
    let st = state(db.pool.clone(), CHAIN);
    let log = json!({"address": EMITTER, "topics": [topic0("Transfer(address,address,uint256)"), format!("0x{}", word(1)), format!("0x{}", word(2))], "data": format!("0x{}", word(5))});
    seed_tx(
        &db.pool,
        json!(vec![log; MAX_LOGS_DECODED + 20]),
        Some(EMITTER),
        0,
        None,
    )
    .await;
    seed_verified(&db.pool, json!([transfer_item()])).await;
    let r = tx_logs_decoded(&st, HASH).await.unwrap();
    assert_eq!(r.logs.len(), MAX_LOGS_DECODED + 20);
    assert!(r.truncated);
    assert_eq!(
        r.logs.iter().filter(|l| l.event.is_some()).count(),
        MAX_LOGS_DECODED
    );
}

#[tokio::test]
async fn without_the_sync_a_tx_still_answers_with_raw_logs() {
    let Some(db) = TestDb::new("txdec_raw").await else {
        return;
    };
    let st = state(db.pool.clone(), CHAIN);
    seed_tx(
        &db.pool,
        json!([{"address": EMITTER, "topics": [topic0("Foo(uint8)")], "data": "0x"}]),
        Some(EMITTER),
        0,
        None,
    )
    .await;
    let r = tx_logs_decoded(&st, HASH).await.unwrap();
    assert_eq!(r.logs.len(), 1);
    assert!(r.logs[0].event.is_none() && r.logs[0].verified == Some(false));
}

#[tokio::test]
async fn emitters_beyond_the_lookup_cap_carry_no_verified_flag() {
    let Some(db) = TestDb::new("txdec_emitter_cap").await else {
        return;
    };
    let st = state(db.pool.clone(), CHAIN);
    let logs: Vec<_> = (0..22)
        .map(|i| json!({"address": format!("0x{:040x}", i + 1), "topics": [topic0("Foo(uint8)")], "data": "0x"}))
        .collect();
    seed_tx(&db.pool, json!(logs), None, 0, None).await;
    let r = tx_logs_decoded(&st, HASH).await.unwrap();
    assert_eq!(r.logs.len(), 22);
    assert!(r.logs[..20].iter().all(|l| l.verified == Some(false)));
    assert!(r.logs[20..].iter().all(|l| l.verified.is_none()));
}

fn legacy_tx_rlp(input: Vec<u8>) -> Vec<u8> {
    let tx = ethers::types::Transaction {
        to: Some(EMITTER.parse().unwrap()),
        input: input.into(),
        gas: 21000.into(),
        gas_price: Some(1.into()),
        ..Default::default()
    };
    tx.rlp().to_vec()
}

#[tokio::test]
async fn input_decodes_by_the_verified_abi_and_stays_unread_over_the_cap() {
    let Some(db) = TestDb::new("txdec_input").await else {
        return;
    };
    let st = state(db.pool.clone(), CHAIN);
    let mut input = ethers::utils::keccak256(b"transfer(address,uint256)")[..4].to_vec();
    input.extend(hex::decode(word(9)).unwrap());
    input.extend(hex::decode(word(1000)).unwrap());
    seed_tx(
        &db.pool,
        json!([]),
        Some(EMITTER),
        input.len() as i32,
        Some(legacy_tx_rlp(input)),
    )
    .await;
    seed_verified(
        &db.pool,
        json!([{"type": "function", "name": "transfer", "inputs": [{"name": "to", "type": "address"}, {"name": "amount", "type": "uint256"}],
                "selector": "0xa9059cbb", "signature": "transfer(address,uint256)"}]),
    )
    .await;
    let d = tx_input_decoded(&st, HASH).await.unwrap();
    assert_eq!(
        (d.source.as_deref(), d.decoded),
        (Some("verified_abi"), true),
        "{d:?}"
    );
    assert_eq!(d.params[0].name.as_deref(), Some("to"));
    assert_eq!(d.params[1].value, json!("1000"));

    // Over the cap the rlp is not even read.
    sqlx::query("UPDATE rome_via.evm_tx SET input_len = 20000 WHERE chain_id = $1")
        .bind(CHAIN)
        .execute(&db.pool)
        .await
        .unwrap();
    let d = tx_input_decoded(&st, HASH).await.unwrap();
    assert_eq!(
        (d.decoded, d.reason.as_deref()),
        (false, Some("input too large to decode"))
    );

    // A creation has no input to decode.
    sqlx::query("UPDATE rome_via.evm_tx SET input_len = 300, to_addr = NULL WHERE chain_id = $1")
        .bind(CHAIN)
        .execute(&db.pool)
        .await
        .unwrap();
    let d = tx_input_decoded(&st, HASH).await.unwrap();
    assert_eq!(d.reason.as_deref(), Some("contract creation"));
}

async fn verify_at(pool: &sqlx::PgPool, address: &str, items: serde_json::Value) {
    sqlx::query(
        "INSERT INTO rome_via.contract_verification (chain_id, address, match_kind, match_id, name, abi_items)
         VALUES ($1, $2, 'exact_match', 1, 'Impl', $3)",
    )
    .bind(CHAIN)
    .bind(address)
    .bind(items)
    .execute(pool)
    .await
    .expect("seed verification");
}

fn transfer_fn_item(to_name: &str) -> serde_json::Value {
    json!({"type": "function", "name": "transfer", "outputs": [],
           "inputs": [{"name": to_name, "type": "address"}, {"name": "amount", "type": "uint256"}],
           "selector": "0xa9059cbb", "signature": "transfer(address,uint256)"})
}

#[tokio::test]
async fn input_takes_names_from_the_chain_wide_row_the_called_contracts_own_abi_first() {
    let Some(db) = TestDb::new("txdec_input_wide").await else {
        return;
    };
    let st = state(db.pool.clone(), CHAIN);
    let mut input = ethers::utils::keccak256(b"transfer(address,uint256)")[..4].to_vec();
    input.extend(hex::decode(word(9)).unwrap());
    input.extend(hex::decode(word(1000)).unwrap());
    // The called contract (a proxy) is not verified; the stored signature is a seed one.
    seed_tx(
        &db.pool,
        json!([]),
        Some(EMITTER),
        input.len() as i32,
        Some(legacy_tx_rlp(input)),
    )
    .await;
    sqlx::query("UPDATE rome_via.evm_tx SET method_id = '0xa9059cbb' WHERE chain_id = $1")
        .bind(CHAIN)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO rome_via.method_signatures (selector, signature, source) VALUES ('0xa9059cbb', 'transfer(address,uint256)', 'seed')")
        .execute(&db.pool)
        .await
        .unwrap();
    // No verified ABI at all: the text signature, no names.
    let d = tx_input_decoded(&st, HASH).await.unwrap();
    assert_eq!(d.source.as_deref(), Some("method_signature"));
    assert!(d.params[0].name.is_none());

    // The chain-wide row the enrich worker filled: its names are used.
    sqlx::query("INSERT INTO rome_via.function_signatures (chain_id, selector, signature, abi_item) VALUES ($1, '0xa9059cbb', 'transfer(address,uint256)', $2)")
        .bind(CHAIN)
        .bind(transfer_fn_item("recipient"))
        .execute(&db.pool)
        .await
        .unwrap();
    let d = tx_input_decoded(&st, HASH).await.unwrap();
    assert_eq!(d.source.as_deref(), Some("verified_abi"), "{d:?}");
    assert_eq!(d.params[0].name.as_deref(), Some("recipient"));
    assert_eq!(d.params[1].value, json!("1000"));

    // The called contract's own ABI wins.
    verify_at(&db.pool, EMITTER, json!([transfer_fn_item("own")])).await;
    let d = tx_input_decoded(&st, HASH).await.unwrap();
    assert_eq!(d.params[0].name.as_deref(), Some("own"));
}

#[tokio::test]
async fn input_names_tuple_components_from_a_stored_function_item() {
    let Some(db) = TestDb::new("txdec_input_tuple").await else {
        return;
    };
    let st = state(db.pool.clone(), CHAIN);
    let sig = "exactInputSingle((address,uint24))";
    let mut input = ethers::utils::keccak256(sig.as_bytes())[..4].to_vec();
    input.extend(hex::decode(word(7)).unwrap());
    input.extend(hex::decode(word(3000)).unwrap());
    seed_tx(&db.pool, json!([]), Some(EMITTER), input.len() as i32, Some(legacy_tx_rlp(input))).await;
    // The item shape `abi_items_from_abi` stores, with the source component names.
    let item = json!({"type": "function", "name": "exactInputSingle", "outputs": [],
        "inputs": [{"name": "params", "type": "tuple", "internalType": "struct P", "components": [
            {"name": "tokenIn", "type": "address", "internalType": "address"},
            {"name": "fee", "type": "uint24", "internalType": "uint24"}]}],
        "selector": format!("0x{}", hex::encode(&ethers::utils::keccak256(sig.as_bytes())[..4])), "signature": sig});
    verify_at(&db.pool, EMITTER, json!([item])).await;
    let d = tx_input_decoded(&st, HASH).await.unwrap();
    assert_eq!(d.source.as_deref(), Some("verified_abi"), "{d:?}");
    assert_eq!(d.params[0].name.as_deref(), Some("params"));
    let names: Vec<_> = d.params[0].components.iter().map(|c| c.name.as_deref()).collect();
    assert_eq!(names, vec![Some("tokenIn"), Some("fee")]);
}

#[tokio::test]
async fn the_endpoints_answer_when_their_switch_is_on() {
    let Some(db) = TestDb::new("txdec_on").await else {
        return;
    };
    let st = state(db.pool.clone(), CHAIN).with_features(Features {
        tx_decoded_logs: true,
        tx_decoded_input: true,
        ..Default::default()
    });
    seed_tx(&db.pool, json!([]), Some(EMITTER), 0, None).await;
    assert!(get_tx_logs(State(st.clone()), Path(HASH.into()))
        .await
        .is_ok());
    assert!(get_tx_input(State(st.clone()), Path(HASH.into()))
        .await
        .is_ok());
    // The third switch is still off.
    assert!(matches!(
        get_balance_changes(State(st), Path(HASH.into())).await,
        Err(AppError::NotFound(_))
    ));
}

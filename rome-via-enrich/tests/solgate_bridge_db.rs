// The solgate_bridge worker against a real Postgres: it reads only logs the configured bridge
// emitted (a BridgeEvent from another emitter writes nothing), only from successful txs at
// or after the start block, decodes the claim's source network from globalIndex, attributes
// outbound transfers to the sender (none when the sender is a relayer), stores a transfer once by its PK (direction, ref, slot) however often its log is read, and holds the cursor back for a
// tx whose evm_tx row is not indexed yet.
//
// Needs a Postgres (see tests/support); skips without one outside CI.

mod support;

use axum::routing::post;
use axum::{Json, Router};
use rome_via_enrich::workers::solgate_bridge::{
    poll_batch, poll_held, prepare_solana, HeldBackoff, Polled, Settings, SolanaSettings, State,
};
use serde_json::json;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const CHAIN: i64 = 5151;
const BRIDGE: &str = "0x5366000000000000000000000000000000d061af";
const OTHER_EMITTER: &str = "0x6666666666666666666666666666666666666666";
const RELAYER: &str = "0x00000000000000000000000000000000000000b2";
const U1: &str = "0x00000000000000000000000000000000000000a1";
const U2: &str = "0x00000000000000000000000000000000000000a2";
const U3: &str = "0x00000000000000000000000000000000000000a3";
const ORIGIN: &str = "0x00000000000000000000000000000000000000d4";
const TOKEN: &str = "0x00000000000000000000000000000000000000c3";
const ROME_TOKEN: &str = "0x00000000000000000000000000000000000000f6";
const WETH: &str = "0x00000000000000000000000000000000000000e5";
const ZERO: &str = "0x0000000000000000000000000000000000000000";

const BRIDGE_EVENT: &str = "0x501781209a1f8899323b96b4ef08b168df93e0a90c673d1e4cce39366cb62f9b";
const CLAIM_EVENT: &str = "0x1df3f2a973a00d6635911755c260704e95e8a5876997546798770f76396fda4d";
const NEW_WRAPPED: &str = "0x490e59a1701b938786ac72570a1efeac994a3dbe96e2e883e19e902ace6e6a39";
const SET_SOVEREIGN: &str = "0xdbe8a5da6a7a916d9adfda9160167a0f8a3da415ee6610e810e753853597fce7";
const SET_WETH: &str = "0xc7318b7ed6ba4f2908a3de396d8ab49b1dadb55db5b55123247a401f29ff8d82";
const REMOVE_LEGACY: &str = "0xc2ae0bd0ec0fd0352bfe5bacac49637af342c1e40f1b80a7f74440dc7fe3f063";
const TRANSFER: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

fn w_u(n: u128) -> String {
    format!("{n:064x}")
}
fn w_a(a: &str) -> String {
    format!("{:0>64}", a.trim_start_matches("0x"))
}
fn log(emitter: &str, topic0: &str, data: String) -> serde_json::Value {
    json!({ "address": emitter, "topics": [topic0], "data": data })
}
fn out_log(
    emitter: &str,
    origin_net: u128,
    origin: &str,
    dest_net: u128,
    dest: &str,
    amount: u128,
    count: u128,
) -> serde_json::Value {
    log(
        emitter,
        BRIDGE_EVENT,
        format!(
            "0x{}{}{}{}{}{}{}{}{}",
            w_u(0),
            w_u(origin_net),
            w_a(origin),
            w_u(dest_net),
            w_a(dest),
            w_u(amount),
            w_u(0x100),
            w_u(count),
            w_u(0)
        ),
    )
}
fn claim_log(
    global_index: u128,
    origin_net: u128,
    origin: &str,
    dest: &str,
    amount: u128,
) -> serde_json::Value {
    log(
        BRIDGE,
        CLAIM_EVENT,
        format!(
            "0x{}{}{}{}{}",
            w_u(global_index),
            w_u(origin_net),
            w_a(origin),
            w_a(dest),
            w_u(amount)
        ),
    )
}
fn mapping_log(origin_net: u128, origin: &str, token: &str) -> serde_json::Value {
    log(
        BRIDGE,
        NEW_WRAPPED,
        format!(
            "0x{}{}{}{}{}",
            w_u(origin_net),
            w_a(origin),
            w_a(token),
            w_u(0x80),
            w_u(0)
        ),
    )
}
fn transfer_log(token: &str, from: &str, to: &str, amount: u128) -> serde_json::Value {
    json!({
        "address": token,
        "topics": [TRANSFER, format!("0x{}", w_a(from)), format!("0x{}", w_a(to))],
        "data": format!("0x{}", w_u(amount)),
    })
}
fn ok(logs: Vec<serde_json::Value>) -> serde_json::Value {
    json!({ "exit_reason": { "code": 0, "reason": "Succeed(Stopped)" }, "logs": logs })
}

fn settings(batch_size: i64) -> Settings {
    Settings {
        bridge: BRIDGE.to_string(),
        network_id: 74,
        start_block: 100,
        weth_token: Some(WETH.to_string()),
        relayers: [RELAYER.to_string()].into_iter().collect(),
        held_poll: Duration::from_secs(600),
        held_window: 1000,
        proxy_url: "http://localhost:9090".to_string(),
        batch_size,
        solana: None,
    }
}

/// A block holding one tx with a stored result: slot = number + 1000.
async fn tx(pool: &PgPool, number: i64, hash: &str, from: &str, result: serde_json::Value) {
    let slot = number + 1000;
    support::seed_block(pool, CHAIN, slot, 0, number, 1_700_000_000 + number).await;
    support::seed_tx(pool, CHAIN, slot, 0, 0, hash, Some(from), None).await;
    support::seed_result(pool, CHAIN, slot, hash, &result).await;
}

/// Like [`tx`], with the tx's top-level selector.
async fn tx_calling(
    pool: &PgPool,
    number: i64,
    hash: &str,
    from: &str,
    method_id: &str,
    result: serde_json::Value,
) {
    let slot = number + 1000;
    support::seed_block(pool, CHAIN, slot, 0, number, 1_700_000_000 + number).await;
    support::seed_tx(pool, CHAIN, slot, 0, 0, hash, Some(from), Some(method_id)).await;
    support::seed_result(pool, CHAIN, slot, hash, &result).await;
}

async fn drain(pool: &PgPool, s: &Settings, st: &mut State) {
    for _ in 0..20 {
        match poll_batch(pool, CHAIN, s, st).await.expect("poll") {
            Polled::Idle => return,
            Polled::Batch { full: false, .. } => return,
            _ => {}
        }
    }
    panic!("the worker did not settle");
}

type Row = (
    String,
    String,
    i64,
    i64,
    String,
    Option<String>,
    Option<String>,
    String,
    Option<i64>,
);

async fn transfers(pool: &PgPool) -> Vec<Row> {
    sqlx::query_as(
        "SELECT direction, ref::text, network_id, origin_network, origin_address, rome_token, rome_address,
                amount::text, block_ts
         FROM rome_via.solgate_transfers WHERE chain_id = $1 ORDER BY slot_number, direction, ref",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn seed_history(pool: &PgPool) {
    // Before the start block: ignored.
    tx(
        pool,
        50,
        "0x0050",
        U1,
        ok(vec![out_log(BRIDGE, 74, ROME_TOKEN, 0, U1, 7, 99)]),
    )
    .await;
    // The token mapping.
    tx(
        pool,
        100,
        "0x0100",
        RELAYER,
        ok(vec![mapping_log(1, ORIGIN, TOKEN)]),
    )
    .await;
    // An inbound claim from network 1 (rollup index 0), recipient U1.
    tx(
        pool,
        101,
        "0x0101",
        RELAYER,
        ok(vec![claim_log(11, 1, ORIGIN, U1, 1000)]),
    )
    .await;
    // Outbound by U1 itself: burns the wrapped token.
    tx(
        pool,
        102,
        "0x0102",
        U1,
        ok(vec![
            transfer_log(TOKEN, U1, ZERO, 400),
            out_log(BRIDGE, 1, ORIGIN, 1, U1, 400, 0),
        ]),
    )
    .await;
    // Outbound sent by a relayer; the burn moves the relayer's own balance.
    tx(
        pool,
        103,
        "0x0103",
        RELAYER,
        ok(vec![
            transfer_log(TOKEN, RELAYER, ZERO, 100),
            out_log(BRIDGE, 1, ORIGIN, 1, U2, 100, 1),
        ]),
    )
    .await;
    // A BridgeEvent from another emitter.
    tx(
        pool,
        104,
        "0x0104",
        U1,
        ok(vec![out_log(OTHER_EMITTER, 1, ORIGIN, 1, U1, 999, 2)]),
    )
    .await;
    // The same deposit count logged again in the same slot (a duplicate log in another tx of the
    // block): one row. In another slot it would be another send (a count reused after a BackwardLET).
    support::seed_tx(pool, CHAIN, 1102, 0, 1, "0x0105", Some(U1), None).await;
    support::seed_result(
        pool,
        CHAIN,
        1102,
        "0x0105",
        &ok(vec![out_log(BRIDGE, 1, ORIGIN, 1, U1, 400, 0)]),
    )
    .await;
    // A reverted tx.
    tx(
        pool,
        106,
        "0x0106",
        U1,
        json!({ "exit_reason": { "code": 2, "reason": "Revert(0x)" }, "logs": [out_log(BRIDGE, 1, ORIGIN, 1, U1, 5, 3)] }),
    )
    .await;
    // A Rome-origin token out, by U3.
    tx(
        pool,
        107,
        "0x0107",
        U3,
        ok(vec![out_log(BRIDGE, 74, ROME_TOKEN, 0, U3, 50, 4)]),
    )
    .await;
    // ETH in (mainnet flag, source network 0): origin = the zero address.
    tx(
        pool,
        108,
        "0x0108",
        RELAYER,
        ok(vec![claim_log((1u128 << 64) | 9, 0, ZERO, U3, 77)]),
    )
    .await;
}

#[tokio::test]
async fn only_the_bridges_own_logs_are_stored_and_attributed() {
    let Some(db) = support::TestDb::new("via_s1_sg").await else {
        return;
    };
    let pool = &db.pool;
    seed_history(pool).await;
    let s = settings(500);
    let mut st = State::default();
    drain(pool, &s, &mut st).await;

    let got = transfers(pool).await;
    let ts = |n: i64| Some(1_700_000_000 + n);
    assert_eq!(
        got,
        vec![
            // inbound claim: source network from globalIndex (rollup index 0 -> network 1), recipient U1
            (
                "in".into(),
                "11".into(),
                1,
                1,
                ORIGIN.into(),
                Some(TOKEN.into()),
                Some(U1.into()),
                "1000".into(),
                ts(101)
            ),
            // outbound by the user: the sender
            (
                "out".into(),
                "0".into(),
                1,
                1,
                ORIGIN.into(),
                Some(TOKEN.into()),
                Some(U1.into()),
                "400".into(),
                ts(102)
            ),
            // outbound sent by a relayer: no user (the relayer is never counted)
            (
                "out".into(),
                "1".into(),
                1,
                1,
                ORIGIN.into(),
                Some(TOKEN.into()),
                None,
                "100".into(),
                ts(103)
            ),
            // a Rome-origin token maps to itself
            (
                "out".into(),
                "4".into(),
                0,
                74,
                ROME_TOKEN.into(),
                Some(ROME_TOKEN.into()),
                Some(U3.into()),
                "50".into(),
                ts(107)
            ),
            // ETH in from mainnet: network 0, the configured WETH token
            (
                "in".into(),
                (((1u128 << 64) | 9).to_string()),
                0,
                0,
                ZERO.into(),
                Some(WETH.into()),
                Some(U3.into()),
                "77".into(),
                ts(108)
            ),
        ],
        "other-emitter, pre-start, reverted and duplicate logs must not appear"
    );

    // The token map: the wrapped token, the Rome-origin token and ETH.
    let tokens: Vec<(i64, String, String, String, bool)> = sqlx::query_as(
        "SELECT origin_network, origin_address, rome_token, kind, not_mintable
         FROM rome_via.solgate_tokens WHERE chain_id = $1 ORDER BY origin_network, origin_address",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(
        tokens,
        vec![
            (0, ZERO.into(), WETH.into(), "wrapped".into(), false),
            (1, ORIGIN.into(), TOKEN.into(), "wrapped".into(), false),
            (
                74,
                ROME_TOKEN.into(),
                ROME_TOKEN.into(),
                "rome".into(),
                false
            ),
        ]
    );
}

#[tokio::test]
async fn a_bridge_event_of_another_emitter_alone_writes_nothing() {
    let Some(db) = support::TestDb::new("via_s1_sgf").await else {
        return;
    };
    let pool = &db.pool;
    tx(
        pool,
        100,
        "0x0100",
        U1,
        ok(vec![
            out_log(OTHER_EMITTER, 1, ORIGIN, 1, U1, 999, 0),
            log(
                OTHER_EMITTER,
                CLAIM_EVENT,
                format!("0x{}{}{}{}{}", w_u(1), w_u(1), w_a(ORIGIN), w_a(U1), w_u(5)),
            ),
            mapping_log_from(OTHER_EMITTER, 1, ORIGIN, TOKEN),
        ]),
    )
    .await;
    let s = settings(500);
    let mut st = State::default();
    drain(pool, &s, &mut st).await;
    assert!(transfers(pool).await.is_empty());
    let tokens: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM rome_via.solgate_tokens WHERE chain_id = $1")
            .bind(CHAIN)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(tokens, 0, "another emitter's mapping must not map a token");
    // The cursor still moved past the row, so it is not read again.
    let cursor: i64 = sqlx::query_scalar(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = 'solgate_bridge'",
    )
    .bind(CHAIN)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(cursor, 1100);
}

fn mapping_log_from(
    emitter: &str,
    origin_net: u128,
    origin: &str,
    token: &str,
) -> serde_json::Value {
    log(
        emitter,
        NEW_WRAPPED,
        format!(
            "0x{}{}{}{}{}",
            w_u(origin_net),
            w_a(origin),
            w_a(token),
            w_u(0x80),
            w_u(0)
        ),
    )
}

#[tokio::test]
async fn reading_the_same_logs_again_stores_nothing_twice() {
    let Some(db) = support::TestDb::new("via_s1_sgd").await else {
        return;
    };
    let pool = &db.pool;
    seed_history(pool).await;
    let s = settings(500);
    let mut st = State::default();
    drain(pool, &s, &mut st).await;
    let first = transfers(pool).await;
    assert_eq!(first.len(), 5);

    // Rewind the cursor (a restart that lost its cursor, or a re-read): the PK dedupes.
    sqlx::query(
        "DELETE FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = 'solgate_bridge'",
    )
    .bind(CHAIN)
    .execute(pool)
    .await
    .unwrap();
    let mut fresh = State::default();
    drain(pool, &s, &mut fresh).await;
    assert_eq!(transfers(pool).await, first);
}

#[tokio::test]
async fn small_batches_give_the_same_rows_as_one_big_batch() {
    let Some(db) = support::TestDb::new("via_s1_sgb").await else {
        return;
    };
    let pool = &db.pool;
    seed_history(pool).await;
    // batch_size 3 forces the top slot of each full batch to be deferred and re-read whole.
    let s = settings(3);
    let mut st = State::default();
    drain(pool, &s, &mut st).await;
    assert_eq!(transfers(pool).await.len(), 5);
}

#[tokio::test]
async fn the_start_block_not_indexed_yet_waits() {
    let Some(db) = support::TestDb::new("via_s1_sgw").await else {
        return;
    };
    let pool = &db.pool;
    // Only a block below the start block exists.
    tx(
        pool,
        50,
        "0x0050",
        U1,
        ok(vec![out_log(BRIDGE, 74, ROME_TOKEN, 0, U1, 7, 99)]),
    )
    .await;
    let s = settings(500);
    let mut st = State::default();
    assert_eq!(
        poll_batch(pool, CHAIN, &s, &mut st).await.unwrap(),
        Polled::WaitingForStart
    );
    assert!(transfers(pool).await.is_empty());
}

#[tokio::test]
async fn a_tx_not_indexed_yet_holds_the_cursor_until_it_is() {
    let Some(db) = support::TestDb::new("via_s1_sgh").await else {
        return;
    };
    let pool = &db.pool;
    // A mapping tx first (indexed), then a result whose evm_tx row has not been synced yet.
    tx(
        pool,
        100,
        "0x0100",
        RELAYER,
        ok(vec![mapping_log(1, ORIGIN, TOKEN)]),
    )
    .await;
    support::seed_block(pool, CHAIN, 1101, 0, 101, 1_700_000_101).await;
    support::seed_result(
        pool,
        CHAIN,
        1101,
        "0x0101",
        &ok(vec![out_log(BRIDGE, 1, ORIGIN, 1, U1, 400, 0)]),
    )
    .await;

    let s = settings(500);
    let mut st = State::default();
    assert_eq!(
        poll_batch(pool, CHAIN, &s, &mut st).await.unwrap(),
        Polled::Held
    );
    assert!(
        transfers(pool).await.is_empty(),
        "not stored without its sender and block"
    );
    let cursor: i64 = sqlx::query_scalar(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = 'solgate_bridge'",
    )
    .bind(CHAIN)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(cursor, 1100, "held just below the missing tx's slot");

    // The tx syncs: the next poll stores it.
    support::seed_tx(pool, CHAIN, 1101, 0, 0, "0x0101", Some(U1), None).await;
    drain(pool, &s, &mut st).await;
    let got = transfers(pool).await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].6.as_deref(), Some(U1));
}

#[tokio::test]
async fn a_relayer_sent_transfer_is_stored_without_a_user() {
    let Some(db) = support::TestDb::new("via_s1_sgr").await else {
        return;
    };
    let pool = &db.pool;
    tx(
        pool,
        100,
        "0x0100",
        RELAYER,
        ok(vec![mapping_log(1, ORIGIN, TOKEN)]),
    )
    .await;
    tx(
        pool,
        101,
        "0x0101",
        RELAYER,
        ok(vec![out_log(BRIDGE, 1, ORIGIN, 1, U2, 100, 0)]),
    )
    .await;
    let s = settings(500);
    let mut st = State::default();
    drain(pool, &s, &mut st).await;
    let got = transfers(pool).await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].6, None, "the relayer is never counted as the user");
    let distinct: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT rome_address) FROM rome_via.solgate_transfers WHERE chain_id = $1",
    )
    .bind(CHAIN)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(distinct, 0);
}

#[tokio::test]
async fn giving_up_on_one_slot_does_not_store_later_lagging_txs_without_data() {
    let Some(db) = support::TestDb::new("via_s1_sgg").await else {
        return;
    };
    let pool = &db.pool;
    tx(
        pool,
        100,
        "0x0100",
        RELAYER,
        ok(vec![mapping_log(1, ORIGIN, TOKEN)]),
    )
    .await;
    // Two results whose evm_tx rows are not synced yet, at different slots.
    for (n, hash, count) in [(101i64, "0x0101", 0u128), (102, "0x0102", 1)] {
        support::seed_block(pool, CHAIN, n + 1000, 0, n, 1_700_000_000 + n).await;
        support::seed_result(
            pool,
            CHAIN,
            n + 1000,
            hash,
            &ok(vec![out_log(BRIDGE, 1, ORIGIN, 1, U1, 400, count)]),
        )
        .await;
    }
    let s = settings(500);
    let mut st = State::default();
    let mut gave_up = false;
    for _ in 0..40 {
        match poll_batch(pool, CHAIN, &s, &mut st).await.unwrap() {
            Polled::Held => {}
            _ => {
                gave_up = true;
                break;
            }
        }
    }
    assert!(
        gave_up,
        "the stuck slot is given up on after MAX_HOLD polls"
    );
    let got = transfers(pool).await;
    assert_eq!(got.len(), 1, "only the first slot is stored, without data");
    assert_eq!(got[0].1, "0");
    assert_eq!(got[0].6, None);

    // The second tx syncs: it is stored with its sender.
    support::seed_tx(pool, CHAIN, 1102, 0, 0, "0x0102", Some(U1), None).await;
    drain(pool, &s, &mut st).await;
    let got = transfers(pool).await;
    assert_eq!(got.len(), 2);
    assert_eq!(got[1].1, "1");
    assert_eq!(got[1].6.as_deref(), Some(U1));
}

#[tokio::test]
async fn a_message_claim_is_not_an_asset_transfer() {
    let Some(db) = support::TestDb::new("via_s1_sgm").await else {
        return;
    };
    let pool = &db.pool;
    // claimMessage: a ClaimEvent whose "origin" is a Rome-origin address would, as an asset claim,
    // register a token. It stores neither a transfer nor a token.
    tx_calling(
        pool,
        100,
        "0x0100",
        RELAYER,
        "0xf5efcd79",
        ok(vec![claim_log(21, 74, ROME_TOKEN, U2, 0)]),
    )
    .await;
    // claimAsset: stored.
    tx_calling(
        pool,
        101,
        "0x0101",
        RELAYER,
        "0xccaa2d11",
        ok(vec![claim_log((1u128 << 64) | 5, 0, ZERO, U1, 30)]),
    )
    .await;
    let s = settings(500);
    let mut st = State::default();
    drain(pool, &s, &mut st).await;

    let got = transfers(pool).await;
    assert_eq!(got.len(), 1, "only the asset claim is a transfer: {got:?}");
    assert_eq!(got[0].0, "in");
    assert_eq!(got[0].2, 0);
    assert_eq!(got[0].7, "30");
    let tokens: Vec<(i64, String)> = sqlx::query_as(
        "SELECT origin_network, origin_address FROM rome_via.solgate_tokens WHERE chain_id = $1",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(
        tokens,
        vec![(0, ZERO.to_string())],
        "no token from the message claim"
    );
}

// ─── Forms: a re-pointed origin token, WETH, removal, replay ────────────────────────────────

const F1: &str = "0x00000000000000000000000000000000000000a1";
const F2: &str = "0x00000000000000000000000000000000000000a2";
const F3: &str = "0x00000000000000000000000000000000000000a3";
const NEW_WETH: &str = "0x00000000000000000000000000000000000000e6";

fn sovereign_log(origin_net: u128, origin: &str, token: &str) -> serde_json::Value {
    log(
        BRIDGE,
        SET_SOVEREIGN,
        format!(
            "0x{}{}{}{}",
            w_u(origin_net),
            w_a(origin),
            w_a(token),
            w_u(0)
        ),
    )
}
fn weth_log(token: &str) -> serde_json::Value {
    log(BRIDGE, SET_WETH, format!("0x{}{}", w_a(token), w_u(0)))
}
fn remove_log(token: &str) -> serde_json::Value {
    log(BRIDGE, REMOVE_LEGACY, format!("0x{}", w_a(token)))
}

async fn reset_cursor(pool: &PgPool, to: Option<i64>) {
    match to {
        None => sqlx::query("DELETE FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = 'solgate_bridge'")
            .bind(CHAIN)
            .execute(pool)
            .await
            .unwrap(),
        Some(c) => sqlx::query("UPDATE rome_via.enrich_cursors SET last_processed = $2 WHERE chain_id = $1 AND worker = 'solgate_bridge'")
            .bind(CHAIN)
            .bind(c)
            .execute(pool)
            .await
            .unwrap(),
    };
}

async fn current_token(pool: &PgPool, net: i64, origin: &str) -> (String, Option<i64>) {
    sqlx::query_as(
        "SELECT rome_token, set_slot FROM rome_via.solgate_tokens
         WHERE chain_id = $1 AND origin_network = $2 AND origin_address = $3",
    )
    .bind(CHAIN)
    .bind(net)
    .bind(origin)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn forms_of(pool: &PgPool, net: i64, origin: &str) -> Vec<(String, i64, Option<i64>)> {
    sqlx::query_as(
        "SELECT rome_token, first_slot, removed_slot FROM rome_via.solgate_token_forms
         WHERE chain_id = $1 AND origin_network = $2 AND origin_address = $3 ORDER BY first_slot, rome_token",
    )
    .bind(CHAIN)
    .bind(net)
    .bind(origin)
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn a_re_pointed_origin_keeps_one_current_row_and_lists_every_form() {
    let Some(db) = support::TestDb::new("via_s17_rp").await else {
        return;
    };
    let pool = &db.pool;
    tx(
        pool,
        100,
        "0x0100",
        RELAYER,
        ok(vec![sovereign_log(1, ORIGIN, F1)]),
    )
    .await;
    tx(
        pool,
        101,
        "0x0101",
        RELAYER,
        ok(vec![sovereign_log(1, ORIGIN, F2)]),
    )
    .await;
    tx(
        pool,
        102,
        "0x0102",
        RELAYER,
        ok(vec![sovereign_log(1, ORIGIN, F3)]),
    )
    .await;
    let s = settings(500);
    let mut st = State::default();
    drain(pool, &s, &mut st).await;

    assert_eq!(
        current_token(pool, 1, ORIGIN).await,
        (F3.to_string(), Some(1102))
    );
    assert_eq!(
        forms_of(pool, 1, ORIGIN).await,
        vec![
            (F1.to_string(), 1100, None),
            (F2.to_string(), 1101, None),
            (F3.to_string(), 1102, None)
        ]
    );
    let rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM rome_via.solgate_tokens WHERE chain_id = $1")
            .bind(CHAIN)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(rows, 1, "one current row per origin token");
}

#[tokio::test]
async fn the_latest_set_slot_wins_when_an_older_event_is_replayed() {
    let Some(db) = support::TestDb::new("via_s17_lw").await else {
        return;
    };
    let pool = &db.pool;
    tx(
        pool,
        100,
        "0x0100",
        RELAYER,
        ok(vec![sovereign_log(1, ORIGIN, F1)]),
    )
    .await;
    tx(
        pool,
        101,
        "0x0101",
        RELAYER,
        ok(vec![sovereign_log(1, ORIGIN, F2)]),
    )
    .await;
    tx(
        pool,
        102,
        "0x0102",
        RELAYER,
        ok(vec![sovereign_log(1, ORIGIN, F3)]),
    )
    .await;
    let s = settings(500);
    drain(pool, &s, &mut State::default()).await;

    // Replay only the middle event (the newest tx is gone from the tail): F3 stays current.
    sqlx::query("DELETE FROM rome_via.evm_tx_result WHERE chain_id = $1 AND tx_hash = '0x0102'")
        .bind(CHAIN)
        .execute(pool)
        .await
        .unwrap();
    reset_cursor(pool, Some(1100)).await;
    drain(pool, &s, &mut State::default()).await;
    assert_eq!(
        current_token(pool, 1, ORIGIN).await,
        (F3.to_string(), Some(1102))
    );
    assert_eq!(
        forms_of(pool, 1, ORIGIN).await.len(),
        3,
        "the forms are still all there"
    );
}

#[tokio::test]
async fn a_claim_before_its_new_wrapped_token_in_the_same_tx_gets_that_token_and_a_replay_fills_nulls(
) {
    let Some(db) = support::TestDb::new("via_s17_cl").await else {
        return;
    };
    let pool = &db.pool;
    // claimAsset emits ClaimEvent (log 0) before NewWrappedToken (log 1) for the first claim.
    tx(
        pool,
        100,
        "0x0100",
        RELAYER,
        ok(vec![
            claim_log(11, 1, ORIGIN, U1, 1000),
            mapping_log(1, ORIGIN, TOKEN),
        ]),
    )
    .await;
    let s = settings(500);
    drain(pool, &s, &mut State::default()).await;
    let got = transfers(pool).await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].5.as_deref(), Some(TOKEN), "{got:?}");

    // A row stored by the old worker has no token: a replay from the start fills it.
    sqlx::query("UPDATE rome_via.solgate_transfers SET rome_token = $2 WHERE chain_id = $1")
        .bind(CHAIN)
        .bind(None::<String>)
        .execute(pool)
        .await
        .unwrap();
    reset_cursor(pool, None).await;
    drain(pool, &s, &mut State::default()).await;
    let again = transfers(pool).await;
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].5.as_deref(), Some(TOKEN));
}

#[tokio::test]
async fn a_weth_re_point_moves_eth_and_keeps_the_old_weth_as_a_form() {
    let Some(db) = support::TestDb::new("via_s17_we").await else {
        return;
    };
    let pool = &db.pool;
    tx(
        pool,
        100,
        "0x0100",
        RELAYER,
        ok(vec![claim_log((1u128 << 64) | 9, 0, ZERO, U1, 70)]),
    )
    .await;
    tx(pool, 101, "0x0101", RELAYER, ok(vec![weth_log(NEW_WETH)])).await;
    tx(
        pool,
        102,
        "0x0102",
        RELAYER,
        ok(vec![claim_log((1u128 << 64) | 10, 0, ZERO, U1, 5)]),
    )
    .await;
    let s = settings(500);
    drain(pool, &s, &mut State::default()).await;

    let got = transfers(pool).await;
    assert_eq!(got.len(), 2);
    assert_eq!(
        got[0].5.as_deref(),
        Some(WETH),
        "before the first WETH event: the configured token"
    );
    assert_eq!(got[1].5.as_deref(), Some(NEW_WETH));
    assert_eq!(
        current_token(pool, 0, ZERO).await,
        (NEW_WETH.to_string(), Some(1101))
    );
    let forms: Vec<String> = forms_of(pool, 0, ZERO)
        .await
        .into_iter()
        .map(|f| f.0)
        .collect();
    assert_eq!(forms, vec![WETH.to_string(), NEW_WETH.to_string()]);
}

// ─── Held reads ──────────────────────────────────────────────────────────────────────────────

const ADAPTER_OLD: &str = "0x00000000000000000000000000000000000000b1";
const ADAPTER_NOW: &str = "0x00000000000000000000000000000000000000b2";
const GONE: &str = "0x00000000000000000000000000000000000000b3";
const WRAPPER: &str = "0x00000000000000000000000000000000000000b4";
const PLAIN: &str = "0x00000000000000000000000000000000000000b5";
const ORIGIN_2: &str = "0x00000000000000000000000000000000000000d5";

type Calls = Arc<Mutex<Vec<(String, String)>>>;
/// The block tag of every call, in call order.
type Blocks = Arc<Mutex<Vec<String>>>;

fn word(n: u128) -> String {
    format!("0x{}", w_u(n))
}
fn string_result(v: &str) -> String {
    let mut data = hex_of(v);
    while data.len() % 64 != 0 {
        data.push('0');
    }
    format!("0x{}{}{}", w_u(0x20), w_u(v.len() as u128), data)
}
fn hex_of(v: &str) -> String {
    v.bytes().map(|b| format!("{b:02x}")).collect()
}

/// A proxy stand-in: the call table maps (contract, selector) to a result; anything else reverts
/// (a JSON-RPC error, which the worker reads as a failed call). Every call is recorded.
async fn proxy(table: Vec<(&str, &str, String)>) -> (String, Calls) {
    let (url, calls, _) = proxy_with_blocks(table).await;
    (url, calls)
}

/// [`proxy`] that also records the block tag (`params[1]`) of every call.
async fn proxy_with_blocks(table: Vec<(&str, &str, String)>) -> (String, Calls, Blocks) {
    proxy_with_head(table, None).await
}

/// [`proxy_with_blocks`] that answers `eth_blockNumber` with `head` (an error without one).
async fn proxy_with_head(table: Vec<(&str, &str, String)>, head: Option<u64>) -> (String, Calls, Blocks) {
    let (url, calls, blocks, _) = proxy_with_logs(table, head, Some(Vec::new())).await;
    (url, calls, blocks)
}

/// The `(from, to)` blocks of every `eth_getLogs` the stand-in was asked.
type LogQueries = Arc<Mutex<Vec<(i64, i64)>>>;

/// [`proxy_with_head`] that also answers `eth_getLogs` like the Rome proxy: `logs` are the blocks
/// that hold a log of the asked addresses (`None`: the query is refused), a span over this
/// stand-in's own limit is refused with -32005, and every query is recorded.
async fn proxy_with_logs(
    table: Vec<(&str, &str, String)>,
    head: Option<u64>,
    logs: Option<Vec<i64>>,
) -> (String, Calls, Blocks, LogQueries) {
    let queries: LogQueries = Arc::new(Mutex::new(Vec::new()));
    let seen_queries = queries.clone();
    let logs = Arc::new(logs);
    let table: Arc<HashMap<(String, String), String>> = Arc::new(
        table
            .into_iter()
            .map(|(to, sel, r)| ((to.to_string(), sel.to_string()), r))
            .collect(),
    );
    let calls: Calls = Arc::new(Mutex::new(Vec::new()));
    let blocks: Blocks = Arc::new(Mutex::new(Vec::new()));
    let seen = calls.clone();
    let seen_blocks = blocks.clone();
    let app = Router::new().route(
        "/",
        post(move |Json(body): Json<serde_json::Value>| {
            let table = table.clone();
            let seen = seen.clone();
            let seen_blocks = seen_blocks.clone();
            let seen_queries = seen_queries.clone();
            let logs = logs.clone();
            async move {
                if body["method"] == "eth_getLogs" {
                    let hex = |k: &str| i64::from_str_radix(body["params"][0][k].as_str().unwrap().trim_start_matches("0x"), 16).unwrap();
                    let (from, to) = (hex("fromBlock"), hex("toBlock"));
                    seen_queries.lock().unwrap().push((from, to));
                    return match logs.as_ref() {
                        None => Json(json!({"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"no logs"}})),
                        Some(_) if to - from + 1 > 10_000 => {
                            Json(json!({"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"eth_getLogs block range too wide"}}))
                        }
                        Some(blocks) => {
                            let hits: Vec<_> = blocks
                                .iter()
                                .filter(|b| (from..=to).contains(*b))
                                .map(|b| json!({"address": BRIDGE, "blockNumber": format!("{b:#x}")}))
                                .collect();
                            Json(json!({"jsonrpc":"2.0","id":1,"result":hits}))
                        }
                    };
                }
                if body["method"] == "eth_blockNumber" {
                    return match head {
                        Some(h) => Json(json!({"jsonrpc":"2.0","id":1,"result":format!("{h:#x}")})),
                        None => Json(json!({"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"no head"}})),
                    };
                }
                let to = body["params"][0]["to"].as_str().unwrap_or_default().to_lowercase();
                let data = body["params"][0]["data"].as_str().unwrap_or_default();
                let sel = data.chars().take(10).collect::<String>();
                seen.lock().unwrap().push((to.clone(), sel.clone()));
                seen_blocks
                    .lock()
                    .unwrap()
                    .push(body["params"][1].as_str().unwrap_or_default().to_string());
                match table.get(&(to, sel)) {
                    Some(r) => Json(json!({"jsonrpc":"2.0","id":1,"result":r})),
                    None => Json(json!({"jsonrpc":"2.0","id":1,"error":{"code":3,"message":"execution reverted"}})),
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, calls, blocks, queries)
}

async fn held_of(pool: &PgPool, token: &str) -> Option<(String, String)> {
    sqlx::query_as(
        "SELECT held_raw::text, held_kind FROM rome_via.solgate_held WHERE chain_id = $1 AND rome_token = $2",
    )
    .bind(CHAIN)
    .bind(token)
    .fetch_optional(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn held_is_circulating_times_scale_for_an_adapter_and_total_supply_for_a_plain_token() {
    let Some(db) = support::TestDb::new("via_s17_hd").await else {
        return;
    };
    let pool = &db.pool;
    // O1 was mapped to GONE, then ADAPTER_OLD, then ADAPTER_NOW (current); GONE is then removed.
    // O2 is a default wrapped token. ROME_TOKEN is a Rome-origin token the bridge holds.
    tx(
        pool,
        100,
        "0x0100",
        RELAYER,
        ok(vec![sovereign_log(1, ORIGIN, GONE)]),
    )
    .await;
    tx(
        pool,
        101,
        "0x0101",
        RELAYER,
        ok(vec![sovereign_log(1, ORIGIN, ADAPTER_OLD)]),
    )
    .await;
    tx(
        pool,
        102,
        "0x0102",
        RELAYER,
        ok(vec![sovereign_log(1, ORIGIN, ADAPTER_NOW)]),
    )
    .await;
    tx(pool, 103, "0x0103", RELAYER, ok(vec![remove_log(GONE)])).await;
    tx(
        pool,
        104,
        "0x0104",
        RELAYER,
        ok(vec![mapping_log(1, ORIGIN_2, PLAIN)]),
    )
    .await;
    tx(
        pool,
        105,
        "0x0105",
        U3,
        ok(vec![out_log(BRIDGE, 74, ROME_TOKEN, 0, U3, 50, 4)]),
    )
    .await;

    let (url, calls) = proxy(vec![
        // adapters: scale() and circulating(); no totalSupply()
        (ADAPTER_OLD, "0xf51e181a", word(1000)),
        (ADAPTER_OLD, "0xf8718858", word(5)),
        (ADAPTER_NOW, "0xf51e181a", word(1000)),
        (ADAPTER_NOW, "0xf8718858", word(2750)),
        (ADAPTER_NOW, "0x95d89b41", string_result("DAI")),
        (ADAPTER_NOW, "0x313ce567", word(18)),
        (ADAPTER_NOW, "0xac210cc7", format!("0x{}", w_a(WRAPPER))),
        // a plain wrapped token: totalSupply() only
        (PLAIN, "0x18160ddd", word(123)),
        (PLAIN, "0x95d89b41", string_result("PLN")),
        (PLAIN, "0x313ce567", word(6)),
        // the Rome-origin token: balanceOf(bridge)
        (ROME_TOKEN, "0x70a08231", word(456)),
        (ROME_TOKEN, "0x95d89b41", string_result("RT")),
        (ROME_TOKEN, "0x313ce567", word(6)),
        // the removed form answers too, but must never be asked
        (GONE, "0xf51e181a", word(1)),
        (GONE, "0xf8718858", word(999)),
    ])
    .await;
    let mut s = settings(500);
    s.proxy_url = url;
    drain(pool, &s, &mut State::default()).await;

    let client = reqwest::Client::new();
    let mut backoff = HeldBackoff::for_interval(s.held_poll);
    let written = poll_held(pool, CHAIN, &s, &client, &mut backoff)
        .await
        .unwrap();
    assert_eq!(written, 4, "ADAPTER_OLD, ADAPTER_NOW, PLAIN, ROME_TOKEN");

    assert_eq!(
        held_of(pool, ADAPTER_NOW).await,
        Some(("2750000".into(), "wrapped_supply".into()))
    );
    assert_eq!(
        held_of(pool, ADAPTER_OLD).await,
        Some(("5000".into(), "wrapped_supply".into()))
    );
    assert_eq!(
        held_of(pool, PLAIN).await,
        Some(("123".into(), "wrapped_supply".into()))
    );
    assert_eq!(
        held_of(pool, ROME_TOKEN).await,
        Some(("456".into(), "held".into()))
    );
    assert_eq!(held_of(pool, GONE).await, None);
    assert!(
        calls.lock().unwrap().iter().all(|(to, _)| to != GONE),
        "a removed form gets no held read"
    );

    // The probe is stored: adapter + scale for the adapters, adapter = false for the plain token.
    let probes: Vec<(String, Option<bool>, Option<String>)> = sqlx::query_as(
        "SELECT rome_token, adapter, scale::text FROM rome_via.solgate_token_forms
         WHERE chain_id = $1 AND rome_token IN ($2, $3, $4) ORDER BY rome_token",
    )
    .bind(CHAIN)
    .bind(ADAPTER_OLD)
    .bind(ADAPTER_NOW)
    .bind(PLAIN)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(
        probes,
        vec![
            (
                ADAPTER_OLD.to_string(),
                Some(true),
                Some("1000".to_string())
            ),
            (
                ADAPTER_NOW.to_string(),
                Some(true),
                Some("1000".to_string())
            ),
            (PLAIN.to_string(), Some(false), None),
        ]
    );

    // The current token's facts are filled once.
    let facts: (Option<String>, Option<i32>, Option<String>) = sqlx::query_as(
        "SELECT symbol, decimals, wrapper FROM rome_via.solgate_tokens
         WHERE chain_id = $1 AND origin_network = 1 AND origin_address = $2",
    )
    .bind(CHAIN)
    .bind(ORIGIN)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(
        facts,
        (Some("DAI".into()), Some(18), Some(WRAPPER.to_string()))
    );
    let plain_wrapper: Option<String> = sqlx::query_scalar(
        "SELECT wrapper FROM rome_via.solgate_tokens WHERE chain_id = $1 AND origin_address = $2",
    )
    .bind(CHAIN)
    .bind(ORIGIN_2)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(plain_wrapper, None, "a token without wrapper() has none");

    // A second poll reads the held amounts again but does not probe or fetch facts again.
    let before = calls.lock().unwrap().len();
    poll_held(pool, CHAIN, &s, &client, &mut backoff)
        .await
        .unwrap();
    let new_calls: Vec<(String, String)> = calls.lock().unwrap()[before..].to_vec();
    assert!(
        !new_calls
            .iter()
            .any(|(to, sel)| to == ADAPTER_NOW && (sel == "0x95d89b41" || sel == "0xf51e181a")),
        "scale and the facts are cached: {new_calls:?}"
    );
}

#[tokio::test]
async fn a_slot_bigger_than_a_batch_is_read_whole() {
    let Some(db) = support::TestDb::new("via_s1_sgbgiant").await else {
        return;
    };
    let pool = &db.pool;
    // The start block, then one slot holding five txs, each an outbound transfer by U3.
    support::seed_block(pool, CHAIN, 1100, 0, 100, 1_700_000_100).await;
    support::seed_block(pool, CHAIN, 1101, 0, 101, 1_700_000_101).await;
    for k in 0..5u128 {
        let hash = format!("0x0101{k:02x}");
        support::seed_tx(pool, CHAIN, 1101, 0, k as i32, &hash, Some(U3), None).await;
        support::seed_result(
            pool,
            CHAIN,
            1101,
            &hash,
            &ok(vec![out_log(BRIDGE, 74, ROME_TOKEN, 0, U3, 50, k)]),
        )
        .await;
    }
    // batch_size 2 < 5 rows of the one slot.
    let s = settings(2);
    let mut st = State::default();
    drain(pool, &s, &mut st).await;
    assert_eq!(transfers(pool).await.len(), 5, "no row of the slot is skipped");
}


// ─── The books balance: reused deposit counts, BackwardLET, messages that carry ETH, held at the tail ───

const GAS: &str = "0x9bf3000000000000000000000000000000000001";
const ROSOL: &str = "0xad72000000000000000000000000000000000002";
const BACKWARD_LET: &str = "0x2f8b2f36ca0d63af2efffe9d5e728a61c2bc273a3fc0574d12b558a41f149555";

fn solana_on(batch_size: i64) -> Settings {
    Settings {
        solana: Some(SolanaSettings {
            factories: ["0x00000000000000000000000000000000000fac70".to_string()]
                .into_iter()
                .collect(),
            books: vec!["0x00000000000000000000000000000000000b00c1".to_string()],
        }),
        ..settings(batch_size)
    }
}

/// A BridgeEvent of any leaf type (0 asset, 1 message).
fn leaf_log(
    leaf: u128,
    origin_net: u128,
    origin: &str,
    dest_net: u128,
    dest: &str,
    amount: u128,
    count: u128,
) -> serde_json::Value {
    log(
        BRIDGE,
        BRIDGE_EVENT,
        format!(
            "0x{}{}{}{}{}{}{}{}{}",
            w_u(leaf),
            w_u(origin_net),
            w_a(origin),
            w_u(dest_net),
            w_a(dest),
            w_u(amount),
            w_u(0x100),
            w_u(count),
            w_u(0)
        ),
    )
}

fn backward_let_log(prev: u128, new: u128) -> serde_json::Value {
    log(
        BRIDGE,
        BACKWARD_LET,
        format!("0x{}{}{}{}", w_u(prev), w_u(0xaa), w_u(new), w_u(0xbb)),
    )
}

/// `(ref, slot, amount, rome_token, message)` of every stored row of a direction, by slot.
async fn rows_of(pool: &PgPool, table: &str, direction: Option<&str>) -> Vec<(String, i64, String, Option<String>, bool)> {
    let filter = direction.map_or(String::new(), |d| format!("AND direction = '{d}'"));
    sqlx::query_as(&format!(
        "SELECT ref::text, slot_number, amount::text, rome_token, message
         FROM rome_via.{table} WHERE chain_id = $1 {filter} ORDER BY slot_number, ref"
    ))
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn two_sends_with_one_deposit_count_in_different_slots_are_two_rows() {
    let Some(db) = support::TestDb::new("via_bal_dup").await else {
        return;
    };
    let pool = &db.pool;
    // A deposit count is used again after the tree is rolled back by one leaf: a gas-token send
    // and a later roSOL send both carry count 58.
    tx(
        pool,
        110,
        "0x0110",
        U1,
        ok(vec![out_log(BRIDGE, 0, GAS, 1, U1, 1_000_000_000_000_000, 58)]),
    )
    .await;
    tx(
        pool,
        111,
        "0x0111",
        U2,
        ok(vec![out_log(BRIDGE, 74, ROSOL, 0, U2, 1_000_000_000, 58)]),
    )
    .await;
    let mut st = State::default();
    drain(pool, &settings(500), &mut st).await;
    let got = transfers(pool).await;
    assert_eq!(got.len(), 2, "{got:?}");
    assert_eq!((got[0].1.as_str(), got[0].4.as_str(), got[0].7.as_str()), ("58", GAS, "1000000000000000"));
    assert_eq!((got[1].1.as_str(), got[1].4.as_str(), got[1].7.as_str()), ("58", ROSOL, "1000000000"));
    assert_eq!(got[1].6.as_deref(), Some(U2), "each keeps its own sender");
}

#[tokio::test]
async fn a_claim_logged_twice_in_one_slot_is_one_row() {
    let Some(db) = support::TestDb::new("via_bal_cl2").await else {
        return;
    };
    let pool = &db.pool;
    // claimAsset and its Rome system-tx copy: one slot, one globalIndex.
    let slot = 1110;
    support::seed_block(pool, CHAIN, slot, 0, 110, 1_700_000_110).await;
    let claim = ok(vec![claim_log((1u128 << 64) | 9, 0, ZERO, U1, 77)]);
    for (i, (hash, method)) in [("0x9116dc74", "0xccaa2d11"), ("0x6e0a4a3b", "0x46efa679")]
        .into_iter()
        .enumerate()
    {
        support::seed_tx(pool, CHAIN, slot, 0, i as i32, hash, Some(RELAYER), Some(method)).await;
        support::seed_result(pool, CHAIN, slot, hash, &claim).await;
    }
    drain(pool, &settings(500), &mut State::default()).await;
    assert_eq!(transfers(pool).await.len(), 1);
}

/// A rollback: a send at count 57 stays, A (count 58) moves, B (count 58 again, later slot)
/// stays. The same rows result from any batch size and from a replay.
#[tokio::test]
async fn a_backward_let_moves_only_the_earlier_sends_in_its_range() {
    let mut finals = Vec::new();
    for (n, batch) in [(0, 500), (1, 1), (2, 2)] {
        let Some(db) = support::TestDb::new(&format!("via_bal_bl{n}")).await else {
            return;
        };
        let pool = &db.pool;
        tx(pool, 108, "0x0108", U1, ok(vec![out_log(BRIDGE, 74, ROSOL, 0, U1, 5, 57)])).await;
        tx(pool, 110, "0x0110", U1, ok(vec![out_log(BRIDGE, 0, GAS, 1, U1, 1_000, 58)])).await;
        tx(pool, 112, "0x0112", RELAYER, ok(vec![backward_let_log(59, 58)])).await;
        tx(pool, 114, "0x0114", U2, ok(vec![out_log(BRIDGE, 74, ROSOL, 0, U2, 9, 58)])).await;
        let s = solana_on(batch);
        let mut st = State::default();
        drain(pool, &s, &mut st).await;
        let kept = rows_of(pool, "solgate_transfers", None).await;
        let moved = rows_of(pool, "solgate_rolled_back", None).await;
        assert_eq!(
            kept.iter().map(|r| (r.0.as_str(), r.1, r.2.as_str())).collect::<Vec<_>>(),
            vec![("57", 1108, "5"), ("58", 1114, "9")],
            "batch {batch}"
        );
        assert_eq!(
            moved.iter().map(|r| (r.0.as_str(), r.1, r.2.as_str())).collect::<Vec<_>>(),
            vec![("58", 1110, "1000")],
            "batch {batch}"
        );
        let by: (i64, String) = sqlx::query_as(
            "SELECT rolled_back_slot, rolled_back_tx FROM rome_via.solgate_rolled_back WHERE chain_id = $1",
        )
        .bind(CHAIN)
        .fetch_one(pool)
        .await
        .unwrap();
        assert_eq!(by, (1112, "0x0112".to_string()));
        if n == 0 {
            // A replay from the start block ends on the same rows.
            reset_cursor(pool, None).await;
            drain(pool, &s, &mut State::default()).await;
            assert_eq!(rows_of(pool, "solgate_transfers", None).await, kept);
            assert_eq!(rows_of(pool, "solgate_rolled_back", None).await, moved);
        }
        finals.push((kept, moved));
    }
    assert!(finals.windows(2).all(|w| w[0] == w[1]));
}

#[tokio::test]
async fn a_backward_let_does_nothing_with_the_solana_side_off() {
    let Some(db) = support::TestDb::new("via_bal_bloff").await else {
        return;
    };
    let pool = &db.pool;
    tx(pool, 110, "0x0110", U1, ok(vec![out_log(BRIDGE, 0, GAS, 1, U1, 1_000, 58)])).await;
    tx(pool, 112, "0x0112", RELAYER, ok(vec![backward_let_log(59, 58)])).await;
    drain(pool, &settings(500), &mut State::default()).await;
    assert_eq!(rows_of(pool, "solgate_transfers", None).await.len(), 1);
    assert!(rows_of(pool, "solgate_rolled_back", None).await.is_empty());
}

#[tokio::test]
async fn a_value_carrying_message_is_an_eth_transfer_with_the_solana_side_on() {
    for on in [true, false] {
        let Some(db) = support::TestDb::new(if on { "via_bal_msg1" } else { "via_bal_msg0" }).await
        else {
            return;
        };
        let pool = &db.pool;
        // claimMessage with 1e12 (an origin that is a Rome address, as a message sender would be)
        tx_calling(
            pool,
            110,
            "0x0110",
            RELAYER,
            "0xf5efcd79",
            ok(vec![claim_log((1u128 << 64) | 21, 74, ROME_TOKEN, U2, 1_000_000_000_000)]),
        )
        .await;
        // claimMessage without a value
        tx_calling(
            pool,
            111,
            "0x0111",
            RELAYER,
            "0xf5efcd79",
            ok(vec![claim_log((1u128 << 64) | 22, 74, ROME_TOKEN, U2, 0)]),
        )
        .await;
        // a message leaf with 5e11, and one without a value
        tx(
            pool,
            112,
            "0x0112",
            U1,
            ok(vec![leaf_log(1, 74, ROME_TOKEN, 1, U2, 500_000_000_000, 141)]),
        )
        .await;
        tx(pool, 113, "0x0113", U1, ok(vec![leaf_log(1, 74, ROME_TOKEN, 1, U2, 0, 142)])).await;
        let s = if on { solana_on(500) } else { settings(500) };
        drain(pool, &s, &mut State::default()).await;
        let got = rows_of(pool, "solgate_transfers", None).await;
        if !on {
            assert!(got.is_empty(), "switch off: {got:?}");
            continue;
        }
        assert_eq!(got.len(), 2, "{got:?}");
        let full: Vec<(String, String, i64, String, bool)> = sqlx::query_as(
            "SELECT direction, ref::text, origin_network, origin_address, message
             FROM rome_via.solgate_transfers WHERE chain_id = $1 ORDER BY direction",
        )
        .bind(CHAIN)
        .fetch_all(pool)
        .await
        .unwrap();
        assert_eq!(
            full,
            vec![
                ("in".into(), ((1u128 << 64) | 21).to_string(), 0, ZERO.into(), true),
                ("out".into(), "141".into(), 0, ZERO.into(), true),
            ]
        );
        assert!(got.iter().all(|r| r.3.as_deref() == Some(WETH)), "ETH rows carry the ETH token: {got:?}");
        // No token row came from the message's own origin.
        let tokens: Vec<(i64, String)> = sqlx::query_as(
            "SELECT origin_network, origin_address FROM rome_via.solgate_tokens WHERE chain_id = $1",
        )
        .bind(CHAIN)
        .fetch_all(pool)
        .await
        .unwrap();
        assert_eq!(tokens, vec![(0, ZERO.to_string())]);
    }
}

#[tokio::test]
async fn switching_off_restores_todays_rows() {
    let Some(db) = support::TestDb::new("via_bal_off").await else {
        return;
    };
    let pool = &db.pool;
    tx(pool, 110, "0x0110", U1, ok(vec![out_log(BRIDGE, 0, GAS, 1, U1, 1_000, 58)])).await;
    tx(pool, 112, "0x0112", RELAYER, ok(vec![backward_let_log(59, 58)])).await;
    tx(pool, 113, "0x0113", U1, ok(vec![leaf_log(1, 74, ROME_TOKEN, 1, U2, 7, 59)])).await;
    let on = solana_on(500);
    assert!(prepare_solana(pool, CHAIN, &on).await.unwrap());
    drain(pool, &on, &mut State::default()).await;
    assert_eq!(rows_of(pool, "solgate_rolled_back", None).await.len(), 1);
    assert_eq!(rows_of(pool, "solgate_transfers", None).await.len(), 1, "only the message row stays");

    prepare_solana(pool, CHAIN, &settings(500)).await.unwrap();
    let back = rows_of(pool, "solgate_transfers", None).await;
    assert_eq!(
        back.iter().map(|r| (r.0.as_str(), r.1, r.2.as_str(), r.4)).collect::<Vec<_>>(),
        vec![("58", 1110, "1000", false)],
        "the rolled-back send returns, the message row goes"
    );
    assert!(rows_of(pool, "solgate_rolled_back", None).await.is_empty());
    let markers: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker IN ('solgate_solana', 'solgate_solana_lists')",
    )
    .bind(CHAIN)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(markers, 0);
}

#[tokio::test]
async fn held_is_read_at_the_cursor_block_for_every_form() {
    let Some(db) = support::TestDb::new("via_bal_held").await else {
        return;
    };
    let pool = &db.pool;
    // O1 was mapped to GONE, then ADAPTER_NOW; GONE is then removed. With the Solana side on the
    // removed form is read too, and every call is made at the block of the tail cursor.
    tx(pool, 100, "0x0100", RELAYER, ok(vec![sovereign_log(1, ORIGIN, GONE)])).await;
    tx(pool, 101, "0x0101", RELAYER, ok(vec![sovereign_log(1, ORIGIN, ADAPTER_NOW)])).await;
    tx(pool, 102, "0x0102", RELAYER, ok(vec![remove_log(GONE)])).await;
    tx(pool, 103, "0x0103", RELAYER, ok(vec![mapping_log(1, ORIGIN_2, PLAIN)])).await;
    tx(pool, 104, "0x0104", U3, ok(vec![out_log(BRIDGE, 74, ROME_TOKEN, 0, U3, 50, 4)])).await;
    let (url, calls, blocks) = proxy_with_blocks(vec![
        (GONE, "0xf51e181a", word(1)),
        (GONE, "0xf8718858", word(999)),
        (ADAPTER_NOW, "0xf51e181a", word(1000)),
        (ADAPTER_NOW, "0xf8718858", word(2750)),
        (PLAIN, "0x18160ddd", word(123)),
        (ROME_TOKEN, "0x70a08231", word(456)),
    ])
    .await;
    let mut s = solana_on(500);
    s.proxy_url = url;
    drain(pool, &s, &mut State::default()).await;

    let client = reqwest::Client::new();
    let mut backoff = HeldBackoff::for_interval(s.held_poll);
    let written = poll_held(pool, CHAIN, &s, &client, &mut backoff).await.unwrap();
    assert_eq!(written, 4, "GONE too");
    assert_eq!(held_of(pool, GONE).await, Some(("999".into(), "wrapped_supply".into())));

    // The cursor is at the last slot (1104); the block at or below it is 104 = 0x68.
    let held_calls: Vec<String> = calls
        .lock()
        .unwrap()
        .iter()
        .zip(blocks.lock().unwrap().iter())
        .filter(|((_, sel), _)| ["0x70a08231", "0x18160ddd", "0xf51e181a", "0xf8718858"].contains(&sel.as_str()))
        .map(|(_, b)| b.clone())
        .collect();
    assert!(!held_calls.is_empty());
    assert!(held_calls.iter().all(|b| b == "0x68"), "{held_calls:?}");
    let marks: Vec<(String, Option<i64>, Option<i64>)> = sqlx::query_as(
        "SELECT rome_token, as_of_slot, as_of_block FROM rome_via.solgate_held WHERE chain_id = $1 ORDER BY rome_token",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(marks.len(), 4);
    assert!(marks.iter().all(|m| m.1 == Some(1104) && m.2 == Some(104)), "{marks:?}");

    // With the switch off the reads are at "latest" and carry no mark.
    let (url, _, blocks) = proxy_with_blocks(vec![(PLAIN, "0x18160ddd", word(123))]).await;
    let mut off = settings(500);
    off.proxy_url = url;
    sqlx::query("DELETE FROM rome_via.solgate_held WHERE chain_id = $1").bind(CHAIN).execute(pool).await.unwrap();
    poll_held(pool, CHAIN, &off, &client, &mut HeldBackoff::for_interval(off.held_poll)).await.unwrap();
    assert!(blocks.lock().unwrap().iter().all(|b| b == "latest"));
    let mark: (Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT as_of_slot, as_of_block FROM rome_via.solgate_held WHERE chain_id = $1 AND rome_token = $2",
    )
    .bind(CHAIN)
    .bind(PLAIN)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(mark, (None, None));
}

// ─── The held read on a quiet chain: the cursor lags the head by more than the proxy's window ───

/// via-sync's cursors on a quiet chain: `evm_tx_result` stops at the last transaction's slot,
/// `eth_block` runs on over the empty blocks.
async fn set_cursors(pool: &PgPool, tx_slot: i64, block_slot: i64) {
    for (table, slot) in [("evm_tx_result", tx_slot), ("eth_block", block_slot)] {
        sqlx::query(
            "INSERT INTO rome_via.sync_cursors (chain_id, table_name, last_synced_slot) VALUES ($1, $2, $3)
             ON CONFLICT (chain_id, table_name) DO UPDATE SET last_synced_slot = EXCLUDED.last_synced_slot",
        )
        .bind(CHAIN)
        .bind(table)
        .bind(slot)
        .execute(pool)
        .await
        .unwrap();
    }
}

/// Two forms (a plain wrapped token and a Rome-origin token) and the tail drained to slot 1104.
async fn quiet_chain(pool: &PgPool) -> Settings {
    tx(pool, 100, "0x0100", RELAYER, ok(vec![mapping_log(1, ORIGIN, PLAIN)])).await;
    tx(pool, 104, "0x0104", U3, ok(vec![out_log(BRIDGE, 74, ROME_TOKEN, 0, U3, 50, 4)])).await;
    let mut s = solana_on(500);
    drain(pool, &s, &mut State::default()).await;
    s.proxy_url = String::new();
    s
}

fn held_blocks(calls: &Calls, blocks: &Blocks) -> Vec<String> {
    calls
        .lock()
        .unwrap()
        .iter()
        .zip(blocks.lock().unwrap().iter())
        .filter(|((_, sel), _)| ["0x70a08231", "0x18160ddd"].contains(&sel.as_str()))
        .map(|(_, b)| b.clone())
        .collect()
}

/// No held-amount call (`totalSupply` / `balanceOf`) was made; token fact reads may be.
fn no_held_reads(calls: &Calls) -> bool {
    calls.lock().unwrap().iter().all(|(_, sel)| sel != "0x18160ddd" && sel != "0x70a08231")
}

async fn marks(pool: &PgPool) -> Vec<(String, Option<i64>, Option<i64>)> {
    sqlx::query_as(
        "SELECT rome_token, as_of_slot, as_of_block FROM rome_via.solgate_held WHERE chain_id = $1 ORDER BY rome_token",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

const HELD_TABLE: [(&str, &str, &str); 2] = [(PLAIN, "0x18160ddd", "123"), (ROME_TOKEN, "0x70a08231", "456")];

fn held_table() -> Vec<(&'static str, &'static str, String)> {
    HELD_TABLE.iter().map(|(to, sel, n)| (*to, *sel, word(n.parse().unwrap()))).collect()
}

#[tokio::test]
async fn a_quiet_chain_reads_held_at_the_latest_indexed_block_beyond_the_window() {
    let Some(db) = support::TestDb::new("via_held_quiet").await else {
        return;
    };
    let pool = &db.pool;
    let mut s = quiet_chain(pool).await;
    // The state via-sync leaves on an idle chain: the evm_tx_result cursor is the last tx's slot
    // (1104), the eth_block copy has run on to block 5000 (slot 6000), nothing newer in evm_tx_result.
    // The proxy's head is 5005: block 104 is 4901 blocks behind it.
    support::seed_block(pool, CHAIN, 6000, 0, 5000, 1_700_005_000).await;
    set_cursors(pool, 1104, 6000).await;
    let (url, calls, blocks, queries) = proxy_with_logs(held_table(), Some(5005), Some(Vec::new())).await;
    s.proxy_url = url;
    let client = reqwest::Client::new();
    let mut backoff = HeldBackoff::for_interval(s.held_poll);
    let written = poll_held(pool, CHAIN, &s, &client, &mut backoff).await.unwrap();
    assert_eq!(written, 2);
    let held = held_blocks(&calls, &blocks);
    assert!(!held.is_empty() && held.iter().all(|b| b == "0x1388"), "{held:?}");
    assert_eq!(held_of(pool, ROME_TOKEN).await, Some(("456".into(), "held".into())));
    // The slot stays the cursor's (the API's cursor check and its slot rule are unchanged).
    let m = marks(pool).await;
    assert_eq!(m.len(), 2);
    assert!(m.iter().all(|r| r.1 == Some(1104) && r.2 == Some(5000)), "{m:?}");
    // The proxy was asked for the logs after the cursor's block, up to the read's block.
    assert_eq!(*queries.lock().unwrap(), vec![(105, 5000)]);

    // The next poll asks again only about the newest window of the stretch it found quiet.
    poll_held(pool, CHAIN, &s, &client, &mut backoff).await.unwrap();
    assert_eq!(*queries.lock().unwrap(), vec![(105, 5000), (4001, 5000)]);
}

#[tokio::test]
async fn a_long_quiet_stretch_is_checked_in_spans_the_proxy_accepts() {
    let Some(db) = support::TestDb::new("via_held_span").await else {
        return;
    };
    let pool = &db.pool;
    let mut s = quiet_chain(pool).await;
    support::seed_block(pool, CHAIN, 31_000, 0, 30_000, 1_700_030_000).await;
    set_cursors(pool, 1104, 31_000).await;
    let (url, calls, blocks, queries) = proxy_with_logs(held_table(), Some(30_005), Some(Vec::new())).await;
    s.proxy_url = url;
    let client = reqwest::Client::new();
    let mut backoff = HeldBackoff::for_interval(s.held_poll);
    assert_eq!(poll_held(pool, CHAIN, &s, &client, &mut backoff).await.unwrap(), 2);
    let held = held_blocks(&calls, &blocks);
    assert!(held.iter().all(|b| b == "0x7530"), "{held:?}");
    let q = queries.lock().unwrap().clone();
    assert_eq!(q, vec![(105, 10_104), (10_105, 20_104), (20_105, 30_000)]);
}

#[tokio::test]
async fn a_bridge_log_after_the_cursor_that_is_not_copied_yet_keeps_the_read_at_the_cursor() {
    let Some(db) = support::TestDb::new("via_held_pinned").await else {
        return;
    };
    let pool = &db.pool;
    let mut s = quiet_chain(pool).await;
    // via-sync has copied eth_block past block 5000 (slot 6000) but not yet that block's
    // evm_tx_result row: the evm_tx_result cursor is still at the last copied tx, and the tail has
    // nothing above its cursor. The chain holds a bridge log in block 4000.
    support::seed_block(pool, CHAIN, 6000, 0, 5000, 1_700_005_000).await;
    set_cursors(pool, 1104, 6000).await;
    let client = reqwest::Client::new();
    let mut backoff = HeldBackoff::for_interval(s.held_poll);

    // Head far ahead: the cursor's block (104) is out of the window and the read cannot move: nothing is read.
    let (url, calls, _, queries) = proxy_with_logs(held_table(), Some(5005), Some(vec![4000])).await;
    s.proxy_url = url;
    assert_eq!(poll_held(pool, CHAIN, &s, &client, &mut backoff).await.unwrap(), 0);
    assert!(no_held_reads(&calls), "no held read is made");
    assert_eq!(*queries.lock().unwrap(), vec![(105, 5000)]);

    // A window wide enough for block 104 reads there, never past the log.
    s.held_window = 10_000;
    let (url, calls, blocks, _) = proxy_with_logs(held_table(), Some(5005), Some(vec![4000])).await;
    s.proxy_url = url;
    assert_eq!(poll_held(pool, CHAIN, &s, &client, &mut backoff).await.unwrap(), 2);
    let held = held_blocks(&calls, &blocks);
    assert!(!held.is_empty() && held.iter().all(|b| b == "0x68"), "{held:?}");
    assert!(marks(pool).await.iter().all(|r| r.1 == Some(1104) && r.2 == Some(104)));
}

#[tokio::test]
async fn a_proxy_that_refuses_the_log_query_keeps_the_read_at_the_cursor() {
    let Some(db) = support::TestDb::new("via_held_nologs").await else {
        return;
    };
    let pool = &db.pool;
    let mut s = quiet_chain(pool).await;
    support::seed_block(pool, CHAIN, 6000, 0, 5000, 1_700_005_000).await;
    set_cursors(pool, 1104, 6000).await;
    let (url, calls, _, _) = proxy_with_logs(held_table(), Some(5005), None).await;
    s.proxy_url = url;
    let client = reqwest::Client::new();
    let mut backoff = HeldBackoff::for_interval(s.held_poll);
    assert_eq!(poll_held(pool, CHAIN, &s, &client, &mut backoff).await.unwrap(), 0);
    assert!(no_held_reads(&calls));
}

#[tokio::test]
async fn a_block_outside_the_window_is_not_read_and_the_last_values_stay() {
    let Some(db) = support::TestDb::new("via_held_window").await else {
        return;
    };
    let pool = &db.pool;
    let mut s = quiet_chain(pool).await;
    let client = reqwest::Client::new();
    let mut backoff = HeldBackoff::for_interval(s.held_poll);

    let (url, _, _) = proxy_with_head(held_table(), Some(150)).await;
    s.proxy_url = url;
    assert_eq!(poll_held(pool, CHAIN, &s, &client, &mut backoff).await.unwrap(), 2);

    // A bridge log after the cursor pins the read to block 104; the head is now far ahead and the
    // values the proxy would answer differ. Nothing is read, nothing changes, on every poll.
    support::seed_block(pool, CHAIN, 6000, 0, 5000, 1_700_005_000).await;
    set_cursors(pool, 1104, 6000).await;
    let (url, calls, _, _) = proxy_with_logs(
        vec![
            (PLAIN, "0x18160ddd", word(999)),
            (ROME_TOKEN, "0x70a08231", word(999)),
            (PLAIN, "0x95d89b41", string_result("PLN")),
            (PLAIN, "0x313ce567", word(6)),
        ],
        Some(5005),
        Some(vec![5000]),
    )
    .await;
    s.proxy_url = url;
    for _ in 0..2 {
        assert_eq!(poll_held(pool, CHAIN, &s, &client, &mut backoff).await.unwrap(), 0);
    }
    assert!(
        calls.lock().unwrap().iter().all(|(_, sel)| sel != "0x18160ddd" && sel != "0x70a08231"),
        "only the head, the logs and the token facts are asked, no held read is made"
    );
    // The token facts are still filled while the held read is skipped.
    let facts: (Option<String>, Option<i32>) = sqlx::query_as(
        "SELECT symbol, decimals FROM rome_via.solgate_tokens WHERE chain_id = $1 AND origin_address = $2",
    )
    .bind(CHAIN)
    .bind(ORIGIN)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(facts, (Some("PLN".into()), Some(6)));
    assert_eq!(held_of(pool, PLAIN).await, Some(("123".into(), "wrapped_supply".into())));
    assert_eq!(held_of(pool, ROME_TOKEN).await, Some(("456".into(), "held".into())));

    // A larger window setting lets the same read through.
    s.held_window = 10_000;
    assert_eq!(poll_held(pool, CHAIN, &s, &client, &mut backoff).await.unwrap(), 2);
    assert_eq!(held_of(pool, PLAIN).await, Some(("999".into(), "wrapped_supply".into())));
}

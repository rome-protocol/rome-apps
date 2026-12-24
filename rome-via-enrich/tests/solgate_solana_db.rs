// The Solana side of the solgate_bridge worker against a real Postgres (switch `solgate_solana`):
// the Solana wallet of each transfer (signer of the tx, recipient probe, re-probe), the mint rows of
// the SPL Adapter Factory and the Asset Book (only from their own emitters, the first copied-out
// record wins, a replay changes nothing), the held-poll book reads (`live`), and the replay marker,
// including off -> on -> off -> on, where what the off window skipped comes back.
//
// Needs a Postgres (see tests/support); skips without one outside CI.

mod support;

use axum::routing::post;
use axum::{Json, Router};
use rome_via_enrich::workers::solgate_bridge::{
    origin_key, poll_batch, poll_mints, prepare_solana, reprobe_wallets, HeldBackoff,
    Polled, Settings, SolanaSettings, State, SOLANA_LISTS, SOLANA_MARKER,
};
use serde_json::json;
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const CHAIN: i64 = 5151;
const BRIDGE: &str = "0x5366000000000000000000000000000000d061af";
const FACTORY: &str = "0x00000000000000000000000000000000000fac70";
const BOOK: &str = "0x0000000000000000000000000000000000000b00";
const OLD_BOOK: &str = "0x0000000000000000000000000000000000000b01";
const OTHER_EMITTER: &str = "0x6666666666666666666666666666666666666666";
const RELAYER: &str = "0x00000000000000000000000000000000000000b2";
const U1: &str = "0x00000000000000000000000000000000000000a1";
const U2: &str = "0x00000000000000000000000000000000000000a2";
const U3: &str = "0x00000000000000000000000000000000000000a3";
const ORIGIN: &str = "0x00000000000000000000000000000000000000d4";
const ROME_TOKEN: &str = "0x00000000000000000000000000000000000000f6";
const WETH: &str = "0x00000000000000000000000000000000000000e5";

const BRIDGE_EVENT: &str = "0x501781209a1f8899323b96b4ef08b168df93e0a90c673d1e4cce39366cb62f9b";
const CLAIM_EVENT: &str = "0x1df3f2a973a00d6635911755c260704e95e8a5876997546798770f76396fda4d";
const SET_UP: &str = "0x4666d47a169f431d2eba508190ce991824c772bb4ab7457ab20cd9141f28dd5f";
const EVM_BORN_MINT: &str = "0x9191e131117174554129ea14463648e9a1f089971060a77f99a6a17d6d18fbd9";
const MINT_RECORDED: &str = "0x1defe2d95d160671e0e1f71f1db432cc2d5af9885823ef70131a0ba0d0138dce";

fn w_u(n: u128) -> String {
    format!("{n:064x}")
}
fn w_a(a: &str) -> String {
    format!("{:0>64}", a.trim_start_matches("0x"))
}
fn addr(n: u32) -> String {
    format!("0x{n:040x}")
}
fn mint_hex(n: u8) -> String {
    hex_bytes(&[n; 32])
}
fn mint_b58(n: u8) -> String {
    bs58::encode([n; 32]).into_string()
}
fn hex_bytes(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}
fn ok(logs: Vec<serde_json::Value>) -> serde_json::Value {
    json!({ "exit_reason": { "code": 0, "reason": "Succeed(Stopped)" }, "logs": logs })
}
fn topics_log(emitter: &str, topics: Vec<String>, data: String) -> serde_json::Value {
    json!({ "address": emitter, "topics": topics, "data": data })
}
fn out_log(origin_net: u128, origin: &str, dest_net: u128, dest: &str, amount: u128, count: u128) -> serde_json::Value {
    topics_log(
        BRIDGE,
        vec![BRIDGE_EVENT.to_string()],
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
fn claim_log(global_index: u128, origin_net: u128, origin: &str, dest: &str, amount: u128) -> serde_json::Value {
    topics_log(
        BRIDGE,
        vec![CLAIM_EVENT.to_string()],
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
fn set_up_log(emitter: &str, net: u128, origin: &str, adapter: &str, wrapper: &str) -> serde_json::Value {
    topics_log(
        emitter,
        vec![SET_UP.to_string(), format!("0x{}", w_u(net)), format!("0x{}", w_a(origin))],
        format!("0x{}{}", w_a(adapter), w_a(wrapper)),
    )
}
fn born_log(emitter: &str, mint: u8, net: u32, origin: &str) -> serde_json::Value {
    topics_log(
        emitter,
        vec![
            EVM_BORN_MINT.to_string(),
            format!("0x{}", mint_hex(mint)),
            origin_key(i64::from(net), origin).unwrap(),
        ],
        "0x".to_string(),
    )
}
fn recorded_log(emitter: &str, mint: u8, wrapper: &str, cls: u128) -> serde_json::Value {
    topics_log(
        emitter,
        vec![
            MINT_RECORDED.to_string(),
            format!("0x{}", mint_hex(mint)),
            format!("0x{}", w_a(wrapper)),
        ],
        format!("0x{}{}", w_u(cls), w_u(0)),
    )
}

fn settings(solana: bool) -> Settings {
    Settings {
        bridge: BRIDGE.to_string(),
        network_id: 74,
        start_block: 100,
        weth_token: Some(WETH.to_string()),
        relayers: [RELAYER.to_string()].into_iter().collect(),
        held_poll: Duration::from_secs(600),
        held_window: 1000,
        proxy_url: "http://localhost:9090".to_string(),
        batch_size: 500,
        solana: solana.then(|| SolanaSettings {
            factories: [FACTORY.to_string()].into_iter().collect(),
            books: vec![BOOK.to_string(), OLD_BOOK.to_string()],
        }),
    }
}

/// A block holding one tx with a stored result: slot = number + 1000, block time = 1.7e9 + number.
async fn tx(pool: &PgPool, number: i64, hash: &str, from: &str, result: serde_json::Value) {
    let slot = number + 1000;
    support::seed_block(pool, CHAIN, slot, 0, number, 1_700_000_000 + number).await;
    support::seed_tx(pool, CHAIN, slot, 0, 0, hash, Some(from), None).await;
    support::seed_result(pool, CHAIN, slot, hash, &result).await;
}

/// A tx signed by a Solana wallet (`origination` and `solana_signer` of the `evm_tx` row).
async fn solana_tx(pool: &PgPool, number: i64, hash: &str, from: &str, signer: &str, result: serde_json::Value) {
    tx(pool, number, hash, from, result).await;
    mark_solana(pool, CHAIN, hash, signer).await;
}

async fn mark_solana(pool: &PgPool, chain: i64, hash: &str, signer: &str) {
    sqlx::query(
        "UPDATE rome_via.evm_tx SET origination = 'solana', solana_signer = $3 WHERE chain_id = $1 AND tx_hash = $2",
    )
    .bind(chain)
    .bind(hash)
    .bind(signer)
    .execute(pool)
    .await
    .unwrap();
}

async fn drain(pool: &PgPool, s: &Settings, st: &mut State) {
    for _ in 0..20 {
        match poll_batch(pool, CHAIN, s, st).await.expect("poll") {
            Polled::Idle | Polled::Batch { full: false, .. } => return,
            _ => {}
        }
    }
    panic!("the worker did not settle");
}

/// `(direction, ref, solana_wallet)` of every transfer, in slot order.
async fn wallets(pool: &PgPool) -> Vec<(String, String, Option<String>)> {
    sqlx::query_as(
        "SELECT direction, ref::text, solana_wallet FROM rome_via.solgate_transfers
         WHERE chain_id = $1 ORDER BY slot_number, direction, ref",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn cursor_of(pool: &PgPool, worker: &str) -> Option<i64> {
    sqlx::query_scalar("SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2")
        .bind(CHAIN)
        .bind(worker)
        .fetch_optional(pool)
        .await
        .unwrap()
}

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

/// The history every wallet test reads: three Solana-signed or probed transfers and two that are not.
async fn seed_wallet_history(pool: &PgPool) {
    // U3 signed a Solana-originated tx before the bridge start block: the probe finds it.
    solana_tx(pool, 90, "0x0090", U3, "SolWallet3", ok(vec![])).await;
    // out: sent by U1 from a Solana wallet.
    solana_tx(pool, 100, "0x0100", U1, "SolWallet1", ok(vec![out_log(74, ROME_TOKEN, 0, U1, 10, 1)])).await;
    // out: sent by U2 with an ECDSA key.
    tx(pool, 101, "0x0101", U2, ok(vec![out_log(74, ROME_TOKEN, 0, U2, 20, 2)])).await;
    // out: a Solana-signed tx from a relayer is never a user's.
    solana_tx(pool, 102, "0x0102", RELAYER, "RelayerSol", ok(vec![out_log(74, ROME_TOKEN, 0, U1, 30, 3)])).await;
    // in: claimed by U1 itself, from its Solana wallet.
    solana_tx(pool, 103, "0x0103", U1, "SolWallet1", ok(vec![claim_log(1, 0, ORIGIN, U1, 40)])).await;
    // in: relayed into U3, who has signed on Rome (found by the probe).
    tx(pool, 104, "0x0104", RELAYER, ok(vec![claim_log(2, 0, ORIGIN, U3, 50)])).await;
    // in: relayed into U2, who never signed from a Solana wallet.
    tx(pool, 105, "0x0105", RELAYER, ok(vec![claim_log(3, 0, ORIGIN, U2, 60)])).await;
}

#[tokio::test]
async fn a_transfers_solana_wallet_is_the_signer_or_the_recipients_own() {
    let Some(db) = support::TestDb::new("via_sol_wallet").await else {
        return;
    };
    let pool = &db.pool;
    seed_wallet_history(pool).await;
    let s = settings(true);
    assert!(prepare_solana(pool, CHAIN, &s).await.unwrap(), "no marker: a replay starts");
    drain(pool, &s, &mut State::default()).await;

    assert_eq!(
        wallets(pool).await,
        vec![
            ("out".to_string(), "1".to_string(), some("SolWallet1")),
            ("out".to_string(), "2".to_string(), None),
            ("out".to_string(), "3".to_string(), None),
            ("in".to_string(), "1".to_string(), some("SolWallet1")),
            ("in".to_string(), "2".to_string(), some("SolWallet3")),
            ("in".to_string(), "3".to_string(), None),
        ]
    );
}

#[tokio::test]
async fn the_probe_looks_only_at_this_chain() {
    let Some(db) = support::TestDb::new("via_sol_probe_chain").await else {
        return;
    };
    let pool = &db.pool;
    // U3 signed from a Solana wallet on ANOTHER chain only.
    support::seed_block(pool, CHAIN + 1, 1090, 0, 90, 1_700_000_090).await;
    support::seed_tx(pool, CHAIN + 1, 1090, 0, 0, "0x0090", Some(U3), None).await;
    mark_solana(pool, CHAIN + 1, "0x0090", "OtherChainWallet").await;
    tx(pool, 104, "0x0104", RELAYER, ok(vec![claim_log(2, 0, ORIGIN, U3, 50)])).await;
    let s = settings(true);
    prepare_solana(pool, CHAIN, &s).await.unwrap();
    drain(pool, &s, &mut State::default()).await;
    assert_eq!(wallets(pool).await, vec![("in".to_string(), "2".to_string(), None)]);
    assert_eq!(reprobe_wallets(pool, CHAIN).await.unwrap(), 0, "the re-probe is scoped the same way");
}

#[tokio::test]
async fn with_the_switch_off_no_wallet_and_no_mint_is_written() {
    let Some(db) = support::TestDb::new("via_sol_off").await else {
        return;
    };
    let pool = &db.pool;
    seed_wallet_history(pool).await;
    tx(pool, 110, "0x0110", RELAYER, ok(vec![set_up_log(FACTORY, 1, ORIGIN, &addr(0xada), &addr(0xa0b)), born_log(BOOK, 1, 1, ORIGIN), recorded_log(BOOK, 2, &addr(0xa0c), 0)])).await;
    let s = settings(false);
    assert!(!prepare_solana(pool, CHAIN, &s).await.unwrap());
    drain(pool, &s, &mut State::default()).await;
    assert!(wallets(pool).await.iter().all(|w| w.2.is_none()), "today's rows, no wallet");
    assert_eq!(wallets(pool).await.len(), 6);
    let mints: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM rome_via.solgate_mints").fetch_one(pool).await.unwrap();
    assert_eq!(mints, 0);
    assert_eq!(cursor_of(pool, SOLANA_MARKER).await, None, "no marker");
}

#[tokio::test]
async fn a_replay_fills_the_wallet_of_rows_stored_without_one() {
    let Some(db) = support::TestDb::new("via_sol_replay").await else {
        return;
    };
    let pool = &db.pool;
    seed_wallet_history(pool).await;
    // Today's worker: rows without a wallet.
    let off = settings(false);
    drain(pool, &off, &mut State::default()).await;
    assert!(wallets(pool).await.iter().all(|w| w.2.is_none()));
    let newest = 1000 + 105;

    // Switch on: the marker holds the newest slot; the cursor is gone, so the tail replays.
    let on = settings(true);
    assert!(prepare_solana(pool, CHAIN, &on).await.unwrap());
    assert_eq!(cursor_of(pool, SOLANA_MARKER).await, Some(newest));
    assert_eq!(cursor_of(pool, "solgate_bridge").await, None);
    drain(pool, &on, &mut State::default()).await;
    let filled = wallets(pool).await;
    assert_eq!(filled.iter().filter(|w| w.2.is_some()).count(), 3);
    assert!(cursor_of(pool, "solgate_bridge").await.unwrap() >= newest, "the cursor reached the marker");

    // A restart with the marker present replays nothing.
    let cursor = cursor_of(pool, "solgate_bridge").await;
    assert!(!prepare_solana(pool, CHAIN, &on).await.unwrap());
    assert_eq!(cursor_of(pool, "solgate_bridge").await, cursor);
    assert_eq!(cursor_of(pool, SOLANA_MARKER).await, Some(newest));
}

#[tokio::test]
async fn on_off_on_brings_back_what_the_off_window_skipped() {
    let Some(db) = support::TestDb::new("via_sol_onoffon").await else {
        return;
    };
    let pool = &db.pool;
    let on = settings(true);
    let off = settings(false);

    // Phase 1, on: a Solana-signed send and a mint.
    solana_tx(pool, 100, "0x0100", U1, "SolWallet1", ok(vec![out_log(74, ROME_TOKEN, 0, U1, 10, 1)])).await;
    tx(pool, 101, "0x0101", RELAYER, ok(vec![recorded_log(BOOK, 1, &addr(0xa01), 0)])).await;
    prepare_solana(pool, CHAIN, &on).await.unwrap();
    drain(pool, &on, &mut State::default()).await;
    assert_eq!(wallets(pool).await[0].2, some("SolWallet1"));
    let mints = |pool: &PgPool| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, String>("SELECT token FROM rome_via.solgate_mints WHERE chain_id = $1 ORDER BY token")
                .bind(CHAIN)
                .fetch_all(&pool)
                .await
                .unwrap()
        }
    };
    assert_eq!(mints(pool).await, vec![addr(0xa01)]);
    assert!(cursor_of(pool, SOLANA_MARKER).await.is_some());

    // Phase 2, started off: the marker is deleted; the tail keeps moving and stores the transfer
    // without a wallet and the mint not at all.
    assert!(!prepare_solana(pool, CHAIN, &off).await.unwrap());
    assert_eq!(cursor_of(pool, SOLANA_MARKER).await, None);
    solana_tx(pool, 110, "0x0110", U2, "SolWallet2", ok(vec![out_log(74, ROME_TOKEN, 0, U2, 20, 2)])).await;
    tx(pool, 111, "0x0111", RELAYER, ok(vec![recorded_log(BOOK, 2, &addr(0xa02), 0)])).await;
    drain(pool, &off, &mut State::default()).await;
    let w = wallets(pool).await;
    assert_eq!((w[1].1.as_str(), w[1].2.clone()), ("2", None), "the off window stored no wallet");
    assert_eq!(mints(pool).await, vec![addr(0xa01)], "and no mint");

    // Phase 3, on again: the marker is gone, so the tail replays; the off window comes back.
    assert!(prepare_solana(pool, CHAIN, &on).await.unwrap());
    drain(pool, &on, &mut State::default()).await;
    let w = wallets(pool).await;
    assert_eq!(w[0].2, some("SolWallet1"));
    assert_eq!(w[1].2, some("SolWallet2"));
    assert_eq!(mints(pool).await, vec![addr(0xa01), addr(0xa02)]);

    // Another start with the switch on and the marker present: nothing replays.
    assert!(!prepare_solana(pool, CHAIN, &on).await.unwrap());
}

#[tokio::test]
async fn a_changed_factory_or_book_list_replays_the_tail() {
    let Some(db) = support::TestDb::new("via_sol_lists").await else {
        return;
    };
    let pool = &db.pool;
    let on = settings(true);
    // A factory not listed yet: its SetUp and EvmBornMint pass the tail and are ignored.
    let new_factory = addr(0xfac9);
    let (a1, w1) = (addr(0xada1), addr(0xa0b1));
    tx(pool, 130, "0x0130", RELAYER, ok(vec![set_up_log(&new_factory, 1, ORIGIN, &a1, &w1), born_log(BOOK, 1, 1, ORIGIN)])).await;
    assert!(prepare_solana(pool, CHAIN, &on).await.unwrap());
    drain(pool, &on, &mut State::default()).await;
    let mints: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM rome_via.solgate_mints").fetch_one(pool).await.unwrap();
    assert_eq!(mints, 0, "an unlisted factory writes nothing");
    let fp = cursor_of(pool, SOLANA_LISTS).await;
    assert_eq!(fp, Some(on.solana.as_ref().unwrap().fingerprint()));

    // Same lists, restart: nothing replays. A reordered book list is the same set: nothing either.
    let cursor = cursor_of(pool, "solgate_bridge").await;
    assert!(!prepare_solana(pool, CHAIN, &on).await.unwrap());
    let mut reordered = settings(true);
    reordered.solana.as_mut().unwrap().books.reverse();
    assert!(!prepare_solana(pool, CHAIN, &reordered).await.unwrap());
    assert_eq!(cursor_of(pool, "solgate_bridge").await, cursor);

    // The factory is added: the marker exists, the lists differ, the tail replays and the earlier
    // events appear.
    let mut added = settings(true);
    added.solana.as_mut().unwrap().factories.insert(new_factory.clone());
    assert!(prepare_solana(pool, CHAIN, &added).await.unwrap());
    assert_eq!(cursor_of(pool, "solgate_bridge").await, None);
    assert_eq!(cursor_of(pool, SOLANA_LISTS).await, Some(added.solana.as_ref().unwrap().fingerprint()));
    assert_ne!(cursor_of(pool, SOLANA_LISTS).await, fp);
    drain(pool, &added, &mut State::default()).await;
    let tokens: Vec<String> = sqlx::query_scalar("SELECT token FROM rome_via.solgate_mints ORDER BY token").fetch_all(pool).await.unwrap();
    assert_eq!(tokens, vec![w1.clone()]);
    assert!(!prepare_solana(pool, CHAIN, &added).await.unwrap());

    // A successor book is a changed list too.
    let mut successor = added.clone();
    successor.solana.as_mut().unwrap().books.insert(0, addr(0xb0ff));
    assert!(prepare_solana(pool, CHAIN, &successor).await.unwrap());

    // A marker without a fingerprint row (written before the fingerprint existed) replays once.
    sqlx::query("DELETE FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2")
        .bind(CHAIN)
        .bind(SOLANA_LISTS)
        .execute(pool)
        .await
        .unwrap();
    assert!(prepare_solana(pool, CHAIN, &successor).await.unwrap());
    assert!(!prepare_solana(pool, CHAIN, &successor).await.unwrap());

    // Switch off clears both rows.
    assert!(!prepare_solana(pool, CHAIN, &settings(false)).await.unwrap());
    assert_eq!(cursor_of(pool, SOLANA_MARKER).await, None);
    assert_eq!(cursor_of(pool, SOLANA_LISTS).await, None);
}

type MintRow = (String, String, String, Option<String>, Option<i64>, Option<String>, Option<String>, String, String, Option<i64>);

async fn mint_rows(pool: &PgPool) -> Vec<MintRow> {
    sqlx::query_as(
        "SELECT token, added_by, born, mint, origin_network, origin_address, adapter, added_event, added_tx, added_ts
         FROM rome_via.solgate_mints WHERE chain_id = $1 ORDER BY added_slot, token",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn mint_rows_come_only_from_the_listed_emitters_and_a_replay_changes_nothing() {
    let Some(db) = support::TestDb::new("via_sol_mints").await else {
        return;
    };
    let pool = &db.pool;
    let (a1, w1) = (addr(0xada1), addr(0xa0b1));
    // EVM-born: SetUp and EvmBornMint in one tx.
    tx(pool, 120, "0x0120", RELAYER, ok(vec![set_up_log(FACTORY, 1, ORIGIN, &a1, &w1), born_log(BOOK, 1, 1, ORIGIN)])).await;
    // Solana-born: a copied-out record, then a second one for the same wrapper at a later slot.
    tx(pool, 121, "0x0121", RELAYER, ok(vec![recorded_log(BOOK, 2, &addr(0xa0b2), 0)])).await;
    tx(pool, 122, "0x0122", RELAYER, ok(vec![recorded_log(BOOK, 2, &addr(0xa0b2), 0)])).await;
    // Another class writes nothing; an older book keeps its own row.
    tx(pool, 123, "0x0123", RELAYER, ok(vec![recorded_log(BOOK, 3, &addr(0xa0b3), 1)])).await;
    tx(pool, 124, "0x0124", RELAYER, ok(vec![recorded_log(OLD_BOOK, 2, &addr(0xa0b2), 0)])).await;
    // Look-alikes write nothing.
    tx(pool, 125, "0x0125", RELAYER, ok(vec![set_up_log(OTHER_EMITTER, 1, ORIGIN, &a1, &addr(0xbad)), recorded_log(OTHER_EMITTER, 4, &addr(0xbad), 0), set_up_log(BOOK, 1, ORIGIN, &a1, &addr(0xbad))])).await;
    let s = settings(true);
    prepare_solana(pool, CHAIN, &s).await.unwrap();
    drain(pool, &s, &mut State::default()).await;

    let rows = mint_rows(pool).await;
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(
        rows[0],
        (
            w1.clone(),
            FACTORY.to_string(),
            "evm".to_string(),
            some(&mint_b58(1)),
            Some(1),
            some(ORIGIN),
            Some(a1.clone()),
            "SetUp".to_string(),
            "0x0120".to_string(),
            Some(1_700_000_120)
        )
    );
    assert_eq!(
        rows[1],
        (
            addr(0xa0b2),
            BOOK.to_string(),
            "solana".to_string(),
            some(&mint_b58(2)),
            None,
            None,
            None,
            "MintRecorded".to_string(),
            "0x0121".to_string(),
            Some(1_700_000_121)
        ),
        "the first copied-out record is the one kept"
    );
    assert_eq!((rows[2].1.as_str(), rows[2].8.as_str()), (OLD_BOOK, "0x0124"));

    // A replay from the start in small batches ends on the same rows.
    sqlx::query("DELETE FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = 'solgate_bridge'")
        .bind(CHAIN)
        .execute(pool)
        .await
        .unwrap();
    let small = Settings { batch_size: 2, ..settings(true) };
    drain(pool, &small, &mut State::default()).await;
    assert_eq!(mint_rows(pool).await, rows);
}

#[tokio::test]
async fn an_evm_born_mint_found_after_its_set_up_fills_the_row_and_an_unlisted_book_does_not() {
    let Some(db) = support::TestDb::new("via_sol_mint_late").await else {
        return;
    };
    let pool = &db.pool;
    let (a1, w1) = (addr(0xada1), addr(0xa0b1));
    // The mint's EvmBornMint comes from a book that is not listed: no mint.
    tx(pool, 120, "0x0120", RELAYER, ok(vec![set_up_log(FACTORY, 1, ORIGIN, &a1, &w1), born_log(OTHER_EMITTER, 1, 1, ORIGIN)])).await;
    let s = settings(true);
    prepare_solana(pool, CHAIN, &s).await.unwrap();
    drain(pool, &s, &mut State::default()).await;
    assert_eq!(mint_rows(pool).await[0].3, None);
    // The metadata worker later learns the mint; the book read uses it.
    sqlx::query(
        "INSERT INTO rome_via.token_metadata (chain_id, address, symbol, mint) VALUES ($1, $2, 'X', $3)",
    )
    .bind(CHAIN)
    .bind(&w1)
    .bind(mint_b58(9))
    .execute(pool)
    .await
    .unwrap();
    let (url, calls) = proxy(vec![
        (BOOK, &open_data(1, ORIGIN), Reply::Value(format!("0x{}", w_a(&a1)))),
        (BOOK, &blocked_data(9), Reply::Value(format!("0x{}", w_u(0)))),
    ])
    .await;
    let mut s = settings(true);
    s.proxy_url = url;
    let client = reqwest::Client::new();
    let mut backoff = HeldBackoff::for_interval(s.held_poll);
    assert_eq!(poll_mints(pool, CHAIN, &s, &client, &mut backoff).await.unwrap(), 1);
    assert_eq!(live_of(pool, &w1).await, (Some(true), true));
    assert_eq!(calls.lock().unwrap().len(), 2);
}

// ─── Book reads ──────────────────────────────────────────────────────────────

#[derive(Clone)]
enum Reply {
    Value(String),
    Revert,
    Boom,
}

type Calls = Arc<Mutex<Vec<(String, String)>>>;

/// A proxy stand-in keyed by (contract, full call data). An unlisted call reverts.
async fn proxy(table: Vec<(&str, &String, Reply)>) -> (String, Calls) {
    let table: Arc<HashMap<(String, String), Reply>> = Arc::new(
        table
            .into_iter()
            .map(|(to, data, r)| ((to.to_string(), data.to_lowercase()), r))
            .collect(),
    );
    let calls: Calls = Arc::new(Mutex::new(Vec::new()));
    let seen = calls.clone();
    let app = Router::new().route(
        "/",
        post(move |Json(body): Json<serde_json::Value>| {
            let table = table.clone();
            let seen = seen.clone();
            async move {
                let to = body["params"][0]["to"].as_str().unwrap_or_default().to_lowercase();
                let data = body["params"][0]["data"].as_str().unwrap_or_default().to_lowercase();
                seen.lock().unwrap().push((to.clone(), data.clone()));
                match table.get(&(to, data)) {
                    Some(Reply::Value(r)) => Json(json!({"jsonrpc":"2.0","id":1,"result":r})),
                    Some(Reply::Boom) => Json(json!({"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"timeout"}})),
                    Some(Reply::Revert) | None => Json(json!({"jsonrpc":"2.0","id":1,"error":{"code":3,"message":"execution reverted"}})),
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, calls)
}

fn copied_data(mint: u8) -> String {
    format!("0x120980de{}", mint_hex(mint))
}
fn open_data(net: u32, origin: &str) -> String {
    format!("0x76b1e280{}", origin_key(i64::from(net), origin).unwrap().trim_start_matches("0x"))
}
fn blocked_data(mint: u8) -> String {
    format!("0xaedc249b{}", mint_hex(mint))
}

async fn live_of(pool: &PgPool, token: &str) -> (Option<bool>, bool) {
    sqlx::query_as("SELECT live, live_read_at IS NOT NULL FROM rome_via.solgate_mints WHERE chain_id = $1 AND token = $2")
        .bind(CHAIN)
        .bind(token)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn the_held_poll_asks_the_current_book_which_assets_can_move() {
    let Some(db) = support::TestDb::new("via_sol_live").await else {
        return;
    };
    let pool = &db.pool;
    let n = |i: u32| (addr(0xada0 + i), addr(0xa0b0 + i));
    // EVM-born: W1 open and not blocked; W2 route closed (revert); W3 mint unknown; W4 open but
    // the mint is blocked; W5 the book read fails.
    let mut logs = Vec::new();
    for (i, net, mint) in [(1, 1u32, Some(1u8)), (2, 2, Some(2)), (3, 3, None), (4, 4, Some(4)), (5, 5, Some(5))] {
        let (a, w) = n(i);
        let mut l = vec![set_up_log(FACTORY, u128::from(net), ORIGIN, &a, &w)];
        if let Some(m) = mint {
            l.push(born_log(BOOK, m, net, ORIGIN));
        }
        tx(pool, 130 + i64::from(i), &format!("0x01{i}"), RELAYER, ok(l.clone())).await;
        logs.push(l);
    }
    // Solana-born: S1 copied out (true); S2 not (false); S3 recorded by the older book.
    tx(pool, 140, "0x0140", RELAYER, ok(vec![recorded_log(BOOK, 6, &addr(0xa0c1), 0)])).await;
    tx(pool, 141, "0x0141", RELAYER, ok(vec![recorded_log(BOOK, 7, &addr(0xa0c2), 0)])).await;
    tx(pool, 142, "0x0142", RELAYER, ok(vec![recorded_log(OLD_BOOK, 8, &addr(0xa0c3), 0)])).await;
    let mut s = settings(true);
    prepare_solana(pool, CHAIN, &s).await.unwrap();
    drain(pool, &s, &mut State::default()).await;
    assert_eq!(mint_rows(pool).await.len(), 8);

    // W5 was read before: the failed read below must keep this value.
    sqlx::query("UPDATE rome_via.solgate_mints SET live = true WHERE chain_id = $1 AND token = $2")
        .bind(CHAIN)
        .bind(n(5).1)
        .execute(pool)
        .await
        .unwrap();

    let word = |b: bool| Reply::Value(format!("0x{}", w_u(u128::from(b))));
    let adapter = |i: u32| Reply::Value(format!("0x{}", w_a(&n(i).0)));
    let (c1, c2) = (copied_data(6), copied_data(7));
    let (o1, o2, o4, o5) = (open_data(1, ORIGIN), open_data(2, ORIGIN), open_data(4, ORIGIN), open_data(5, ORIGIN));
    let (b1, b4) = (blocked_data(1), blocked_data(4));
    let (url, calls) = proxy(vec![
        (BOOK, &c1, word(true)),
        (BOOK, &c2, word(false)),
        (BOOK, &o1, adapter(1)),
        (BOOK, &b1, word(false)),
        (BOOK, &o2, Reply::Revert),
        (BOOK, &o4, adapter(4)),
        (BOOK, &b4, word(true)),
        (BOOK, &o5, Reply::Boom),
    ])
    .await;
    s.proxy_url = url;
    let client = reqwest::Client::new();
    let mut backoff = HeldBackoff::for_interval(s.held_poll);
    let written = poll_mints(pool, CHAIN, &s, &client, &mut backoff).await.unwrap();
    // W1, W2, W4, S1, S2, S3 are written; W3 (no mint) and W5 (failed read) are not.
    assert_eq!(written, 6);

    assert_eq!(live_of(pool, &n(1).1).await, (Some(true), true));
    assert_eq!(live_of(pool, &n(2).1).await, (Some(false), true), "a revert is an answer");
    assert_eq!(live_of(pool, &n(3).1).await, (None, false), "no mint, no read");
    assert_eq!(live_of(pool, &n(4).1).await, (Some(false), true), "the mint is blocked");
    assert_eq!(live_of(pool, &n(5).1).await, (Some(true), false), "a failed read keeps the last value");
    assert_eq!(live_of(pool, &addr(0xa0c1)).await, (Some(true), true));
    assert_eq!(live_of(pool, &addr(0xa0c2)).await, (Some(false), true));
    assert_eq!(live_of(pool, &addr(0xa0c3)).await, (Some(false), true), "an older book's row is false");
    let seen = calls.lock().unwrap().clone();
    assert!(seen.iter().all(|(to, _)| to == BOOK), "only the current book is called: {seen:?}");
    let asked: HashSet<&str> = seen.iter().map(|(_, d)| d.as_str()).collect();
    assert!(!asked.contains(copied_data(8).as_str()), "the older book's mint is not asked");
    assert_eq!(seen.len(), 8, "c1 c2 o1 b1 o2 o4 b4 o5");
}

#[tokio::test]
async fn the_reprobe_fills_only_empty_inbound_rows_of_this_chain() {
    let Some(db) = support::TestDb::new("via_sol_reprobe").await else {
        return;
    };
    let pool = &db.pool;
    // A relayed claim into U3, and an outbound one by U3, stored before U3 ever signed on Rome.
    tx(pool, 104, "0x0104", RELAYER, ok(vec![claim_log(2, 0, ORIGIN, U3, 50)])).await;
    tx(pool, 106, "0x0106", RELAYER, ok(vec![out_log(74, ROME_TOKEN, 0, U3, 5, 9)])).await;
    let s = settings(true);
    prepare_solana(pool, CHAIN, &s).await.unwrap();
    drain(pool, &s, &mut State::default()).await;
    assert!(wallets(pool).await.iter().all(|w| w.2.is_none()));
    assert_eq!(reprobe_wallets(pool, CHAIN).await.unwrap(), 0, "nothing to find yet");

    // U3 signs a Solana-originated tx on Rome later.
    solana_tx(pool, 150, "0x0150", U3, "SolWallet3", ok(vec![])).await;
    assert_eq!(reprobe_wallets(pool, CHAIN).await.unwrap(), 1);
    let w = wallets(pool).await;
    assert_eq!(w.iter().find(|r| r.0 == "in").unwrap().2, some("SolWallet3"));
    assert_eq!(w.iter().find(|r| r.0 == "out").unwrap().2, None, "inbound rows only");
    assert_eq!(reprobe_wallets(pool, CHAIN).await.unwrap(), 0, "a second run changes nothing");
}

// ─── Migration 0250 ──────────────────────────────────────────────────────────

const UP: &str = include_str!("../migrations/0250_solgate_solana.up.sql");
const DOWN: &str = include_str!("../migrations/0250_solgate_solana.down.sql");

#[tokio::test]
async fn migration_0250_applies_rolls_back_and_applies_again() {
    let Some(db) = support::TestDb::new("via_sol_mig").await else {
        return;
    };
    let pool = &db.pool;
    let has_column = |pool: PgPool| async move {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'rome_via'
             AND table_name = 'solgate_transfers' AND column_name = 'solana_wallet')",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    let has_table = |pool: PgPool| async move {
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = 'rome_via' AND table_name = 'solgate_mints')",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    assert!(has_column(pool.clone()).await && has_table(pool.clone()).await);
    sqlx::query("INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed) VALUES (1, 'solgate_solana', 5), (1, 'solgate_bridge', 5)")
        .execute(pool)
        .await
        .unwrap();
    sqlx::raw_sql(DOWN).execute(pool).await.expect("down");
    assert!(!has_column(pool.clone()).await && !has_table(pool.clone()).await);
    let left: Vec<String> = sqlx::query_scalar("SELECT worker FROM rome_via.enrich_cursors WHERE chain_id = 1")
        .fetch_all(pool)
        .await
        .unwrap();
    assert_eq!(left, vec!["solgate_bridge".to_string()], "down clears the marker so a re-up replays, and only it");
    sqlx::raw_sql(DOWN).execute(pool).await.expect("down twice");
    sqlx::raw_sql(UP).execute(pool).await.expect("up");
    sqlx::raw_sql(UP).execute(pool).await.expect("up twice");
    assert!(has_column(pool.clone()).await && has_table(pool.clone()).await);
}

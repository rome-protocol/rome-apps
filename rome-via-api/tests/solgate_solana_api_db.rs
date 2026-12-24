// GET /apps/bridge with the `solgate_solana` switch: the Solana fields (`solana`, `chains[].solana`,
// `mints`, `recent[].solanaWallet`) appear only with the switch on AND rome-via-enrich's replay
// marker present with the bridge cursor at or past it; off, the answer is the old one. Per-mint
// start and wentTo come from one rule and one query; only rows the book lets move (`live`) show,
// and an EVM-born row also needs the bridge to map its origin to the adapter. The list endpoints
// (`/apps/bridge/transfers`, `/apps/bridge/addresses`) answer under the same gate, and every count
// of the page equals the total of the list behind it.
//
// Needs a Postgres (see tests/support); skips without one outside CI.

mod support;

use axum::{
    extract::{Query, State},
    response::IntoResponse,
};
use rome_via_api::api::apps::{bridge, bridge_stats, bridge_stats_with, solana_ready};
use rome_via_api::api::bridge_lists::{
    addresses, addresses_compute, parse_filter, transfers, transfers_compute, AddressesQuery,
    TransfersQuery,
};
use rome_via_api::cursor::{encode, BridgeTransferCursor};
use rome_via_api::config::{Features, SolgateApiConfig, SolgateNetwork};
use serde_json::{json, Value};
use support::{seed_block, state, TestDb};

const CHAIN: i64 = 991010;
const BRIDGE: &str = "0x5366000000000000000000000000000000000af1";
const BOOK: &str = "0x0000000000000000000000000000000000000b00";
const FACTORY: &str = "0x00000000000000000000000000000000000fac70";
const ORIGIN_A: &str = "0x00000000000000000000000000000000000000d4";
const ORIGIN_C: &str = "0x00000000000000000000000000000000000000d6";
const ORIGIN_D: &str = "0x00000000000000000000000000000000000000d7";
const ADAPTER_A: &str = "0x00000000000000000000000000000000000ada01";
const OLD_ADAPTER: &str = "0x00000000000000000000000000000000000ada0f";
const ADAPTER_C: &str = "0x00000000000000000000000000000000000ada03";
const ADAPTER_D: &str = "0x00000000000000000000000000000000000ada04";
const WRAP_A: &str = "0x00000000000000000000000000000000000a0b01";
const WRAP_B: &str = "0x00000000000000000000000000000000000a0b02";
const WRAP_C: &str = "0x00000000000000000000000000000000000a0b03";
const WRAP_D: &str = "0x00000000000000000000000000000000000a0b04";
const TOKEN_S: &str = "0x00000000000000000000000000000000000a0c01";
const TOKEN_U: &str = "0x00000000000000000000000000000000000a0c02";
const USER: &str = "0x00000000000000000000000000000000000000a1";
const MINT_A: &str = "BBaTaSCZbUMjQhcv1zXovmFpEUBeSsZRJuTsoTQWu1w4";
const MINT_D: &str = "7wmuRtA5gHbMMSMr3tzQTbVBWcXz9RCFNLJcRNDy7YwV";
const MINT_S: &str = "Cc8uCCaN89QJB3CUfRsoFwpibrquHhDNJCiRdJ8g645p";

fn sg() -> SolgateApiConfig {
    SolgateApiConfig {
        bridge_address: BRIDGE.to_string(),
        network_id: Some(74),
        start_block: 100,
        name: None,
        app_url: None,
        networks: vec![
            SolgateNetwork { id: 0, name: "Ethereum".to_string() },
            SolgateNetwork { id: 3, name: "X Layer".to_string() },
        ],
    }
}

#[allow(clippy::too_many_arguments)]
async fn transfer(
    pool: &sqlx::PgPool,
    direction: &str,
    reference: &str,
    slot: i64,
    network: i64,
    origin: (i64, &str),
    rome_token: &str,
    wallet: Option<&str>,
    amount: &str,
) {
    sqlx::query(
        "INSERT INTO rome_via.solgate_transfers
             (chain_id, direction, ref, slot_number, tx_hash, log_index, network_id,
              origin_network, origin_address, rome_token, rome_address, amount, block_ts, solana_wallet)
         VALUES ($1, $2, $3::numeric, $4, $5, 0, $6, $7, $8, $9, $10, $11::numeric, $12, $13)",
    )
    .bind(CHAIN)
    .bind(direction)
    .bind(reference)
    .bind(slot)
    .bind(format!("0x{slot:064x}"))
    .bind(network)
    .bind(origin.0)
    .bind(origin.1)
    .bind(rome_token)
    .bind(USER)
    .bind(amount)
    .bind(1_700_000_000 + slot)
    .bind(wallet)
    .execute(pool)
    .await
    .unwrap();
}

async fn token(pool: &sqlx::PgPool, origin: (i64, &str), rome_token: &str, kind: &str, symbol: &str, decimals: i32) {
    sqlx::query(
        "INSERT INTO rome_via.solgate_tokens
             (chain_id, origin_network, origin_address, rome_token, kind, set_slot, symbol, decimals)
         VALUES ($1, $2, $3, $4, $5, 1, $6, $7)",
    )
    .bind(CHAIN)
    .bind(origin.0)
    .bind(origin.1)
    .bind(rome_token)
    .bind(kind)
    .bind(symbol)
    .bind(decimals)
    .execute(pool)
    .await
    .unwrap();
}

#[allow(clippy::too_many_arguments)]
async fn mint(
    pool: &sqlx::PgPool,
    token: &str,
    born: &str,
    mint: Option<&str>,
    origin: Option<(i64, &str)>,
    adapter: Option<&str>,
    slot: i64,
    live: Option<bool>,
) {
    let (event, by) = if born == "evm" { ("SetUp", FACTORY) } else { ("MintRecorded", BOOK) };
    sqlx::query(
        "INSERT INTO rome_via.solgate_mints
             (chain_id, added_by, token, born, mint, origin_network, origin_address, adapter,
              added_event, added_slot, added_tx, added_ts, live, live_read_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NOW())",
    )
    .bind(CHAIN)
    .bind(by)
    .bind(token)
    .bind(born)
    .bind(mint)
    .bind(origin.map(|o| o.0))
    .bind(origin.map(|o| o.1))
    .bind(adapter)
    .bind(event)
    .bind(slot)
    .bind(format!("0x{slot:064x}"))
    .bind(1_700_000_000 + slot)
    .bind(live)
    .execute(pool)
    .await
    .unwrap();
}

async fn cursor(pool: &sqlx::PgPool, worker: &str, at: Option<i64>) {
    sqlx::query("DELETE FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2")
        .bind(CHAIN)
        .bind(worker)
        .execute(pool)
        .await
        .unwrap();
    if let Some(at) = at {
        sqlx::query("INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed) VALUES ($1, $2, $3)")
            .bind(CHAIN)
            .bind(worker)
            .bind(at)
            .execute(pool)
            .await
            .unwrap();
    }
}

async fn seed(pool: &sqlx::PgPool) {
    seed_block(pool, CHAIN, 5, 0, 150, 1_699_999_999, 0).await;
    for (a, s, d) in [(WRAP_A, "USDT", 6i16), (WRAP_D, "OKB", 18)] {
        sqlx::query("INSERT INTO rome_via.token_metadata (chain_id, address, symbol, decimals, kind) VALUES ($1,$2,$3,$4,'ERC-20')")
            .bind(CHAIN)
            .bind(a)
            .bind(s)
            .bind(d)
            .execute(pool)
            .await
            .unwrap();
    }
    // The metadata worker knows WRAP_D's mint.
    sqlx::query("UPDATE rome_via.token_metadata SET mint = $3 WHERE chain_id = $1 AND address = $2")
        .bind(CHAIN)
        .bind(WRAP_D)
        .bind(MINT_D)
        .execute(pool)
        .await
        .unwrap();

    // The bridge maps origin A to ADAPTER_A (an older form OLD_ADAPTER is not current), D to ADAPTER_D,
    // C to a different adapter than the row's, and Solana-born TOKEN_S is Rome-origin.
    token(pool, (1, ORIGIN_A), ADAPTER_A, "sovereign", "USDT", 6).await;
    token(pool, (2, ORIGIN_D), ADAPTER_D, "sovereign", "OKB", 18).await;
    token(pool, (1, ORIGIN_C), "0x00000000000000000000000000000000000ada99", "sovereign", "C", 6).await;
    token(pool, (74, TOKEN_S), TOKEN_S, "rome", "TROME", 9).await;

    // Transfers: A through Solana wallets (and a plain one), the old form's flow, S through a wallet.
    transfer(pool, "out", "1", 10, 0, (1, ORIGIN_A), ADAPTER_A, Some("SolW1"), "100").await;
    transfer(pool, "out", "2", 11, 0, (1, ORIGIN_A), ADAPTER_A, None, "50").await;
    transfer(pool, "in", "1", 12, 3, (1, ORIGIN_A), ADAPTER_A, Some("SolW2"), "25").await;
    transfer(pool, "in", "2", 13, 0, (1, ORIGIN_A), OLD_ADAPTER, Some("SolW4"), "999").await;
    transfer(pool, "in", "3", 14, 0, (74, TOKEN_S), TOKEN_S, Some("SolW3"), "7").await;
    transfer(pool, "out", "3", 15, 3, (74, TOKEN_S), TOKEN_S, None, "5").await;

    // Mint rows. Shown: A (EVM, live), D (EVM, live, mint from token_metadata), S (Solana, live).
    mint(pool, WRAP_A, "evm", Some(MINT_A), Some((1, ORIGIN_A)), Some(ADAPTER_A), 10, Some(true)).await;
    mint(pool, WRAP_D, "evm", None, Some((2, ORIGIN_D)), Some(ADAPTER_D), 15, Some(true)).await;
    mint(pool, TOKEN_S, "solana", Some(MINT_S), None, None, 20, Some(true)).await;
    // Hidden: not live, never read, and live but the bridge maps another adapter for the origin.
    mint(pool, WRAP_B, "evm", Some(MINT_A), Some((1, ORIGIN_A)), Some(ADAPTER_A), 5, Some(false)).await;
    mint(pool, TOKEN_U, "solana", Some(MINT_S), None, None, 25, None).await;
    mint(pool, WRAP_C, "evm", Some(MINT_A), Some((1, ORIGIN_C)), Some(ADAPTER_C), 30, Some(true)).await;
}

fn off() -> Features {
    Features { solgate_stats: true, ..Features::default() }
}
fn on() -> Features {
    Features { solgate_stats: true, solgate_solana: true, ..Features::default() }
}

async fn json_of(resp: axum::response::Response) -> (u16, Value) {
    let status = resp.status().as_u16();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

#[tokio::test]
async fn the_solana_fields_wait_for_the_marker_and_the_caught_up_cursor() {
    let Some(db) = TestDb::new("sol_gate").await else {
        return;
    };
    let pool = &db.pool;
    seed(pool).await;

    // Off: today's answer, with none of the new keys.
    let today = serde_json::to_value(bridge_stats(pool, CHAIN, &sg()).await.unwrap()).unwrap();
    assert!(today.get("solana").is_none() && today.get("mints").is_none());
    assert!(today["chains"].as_array().unwrap().iter().all(|c| c.get("solana").is_none()));
    assert!(today["recent"].as_array().unwrap().iter().all(|r| r.get("solanaWallet").is_none()));

    // Switch on in the API only: no marker yet, so still today's answer, byte for byte.
    assert!(!solana_ready(pool, CHAIN).await.unwrap());
    let early = serde_json::to_value(bridge_stats_with(pool, CHAIN, &sg(), true).await.unwrap()).unwrap();
    assert_eq!(early, today, "an early API switch-on shows nothing new");

    // The marker exists and the replay is half done (cursor below it): still nothing.
    cursor(pool, "solgate_solana", Some(1100)).await;
    cursor(pool, "solgate_bridge", Some(1050)).await;
    assert!(!solana_ready(pool, CHAIN).await.unwrap());
    let half = serde_json::to_value(bridge_stats_with(pool, CHAIN, &sg(), true).await.unwrap()).unwrap();
    assert_eq!(half, today, "a half-done replay shows no 'Solana 0 · 0'");

    // The marker exists but the bridge cursor was deleted (the replay just started): nothing.
    cursor(pool, "solgate_bridge", None).await;
    assert!(!solana_ready(pool, CHAIN).await.unwrap());

    // Caught up (at or past the marker): the fields appear. With the API switch off they stay away.
    cursor(pool, "solgate_bridge", Some(1100)).await;
    assert!(solana_ready(pool, CHAIN).await.unwrap());
    let full = serde_json::to_value(bridge_stats_with(pool, CHAIN, &sg(), true).await.unwrap()).unwrap();
    assert!(full.get("solana").is_some() && full.get("mints").is_some());
    let still_off = serde_json::to_value(bridge_stats_with(pool, CHAIN, &sg(), false).await.unwrap()).unwrap();
    assert_eq!(still_off, today);

    // The enrich switch goes off (marker deleted): the fields leave again.
    cursor(pool, "solgate_solana", None).await;
    let gone = serde_json::to_value(bridge_stats_with(pool, CHAIN, &sg(), true).await.unwrap()).unwrap();
    assert_eq!(gone, today);
}

#[tokio::test]
async fn the_solana_fields_carry_the_split_the_mints_and_the_wallets() {
    let Some(db) = TestDb::new("sol_fields").await else {
        return;
    };
    let pool = &db.pool;
    seed(pool).await;
    cursor(pool, "solgate_solana", Some(1100)).await;
    cursor(pool, "solgate_bridge", Some(1100)).await;
    let v = serde_json::to_value(bridge_stats_with(pool, CHAIN, &sg(), true).await.unwrap()).unwrap();

    // Transfers through Solana wallets: out 1 (W1); in 3 (W2, W4, W3).
    assert_eq!(v["solana"], json!({"out": 1, "in": 3}));
    let chains = v["chains"].as_array().unwrap();
    let by = |id: i64| chains.iter().find(|c| c["networkId"] == id).unwrap().clone();
    assert_eq!(by(0)["solana"], json!({"out": 1, "in": 2}), "Ethereum: W1 out; W4 and W3 in");
    assert_eq!(by(3)["solana"], json!({"out": 0, "in": 1}), "X Layer: W2 in; the plain out is not Solana");
    // The plain chain totals are untouched.
    assert_eq!((by(0)["out"].clone(), by(0)["in"].clone()), (json!(2), json!(2)));

    // Mints: newest first; only live rows the bridge maps.
    let mints = v["mints"].as_array().unwrap();
    assert_eq!(mints.len(), 3, "{mints:#?}");
    let mut first = json!({
        "symbol": "TROME", "decimals": 9, "mint": MINT_S, "born": "solana", "home": null,
        "added": {"ts": "2023-11-14T22:13:40Z", "txHash": format!("0x{:064x}", 20), "contract": BOOK, "event": "MintRecorded"},
        "start": {"end": "solana"},
        "wentTo": [{"end": "chain", "networkId": 3, "name": "X Layer"}]
    });
    first["token"] = json!(TOKEN_S);
    assert_eq!(mints[0], first);
    assert!(mints.iter().all(|m| m.get("solana").is_none()), "the per-mint flows are gone");
    assert_eq!(mints[1]["token"], WRAP_D);
    assert_eq!(mints[1]["mint"], MINT_D, "the mint falls back to token_metadata");
    assert_eq!(mints[1]["home"], json!({"networkId": 2, "address": ORIGIN_D, "name": "Network 2"}));
    assert_eq!(mints[1]["added"]["contract"], FACTORY);
    assert_eq!(mints[1]["added"]["event"], "SetUp");
    assert_eq!(mints[1]["start"], json!({"end": "chain", "networkId": 2, "name": "Network 2"}));
    assert_eq!(mints[1]["wentTo"], json!([]), "nothing moved for this origin");
    assert_eq!(mints[2]["token"], WRAP_A);
    assert_eq!(mints[2]["symbol"], "USDT");
    assert_eq!(mints[2]["decimals"], 6);
    assert_eq!(mints[2]["born"], "evm");
    assert_eq!(mints[2]["home"], json!({"networkId": 1, "address": ORIGIN_A, "name": "Network 1"}));
    assert_eq!(mints[2]["start"], json!({"end": "chain", "networkId": 1, "name": "Network 1"}));
    // Went to: a Solana wallet claimed (W2, W4), and a send to Ethereum; Solana first, then chains.
    assert_eq!(
        mints[2]["wentTo"],
        json!([{"end": "solana"}, {"end": "chain", "networkId": 0, "name": "Ethereum"}])
    );

    // Assets carry their origin key and where they started, from the same rule.
    let assets = v["assets"].as_array().unwrap();
    let asset_of = |origin: &str| {
        assets
            .iter()
            .find(|a| a["origin"]["address"] == origin)
            .unwrap_or_else(|| panic!("no asset for {origin}"))
            .clone()
    };
    assert_eq!(asset_of(ORIGIN_A)["origin"], json!({"networkId": 1, "address": ORIGIN_A}));
    assert_eq!(asset_of(ORIGIN_A)["start"], mints[2]["start"], "By asset and Token pairs agree");
    assert_eq!(asset_of(TOKEN_S)["origin"], json!({"networkId": 74, "address": TOKEN_S}));
    assert_eq!(asset_of(TOKEN_S)["start"], mints[0]["start"]);

    // Recent transfers: the wallet shows for a Solana transfer only.
    let recent = v["recent"].as_array().unwrap();
    let wallet_of = |hash_slot: i64| {
        recent
            .iter()
            .find(|r| r["txHash"] == format!("0x{hash_slot:064x}"))
            .unwrap()
            .get("solanaWallet")
            .cloned()
    };
    assert_eq!(wallet_of(10), Some(json!("SolW1")));
    assert_eq!(wallet_of(11), None);
    assert_eq!(wallet_of(14), Some(json!("SolW3")));
    assert_eq!(wallet_of(15), None);
}

#[tokio::test]
async fn the_endpoint_follows_its_switch() {
    let Some(db) = TestDb::new("sol_endpoint").await else {
        return;
    };
    let pool = &db.pool;
    seed(pool).await;
    cursor(pool, "solgate_solana", Some(1100)).await;
    cursor(pool, "solgate_bridge", Some(1100)).await;

    let stats_only = state(pool.clone(), CHAIN).with_features(off()).with_apps(None, Some(sg()));
    let (status, v) = json_of(bridge(State(stats_only)).await.into_response()).await;
    assert_eq!(status, 200);
    assert!(v.get("mints").is_none() && v.get("solana").is_none(), "switch off: today's answer");

    let with_solana = state(pool.clone(), CHAIN).with_features(on()).with_apps(None, Some(sg()));
    let (status, v) = json_of(bridge(State(with_solana)).await.into_response()).await;
    assert_eq!(status, 200);
    assert_eq!(v["mints"].as_array().unwrap().len(), 3);
    assert_eq!(v["solana"], json!({"out": 1, "in": 3}));
}

// ── The lists behind the counts ──────────────────────────────────────────────

const USER2: &str = "0x00000000000000000000000000000000000000a2";
const USER3: &str = "0x00000000000000000000000000000000000000a3";
const ORIGIN_X: &str = "0x00000000000000000000000000000000000000d9";
const ORIGIN_U: &str = "0x00000000000000000000000000000000000000da";
const WRAP_X: &str = "0x00000000000000000000000000000000000a0b09";
const ROME_R1: &str = "0x00000000000000000000000000000000000a0c11";
const ROME_R2: &str = "0x00000000000000000000000000000000000a0c12";
const MINT_R1: &str = "R1R1R1R1R1R1R1R1R1R1R1R1R1R1R1R1R1R1R1R1R1R";
const SIGNING: [u8; 32] = [7u8; 32];

/// More rows over `seed`: an EVM claim, a send to a network the config does not name, an origin
/// mapped with no symbol, an unmapped origin, two Rome-origin tokens (one with a Solana mint in
/// `token_metadata`, one without), and three distinct Rome addresses.
async fn seed_more(pool: &sqlx::PgPool) {
    token(pool, (3, ORIGIN_X), WRAP_X, "wrapped", "", 6).await;
    token(pool, (74, ROME_R1), ROME_R1, "rome", "R1S", 9).await;
    token(pool, (74, ROME_R2), ROME_R2, "rome", "R2S", 9).await;
    sqlx::query("INSERT INTO rome_via.token_metadata (chain_id, address, symbol, decimals, kind, mint) VALUES ($1,$2,'R1S',9,'ERC-20',$3)")
        .bind(CHAIN)
        .bind(ROME_R1)
        .bind(MINT_R1)
        .execute(pool)
        .await
        .unwrap();
    transfer(pool, "in", "4", 16, 0, (1, ORIGIN_A), ADAPTER_A, None, "10").await;
    transfer(pool, "out", "4", 17, 75, (74, TOKEN_S), TOKEN_S, Some("SolW5"), "3").await;
    transfer(pool, "out", "5", 18, 0, (3, ORIGIN_X), WRAP_X, None, "4").await;
    transfer(pool, "in", "5", 19, 3, (3, ORIGIN_X), WRAP_X, Some("SolW6"), "6").await;
    sqlx::query(
        "INSERT INTO rome_via.solgate_transfers
             (chain_id, direction, ref, slot_number, tx_hash, log_index, network_id,
              origin_network, origin_address, rome_token, rome_address, amount, block_ts)
         VALUES ($1, 'out', 6, 20, $2, 0, 0, 9, $3, NULL, $4, 8, $5)",
    )
    .bind(CHAIN)
    .bind(format!("0x{:064x}", 20))
    .bind(ORIGIN_U)
    .bind(USER)
    .bind(1_700_000_020i64)
    .execute(pool)
    .await
    .unwrap();
    transfer(pool, "in", "6", 21, 0, (74, ROME_R1), ROME_R1, None, "2").await;
    transfer(pool, "in", "7", 22, 0, (74, ROME_R2), ROME_R2, Some("SolW7"), "1").await;
    for (slot, who) in [(11i64, USER2), (14, USER3), (17, USER3), (19, USER2)] {
        sqlx::query("UPDATE rome_via.solgate_transfers SET rome_address = $2 WHERE chain_id = $1 AND slot_number = $3")
            .bind(CHAIN)
            .bind(who)
            .bind(slot)
            .execute(pool)
            .await
            .unwrap();
    }
}

async fn ready(pool: &sqlx::PgPool) {
    cursor(pool, "solgate_solana", Some(1100)).await;
    cursor(pool, "solgate_bridge", Some(1100)).await;
}

async fn list(pool: &sqlx::PgPool, q: TransfersQuery, limit: i64) -> Value {
    let f = parse_filter(&q).unwrap();
    let page = transfers_compute(pool, &SIGNING, CHAIN, &sg(), &f, None, limit).await.unwrap();
    serde_json::to_value(page).unwrap()
}

async fn total_of(pool: &sqlx::PgPool, q: TransfersQuery) -> i64 {
    list(pool, q, 1).await["summary"]["total"].as_i64().unwrap()
}

fn q_dir(dir: &str) -> TransfersQuery {
    TransfersQuery { dir: Some(dir.to_string()), ..Default::default() }
}

fn sum_amounts(summary: &Value) -> u128 {
    summary["routes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["amount"].as_str().unwrap().parse::<u128>().unwrap())
        .sum()
}

#[tokio::test]
async fn start_follows_one_rule_for_assets_and_pairs() {
    let Some(db) = TestDb::new("sol_start").await else {
        return;
    };
    let pool = &db.pool;
    seed(pool).await;
    seed_more(pool).await;
    ready(pool).await;
    let v = serde_json::to_value(bridge_stats_with(pool, CHAIN, &sg(), true).await.unwrap()).unwrap();
    let assets = v["assets"].as_array().unwrap();
    let start_of = |origin: &str| {
        assets.iter().find(|a| a["origin"]["address"] == origin).unwrap()["start"].clone()
    };
    // 1. a token solgate_mints knows: Solana-born is Solana; EVM-born is its home network.
    assert_eq!(start_of(TOKEN_S), json!({"end": "solana"}));
    assert_eq!(start_of(ORIGIN_A), json!({"end": "chain", "networkId": 1, "name": "Network 1"}));
    // 2. a Rome-origin token (origin network = this chain's): Solana when token_metadata has a mint.
    assert_eq!(start_of(ROME_R1), json!({"end": "solana"}));
    assert_eq!(start_of(ROME_R2), json!({"end": "rome"}));
    // 3. else the chain it came from.
    assert_eq!(start_of(ORIGIN_X), json!({"end": "chain", "networkId": 3, "name": "X Layer"}));
    // "Other tokens": no origin and no start, said as null; no amount.
    let other = assets.iter().find(|a| a["symbol"] == "Other tokens").unwrap();
    assert_eq!(other["origin"], Value::Null);
    assert_eq!(other["start"], Value::Null);
    assert!(other.get("token").is_none() && other["out"].get("amount").is_none());
    // The Rome end of a claim into an EVM wallet shows in wentTo as Rome.
    let mints = v["mints"].as_array().unwrap();
    let a = mints.iter().find(|m| m["token"] == WRAP_A).unwrap();
    assert_eq!(
        a["wentTo"],
        json!([{"end": "solana"}, {"end": "rome"}, {"end": "chain", "networkId": 0, "name": "Ethereum"}])
    );
    let s = mints.iter().find(|m| m["token"] == TOKEN_S).unwrap();
    assert_eq!(
        s["wentTo"],
        json!([
            {"end": "chain", "networkId": 3, "name": "X Layer"},
            {"end": "chain", "networkId": 75, "name": "Network 75"}
        ]),
        "chains in the chains[] order (X Layer has more transfers than network 75)"
    );
}

#[tokio::test]
async fn every_count_on_the_page_is_its_lists_total() {
    let Some(db) = TestDb::new("sol_counts").await else {
        return;
    };
    let pool = &db.pool;
    seed(pool).await;
    seed_more(pool).await;
    ready(pool).await;
    let v = serde_json::to_value(bridge_stats_with(pool, CHAIN, &sg(), true).await.unwrap()).unwrap();

    // Tiles.
    assert_eq!(v["totals"]["out"].as_i64().unwrap(), total_of(pool, q_dir("out")).await);
    assert_eq!(v["totals"]["in"].as_i64().unwrap(), total_of(pool, q_dir("in")).await);
    let all = total_of(pool, TransfersQuery::default()).await;
    assert_eq!(all, v["totals"]["out"].as_i64().unwrap() + v["totals"]["in"].as_i64().unwrap());
    let people = addresses_compute(pool, &SIGNING, CHAIN, None, 100).await.unwrap();
    assert_eq!(people.total, Some(v["totals"]["distinctAddresses"].as_i64().unwrap()));
    assert_eq!(people.items.len() as i64, people.total.unwrap());

    // The two cards and every route line.
    let solana = |dir: &str| TransfersQuery {
        dir: Some(dir.to_string()),
        wallet: Some("solana".to_string()),
        ..Default::default()
    };
    assert_eq!(v["solana"]["out"].as_i64().unwrap(), total_of(pool, solana("out")).await);
    assert_eq!(v["solana"]["in"].as_i64().unwrap(), total_of(pool, solana("in")).await);
    let solana_card = total_of(pool, TransfersQuery { wallet: Some("solana".into()), ..Default::default() }).await;
    let rome_card = total_of(pool, TransfersQuery { wallet: Some("evm".into()), ..Default::default() }).await;
    assert_eq!(solana_card + rome_card, all);
    assert_eq!(solana_card, v["solana"]["out"].as_i64().unwrap() + v["solana"]["in"].as_i64().unwrap());
    for c in v["chains"].as_array().unwrap() {
        let id = c["networkId"].as_i64().unwrap().to_string();
        for dir in ["out", "in"] {
            let q = |wallet: Option<&str>| TransfersQuery {
                dir: Some(dir.to_string()),
                network: Some(id.clone()),
                wallet: wallet.map(String::from),
                ..Default::default()
            };
            let n = c[dir].as_i64().unwrap();
            let sol = c["solana"][dir].as_i64().unwrap();
            assert_eq!(n, total_of(pool, q(None)).await, "{id} {dir}");
            assert_eq!(sol, total_of(pool, q(Some("solana"))).await, "{id} {dir} from Solana wallets");
            assert_eq!(n - sol, total_of(pool, q(Some("evm"))).await, "{id} {dir} from EVM wallets");
        }
    }

    // By asset: count and amount of each Out and In; the Other bucket and the symbol-less fold.
    let mut folded = 0;
    for a in v["assets"].as_array().unwrap() {
        if a["origin"].is_null() {
            folded += a["out"]["count"].as_i64().unwrap() + a["in"]["count"].as_i64().unwrap();
            continue;
        }
        let key = format!(
            "{}:{}",
            a["origin"]["networkId"].as_i64().unwrap(),
            a["origin"]["address"].as_str().unwrap()
        );
        for (dir, field) in [("out", "out"), ("in", "in")] {
            let page = list(
                pool,
                TransfersQuery { asset: Some(key.clone()), dir: Some(dir.into()), ..Default::default() },
                1,
            )
            .await;
            assert_eq!(a[field]["count"], page["summary"]["total"], "{key} {dir}");
            let amount = a[field]["amount"].as_str().unwrap().parse::<u128>().unwrap();
            assert_eq!(amount, sum_amounts(&page["summary"]), "{key} {dir} amount");
        }
        if a["symbol"].as_str().is_some_and(|s| s.starts_with("0x")) {
            // A mapped asset with no symbol: the page folds it into "Other tokens".
            folded += a["out"]["count"].as_i64().unwrap() + a["in"]["count"].as_i64().unwrap();
        }
    }
    assert_eq!(folded, total_of(pool, TransfersQuery { asset: Some("other".into()), ..Default::default() }).await);
    assert!(folded > 0);
}

#[tokio::test]
async fn the_list_filters_narrow_to_exactly_the_matching_rows() {
    let Some(db) = TestDb::new("sol_filters").await else {
        return;
    };
    let pool = &db.pool;
    seed(pool).await;
    seed_more(pool).await;
    ready(pool).await;
    let full = list(pool, TransfersQuery::default(), 100).await;
    let rows = full["items"].as_array().unwrap().clone();
    assert_eq!(rows.len() as i64, full["summary"]["total"].as_i64().unwrap());
    assert!(full["nextCursor"].is_null());
    assert!(rows.windows(2).all(|w| w[0]["txHash"].as_str() > w[1]["txHash"].as_str()), "newest first");
    let key = |r: &Value| format!("{}:{}", r["txHash"].as_str().unwrap(), r["logIndex"]);

    struct Case {
        q: TransfersQuery,
        keep: Box<dyn Fn(&Value) -> bool>,
    }
    fn case(q: TransfersQuery, keep: impl Fn(&Value) -> bool + 'static) -> Case {
        Case { q, keep: Box::new(keep) }
    }
    let cases = vec![
        case(q_dir("out"), |r| r["direction"] == "out"),
        case(
            TransfersQuery { network: Some("3".into()), ..Default::default() },
            |r| r["networkId"] == 3,
        ),
        case(
            TransfersQuery { wallet: Some("solana".into()), ..Default::default() },
            |r| r["wallet"] == "solana" && r.get("solanaWallet").is_some(),
        ),
        case(
            TransfersQuery { wallet: Some("evm".into()), ..Default::default() },
            |r| r["wallet"] == "evm" && r.get("solanaWallet").is_none(),
        ),
        case(
            TransfersQuery {
                asset: Some(format!("74:{}", TOKEN_S.to_uppercase().replace("0X", "0x"))),
                ..Default::default()
            },
            |r| r["origin"]["networkId"] == 74 && r["origin"]["address"] == TOKEN_S,
        ),
        case(
            TransfersQuery { asset: Some("other".into()), ..Default::default() },
            |r| r.get("token").is_none() || r.get("symbol").is_none(),
        ),
        case(
            TransfersQuery { address: Some(USER3.to_string()), ..Default::default() },
            |r| r["romeAddress"] == USER3,
        ),
        case(
            TransfersQuery {
                dir: Some("in".into()),
                network: Some("0".into()),
                wallet: Some("solana".into()),
                ..Default::default()
            },
            |r| r["direction"] == "in" && r["networkId"] == 0 && r["wallet"] == "solana",
        ),
    ];
    for Case { q, keep } in cases {
        let page = list(pool, q.clone(), 100).await;
        let got: Vec<String> = page["items"].as_array().unwrap().iter().map(&key).collect();
        let want: Vec<String> = rows.iter().filter(|r| keep(r)).map(&key).collect();
        assert!(!want.is_empty(), "the case matches something: {q:?}");
        assert_eq!(got, want, "{q:?}");
        assert_eq!(page["summary"]["total"].as_i64().unwrap(), want.len() as i64, "{q:?}");
    }

    // A route's names, the wallet kind, and the unit rule for amounts.
    let one = list(
        pool,
        TransfersQuery { asset: Some(format!("74:{TOKEN_S}")), ..Default::default() },
        100,
    )
    .await;
    assert_eq!(
        one["summary"]["routes"],
        json!([
            {"direction": "in", "networkId": 0, "networkName": "Ethereum", "wallet": "solana", "count": 1, "amount": "7"},
            {"direction": "out", "networkId": 3, "networkName": "X Layer", "wallet": "evm", "count": 1, "amount": "5"},
            {"direction": "out", "networkId": 75, "networkName": "Network 75", "wallet": "solana", "count": 1, "amount": "3"}
        ])
    );
    assert_eq!(one["summary"]["assets"].as_array().unwrap().len(), 1);
    assert_eq!(one["summary"]["assets"][0]["symbol"], "TROME");
    assert_eq!(one["summary"]["assets"][0]["amount"], "15");
    assert_eq!(one["summary"]["assetsMore"], 0);
    assert!(
        full["summary"]["routes"].as_array().unwrap().iter().all(|r| r["amount"].is_null()),
        "no single unit across assets"
    );
    let unmapped = full["summary"]["assets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["origin"]["address"] == ORIGIN_U)
        .unwrap();
    assert!(unmapped["amount"].is_null() && unmapped.get("symbol").is_none());
}

#[tokio::test]
async fn the_list_pages_by_a_signed_cursor_without_gaps() {
    let Some(db) = TestDb::new("sol_paging").await else {
        return;
    };
    let pool = &db.pool;
    seed(pool).await;
    seed_more(pool).await;
    ready(pool).await;
    let st = state(pool.clone(), CHAIN).with_features(on()).with_apps(None, Some(sg()));
    let all = total_of(pool, TransfersQuery::default()).await;

    // limit 1, then 25, on the same filter: the rows asked for, each from its own request.
    let one = list(pool, TransfersQuery::default(), 1).await;
    let many = list(pool, TransfersQuery::default(), 25).await;
    assert_eq!(one["items"].as_array().unwrap().len(), 1);
    assert_eq!(many["items"].as_array().unwrap().len() as i64, all.min(25));
    assert!(one["nextCursor"].is_string());

    let mut cursor: Option<String> = None;
    let mut seen: Vec<String> = Vec::new();
    let mut pages = 0;
    loop {
        let q = TransfersQuery { limit: Some(4), cursor: cursor.clone(), ..Default::default() };
        let (status, v) = json_of(transfers(State(st.clone()), Query(q)).await.into_response()).await;
        assert_eq!(status, 200, "{v}");
        assert_eq!(v.get("summary").is_some(), pages == 0, "the summary is the first page's only");
        for it in v["items"].as_array().unwrap() {
            seen.push(format!("{}:{}", it["txHash"].as_str().unwrap(), it["logIndex"]));
        }
        pages += 1;
        cursor = v["nextCursor"].as_str().map(String::from);
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(seen.len() as i64, all, "every row once, in {pages} pages");
    let mut sorted = seen.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), seen.len(), "no repeats");
    sorted.reverse();
    assert_eq!(sorted, seen, "newest first across pages");

    // A filter with a cursor keeps its filter.
    let q = TransfersQuery { dir: Some("out".into()), limit: Some(2), ..Default::default() };
    let (_, first) = json_of(transfers(State(st.clone()), Query(q)).await.into_response()).await;
    let q = TransfersQuery {
        dir: Some("out".into()),
        limit: Some(100),
        cursor: first["nextCursor"].as_str().map(String::from),
        ..Default::default()
    };
    let (_, rest) = json_of(transfers(State(st.clone()), Query(q)).await.into_response()).await;
    assert!(rest["items"].as_array().unwrap().iter().all(|r| r["direction"] == "out"));
    let outs = total_of(pool, q_dir("out")).await;
    assert_eq!(2 + rest["items"].as_array().unwrap().len() as i64, outs);

    // Bad input is a 400, never "unfiltered"; a cursor of another chain or an altered one is refused.
    let bad = |q: TransfersQuery| {
        let st = st.clone();
        async move { json_of(transfers(State(st), Query(q)).await.into_response()).await.0 }
    };
    assert_eq!(bad(q_dir("sideways")).await, 400);
    assert_eq!(bad(TransfersQuery { limit: Some(0), ..Default::default() }).await, 400);
    assert_eq!(bad(TransfersQuery { limit: Some(101), ..Default::default() }).await, 400);
    assert_eq!(bad(TransfersQuery { cursor: Some("nope".into()), ..Default::default() }).await, 400);
    let foreign = encode(
        &BridgeTransferCursor { chain_id: CHAIN + 1, last_slot: 99, last_log_idx: 0, last_tx: "0x".into() },
        &SIGNING,
    )
    .unwrap();
    assert_eq!(bad(TransfersQuery { cursor: Some(foreign), ..Default::default() }).await, 400);
}

#[tokio::test]
async fn the_addresses_list_matches_the_tile_and_pages() {
    let Some(db) = TestDb::new("sol_addresses").await else {
        return;
    };
    let pool = &db.pool;
    seed(pool).await;
    seed_more(pool).await;
    ready(pool).await;
    let st = state(pool.clone(), CHAIN).with_features(on()).with_apps(None, Some(sg()));
    let q = |cursor: Option<String>| AddressesQuery { limit: Some(1), cursor };

    let (status, first) = json_of(addresses(State(st.clone()), Query(q(None))).await.into_response()).await;
    assert_eq!(status, 200, "{first}");
    assert_eq!(first["total"], 3);
    let mut rows = vec![first["items"][0].clone()];
    let mut cursor = first["nextCursor"].as_str().map(String::from);
    while let Some(c) = cursor {
        let (_, v) = json_of(addresses(State(st.clone()), Query(q(Some(c)))).await.into_response()).await;
        assert!(v.get("total").is_none(), "the total is the first page's only");
        rows.push(v["items"][0].clone());
        cursor = v["nextCursor"].as_str().map(String::from);
    }
    let who: Vec<&str> = rows.iter().map(|r| r["romeAddress"].as_str().unwrap()).collect();
    assert_eq!(who, vec![USER, USER2, USER3], "newest activity first, each once");
    let user2 = &rows[1];
    assert_eq!((user2["out"].clone(), user2["in"].clone()), (json!(1), json!(1)));
    assert_eq!(user2["solanaWallet"], "SolW6");
    assert_eq!(user2["lastTx"], format!("0x{:064x}", 19));
    assert_eq!(user2["lastTs"], "2023-11-14T22:13:39Z");
    let out: i64 = rows.iter().map(|r| r["out"].as_i64().unwrap()).sum();
    let inn: i64 = rows.iter().map(|r| r["in"].as_i64().unwrap()).sum();
    assert_eq!(out, total_of(pool, q_dir("out")).await, "every sent transfer has an address");
    assert_eq!(inn, total_of(pool, q_dir("in")).await);

    // The row's counts open the transfer list filtered by that address and direction.
    let user3_out = list(
        pool,
        TransfersQuery { address: Some(USER3.into()), dir: Some("out".into()), ..Default::default() },
        1,
    )
    .await;
    assert_eq!(user3_out["summary"]["total"], rows[2]["out"]);
}

#[tokio::test]
async fn the_lists_follow_their_switches_and_the_replay() {
    let Some(db) = TestDb::new("sol_list_gate").await else {
        return;
    };
    let pool = &db.pool;
    seed(pool).await;
    let get = |features: Features, solgate: Option<SolgateApiConfig>| {
        let st = state(pool.clone(), CHAIN).with_features(features).with_apps(None, solgate);
        async move {
            let t = json_of(transfers(State(st.clone()), Query(TransfersQuery::default())).await.into_response()).await.0;
            let a = json_of(addresses(State(st), Query(AddressesQuery::default())).await.into_response()).await.0;
            (t, a)
        }
    };
    // Off, or the API switch only for stats: 404 on both; not configured: 404.
    assert_eq!(get(off(), Some(sg())).await, (404, 404));
    assert_eq!(get(on(), None).await, (404, 404));
    assert_eq!(
        get(Features { solgate_solana: true, ..Features::default() }, Some(sg())).await,
        (404, 404),
        "solgate_solana needs solgate_stats"
    );
    // On but the replay has not caught up: 503, as the page's Solana fields stay away.
    assert_eq!(get(on(), Some(sg())).await, (503, 503));
    cursor(pool, "solgate_solana", Some(1100)).await;
    cursor(pool, "solgate_bridge", Some(1050)).await;
    assert_eq!(get(on(), Some(sg())).await, (503, 503));
    ready(pool).await;
    assert_eq!(get(on(), Some(sg())).await, (200, 200));
    // The off page is untouched by all of it.
    let today = serde_json::to_value(bridge_stats(pool, CHAIN, &sg()).await.unwrap()).unwrap();
    assert!(today["assets"].as_array().unwrap().iter().all(|a| a.get("origin").is_none() && a.get("start").is_none()));
}

// ─── Balances: every asset's books balance, per its forms, as of the held read's slot ───────────

const ZERO_ADDR: &str = "0x0000000000000000000000000000000000000000";
const ETH_OLD: &str = "0x00000000000000000000000000000000000e0001";
const ETH_NEW: &str = "0x00000000000000000000000000000000000e0002";
const ROME_ASSET: &str = "0x00000000000000000000000000000000000a0d01";
const WRAPPED_ASSET: &str = "0x00000000000000000000000000000000000a0d02";
const WRAPPED_ORIGIN: &str = "0x00000000000000000000000000000000000000d9";

async fn form(
    pool: &sqlx::PgPool,
    rome_token: &str,
    origin: (i64, &str),
    kind: &str,
    not_mintable: bool,
    first_slot: i64,
    removed_slot: Option<i64>,
) {
    sqlx::query(
        "INSERT INTO rome_via.solgate_token_forms
             (chain_id, rome_token, origin_network, origin_address, kind, not_mintable, first_slot, removed_slot)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(CHAIN)
    .bind(rome_token)
    .bind(origin.0)
    .bind(origin.1)
    .bind(kind)
    .bind(not_mintable)
    .bind(first_slot)
    .bind(removed_slot)
    .execute(pool)
    .await
    .unwrap();
}

async fn held(
    pool: &sqlx::PgPool,
    rome_token: &str,
    raw: &str,
    kind: &str,
    as_of: Option<(i64, i64)>,
) {
    sqlx::query(
        "INSERT INTO rome_via.solgate_held (chain_id, rome_token, held_raw, held_kind, as_of_slot, as_of_block)
         VALUES ($1, $2, $3::numeric, $4, $5, $6)",
    )
    .bind(CHAIN)
    .bind(rome_token)
    .bind(raw)
    .bind(kind)
    .bind(as_of.map(|a| a.0))
    .bind(as_of.map(|a| a.1))
    .execute(pool)
    .await
    .unwrap();
}

async fn message_row(pool: &sqlx::PgPool, direction: &str, reference: &str, slot: i64) {
    sqlx::query(
        "UPDATE rome_via.solgate_transfers SET message = true
         WHERE chain_id = $1 AND direction = $2 AND ref = $3::numeric AND slot_number = $4",
    )
    .bind(CHAIN)
    .bind(direction)
    .bind(reference)
    .bind(slot)
    .execute(pool)
    .await
    .unwrap();
}

async fn rolled_back(pool: &sqlx::PgPool, reference: &str, slot: i64, origin: (i64, &str), rome_token: &str, amount: &str) {
    sqlx::query(
        "INSERT INTO rome_via.solgate_rolled_back
             (chain_id, ref, slot_number, tx_hash, log_index, network_id, origin_network, origin_address,
              rome_token, rome_address, amount, block_ts, rolled_back_slot, rolled_back_tx)
         VALUES ($1, $2::numeric, $3, $4, 0, 0, $5, $6, $7, $8, $9::numeric, $10, $11, '0x0f')",
    )
    .bind(CHAIN)
    .bind(reference)
    .bind(slot)
    .bind(format!("0x{slot:064x}"))
    .bind(origin.0)
    .bind(origin.1)
    .bind(rome_token)
    .bind(USER)
    .bind(amount)
    .bind(1_700_000_000 + slot)
    .bind(slot + 1)
    .execute(pool)
    .await
    .unwrap();
}

/// Three assets whose books balance as of slot 100 (block 150):
/// - ETH (0, zero address): an old-factory form the bridge removed (3000) and the current one (4000);
///   in 6000 + a message claim of 2500, out 1000 + a message leaf of 500: expected 7000.
/// - a Rome-origin token the bridge holds (balanceOf): in 700, out 1000, one rolled-back send of 300
///   whose tokens stay locked: expected 1000 + 300 - 700 = 600.
/// - a wrapped token (supply): in 800, out 200, one rolled-back burned send of 100: expected 500;
///   one more claim after slot 100 is not counted.
async fn seed_books(pool: &sqlx::PgPool) {
    seed_block(pool, CHAIN, 5, 0, 150, 1_699_999_999, 0).await;
    token(pool, (0, ZERO_ADDR), ETH_NEW, "sovereign", "ETH", 18).await;
    token(pool, (74, ROME_ASSET), ROME_ASSET, "rome", "RA", 9).await;
    token(pool, (1, WRAPPED_ORIGIN), WRAPPED_ASSET, "wrapped", "WA", 6).await;
    form(pool, ETH_OLD, (0, ZERO_ADDR), "sovereign", false, 3, Some(40)).await;
    form(pool, ETH_NEW, (0, ZERO_ADDR), "sovereign", false, 30, None).await;
    form(pool, ROME_ASSET, (74, ROME_ASSET), "rome", false, 1, None).await;
    form(pool, WRAPPED_ASSET, (1, WRAPPED_ORIGIN), "wrapped", false, 1, None).await;
    let at = Some((100, 150));
    held(pool, ETH_OLD, "3000", "wrapped_supply", at).await;
    held(pool, ETH_NEW, "4000", "wrapped_supply", at).await;
    held(pool, ROME_ASSET, "600", "held", at).await;
    held(pool, WRAPPED_ASSET, "500", "wrapped_supply", at).await;

    transfer(pool, "in", "1", 10, 0, (0, ZERO_ADDR), ETH_OLD, None, "6000").await;
    transfer(pool, "out", "1", 11, 0, (0, ZERO_ADDR), ETH_NEW, None, "1000").await;
    transfer(pool, "in", "2", 12, 0, (0, ZERO_ADDR), ETH_NEW, None, "2500").await;
    message_row(pool, "in", "2", 12).await;
    transfer(pool, "out", "2", 13, 0, (0, ZERO_ADDR), ETH_NEW, None, "500").await;
    message_row(pool, "out", "2", 13).await;
    transfer(pool, "in", "3", 14, 0, (74, ROME_ASSET), ROME_ASSET, Some("SolW1"), "700").await;
    transfer(pool, "out", "3", 15, 0, (74, ROME_ASSET), ROME_ASSET, None, "1000").await;
    rolled_back(pool, "4", 16, (74, ROME_ASSET), ROME_ASSET, "300").await;
    transfer(pool, "in", "4", 18, 0, (1, WRAPPED_ORIGIN), WRAPPED_ASSET, None, "800").await;
    transfer(pool, "out", "5", 19, 0, (1, WRAPPED_ORIGIN), WRAPPED_ASSET, None, "200").await;
    rolled_back(pool, "6", 20, (1, WRAPPED_ORIGIN), WRAPPED_ASSET, "100").await;
    transfer(pool, "in", "5", 200, 0, (1, WRAPPED_ORIGIN), WRAPPED_ASSET, None, "55").await;
}

async fn stats(pool: &sqlx::PgPool) -> Value {
    serde_json::to_value(bridge_stats_with(pool, CHAIN, &sg(), true).await.unwrap()).unwrap()
}

fn asset_with<'a>(v: &'a Value, origin: &str) -> &'a Value {
    v["assets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["origin"]["address"] == origin)
        .unwrap_or_else(|| panic!("no asset {origin}"))
}

#[tokio::test]
async fn every_asset_balances_on_a_fixture_with_a_rollback_an_old_factory_form_and_eth_messages() {
    let Some(db) = TestDb::new("sol_books").await else {
        return;
    };
    let pool = &db.pool;
    seed_books(pool).await;
    ready(pool).await;
    let v = stats(pool).await;

    for a in v["assets"].as_array().unwrap() {
        assert_eq!(a["balance"]["state"], "balanced", "{a}");
        assert_eq!(a["balance"]["diff"], "0", "{a}");
        assert_eq!(a["balance"]["asOfBlock"], 150);
        assert_eq!(a["balance"]["expected"], a["balance"]["held"], "{a}");
    }
    let eth = asset_with(&v, ZERO_ADDR);
    assert_eq!(eth["balance"]["expected"], "7000");
    assert_eq!(eth["held"]["amount"], "7000", "the removed form counts in held");
    assert!(eth["balance"].get("rolledBack").is_none());
    assert_eq!((eth["out"]["count"].clone(), eth["in"]["count"].clone()), (json!(2), json!(2)), "messages count as ETH");
    let rome = asset_with(&v, ROME_ASSET);
    assert_eq!(rome["balance"]["expected"], "600");
    assert_eq!(rome["balance"]["rolledBack"], json!({"count": 1, "amount": "300"}));
    let wrapped = asset_with(&v, WRAPPED_ORIGIN);
    assert_eq!(wrapped["balance"]["expected"], "500", "the claim after slot 100 is not counted");
    assert_eq!(wrapped["balance"]["rolledBack"], json!({"count": 1, "amount": "100"}));
    assert_eq!(wrapped["in"]["count"], 2, "the page counts every stored claim");

    // Rolled-back sends are in no count, list or amount (they live in their own table).
    assert_eq!(v["totals"]["out"].as_i64().unwrap(), total_of(pool, q_dir("out")).await);
    assert_eq!(v["totals"]["in"].as_i64().unwrap(), total_of(pool, q_dir("in")).await);
    assert_eq!(v["totals"]["out"], 4, "1000, the 500 message, 1000, 200: no rolled-back send");
    let chain_out: i64 = v["chains"].as_array().unwrap().iter().map(|c| c["out"].as_i64().unwrap()).sum();
    assert_eq!(chain_out, 4);
    assert_eq!(v["recent"].as_array().unwrap().len(), 9, "recent lists stored rows only");
    for a in v["assets"].as_array().unwrap() {
        let key = format!("{}:{}", a["origin"]["networkId"].as_i64().unwrap(), a["origin"]["address"].as_str().unwrap());
        for dir in ["out", "in"] {
            let page = list(pool, TransfersQuery { asset: Some(key.clone()), dir: Some(dir.into()), ..Default::default() }, 1).await;
            assert_eq!(a[dir]["count"], page["summary"]["total"], "{key} {dir}");
            let amount = a[dir]["amount"].as_str().unwrap().parse::<u128>().unwrap();
            assert_eq!(amount, sum_amounts(&page["summary"]), "{key} {dir} amount");
        }
    }
}

#[tokio::test]
async fn the_balance_waits_for_every_form_one_read_and_the_cursor() {
    let Some(db) = TestDb::new("sol_books_gate").await else {
        return;
    };
    let pool = &db.pool;
    seed_books(pool).await;
    ready(pool).await;
    let has_balance = |v: &Value, origin: &str| asset_with(v, origin).get("balance").is_some();
    assert!(has_balance(&stats(pool).await, ZERO_ADDR));

    // A form with no read yet: that asset has no balance, the others keep theirs.
    sqlx::query("DELETE FROM rome_via.solgate_held WHERE chain_id = $1 AND rome_token = $2")
        .bind(CHAIN)
        .bind(ETH_OLD)
        .execute(pool)
        .await
        .unwrap();
    let v = stats(pool).await;
    assert!(!has_balance(&v, ZERO_ADDR) && has_balance(&v, ROME_ASSET));
    assert_eq!(asset_with(&v, ZERO_ADDR)["held"]["amount"], "4000", "held still shows what was read");
    held(pool, ETH_OLD, "3000", "wrapped_supply", Some((100, 150))).await;

    // Reads of two different slots: no balance.
    sqlx::query("UPDATE rome_via.solgate_held SET as_of_slot = 90 WHERE chain_id = $1 AND rome_token = $2")
        .bind(CHAIN)
        .bind(ETH_OLD)
        .execute(pool)
        .await
        .unwrap();
    assert!(!has_balance(&stats(pool).await, ZERO_ADDR));
    sqlx::query("UPDATE rome_via.solgate_held SET as_of_slot = 100 WHERE chain_id = $1")
        .bind(CHAIN)
        .execute(pool)
        .await
        .unwrap();
    assert!(has_balance(&stats(pool).await, ZERO_ADDR));

    // A read with no mark (taken before the tail was tied to it): no balance.
    sqlx::query("UPDATE rome_via.solgate_held SET as_of_slot = NULL, as_of_block = NULL WHERE chain_id = $1 AND rome_token = $2")
        .bind(CHAIN)
        .bind(ROME_ASSET)
        .execute(pool)
        .await
        .unwrap();
    assert!(!has_balance(&stats(pool).await, ROME_ASSET));
    sqlx::query("UPDATE rome_via.solgate_held SET as_of_slot = 100, as_of_block = 150 WHERE chain_id = $1")
        .bind(CHAIN)
        .execute(pool)
        .await
        .unwrap();

    // Two forms, one marked and one not (MIN and MAX skip the NULL): no balance either.
    sqlx::query("UPDATE rome_via.solgate_held SET as_of_slot = NULL, as_of_block = NULL WHERE chain_id = $1 AND rome_token = $2")
        .bind(CHAIN)
        .bind(ETH_OLD)
        .execute(pool)
        .await
        .unwrap();
    let v = stats(pool).await;
    assert!(!has_balance(&v, ZERO_ADDR) && has_balance(&v, ROME_ASSET));
    sqlx::query("UPDATE rome_via.solgate_held SET as_of_slot = 100, as_of_block = 150 WHERE chain_id = $1")
        .bind(CHAIN)
        .execute(pool)
        .await
        .unwrap();
    assert!(has_balance(&stats(pool).await, ZERO_ADDR));

    // The bridge cursor has not reached the read's slot: none.
    cursor(pool, "solgate_bridge", Some(1100)).await;
    sqlx::query("UPDATE rome_via.solgate_held SET as_of_slot = 1200 WHERE chain_id = $1")
        .bind(CHAIN)
        .execute(pool)
        .await
        .unwrap();
    assert!(v["assets"].as_array().unwrap().len() >= 3);
    let v = stats(pool).await;
    assert!(v["assets"].as_array().unwrap().iter().all(|a| a.get("balance").is_none()));
    sqlx::query("UPDATE rome_via.solgate_held SET as_of_slot = 100 WHERE chain_id = $1")
        .bind(CHAIN)
        .execute(pool)
        .await
        .unwrap();

    // A funded reserve (a not-mintable sovereign form) is not a transfer result: no balance.
    sqlx::query("UPDATE rome_via.solgate_token_forms SET not_mintable = true WHERE chain_id = $1 AND rome_token = $2")
        .bind(CHAIN)
        .bind(WRAPPED_ASSET)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("UPDATE rome_via.solgate_token_forms SET kind = 'sovereign' WHERE chain_id = $1 AND rome_token = $2")
        .bind(CHAIN)
        .bind(WRAPPED_ASSET)
        .execute(pool)
        .await
        .unwrap();
    let v = stats(pool).await;
    assert!(!has_balance(&v, WRAPPED_ORIGIN) && has_balance(&v, ZERO_ADDR));

    // The API switch off: today's answer, no balance anywhere.
    let off = serde_json::to_value(bridge_stats_with(pool, CHAIN, &sg(), false).await.unwrap()).unwrap();
    assert!(off["assets"].as_array().unwrap().iter().all(|a| a.get("balance").is_none()));
}

#[tokio::test]
async fn an_asset_off_by_an_amount_says_so() {
    let Some(db) = TestDb::new("sol_books_off").await else {
        return;
    };
    let pool = &db.pool;
    seed_books(pool).await;
    ready(pool).await;
    // ETH holds 5_000_000_000_000_000 more than its transfers say.
    sqlx::query("UPDATE rome_via.solgate_held SET held_raw = held_raw + 5000000000000000 WHERE chain_id = $1 AND rome_token = $2")
        .bind(CHAIN)
        .bind(ETH_NEW)
        .execute(pool)
        .await
        .unwrap();
    // The Rome-origin token holds 1 less than expected.
    sqlx::query("UPDATE rome_via.solgate_held SET held_raw = held_raw - 1 WHERE chain_id = $1 AND rome_token = $2")
        .bind(CHAIN)
        .bind(ROME_ASSET)
        .execute(pool)
        .await
        .unwrap();
    let v = stats(pool).await;
    let eth = &asset_with(&v, ZERO_ADDR)["balance"];
    assert_eq!(eth["state"], "off");
    assert_eq!(eth["diff"], "5000000000000000");
    assert_eq!(eth["expected"], "7000");
    assert_eq!(eth["held"], "5000000000007000");
    let rome = &asset_with(&v, ROME_ASSET)["balance"];
    assert_eq!((rome["state"].clone(), rome["diff"].clone()), (json!("off"), json!("-1")));
    assert_eq!(asset_with(&v, WRAPPED_ORIGIN)["balance"]["state"], "balanced");
}

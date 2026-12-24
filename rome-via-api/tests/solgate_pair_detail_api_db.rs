// `[features] solgate_pair_detail`: GET /apps/bridge/pairs/{originNetwork}/{originAddress},
// GET /apps/bridge/issuer/{controller} and `issuerTokens` on GET /apps/bridge, from the figures
// rome-via-enrich stored. Off: no route, no field, the OpenAPI document and the bridge answer as
// before.
//
// Needs a Postgres (see tests/support); skips without one outside CI.

mod support;

use rome_via_api::api::apps::bridge_stats_with;
use rome_via_api::api::openapi::ApiDoc;
use rome_via_api::config::{Features, SolgateApiConfig, SolgateNetwork};
use rome_via_classify::pair_detail::{
    CopyFacts, CounterpartToken, EvmControl, Figure, HomeFacts, MintFacts, PairFacts, Probe,
};
use serde_json::{json, Value};
use support::{state, TestDb};
use utoipa::OpenApi;

const CHAIN: i64 = 991031;
const ROME_NET: i64 = 31;
const BRIDGE: &str = "0x9ec403b8c82d93ffb05bc42e7d6f1a11ac06d4c3";
const FACTORY: &str = "0xcfb58a2050666871c3c279fc4e70c6f7c6cd4ce1";
const BOOK: &str = "0x843be662ea2cd45455161d5fcdae43e048e7606a";
const ZERO: &str = "0x0000000000000000000000000000000000000000";
const USDT: &str = "0xdac17f958d2ee523a2206206994597c13d831ec7";
const ADAPTER: &str = "0x00000000000000000000000000000000000ada01";
const WRAP: &str = "0x45a4993c941d1302b353dbd665b4bd781c1565bc";
const SOL_WRAP: &str = "0xaf4ac016cdf224c1eaea201de449f07868ab5674";
const COPY_X: &str = "0x00000000000000000000000000000000000c0b01";
const USER: &str = "0x00000000000000000000000000000000000000a1";
const CTRL: &str = "0x0ecd9d67cd22158c5fe91e3dcc8aa25ada614937";
const GATEWAY: &str = "0x6dd49422c9e3dcfb3ee20ef3edbf738f2bd610af";
const TOKEN: &str = "0x00000000000000000000000000000000000d0d01";
const MINT_USDT: &str = "BBaTaSCZbUMjQhcv1zXovmFpEUBeSsZRJuTsoTQWu1w4";
const MINT_SOL: &str = "So11111111111111111111111111111111111111112";
const MINT_ISS: &str = "GPgNTwsGs5T9cZGPtPzSCFARhYLQb5RvzbJNUB8rusYX";

fn sg() -> SolgateApiConfig {
    SolgateApiConfig {
        bridge_address: BRIDGE.to_string(),
        network_id: Some(ROME_NET as u64),
        start_block: 100,
        name: None,
        app_url: None,
        networks: vec![
            SolgateNetwork { id: 0, name: "Ethereum".to_string() },
            SolgateNetwork { id: 3, name: "X Layer".to_string() },
        ],
    }
}

fn off() -> Features {
    Features { solgate_stats: true, solgate_solana: true, ..Features::default() }
}
fn on() -> Features {
    Features { solgate_pair_detail: true, ..off() }
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}
fn fig(amount: &str) -> Option<Figure> {
    Some(Figure { amount: amount.to_string(), as_of: now() - 60 })
}
fn probe(detected: bool, holder: Option<&str>) -> Option<Probe> {
    Some(Probe { detected, holder: holder.map(str::to_string), as_of: now() - 60 })
}

async fn exec(pool: &sqlx::PgPool, sql: &str) {
    sqlx::raw_sql(sql).execute(pool).await.unwrap();
}

async fn facts(pool: &sqlx::PgPool, kind: &str, net: i64, address: &str, f: &PairFacts) {
    sqlx::query(
        "INSERT INTO rome_via.solgate_pair_detail (chain_id, kind, origin_network, origin_address, facts, read_at)
         VALUES ($1, $2, $3, $4, $5, NOW())",
    )
    .bind(CHAIN)
    .bind(kind)
    .bind(net)
    .bind(address)
    .bind(serde_json::to_value(f).unwrap())
    .execute(pool)
    .await
    .unwrap();
}

async fn seed(pool: &sqlx::PgPool) {
    support::seed_block(pool, CHAIN, 5, 0, 150, 1_700_000_000, 0).await;
    exec(
        pool,
        &format!(
            "INSERT INTO rome_via.token_metadata (chain_id, address, name, symbol, decimals, kind) VALUES
                 ({CHAIN}, '{WRAP}', 'Tether USD', 'USDT', 6, 'ERC-20'),
                 ({CHAIN}, '{SOL_WRAP}', 'Wrapped SOL', 'SOL', 9, 'ERC-20');
             INSERT INTO rome_via.solgate_mints
                 (chain_id, added_by, token, born, mint, origin_network, origin_address, adapter,
                  added_event, added_slot, added_tx, added_ts, live, live_read_at) VALUES
                 ({CHAIN}, '{FACTORY}', '{WRAP}', 'evm', '{MINT_USDT}', 0, '{USDT}', '{ADAPTER}',
                  'SetUp', 10, '0xadd1', 1700000010, true, NOW()),
                 ({CHAIN}, '{BOOK}', '{SOL_WRAP}', 'solana', '{MINT_SOL}', NULL, NULL, NULL,
                  'MintRecorded', 11, '0xadd2', 1700000011, true, NOW());
             INSERT INTO rome_via.solgate_tokens
                 (chain_id, origin_network, origin_address, rome_token, kind, set_slot, symbol, decimals) VALUES
                 ({CHAIN}, 0, '{USDT}', '{ADAPTER}', 'sovereign', 1, 'USDT', 6),
                 ({CHAIN}, {ROME_NET}, '{SOL_WRAP}', '{SOL_WRAP}', 'rome', 1, 'SOL', 9);
             INSERT INTO rome_via.solgate_token_forms
                 (chain_id, rome_token, origin_network, origin_address, kind, first_slot) VALUES
                 ({CHAIN}, '{ADAPTER}', 0, '{USDT}', 'sovereign', 1),
                 ({CHAIN}, '{SOL_WRAP}', {ROME_NET}, '{SOL_WRAP}', 'rome', 1);
             INSERT INTO rome_via.solgate_held
                 (chain_id, rome_token, held_raw, held_kind, read_at, as_of_slot, as_of_block) VALUES
                 ({CHAIN}, '{ADAPTER}', 580000, 'wrapped_supply', NOW(), 20, 150),
                 ({CHAIN}, '{SOL_WRAP}', 10257500, 'held', NOW(), 20, 150);
             INSERT INTO rome_via.solgate_transfers
                 (chain_id, direction, ref, slot_number, tx_hash, log_index, network_id, origin_network,
                  origin_address, rome_token, rome_address, amount, block_ts) VALUES
                 ({CHAIN}, 'in', 1, 12, '0x12', 0, 0, 0, '{USDT}', '{ADAPTER}', '{USER}', 580000, 1700000012);
             INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed) VALUES
                 ({CHAIN}, 'solgate_solana', 20), ({CHAIN}, 'solgate_bridge', 20);
             INSERT INTO rome_via.solgate_pair_events
                 (chain_id, kind, subject, network_id, address, value, slot_number, tx_hash) VALUES
                 ({CHAIN}, 'begun', '{FACTORY}', 0, '{USDT}', '{USER}', 9, '0xbeg');
             INSERT INTO rome_via.solgate_issuer_tokens
                 (chain_id, controller, mint, symbol, name, counterpart_network, counterpart_address,
                  first_slot, first_tx, first_ts, checked_at) VALUES
                 ({CHAIN}, '{CTRL}', '{MINT_ISS}', 'ACME', 'Acme Dollar', 0, '{GATEWAY}', 30, '0xfirst', 1700000030, NOW()),
                 ({CHAIN}, '0x00000000000000000000000000000000000000e0', NULL, NULL, NULL, 0, '{GATEWAY}', 31, '0xeoa', NULL, NOW());"
        ),
    )
    .await;

    let mut usdt = PairFacts {
        interval_secs: 1800,
        decimals: Some(6),
        mint: Some(MintFacts {
            supply: "3580000".into(),
            decimals: 6,
            mint_authority: Some("AdapterPda".into()),
            as_of: now() - 60,
            ..MintFacts::default()
        }),
        pda: Some("AdapterPda".into()),
        home: Some(HomeFacts {
            network_id: 0,
            lock: fig("5000000"),
            total: fig("80000000000"),
            control: EvmControl {
                owner: probe(true, Some("0x00000000000000000000000000000000000000f1")),
                pause: probe(true, None),
                blacklist: probe(true, None),
                proxy_admin: probe(false, None),
            },
        }),
        ..PairFacts::default()
    };
    usdt.copies.insert(3, CopyFacts { address: Some(COPY_X.into()), supply: fig("3000000"), gas_coin: false });
    facts(pool, "open", 0, USDT, &usdt).await;

    let mut sol = PairFacts {
        interval_secs: 1800,
        decimals: Some(9),
        mint: Some(MintFacts { supply: "0".into(), decimals: 9, as_of: now() - 60, ..MintFacts::default() }),
        ..PairFacts::default()
    };
    sol.copies.insert(0, CopyFacts { address: Some(COPY_X.into()), supply: fig("257500"), gas_coin: false });
    facts(pool, "open", ROME_NET, SOL_WRAP, &sol).await;

    let issuer = PairFacts {
        interval_secs: 1800,
        decimals: Some(18),
        mint: Some(MintFacts {
            supply: "5000".into(),
            decimals: 9,
            mint_authority: Some("Ctl".into()),
            freeze_authority: Some("Ctl".into()),
            permanent_delegate: Some("Ctl".into()),
            extensions: vec!["PermanentDelegate".into()],
            as_of: now() - 60,
            ..MintFacts::default()
        }),
        pda: Some("Ctl".into()),
        counterpart: Some(CounterpartToken {
            network_id: 0,
            address: TOKEN.into(),
            symbol: Some("aUSD".into()),
            decimals: Some(18),
            supply: fig("1000000000000000000000"),
            control: EvmControl::default(),
        }),
        ..PairFacts::default()
    };
    facts(pool, "issuer", ROME_NET, CTRL, &issuer).await;
}

async fn serve(pool: sqlx::PgPool, features: Features) -> String {
    serve_verifying(pool, features, WRAP).await
}

/// A server whose registry holds the one address `verified`.
async fn serve_verifying(pool: sqlx::PgPool, features: Features, verified: &str) -> String {
    let app = rome_via_api::api::router(
        state(pool, CHAIN)
            .with_features(features)
            .with_apps(None, Some(sg()))
            .with_verified_tokens([verified.to_uppercase().replace("0X", "0x")]),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}/api/v1")
}

async fn get(url: &str) -> (u16, String) {
    let r = reqwest::get(url).await.unwrap();
    (r.status().as_u16(), r.text().await.unwrap())
}

async fn get_json(url: &str) -> Value {
    let (status, body) = get(url).await;
    assert_eq!(status, 200, "{url}: {body}");
    serde_json::from_str(&body).unwrap()
}

fn row<'a>(v: &'a Value, label: &str) -> &'a Value {
    v["supply"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["label"] == label)
        .unwrap_or_else(|| panic!("no row {label}: {v}"))
}

#[tokio::test]
async fn an_evm_born_pair() {
    let Some(db) = TestDb::new("pd_evm").await else {
        return;
    };
    seed(&db.pool).await;
    let base = serve(db.pool.clone(), on()).await;
    // The address is matched in any case.
    let v = get_json(&format!("{base}/apps/bridge/pairs/0/{}", USDT.to_uppercase().replace("0X", "0x"))).await;
    assert_eq!(v["kind"], "open");
    assert_eq!(v["symbol"], "USDT");
    assert_eq!(v["name"], "Tether USD");
    assert_eq!(v["decimals"], 6);
    assert_eq!(v["born"], "evm");
    assert_eq!(v["tag"], "issuer_controlled", "the home token has pause and blacklist");
    assert_eq!(v["registry"], "listed");
    assert_eq!(v["origin"], json!({"networkId": 0, "name": "Ethereum", "address": USDT}));
    assert_eq!(
        v["ends"],
        json!([
            {"end": "solana", "name": "Solana", "address": MINT_USDT, "role": "mint"},
            {"end": "rome", "networkId": ROME_NET, "name": "Rome", "address": WRAP, "role": "rome_token"},
            {"end": "chain", "networkId": 0, "name": "Ethereum", "address": USDT, "role": "home"},
            {"end": "chain", "networkId": 3, "name": "X Layer", "address": COPY_X, "role": "copy"},
        ])
    );
    assert_eq!(
        v["madeBridgeable"],
        json!({"ts": "2023-11-14T22:13:30Z", "txHash": "0xadd1", "path": "factory", "caller": USER})
    );
    let control = v["control"].as_array().unwrap();
    assert_eq!(control.len(), 2);
    assert_eq!(control[0]["end"], "solana");
    assert_eq!(
        control[0]["powers"][0],
        json!({"power": "mint", "holder": "AdapterPda", "holderKind": "bridge", "detected": true})
    );
    assert_eq!((control[1]["end"].clone(), control[1]["name"].clone()), (json!("chain"), json!("Ethereum")));
    assert_eq!(control[1]["powers"][1], json!({"power": "pause", "holderKind": "issuer", "detected": true}));
    assert_eq!(row(&v, "On Rome and Solana")["amount"], "580000", "not the mint supply");
    assert_eq!(row(&v, "On Ethereum, outside the bridge")["amount"], "79995000000");
    assert_eq!(row(&v, "On Ethereum, outside the bridge")["measured"], false, "computed");
    assert_eq!(row(&v, "On Rome and Solana")["measured"], true);
    assert_eq!(row(&v, "On X Layer")["amount"], "3000000");
    assert_eq!(row(&v, "On X Layer")["networkId"], 3);
    assert!(row(&v, "On X Layer")["asOf"].is_string());
    assert_eq!(v["supply"]["bucket"]["amount"], "1420000");
    assert!(v["supply"]["bucket"]["inputsAsOf"].is_string());
    assert_eq!(v["supply"]["flag"], Value::Null);
    assert_eq!(v["supply"]["poolNote"], true);
    assert_eq!(v["balance"]["state"], "balanced");
    assert_eq!(v["balance"]["held"], "580000");
    assert_eq!(v["transfersHref"], format!("/apps/bridge/transfers?asset=0:{USDT}"));
}

#[tokio::test]
async fn a_solana_born_pair_and_native_sol() {
    let Some(db) = TestDb::new("pd_sol").await else {
        return;
    };
    seed(&db.pool).await;
    let base = serve(db.pool.clone(), on()).await;
    let v = get_json(&format!("{base}/apps/bridge/pairs/{ROME_NET}/{SOL_WRAP}")).await;
    assert_eq!((v["born"].clone(), v["tag"].clone(), v["registry"].clone()), (json!("solana"), json!("open"), json!("not_listed")));
    assert_eq!(v["origin"], json!({"networkId": ROME_NET, "name": "Rome", "address": SOL_WRAP}));
    assert_eq!(v["madeBridgeable"]["path"], "asset_book");
    assert!(v["madeBridgeable"].get("caller").is_none());
    assert_eq!(row(&v, "Total supply on Solana")["note"], "native SOL");
    assert_eq!(row(&v, "Locked in Rome's bridge")["amount"], "10257500");
    assert_eq!(row(&v, "On Ethereum")["amount"], "257500");
    assert_eq!(v["supply"]["bucket"]["amount"], "10000000");
    assert_eq!(v["control"].as_array().unwrap().len(), 1, "the mint only");

    // A funded-reserve form makes Rome's figure unusable: no bucket.
    exec(&db.pool, &format!("UPDATE rome_via.solgate_token_forms SET kind = 'sovereign', not_mintable = true WHERE chain_id = {CHAIN} AND rome_token = '{SOL_WRAP}'")).await;
    let v = get_json(&format!("{base}/apps/bridge/pairs/{ROME_NET}/{SOL_WRAP}")).await;
    assert_eq!(v["supply"]["bucket"], Value::Null);
    assert_eq!(row(&v, "Locked in Rome's bridge")["measured"], false);
}

#[tokio::test]
async fn an_issuer_token_and_the_issuer_list() {
    let Some(db) = TestDb::new("pd_issuer").await else {
        return;
    };
    seed(&db.pool).await;
    let base = serve(db.pool.clone(), on()).await;
    let v = get_json(&format!("{base}/apps/bridge/issuer/{CTRL}")).await;
    assert_eq!((v["kind"].clone(), v["tag"].clone(), v["registry"].clone()), (json!("issuer"), json!("issuer_controlled"), json!("not_listed")));
    assert_eq!((v["symbol"].clone(), v["name"].clone(), v["decimals"].clone()), (json!("ACME"), json!("Acme Dollar"), json!(18)));
    assert_eq!(v["born"], "evm");
    assert_eq!(v["origin"], json!({"networkId": 0, "name": "Ethereum", "address": GATEWAY}));
    let roles: Vec<&str> = v["ends"].as_array().unwrap().iter().map(|e| e["role"].as_str().unwrap()).collect();
    assert_eq!(roles, vec!["mint", "controller", "counterpart", "home"]);
    assert_eq!(v["madeBridgeable"], json!({"ts": "2023-11-14T22:13:50Z", "txHash": "0xfirst", "path": "issuer_messages"}));
    assert_eq!(v["control"][0]["powers"][0]["holderKind"], "issuer");
    assert_eq!(v["control"][0]["extensions"], json!(["PermanentDelegate"]));
    assert_eq!(row(&v, "Solana mint supply")["amount"], "5000000000000", "in origin units");
    assert_eq!(row(&v, "aUSD supply on Ethereum")["amount"], "1000000000000000000000");
    assert_eq!((v["supply"]["bucket"].clone(), v["supply"]["poolNote"].clone()), (Value::Null, json!(false)));
    assert!(v.get("balance").is_none());
    assert_eq!(v["transfersHref"], format!("/address/{CTRL}"));

    let b = get_json(&format!("{base}/apps/bridge")).await;
    assert_eq!(
        b["issuerTokens"],
        json!([{
            "controller": CTRL, "symbol": "ACME", "mint": MINT_ISS,
            "counterpart": {"networkId": 0, "name": "Ethereum", "address": GATEWAY},
            "firstSeen": {"ts": "2023-11-14T22:13:50Z", "txHash": "0xfirst"},
            "registry": "not_listed", "born": "evm", "tag": "issuer_controlled"
        }])
    );
}

#[tokio::test]
async fn with_no_known_adapter_pda_the_mint_holder_is_unknown() {
    let Some(db) = TestDb::new("pd_nopda").await else {
        return;
    };
    seed(&db.pool).await;
    // The first `pda(adapter)` call got no answer, and the home token has no control.
    exec(&db.pool, &format!("UPDATE rome_via.solgate_pair_detail SET facts = jsonb_set(facts - 'pda', '{{home,control}}', '{{}}') WHERE origin_address = '{USDT}'")).await;
    let base = serve(db.pool.clone(), on()).await;
    let v = get_json(&format!("{base}/apps/bridge/pairs/0/{USDT}")).await;
    assert_eq!(
        v["control"][0]["powers"][0],
        json!({"power": "mint", "holder": "AdapterPda", "holderKind": "unknown", "detected": true})
    );
    assert_eq!(v["tag"], "unknown");
}

#[tokio::test]
async fn controls_never_read_are_left_out() {
    let Some(db) = TestDb::new("pd_unread").await else {
        return;
    };
    seed(&db.pool).await;
    let base = serve(db.pool.clone(), on()).await;
    let url = format!("{base}/apps/bridge/pairs/0/{USDT}");
    let ends = |v: &Value| {
        v["control"].as_array().unwrap().iter().map(|c| c["end"].as_str().unwrap().to_string()).collect::<Vec<_>>()
    };

    // Some were read: only those are sent.
    exec(&db.pool, &format!("UPDATE rome_via.solgate_pair_detail SET facts = facts #- '{{home,control,owner}}' #- '{{home,control,blacklist}}' WHERE origin_address = '{USDT}'")).await;
    let v = get_json(&url).await;
    let powers: Vec<&str> = v["control"][1]["powers"].as_array().unwrap().iter().map(|p| p["power"].as_str().unwrap()).collect();
    assert_eq!(powers, vec!["pause", "proxy_admin"]);

    // The home chain was never read (no remote, or no answer yet): no chain block.
    exec(&db.pool, &format!("UPDATE rome_via.solgate_pair_detail SET facts = facts #- '{{home}}' WHERE origin_address = '{USDT}'")).await;
    let v = get_json(&url).await;
    assert_eq!(ends(&v), vec!["solana"]);

    // The issuer fixture's counterpart token has no control read.
    let v = get_json(&format!("{base}/apps/bridge/issuer/{CTRL}")).await;
    assert_eq!(ends(&v), vec!["solana"]);
}

/// A figure of a pair's facts, read `age` seconds ago.
async fn read_ago(pool: &sqlx::PgPool, origin: &str, path: &str, amount: &str, age: i64) {
    let figure = serde_json::to_value(Figure { amount: amount.to_string(), as_of: now() - age }).unwrap();
    sqlx::query("UPDATE rome_via.solgate_pair_detail SET facts = jsonb_set(facts, $2::text[], $3) WHERE origin_address = $1")
        .bind(origin)
        .bind(path.split('.').collect::<Vec<_>>())
        .bind(figure)
        .execute(pool)
        .await
        .unwrap();
}

/// Rome's figure of a form, read `age` seconds ago at `slot`.
async fn held(pool: &sqlx::PgPool, token: &str, amount: i64, slot: i64, age: i64) {
    exec(pool, &format!("UPDATE rome_via.solgate_held SET held_raw = {amount}, as_of_slot = {slot}, read_at = NOW() - INTERVAL '{age} seconds' WHERE rome_token = '{token}'")).await;
}

/// A transfer that landed on Rome at `slot`, `age` seconds ago.
async fn moved(pool: &sqlx::PgPool, direction: &str, net: i64, origin: &str, slot: i64, amount: i64, age: i64) {
    exec(
        pool,
        &format!(
            "INSERT INTO rome_via.solgate_transfers
                 (chain_id, direction, ref, slot_number, tx_hash, log_index, network_id, origin_network,
                  origin_address, amount, block_ts)
             VALUES ({CHAIN}, '{direction}', {slot}, {slot}, '0x{slot}', 0, 0, {net}, '{origin}', {amount}, {})",
            now() - age
        ),
    )
    .await;
}

fn supply_end(v: &Value) -> (Value, Value) {
    (v["supply"]["bucket"].clone(), v["supply"]["flag"].clone())
}

#[tokio::test]
async fn a_return_after_the_copy_read_is_no_excess() {
    let Some(db) = TestDb::new("pd_return").await else {
        return;
    };
    seed(&db.pool).await;
    let base = serve(db.pool.clone(), on()).await;
    let url = format!("{base}/apps/bridge/pairs/{ROME_NET}/{SOL_WRAP}");
    // All of the lock is in the copy, read 25 minutes ago; then 1,000,000 returns to Rome and
    // Rome's figure is read again.
    read_ago(&db.pool, SOL_WRAP, "copies.0.supply", "10257500", 1500).await;
    held(&db.pool, SOL_WRAP, 9_257_500, 40, 0).await;
    moved(&db.pool, "in", ROME_NET, SOL_WRAP, 30, 1_000_000, 600).await;
    let v = get_json(&url).await;
    assert_eq!(supply_end(&v), (Value::Null, Value::Null));
    assert_eq!(row(&v, "Locked in Rome's bridge")["amount"], "9257500");
    assert_eq!(row(&v, "On Ethereum")["amount"], "10257500");

    // The same figures with no transfer since the oldest read are a real excess. Another asset's
    // transfer does not count.
    exec(&db.pool, &format!("UPDATE rome_via.solgate_transfers SET block_ts = {} WHERE slot_number = 30", now() - 1600)).await;
    moved(&db.pool, "in", 0, USDT, 35, 1, 60).await;
    let v = get_json(&url).await;
    assert_eq!(supply_end(&v), (Value::Null, json!("measured copies exceed the lock by 0.001")));
}

#[tokio::test]
async fn a_deposit_after_the_home_lock_read_is_no_excess() {
    let Some(db) = TestDb::new("pd_deposit").await else {
        return;
    };
    seed(&db.pool).await;
    let base = serve(db.pool.clone(), on()).await;
    let url = format!("{base}/apps/bridge/pairs/0/{USDT}");
    // The whole lock is on Rome; then 1,000,000 is deposited and claimed on Rome.
    exec(&db.pool, &format!("UPDATE rome_via.solgate_pair_detail SET facts = jsonb_set(facts, '{{copies}}', '{{}}') WHERE origin_address = '{USDT}'")).await;
    read_ago(&db.pool, USDT, "home.lock", "580000", 1500).await;
    held(&db.pool, ADAPTER, 1_580_000, 40, 0).await;
    moved(&db.pool, "in", 0, USDT, 30, 1_000_000, 600).await;
    let v = get_json(&url).await;
    assert_eq!(supply_end(&v), (Value::Null, Value::Null));
    assert_eq!(row(&v, "On Rome and Solana")["amount"], "1580000");

    exec(&db.pool, &format!("UPDATE rome_via.solgate_transfers SET block_ts = {} WHERE slot_number = 30", now() - 1600)).await;
    let v = get_json(&url).await;
    assert_eq!(supply_end(&v), (Value::Null, json!("measured copies exceed the lock by 1")));
}

#[tokio::test]
async fn a_send_after_the_slot_rome_was_read_at_is_no_excess() {
    let Some(db) = TestDb::new("pd_send").await else {
        return;
    };
    seed(&db.pool).await;
    let base = serve(db.pool.clone(), on()).await;
    let url = format!("{base}/apps/bridge/pairs/{ROME_NET}/{SOL_WRAP}");
    // Rome's figure was stamped a minute ago but read at slot 20; the send of slot 30 is older
    // than the stamp and is in the copy, not in Rome's figure.
    held(&db.pool, SOL_WRAP, 10_257_500, 20, 60).await;
    read_ago(&db.pool, SOL_WRAP, "copies.0.supply", "11257500", 10).await;
    moved(&db.pool, "out", ROME_NET, SOL_WRAP, 30, 1_000_000, 120).await;
    let v = get_json(&url).await;
    assert_eq!(supply_end(&v), (Value::Null, Value::Null));

    // Read at slot 30, the figure holds the send: the same excess is real.
    held(&db.pool, SOL_WRAP, 10_257_500, 30, 60).await;
    let v = get_json(&url).await;
    assert_eq!(supply_end(&v), (Value::Null, json!("measured copies exceed the lock by 0.001")));
}

#[tokio::test]
async fn unknown_is_404() {
    let Some(db) = TestDb::new("pd_404").await else {
        return;
    };
    seed(&db.pool).await;
    let base = serve(db.pool.clone(), on()).await;
    for path in [
        format!("apps/bridge/pairs/1/{USDT}"),
        format!("apps/bridge/pairs/0/{ZERO}"),
        "apps/bridge/pairs/0/0x12".to_string(),
        "apps/bridge/pairs/x/y".to_string(),
        format!("apps/bridge/issuer/{USER}"),
        "apps/bridge/issuer/0x00000000000000000000000000000000000000e0".to_string(),
    ] {
        assert_eq!(get(&format!("{base}/{path}")).await.0, 404, "{path}");
    }
    // A live pair with nothing read yet is unknown too.
    exec(&db.pool, "DELETE FROM rome_via.solgate_pair_detail").await;
    assert_eq!(get(&format!("{base}/apps/bridge/pairs/{ROME_NET}/{SOL_WRAP}")).await.0, 404);
    assert_eq!(get(&format!("{base}/apps/bridge/issuer/{CTRL}")).await.0, 404);
}

#[tokio::test]
async fn with_the_switch_off_nothing_changes() {
    let Some(db) = TestDb::new("pd_off").await else {
        return;
    };
    seed(&db.pool).await;
    let base = serve(db.pool.clone(), off()).await;
    // No route: the same answer as any unknown path.
    let unknown = get(&format!("{base}/no-such-route")).await;
    for path in [format!("apps/bridge/pairs/0/{USDT}"), format!("apps/bridge/issuer/{CTRL}")] {
        assert_eq!(get(&format!("{base}/{path}")).await, unknown, "{path}");
    }
    // The bridge answer is today's, byte for byte.
    let today = serde_json::to_value(bridge_stats_with(&db.pool, CHAIN, &sg(), true).await.unwrap()).unwrap();
    assert!(today.get("issuerTokens").is_none());
    let (status, body) = get(&format!("{base}/apps/bridge")).await;
    assert_eq!((status, body), (200, serde_json::to_string(&today).unwrap()));
    let doc = get_json(&format!("{base}/openapi.json")).await;
    assert_eq!(doc, serde_json::to_value(ApiDoc::openapi()).unwrap());
    assert!(doc["paths"].as_object().unwrap().keys().all(|p| !p.contains("/pairs/") && !p.contains("/issuer/")));

    let base = serve(db.pool.clone(), on()).await;
    let doc = get_json(&format!("{base}/openapi.json")).await;
    let paths = doc["paths"].as_object().unwrap();
    assert!(paths.contains_key("/api/v1/apps/bridge/pairs/{originNetwork}/{originAddress}"), "{paths:?}");
    assert!(paths.contains_key("/api/v1/apps/bridge/issuer/{controller}"));
}

// ── The Solana-issuer path (born on Solana) ─────────────────────────────────

const GW: &str = "0x00000000000000000000000000000000000e0001";
const RECEIVER: &str = "0x00000000000000000000000000000000000f0001";
const MINT_GW: &str = "Bswb3UyeD1pUTaGiE6WvqwFpJZsQSEY1xhJePCDTHdvp";
const MINT_GW2: &str = "BwrtBnSeoK7hbfXDfPqr8p2aYj5c7JDqX6yJSaG42yFX";

/// What a gateway page's facts hold: no mint power, everything read.
fn gateway_facts(supply: &str, escrow: &str) -> PairFacts {
    let off = || probe(false, None);
    PairFacts {
        interval_secs: 1800,
        decimals: Some(6),
        mint: Some(MintFacts { supply: supply.into(), decimals: 6, as_of: now() - 60, ..MintFacts::default() }),
        pda: Some("GwPda".into()),
        escrow: fig(escrow),
        counterpart: Some(CounterpartToken {
            network_id: 0,
            address: TOKEN.into(),
            symbol: Some("cUSD".into()),
            decimals: Some(18),
            supply: fig("3000000000000000000"),
            control: EvmControl { owner: off(), pause: off(), blacklist: off(), proxy_admin: off() },
        }),
        ..PairFacts::default()
    }
}

async fn gateway(pool: &sqlx::PgPool, mint: &str, f: &PairFacts) {
    exec(
        pool,
        &format!(
            "INSERT INTO rome_via.solgate_issuer_tokens
                 (chain_id, controller, mint, born, symbol, counterpart_network, counterpart_address,
                  first_slot, first_tx, first_ts)
             VALUES ({CHAIN}, '{GW}', '{mint}', 'solana', 'cUSD', 0, '{RECEIVER}', 40, '0xgw', 1700000040)"
        ),
    )
    .await;
    sqlx::query(
        "INSERT INTO rome_via.solgate_pair_detail
             (chain_id, kind, origin_network, origin_address, mint, facts, read_at)
         VALUES ($1, 'issuer', $2, $3, $4, $5, NOW())",
    )
    .bind(CHAIN)
    .bind(ROME_NET)
    .bind(GW)
    .bind(mint)
    .bind(serde_json::to_value(f).unwrap())
    .execute(pool)
    .await
    .unwrap();
}

async fn set_gateway_facts(pool: &sqlx::PgPool, f: &PairFacts) {
    sqlx::query("UPDATE rome_via.solgate_pair_detail SET facts = $2 WHERE origin_address = $1")
        .bind(GW)
        .bind(serde_json::to_value(f).unwrap())
        .execute(pool)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_solana_issuer_token_page() {
    let Some(db) = TestDb::new("pd_escrow").await else {
        return;
    };
    seed(&db.pool).await;
    let mut f = gateway_facts("10000000", "4000000");
    f.mint.as_mut().unwrap().freeze_authority = Some("IssuerWallet".into());
    gateway(&db.pool, MINT_GW, &f).await;
    let base = serve(db.pool.clone(), on()).await;
    let url = format!("{base}/apps/bridge/issuer/{GW}");
    let v = get_json(&url).await;
    assert_eq!(
        (v["kind"].clone(), v["born"].clone(), v["tag"].clone(), v["registry"].clone()),
        (json!("issuer"), json!("solana"), json!("issuer_controlled"), json!("not_listed"))
    );
    assert_eq!((v["symbol"].clone(), v["decimals"].clone()), (json!("cUSD"), json!(6)));
    assert_eq!(v["origin"], json!({"networkId": ROME_NET, "name": "Solana", "address": MINT_GW}));
    assert_eq!(
        v["ends"],
        json!([
            {"end": "solana", "name": "Solana", "address": MINT_GW, "role": "mint"},
            {"end": "rome", "networkId": ROME_NET, "name": "Rome", "address": GW, "role": "controller"},
            {"end": "chain", "networkId": 0, "name": "Ethereum", "address": RECEIVER, "role": "counterpart"},
            {"end": "chain", "networkId": 0, "name": "Ethereum", "address": TOKEN, "role": "copy"},
        ])
    );
    assert_eq!(v["control"][0]["powers"][1]["holderKind"], "issuer");
    assert_eq!(v["madeBridgeable"]["path"], "issuer_messages");
    assert_eq!(row(&v, "Solana mint supply")["amount"], "10000000");
    assert_eq!(row(&v, "Locked in the issuer's escrow")["amount"], "4000000");
    assert_eq!(row(&v, "Locked in the issuer's escrow")["measured"], true);
    assert_eq!(row(&v, "cUSD supply on Ethereum")["amount"], "3000000", "in the mint's units");
    assert_eq!(v["supply"]["bucket"]["amount"], "1000000");
    assert_eq!((v["supply"]["flag"].clone(), v["supply"]["poolNote"].clone()), (Value::Null, json!(true)));
    assert_eq!(v["transfersHref"], format!("/address/{GW}"));

    // More on Ethereum than the escrow holds: a flag, no amount in transit.
    f.escrow = fig("2000000");
    set_gateway_facts(&db.pool, &f).await;
    let v = get_json(&url).await;
    assert_eq!(supply_end(&v), (Value::Null, json!("measured copies exceed the lock by 1")));

    // A message of this contract after the reads: the two figures are not of one moment.
    exec(
        &db.pool,
        &format!(
            "INSERT INTO rome_via.solgate_pair_events
                 (chain_id, kind, subject, network_id, address, value, slot_number, tx_hash, block_ts)
             VALUES ({CHAIN}, 'message', '{GW}', 0, '{RECEIVER}', '0xlater', 50, '0xlater', {})",
            now() - 10
        ),
    )
    .await;
    assert_eq!(supply_end(&get_json(&url).await), (Value::Null, Value::Null));

    // No token found behind the counterpart: not shown, never guessed.
    f.counterpart = None;
    f.escrow = fig("4000000");
    set_gateway_facts(&db.pool, &f).await;
    let v = get_json(&url).await;
    assert_eq!(v["ends"].as_array().unwrap().len(), 3);
    assert_eq!(v["supply"]["rows"].as_array().unwrap().len(), 2);
    assert_eq!(supply_end(&v), (Value::Null, Value::Null));
}

#[tokio::test]
async fn the_list_carries_each_tokens_tag_born_and_registry() {
    let Some(db) = TestDb::new("pd_tags").await else {
        return;
    };
    seed(&db.pool).await;
    let mut f = gateway_facts("10000000", "4000000");
    gateway(&db.pool, MINT_GW, &f).await;
    let base = serve(db.pool.clone(), on()).await;
    let url = format!("{base}/apps/bridge/issuer/{GW}");
    let list = || async {
        let b = get_json(&format!("{base}/apps/bridge")).await;
        let item = b["issuerTokens"].as_array().unwrap().iter().find(|t| t["controller"] == GW).unwrap().clone();
        (item["born"].clone(), item["tag"].clone(), item["registry"].clone())
    };
    assert_eq!(list().await, (json!("solana"), json!("open"), json!("not_listed")));
    assert_eq!(get_json(&url).await["tag"], "open");

    // One control of the counterpart token never read, or no token at all: not "open".
    f.counterpart.as_mut().unwrap().control.pause = None;
    set_gateway_facts(&db.pool, &f).await;
    assert_eq!(get_json(&url).await["tag"], "unknown");
    assert_eq!(list().await.1, "unknown");
    f.counterpart = None;
    set_gateway_facts(&db.pool, &f).await;
    assert_eq!(get_json(&url).await["tag"], "unknown");

    // Nothing read yet: listed, its tag unknown.
    exec(&db.pool, &format!("DELETE FROM rome_via.solgate_pair_detail WHERE origin_address = '{GW}'")).await;
    assert_eq!(list().await.1, "unknown");

    // A listed ERC-20 of an escrowed mint says nothing about the escrow's owner.
    exec(&db.pool, &format!("UPDATE rome_via.token_metadata SET mint = '{MINT_GW}' WHERE address = '{WRAP}'")).await;
    assert_eq!(list().await.2, "not_listed");
}

/// `registry` of a controller's row in the list and on its page.
async fn registry_of(base: &str, controller: &str) -> (Value, Value) {
    let b = get_json(&format!("{base}/apps/bridge")).await;
    let item = b["issuerTokens"].as_array().unwrap().iter().find(|t| t["controller"] == controller).unwrap();
    let page = get_json(&format!("{base}/apps/bridge/issuer/{controller}")).await;
    (item["registry"].clone(), page["registry"].clone())
}

#[tokio::test]
async fn an_erc20_of_the_mint_lists_only_a_token_born_on_the_other_chain() {
    let Some(db) = TestDb::new("pd_listed").await else {
        return;
    };
    seed(&db.pool).await;
    gateway(&db.pool, MINT_GW, &gateway_facts("10000000", "4000000")).await;
    let listed = (json!("listed"), json!("listed"));
    let not_listed = (json!("not_listed"), json!("not_listed"));
    let mint_of_wrap = |mint: &str| format!("UPDATE rome_via.token_metadata SET mint = '{mint}' WHERE address = '{WRAP}'");

    // Born on Solana: anyone can open an account of a listed token's mint for a contract's PDA.
    exec(&db.pool, &mint_of_wrap(MINT_GW)).await;
    let base = serve(db.pool.clone(), on()).await;
    assert_eq!(registry_of(&base, GW).await, not_listed);
    // Only the controller's own address lists it.
    let by_controller = serve_verifying(db.pool.clone(), on(), GW).await;
    assert_eq!(registry_of(&by_controller, GW).await, listed);

    // Born on the other chain: the PDA holds the mint's authority, so its ERC-20 counts.
    assert_eq!(registry_of(&base, CTRL).await, not_listed);
    exec(&db.pool, &mint_of_wrap(MINT_ISS)).await;
    assert_eq!(registry_of(&base, CTRL).await, listed);
}

#[tokio::test]
async fn an_open_pair_with_a_control_never_read_is_unknown() {
    let Some(db) = TestDb::new("pd_pairtag").await else {
        return;
    };
    seed(&db.pool).await;
    let base = serve(db.pool.clone(), on()).await;
    let url = format!("{base}/apps/bridge/pairs/0/{USDT}");
    let off = r#"{"detected": false, "holder": null, "as_of": 1}"#;
    exec(&db.pool, &format!("UPDATE rome_via.solgate_pair_detail SET facts = jsonb_set(facts, '{{home,control}}', '{{\"owner\": {off}, \"pause\": {off}, \"blacklist\": {off}, \"proxy_admin\": {off}}}') WHERE origin_address = '{USDT}'")).await;
    assert_eq!(get_json(&url).await["tag"], "open");
    exec(&db.pool, &format!("UPDATE rome_via.solgate_pair_detail SET facts = facts #- '{{home,control,pause}}' WHERE origin_address = '{USDT}'")).await;
    assert_eq!(get_json(&url).await["tag"], "unknown");
    exec(&db.pool, &format!("UPDATE rome_via.solgate_pair_detail SET facts = facts #- '{{home}}' WHERE origin_address = '{USDT}'")).await;
    assert_eq!(get_json(&url).await["tag"], "unknown");
}

#[tokio::test]
async fn a_controller_with_two_mints_has_a_row_and_a_page_for_each() {
    let Some(db) = TestDb::new("pd_twomints").await else {
        return;
    };
    seed(&db.pool).await;
    gateway(&db.pool, MINT_GW, &gateway_facts("10000000", "4000000")).await;
    gateway(&db.pool, MINT_GW2, &gateway_facts("20000000", "5000000")).await;
    let base = serve(db.pool.clone(), on()).await;
    let b = get_json(&format!("{base}/apps/bridge")).await;
    let mints: Vec<&str> = b["issuerTokens"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|t| t["controller"] == GW)
        .map(|t| t["mint"].as_str().unwrap())
        .collect();
    assert_eq!(mints, vec![MINT_GW, MINT_GW2]);

    let url = format!("{base}/apps/bridge/issuer/{GW}");
    for (query, mint, escrow) in [
        (String::new(), MINT_GW, "4000000"),
        (format!("?mint={MINT_GW2}"), MINT_GW2, "5000000"),
    ] {
        let v = get_json(&format!("{url}{query}")).await;
        assert_eq!(v["ends"][0]["address"], mint);
        assert_eq!(row(&v, "Locked in the issuer's escrow")["amount"], escrow);
    }
    assert_eq!(get(&format!("{url}?mint={MINT_ISS}")).await.0, 404);
}

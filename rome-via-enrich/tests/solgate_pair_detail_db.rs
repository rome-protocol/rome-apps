// The `solgate_pair_detail` worker against a real Postgres and a mock of the Rome proxy, the
// remote chains and the Solana RPC: the event tail (messages, Begun, MintSet), the per-pair reads
// (home lock and controls, copies, gas-coin chains), a failed read keeping the last value, the
// issuer-path detection, and a remote RPC URL never reaching a log.
//
// Needs a Postgres (see tests/support); skips without one outside CI.

mod support;

use axum::extract::{Path, State as AxState};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use ethers::abi::{encode, Token};
use ethers::types::U256;
use rome_via_classify::pair_detail::PairFacts;
use rome_via_enrich::config::ViaEnrichConfig;
use rome_via_enrich::workers::solgate_pair_detail::{
    client, poll_events, refresh_issuers, refresh_pairs, settings, spawn, Settings, State, WORKER,
};
use rome_via_enrich::workers::solgate_bridge::Polled;
use serde_json::{json, Value};
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

const CHAIN: i64 = 7531;
const ROME_NET: u32 = 31;
const BRIDGE: &str = "0x9ec403b8c82d93ffb05bc42e7d6f1a11ac06d4c3";
const L1_BRIDGE: &str = "0x2a3dd3eb832af982ec71669e178424b10dca2ede";
const BOOK: &str = "0x843be662ea2cd45455161d5fcdae43e048e7606a";
const FACTORY: &str = "0xcfb58a2050666871c3c279fc4e70c6f7c6cd4ce1";
const OTHER_EMITTER: &str = "0x6666666666666666666666666666666666666666";
const READER: &str = "0xc938f8b9be3fb324249b39500d38dee71a764bcc";
const HELPER: &str = "0xff00000000000000000000000000000000000009";
const ZERO: &str = "0x0000000000000000000000000000000000000000";
const USDT: &str = "0xdac17f958d2ee523a2206206994597c13d831ec7";
const OKB: &str = "0x75231f58b43240c9718dd58b4967c5114342a86c";
const ADAPTER: &str = "0x00000000000000000000000000000000000ada01";
const ETH_ADAPTER: &str = "0x00000000000000000000000000000000000ada02";
const WRAP: &str = "0x45a4993c941d1302b353dbd665b4bd781c1565bc";
const ETH_WRAP: &str = "0x5b1f20b75171453bf3b9c4b1f92bda01028993ec";
const COPY_X: &str = "0x00000000000000000000000000000000000c0b01";
const WETH_X: &str = "0x00000000000000000000000000000000000c0b02";
const OWNER: &str = "0x00000000000000000000000000000000000000f1";
const USER: &str = "0x00000000000000000000000000000000000000a1";
const CTRL: &str = "0x0ecd9d67cd22158c5fe91e3dcc8aa25ada614937";
const CTRL2: &str = "0x00000000000000000000000000000000000c0c02";
const EOA: &str = "0x00000000000000000000000000000000000000e0";
const NOMINT: &str = "0x00000000000000000000000000000000000c0c03";
const GATEWAY: &str = "0x6dd49422c9e3dcfb3ee20ef3edbf738f2bd610af";
const GATEWAY2: &str = "0x00000000000000000000000000000000000d0d02";
const ISSUER_TOKEN: &str = "0x00000000000000000000000000000000000d0d01";

const BRIDGE_EVENT: &str = "0x501781209a1f8899323b96b4ef08b168df93e0a90c673d1e4cce39366cb62f9b";
const CLAIM_EVENT: &str = "0x1df3f2a973a00d6635911755c260704e95e8a5876997546798770f76396fda4d";
const BEGUN: &str = "0x9eaaef61427b925690ff2ff53d51b4c50597a9f9c6a9296507c31d239332562c";
const MINT_SET: &str = "0xb030bd1edeecd064fda9640768d7c31ebb47ce9ad08725db18b017eb28c08dcc";

// ── ABI helpers ─────────────────────────────────────────────────────────────

fn hex_of(b: &[u8]) -> String {
    format!("0x{}", b.iter().map(|x| format!("{x:02x}")).collect::<String>())
}
fn w_u(n: u128) -> String {
    format!("{n:064x}")
}
fn w_a(a: &str) -> String {
    format!("{:0>64}", a.trim_start_matches("0x"))
}
fn uint(n: u128) -> Value {
    json!(format!("0x{}", w_u(n)))
}
fn address(a: &str) -> Value {
    json!(format!("0x{}", w_a(a)))
}
fn b32(n: u8) -> [u8; 32] {
    [n; 32]
}
fn b58(n: u8) -> String {
    bs58::encode(b32(n)).into_string()
}
fn abi_string(s: &str) -> Value {
    json!(hex_of(&encode(&[Token::String(s.to_string())])))
}

/// `MintReader.read` of a readable mint: mint authority, freeze authority (0 = none).
fn mint_info_tokens(supply: u64, decimals: u8, mint_auth: [u8; 32], freeze_auth: [u8; 32]) -> Vec<Token> {
    let u = |n: u64| Token::Uint(U256::from(n));
    let k = |b: [u8; 32]| Token::FixedBytes(b.to_vec());
    let z = [0u8; 32];
    vec![
        u(0), // status None
        Token::Bool(false),
        u(u64::from(decimals)),
        u(supply),
        k(mint_auth),
        k(freeze_auth),
        u(0), // extensions
        u(0), // flags
        k(z),
        k(z),
        k(z),
        k(z),
        k(z),
        Token::Bool(false),
        u(0),
        k(z),
        k(z),
        k(z),
        u(0),
        u(0),
        u(0),
        u(0),
        u(0),
        u(0),
    ]
}
fn mint_info(supply: u64, decimals: u8, mint_auth: [u8; 32], freeze_auth: [u8; 32]) -> Value {
    json!(hex_of(&encode(&mint_info_tokens(supply, decimals, mint_auth, freeze_auth))))
}
fn inspect_answer(mint_auth: [u8; 32], name: &str, symbol: &str) -> Value {
    json!(hex_of(&encode(&[
        Token::Tuple(mint_info_tokens(0, 9, mint_auth, [0; 32])),
        Token::Uint(U256::zero()),
        Token::Uint(U256::zero()),
        Token::Tuple(vec![
            Token::Uint(U256::one()),
            Token::String(name.to_string()),
            Token::String(symbol.to_string()),
            Token::FixedBytes(vec![0; 32]),
        ]),
    ])))
}

// ── The mock RPC ────────────────────────────────────────────────────────────

/// `(server name, method, key)`: the key is `to|data` for `eth_call`, the address for
/// `eth_getBalance` / `eth_getCode`, `address|slot` for `eth_getStorageAt`, the signature for
/// `getTransaction`, `owner|program or mint` for `getTokenAccountsByOwner`. An `eth_call` with no
/// answer reverts; an owner with no answer has no token account.
#[derive(Default)]
struct Mock {
    answers: HashMap<(String, String, String), Value>,
    down: HashSet<String>,
}
type Shared = Arc<Mutex<Mock>>;

impl Mock {
    fn call(&mut self, server: &str, to: &str, data: &str, result: Value) {
        self.answers.insert(
            (server.into(), "eth_call".into(), format!("{}|{}", to.to_lowercase(), data.to_lowercase())),
            result,
        );
    }
    fn other(&mut self, server: &str, method: &str, key: &str, result: Value) {
        self.answers.insert((server.into(), method.into(), key.to_lowercase()), result);
    }
}

async fn rpc(AxState(m): AxState<Shared>, Path(server): Path<String>, Json(body): Json<Value>) -> axum::response::Response {
    let m = m.lock().unwrap();
    if m.down.contains(&server) {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let method = body["method"].as_str().unwrap_or_default().to_string();
    let p = &body["params"];
    let s = |v: &Value| v.as_str().unwrap_or_default().to_lowercase();
    let key = match method.as_str() {
        "eth_call" => format!("{}|{}", s(&p[0]["to"]), s(&p[0]["data"])),
        "eth_getStorageAt" => format!("{}|{}", s(&p[0]), s(&p[1])),
        "getTokenAccountsByOwner" => {
            let filter = p[1].get("programId").or_else(|| p[1].get("mint")).unwrap_or(&Value::Null);
            format!("{}|{}", s(&p[0]), s(filter))
        }
        _ => s(&p[0]),
    };
    let answer = m.answers.get(&(server, method.clone(), key)).cloned();
    let out = match (answer, method.as_str()) {
        (Some(r), _) => json!({"jsonrpc": "2.0", "id": 1, "result": r}),
        (None, "eth_getCode") => json!({"jsonrpc": "2.0", "id": 1, "result": "0x"}),
        (None, "eth_getStorageAt") => json!({"jsonrpc": "2.0", "id": 1, "result": format!("0x{}", w_u(0))}),
        (None, "getTransaction") => json!({"jsonrpc": "2.0", "id": 1, "result": null}),
        (None, "getTokenAccountsByOwner") => json!({"jsonrpc": "2.0", "id": 1, "result": {"value": []}}),
        (None, _) => json!({"jsonrpc": "2.0", "id": 1, "error": {"code": 3, "message": "execution reverted"}}),
    };
    Json(out).into_response()
}

async fn serve(mock: Shared) -> String {
    let app = Router::new().route("/:server", post(rpc)).with_state(mock);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

fn config_toml(base: &str, interval: u64, remote_base: &str) -> String {
    let remote = |id: u32, name: &str, path: &str| {
        format!("[[solgate.remotes]]\nnetwork_id = {id}\nname = \"{name}\"\nrpc_url = \"{remote_base}/{path}\"\nbridge_address = \"{L1_BRIDGE}\"\n")
    };
    format!(
        "chain_id = {CHAIN}\ndb_url = \"postgres://x\"\nrome_evm_program_id = \"RomeX\"\nproxy_url = \"{base}/proxy\"\n\
         solana_rpc_url = \"{base}/solana\"\npair_detail_interval_secs = {interval}\n\
         [solgate]\nbridge_address = \"{BRIDGE}\"\nnetwork_id = {ROME_NET}\nstart_block = 100\n\
         factories = [\"{FACTORY}\"]\nasset_books = [\"{BOOK}\"]\n{}{}{}\
         [features]\nsolgate_stats = true\nsolgate_solana = true\nsolgate_pair_detail = true\n",
        remote(0, "Ethereum", "eth"),
        remote(3, "X Layer", "xlayer"),
        remote(20, "Katana", "katana"),
    )
}

fn settings_of(toml: &str) -> Settings {
    let cfg = ViaEnrichConfig::parse_toml(toml).unwrap();
    cfg.validate().unwrap();
    settings(&cfg).unwrap()
}

// ── Seeds ───────────────────────────────────────────────────────────────────

fn ok(logs: Vec<Value>) -> Value {
    json!({ "exit_reason": { "code": 0, "reason": "Succeed(Stopped)" }, "logs": logs })
}
fn log(emitter: &str, topics: Vec<String>, data: String) -> Value {
    json!({ "address": emitter, "topics": topics, "data": data })
}
fn bridge_event(emitter: &str, leaf: u128, origin: &str, dest_net: u128, dest: &str) -> Value {
    log(
        emitter,
        vec![BRIDGE_EVENT.to_string()],
        format!(
            "0x{}{}{}{}{}{}{}{}{}",
            w_u(leaf),
            w_u(u128::from(ROME_NET)),
            w_a(origin),
            w_u(dest_net),
            w_a(dest),
            w_u(0),
            w_u(0x100),
            w_u(1),
            w_u(0)
        ),
    )
}
fn claim_event(origin_net: u128, origin: &str, dest: &str) -> Value {
    log(
        BRIDGE,
        vec![CLAIM_EVENT.to_string()],
        format!("0x{}{}{}{}{}", w_u(1 << 64), w_u(origin_net), w_a(origin), w_a(dest), w_u(0)),
    )
}
fn begun(emitter: &str, net: u128, origin: &str, caller: &str) -> Value {
    log(
        emitter,
        vec![BEGUN.to_string(), format!("0x{}", w_u(net)), format!("0x{}", w_a(origin))],
        format!("0x{}{}", w_a(ADAPTER), w_a(caller)),
    )
}
fn mint_set(emitter: &str, mint: [u8; 32]) -> Value {
    log(emitter, vec![MINT_SET.to_string()], hex_of(&mint))
}

async fn tx(pool: &PgPool, number: i64, hash: &str, method_id: Option<&str>, result: Value) {
    let slot = number + 1000;
    support::seed_block(pool, CHAIN, slot, 0, number, 1_700_000_000 + number).await;
    support::seed_tx(pool, CHAIN, slot, 0, 0, hash, Some(USER), method_id).await;
    support::seed_result(pool, CHAIN, slot, hash, &result).await;
}

async fn drain(pool: &PgPool, s: &Settings) {
    let mut st = State::default();
    for _ in 0..50 {
        match poll_events(pool, CHAIN, s, &mut st).await.expect("poll") {
            Polled::Idle | Polled::Batch { full: false, .. } => return,
            _ => {}
        }
    }
    panic!("the tail did not settle");
}

#[allow(clippy::too_many_arguments)]
async fn pair(
    pool: &PgPool,
    wrapper: &str,
    born: &str,
    mint: &str,
    origin: Option<(i64, &str)>,
    adapter: Option<&str>,
    decimals: i16,
    symbol: &str,
    scale: &str,
) {
    sqlx::query(
        "INSERT INTO rome_via.solgate_mints
             (chain_id, added_by, token, born, mint, origin_network, origin_address, adapter,
              added_event, added_slot, added_tx, added_ts, live, live_read_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'SetUp', 1, '0xadd', 1700000000, true, NOW())",
    )
    .bind(CHAIN)
    .bind(FACTORY)
    .bind(wrapper)
    .bind(born)
    .bind(mint)
    .bind(origin.map(|o| o.0))
    .bind(origin.map(|o| o.1))
    .bind(adapter)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rome_via.token_metadata (chain_id, address, symbol, decimals, kind) VALUES ($1,$2,$3,$4,'ERC-20')",
    )
    .bind(CHAIN)
    .bind(wrapper)
    .bind(symbol)
    .bind(decimals)
    .execute(pool)
    .await
    .unwrap();
    if let (Some((net, addr)), Some(adapter)) = (origin, adapter) {
        sqlx::query(
            "INSERT INTO rome_via.solgate_tokens (chain_id, origin_network, origin_address, rome_token, kind, set_slot)
             VALUES ($1,$2,$3,$4,'sovereign',1)",
        )
        .bind(CHAIN)
        .bind(net)
        .bind(addr)
        .bind(adapter)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO rome_via.solgate_token_forms
                 (chain_id, rome_token, origin_network, origin_address, kind, first_slot, adapter, scale)
             VALUES ($1,$2,$3,$4,'sovereign',1,true,$5::numeric)",
        )
        .bind(CHAIN)
        .bind(adapter)
        .bind(net)
        .bind(addr)
        .bind(scale)
        .execute(pool)
        .await
        .unwrap();
    }
}

async fn facts(pool: &PgPool, kind: &str, net: i64, address: &str) -> PairFacts {
    let v: Value = sqlx::query_scalar(
        "SELECT facts FROM rome_via.solgate_pair_detail
         WHERE chain_id = $1 AND kind = $2 AND origin_network = $3 AND origin_address = $4",
    )
    .bind(CHAIN)
    .bind(kind)
    .bind(net)
    .bind(address)
    .fetch_one(pool)
    .await
    .unwrap();
    serde_json::from_value(v).unwrap()
}

/// The Rome reads every pair needs: the book's reader, the mint and the adapter's PDA.
fn rome_answers(m: &mut Mock, mint: u8, adapter: &str, pda: u8, supply: u64, decimals: u8) {
    m.call("proxy", BOOK, "0x4935195d", address(READER));
    m.call("proxy", READER, &format!("0x61da1439{}", &hex_of(&b32(mint))[2..]), mint_info(supply, decimals, b32(pda), [0; 32]));
    m.call("proxy", HELPER, &format!("0x8854a299{}", w_a(adapter)), json!(hex_of(&b32(pda))));
}

fn usdt_answers(m: &mut Mock) {
    rome_answers(m, 7, ADAPTER, 70, 3_580_000, 6);
    let balance_of_bridge = format!("0x70a08231{}", w_a(L1_BRIDGE));
    m.call("eth", USDT, &balance_of_bridge, uint(5_000_000));
    m.call("eth", USDT, "0x18160ddd", uint(80_000_000_000));
    m.call("eth", USDT, "0x313ce567", uint(6));
    // owner() reverts, getOwner() answers; paused() answers; isBlackListed reverts and
    // isBlacklisted answers nothing: not detected.
    m.call("eth", USDT, "0x893d20e8", address(OWNER));
    m.call("eth", USDT, "0x5c975abb", uint(0));
    m.call("eth", USDT, &format!("0xfe575a87{}", w_u(0)), json!("0x"));
    // An EIP-1967 implementation with no admin slot.
    m.other(
        "eth",
        "eth_getStorageAt",
        &format!("{USDT}|0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc"),
        address(OWNER),
    );
    // X Layer: gas coin OKB, a USDT copy.
    m.call("xlayer", L1_BRIDGE, "0x3cbc795b", uint(0));
    m.call("xlayer", L1_BRIDGE, "0x3c351e10", address(OKB));
    m.call("xlayer", L1_BRIDGE, &format!("0x22e95f2c{}{}", w_u(0), w_a(USDT)), address(COPY_X));
    m.call("xlayer", COPY_X, "0x18160ddd", uint(3_000_000));
    // Katana: gas coin ETH, no USDT copy.
    m.call("katana", L1_BRIDGE, "0x3cbc795b", uint(0));
    m.call("katana", L1_BRIDGE, "0x3c351e10", address(ZERO));
    m.call("katana", L1_BRIDGE, &format!("0x22e95f2c{}{}", w_u(0), w_a(USDT)), address(ZERO));
}

fn eth_answers(m: &mut Mock) {
    rome_answers(m, 8, ETH_ADAPTER, 80, 12_008_100, 9);
    m.other("eth", "eth_getBalance", L1_BRIDGE, uint(9_000_000_000_000_000_000));
    // X Layer: ETH is its WETH token. Katana: ETH is the gas coin.
    m.call("xlayer", L1_BRIDGE, "0x4b2f336d", address(WETH_X));
    m.call("xlayer", WETH_X, "0x18160ddd", uint(1_000_000_000_000_000_000));
}

async fn seed_pairs(pool: &PgPool) {
    pair(pool, WRAP, "evm", &b58(7), Some((0, USDT)), Some(ADAPTER), 6, "USDT", "1").await;
    pair(pool, ETH_WRAP, "evm", &b58(8), Some((0, ZERO)), Some(ETH_ADAPTER), 9, "ETH", "1000000000").await;
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[tokio::test]
async fn the_tail_keeps_messages_begun_and_mint_set() {
    let Some(db) = support::TestDb::new("via_pd_tail").await else {
        return;
    };
    let pool = &db.pool;
    tx(pool, 100, "0x0100", None, ok(vec![bridge_event(BRIDGE, 1, CTRL, 0, GATEWAY)])).await;
    // A claimed message (claimMessage), and an asset claim that must be ignored.
    tx(pool, 101, "0x0101", Some("0xf5efcd79"), ok(vec![claim_event(0, GATEWAY2, CTRL2)])).await;
    tx(pool, 102, "0x0102", Some("0xccaa2d11"), ok(vec![claim_event(0, USDT, USER)])).await;
    // An asset send and another bridge contract: ignored.
    tx(pool, 103, "0x0103", None, ok(vec![bridge_event(BRIDGE, 0, USER, 0, USER), bridge_event(OTHER_EMITTER, 1, OTHER_EMITTER, 0, GATEWAY)])).await;
    tx(pool, 104, "0x0104", None, ok(vec![begun(FACTORY, 0, USDT, USER), begun(OTHER_EMITTER, 0, USDT, OTHER_EMITTER)])).await;
    tx(pool, 105, "0x0105", None, ok(vec![mint_set(CTRL, b32(1))])).await;
    let mut failed = ok(vec![bridge_event(BRIDGE, 1, NOMINT, 0, GATEWAY)]);
    failed["exit_reason"] = json!({ "code": 1, "reason": "Revert(Reverted)" });
    tx(pool, 106, "0x0106", None, failed).await;

    let s = settings_of(&config_toml("http://127.0.0.1:1", 1800, "http://127.0.0.1:1"));
    drain(pool, &s).await;
    drain(pool, &s).await;

    let rows: Vec<(String, String, i64, String, String)> = sqlx::query_as(
        "SELECT kind, subject, network_id, address, value FROM rome_via.solgate_pair_events
         WHERE chain_id = $1 ORDER BY slot_number",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap();
    let row = |k: &str, s: &str, n: i64, a: &str, v: String| (k.to_string(), s.to_string(), n, a.to_string(), v);
    assert_eq!(
        rows,
        vec![
            row("message", CTRL, 0, GATEWAY, "0x0100".into()),
            row("message", CTRL2, 0, GATEWAY2, "0x0101".into()),
            row("begun", FACTORY, 0, USDT, USER.into()),
            row("mint_set", CTRL, 0, "", b58(1)),
        ]
    );
    let cursor: i64 = sqlx::query_scalar("SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2")
        .bind(CHAIN)
        .bind(WORKER)
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(cursor, 1106);
}

#[tokio::test]
async fn pairs_are_read_with_home_copies_and_controls_and_a_failed_read_keeps_the_last_value() {
    let Some(db) = support::TestDb::new("via_pd_pairs").await else {
        return;
    };
    let pool = &db.pool;
    seed_pairs(pool).await;
    let mock: Shared = Default::default();
    {
        let mut m = mock.lock().unwrap();
        usdt_answers(&mut m);
        eth_answers(&mut m);
    }
    let base = serve(mock.clone()).await;
    let s = settings_of(&config_toml(&base, 1800, &base));
    let http = client();
    assert_eq!(refresh_pairs(pool, CHAIN, &s, &http).await.unwrap(), 2);

    let f = facts(pool, "open", 0, USDT).await;
    assert_eq!(f.interval_secs, 1800);
    assert_eq!(f.decimals, Some(6));
    let mint = f.mint.clone().unwrap();
    assert_eq!((mint.supply.as_str(), mint.decimals), ("3580000", 6));
    assert_eq!(mint.mint_authority, Some(b58(70)));
    assert_eq!(mint.freeze_authority, None);
    assert_eq!(f.pda, Some(b58(70)));
    let home = f.home.clone().unwrap();
    assert_eq!(home.network_id, 0);
    assert_eq!(home.lock.as_ref().unwrap().amount, "5000000");
    assert_eq!(home.total.as_ref().unwrap().amount, "80000000000");
    let c = &home.control;
    assert_eq!(c.owner.as_ref().map(|p| (p.detected, p.holder.clone())), Some((true, Some(OWNER.to_string()))));
    assert_eq!(c.pause.as_ref().map(|p| p.detected), Some(true));
    assert_eq!(c.blacklist.as_ref().map(|p| p.detected), Some(false), "reverts and empty answers: not detected");
    assert_eq!(c.proxy_admin.as_ref().map(|p| (p.detected, p.holder.clone())), Some((true, None)));
    assert_eq!(f.copies.len(), 2);
    assert_eq!(f.copies[&3].address.as_deref(), Some(COPY_X));
    assert_eq!(f.copies[&3].supply.as_ref().unwrap().amount, "3000000");
    assert_eq!(f.copies[&20].address, None);
    assert_eq!(f.copies[&20].supply.as_ref().unwrap().amount, "0", "unmapped is 0");

    let e = facts(pool, "open", 0, ZERO).await;
    assert_eq!(e.decimals, Some(18), "ETH");
    let eh = e.home.clone().unwrap();
    assert_eq!(eh.lock.as_ref().unwrap().amount, "9000000000000000000");
    assert_eq!(eh.total, None);
    assert_eq!(eh.control.owner, None, "a native coin has no controls");
    assert_eq!(e.copies[&3].address.as_deref(), Some(WETH_X), "ETH on a gas-token chain is its WETH");
    assert!(e.copies[&20].gas_coin, "ETH on Katana is the gas coin");
    assert_eq!(e.copies[&20].supply, None);

    // Within the interval: nothing is read again.
    assert_eq!(refresh_pairs(pool, CHAIN, &s, &http).await.unwrap(), 0);

    // Ethereum goes down: its figures keep their last value and time; the rest moves on.
    sqlx::query("UPDATE rome_via.solgate_pair_detail SET read_at = NOW() - INTERVAL '1 hour', facts = jsonb_set(facts, '{home,lock,as_of}', '1000')")
        .execute(pool)
        .await
        .unwrap();
    {
        let mut m = mock.lock().unwrap();
        m.down.insert("eth".into());
        m.call("xlayer", COPY_X, "0x18160ddd", uint(4_000_000));
    }
    assert_eq!(refresh_pairs(pool, CHAIN, &s, &http).await.unwrap(), 2);
    let f = facts(pool, "open", 0, USDT).await;
    let home = f.home.unwrap();
    assert_eq!(home.lock.as_ref().map(|l| (l.amount.as_str(), l.as_of)), Some(("5000000", 1000)));
    assert_eq!(home.total.unwrap().amount, "80000000000");
    assert_eq!(home.control.pause.map(|p| p.detected), Some(true));
    assert_eq!(f.copies[&3].supply.as_ref().unwrap().amount, "4000000");
    assert!(f.copies[&3].supply.as_ref().unwrap().as_of > 1000);
}

#[tokio::test]
async fn a_chain_with_no_remote_is_not_measured() {
    let Some(db) = support::TestDb::new("via_pd_noremote").await else {
        return;
    };
    let pool = &db.pool;
    seed_pairs(pool).await;
    let mock: Shared = Default::default();
    usdt_answers(&mut mock.lock().unwrap());
    let base = serve(mock.clone()).await;
    let mut s = settings_of(&config_toml(&base, 1800, &base));
    s.remotes.retain(|r| r.network_id == 3);
    refresh_pairs(pool, CHAIN, &s, &client()).await.unwrap();
    let f = facts(pool, "open", 0, USDT).await;
    assert_eq!(f.home, None, "the home chain has no remote");
    assert_eq!(f.copies.keys().copied().collect::<Vec<_>>(), vec![3]);
    assert_eq!(f.decimals, Some(6), "from the adapter's scale");
}

fn issuer_answers(m: &mut Mock) {
    m.call("proxy", BOOK, "0x4935195d", address(READER));
    for (c, pda) in [(CTRL, 61u8), (CTRL2, 62), (NOMINT, 63)] {
        m.other("proxy", "eth_getCode", c, json!("0x6001"));
        m.call("proxy", HELPER, &format!("0x8854a299{}", w_a(c)), json!(hex_of(&b32(pda))));
    }
    let read = |mint: u8| format!("0x61da1439{}", &hex_of(&b32(mint))[2..]);
    m.call("proxy", READER, &read(1), mint_info(5_000, 9, b32(61), b32(61)));
    m.call("proxy", READER, &read(2), mint_info(7_000, 6, b32(99), b32(62)));
    m.call("proxy", READER, &read(3), mint_info(1, 6, b32(99), b32(99)));
    m.call("proxy", READER, &format!("0x5bd03563{}", &hex_of(&b32(1))[2..]), inspect_answer(b32(61), "Acme Dollar", "ACME"));
    m.other(
        "solana",
        "getTransaction",
        "sig-claim",
        json!({ "meta": { "preTokenBalances": [], "postTokenBalances": [ { "mint": b58(3) }, { "mint": b58(2) } ] } }),
    );
    // The gateway names its token TOKEN() (token() reverts).
    m.call("eth", GATEWAY, "0x82bfefc8", address(ISSUER_TOKEN));
    m.call("eth", ISSUER_TOKEN, "0x95d89b41", abi_string("aUSD"));
    m.call("eth", ISSUER_TOKEN, "0x313ce567", uint(18));
    m.call("eth", ISSUER_TOKEN, "0x18160ddd", uint(1_000_000_000_000_000_000_000));
}

#[tokio::test]
async fn issuer_tokens_are_the_message_contracts_that_hold_a_mint() {
    let Some(db) = support::TestDb::new("via_pd_issuer").await else {
        return;
    };
    let pool = &db.pool;
    tx(pool, 100, "0x0100", None, ok(vec![bridge_event(BRIDGE, 1, CTRL, 0, GATEWAY)])).await;
    tx(pool, 101, "0x0101", Some("0xf5efcd79"), ok(vec![claim_event(0, GATEWAY2, CTRL2)])).await;
    tx(pool, 102, "0x0102", None, ok(vec![bridge_event(BRIDGE, 1, EOA, 0, GATEWAY)])).await;
    tx(pool, 103, "0x0103", None, ok(vec![bridge_event(BRIDGE, 1, NOMINT, 0, GATEWAY)])).await;
    tx(pool, 104, "0x0104", None, ok(vec![mint_set(CTRL, b32(1))])).await;
    sqlx::query("INSERT INTO rome_via.evm_tx_sol_tx (chain_id, evm_tx_hash, sol_signature, slot_number) VALUES ($1, '0x0101', 'sig-claim', 1101)")
        .bind(CHAIN)
        .execute(pool)
        .await
        .unwrap();
    let mock: Shared = Default::default();
    issuer_answers(&mut mock.lock().unwrap());
    let base = serve(mock.clone()).await;
    let s = settings_of(&config_toml(&base, 1800, &base));
    drain(pool, &s).await;
    refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap();

    type Row = (String, Option<String>, Option<String>, Option<String>, i64, String, String, Option<i64>);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT controller, mint, symbol, name, counterpart_network, counterpart_address, first_tx, first_ts
         FROM rome_via.solgate_issuer_tokens WHERE chain_id = $1 AND mint IS NOT NULL ORDER BY first_slot",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2, "the EOA and the contract without a mint are not listed: {rows:?}");
    assert_eq!(
        rows[0],
        (
            CTRL.to_string(),
            Some(b58(1)),
            Some("ACME".to_string()),
            Some("Acme Dollar".to_string()),
            0,
            GATEWAY.to_string(),
            "0x0100".to_string(),
            Some(1_700_000_100),
        )
    );
    assert_eq!((rows[1].0.as_str(), rows[1].1.clone()), (CTRL2, Some(b58(2))), "found through its Solana tx");

    let f = facts(pool, "issuer", i64::from(ROME_NET), CTRL).await;
    assert_eq!(f.pda, Some(b58(61)));
    assert_eq!(f.decimals, Some(18), "the counterpart token's");
    assert_eq!(f.mint.unwrap().supply, "5000");
    let c = f.counterpart.unwrap();
    assert_eq!((c.address.as_str(), c.symbol.as_deref(), c.decimals), (ISSUER_TOKEN, Some("aUSD"), Some(18)));
    assert_eq!(c.supply.unwrap().amount, "1000000000000000000000");
    let f2 = facts(pool, "issuer", i64::from(ROME_NET), CTRL2).await;
    assert_eq!((f2.decimals, f2.counterpart), (Some(6), None), "the mint's decimals when no token is readable");

    // A check that cannot read the mint keeps the token listed and waits for the next interval.
    mock.lock()
        .unwrap()
        .answers
        .retain(|(_, _, key), _| !key.starts_with(&format!("{READER}|0x61da1439")));
    sqlx::query("UPDATE rome_via.solgate_issuer_tokens SET checked_at = NOW() - INTERVAL '1 day'")
        .execute(pool)
        .await
        .unwrap();
    refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap();
    let (listed, due): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(mint), COUNT(*) FILTER (WHERE checked_at < NOW() - INTERVAL '1 hour')
         FROM rome_via.solgate_issuer_tokens WHERE chain_id = $1",
    )
    .bind(CHAIN)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!((listed, due), (2, 0));
}

const BAD_TOKEN: &str = "0x00000000000000000000000000000000000d0d03";

/// CTRL (to GATEWAY) and CTRL2 (claimed from GATEWAY2), both holding a mint; GATEWAY2 names
/// `BAD_TOKEN`, whose `symbol()` answers `symbol`.
async fn two_issuers(pool: &PgPool, symbol: Value) -> (Shared, Settings) {
    tx(pool, 100, "0x0100", None, ok(vec![bridge_event(BRIDGE, 1, CTRL, 0, GATEWAY)])).await;
    tx(pool, 101, "0x0101", Some("0xf5efcd79"), ok(vec![claim_event(0, GATEWAY2, CTRL2)])).await;
    tx(pool, 104, "0x0104", None, ok(vec![mint_set(CTRL, b32(1))])).await;
    sqlx::query("INSERT INTO rome_via.evm_tx_sol_tx (chain_id, evm_tx_hash, sol_signature, slot_number) VALUES ($1, '0x0101', 'sig-claim', 1101)")
        .bind(CHAIN)
        .execute(pool)
        .await
        .unwrap();
    let mock: Shared = Default::default();
    {
        let mut m = mock.lock().unwrap();
        issuer_answers(&mut m);
        m.call("eth", GATEWAY2, "0xfc0c546a", address(BAD_TOKEN));
        m.call("eth", BAD_TOKEN, "0x95d89b41", symbol);
        m.call("eth", BAD_TOKEN, "0x313ce567", uint(6));
        m.call("eth", BAD_TOKEN, "0x18160ddd", uint(42));
    }
    let base = serve(mock.clone()).await;
    let s = settings_of(&config_toml(&base, 1800, &base));
    drain(pool, &s).await;
    (mock, s)
}

async fn issuer_names(pool: &PgPool) -> Vec<(String, Option<String>, Option<String>)> {
    sqlx::query_as(
        "SELECT controller, symbol, name FROM rome_via.solgate_issuer_tokens
         WHERE chain_id = $1 AND mint IS NOT NULL ORDER BY first_slot",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn a_crafted_symbol_leaves_every_token_listed_and_read() {
    let Some(db) = support::TestDb::new("via_pd_badsymbol").await else {
        return;
    };
    let pool = &db.pool;
    // A string whose length word is 2^64 - 1.
    let crafted = json!(format!("0x{}{}{}", w_u(32), w_u(u128::from(u64::MAX)), w_u(0)));
    let (_mock, s) = two_issuers(pool, crafted).await;
    assert_eq!(refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap(), 2);

    let rows = issuer_names(pool).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!((rows[0].0.as_str(), rows[0].1.as_deref()), (CTRL, Some("ACME")));
    assert_eq!((rows[1].0.as_str(), rows[1].1.as_deref()), (CTRL2, None));
    let good = facts(pool, "issuer", i64::from(ROME_NET), CTRL).await.counterpart.unwrap();
    assert_eq!(good.symbol.as_deref(), Some("aUSD"));
    assert_eq!(good.supply.unwrap().amount, "1000000000000000000000");
    let bad = facts(pool, "issuer", i64::from(ROME_NET), CTRL2).await.counterpart.unwrap();
    assert_eq!((bad.symbol, bad.decimals), (None, Some(6)));
    assert_eq!(bad.supply.unwrap().amount, "42");
}

#[tokio::test]
async fn control_characters_are_dropped_and_text_is_capped() {
    let Some(db) = support::TestDb::new("via_pd_nul").await else {
        return;
    };
    let pool = &db.pool;
    let (mock, s) = two_issuers(pool, abi_string(&"x".repeat(200))).await;
    {
        let mut m = mock.lock().unwrap();
        m.call(
            "proxy",
            READER,
            &format!("0x5bd03563{}", &hex_of(&b32(1))[2..]),
            inspect_answer(b32(61), "Acme\u{0} Dol\u{7}lar", "AC\u{0}ME"),
        );
        m.call("eth", ISSUER_TOKEN, "0x95d89b41", abi_string("a\u{0}US\u{1b}D"));
    }
    assert_eq!(refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap(), 2);

    let rows = issuer_names(pool).await;
    assert_eq!((rows[0].1.as_deref(), rows[0].2.as_deref()), (Some("ACME"), Some("Acme Dollar")));
    assert_eq!(rows[1].1.as_deref(), Some("x".repeat(64).as_str()));
    let good = facts(pool, "issuer", i64::from(ROME_NET), CTRL).await.counterpart.unwrap();
    assert_eq!(good.symbol.as_deref(), Some("aUSD"));
    // Stored with a time: nothing is read again within the interval.
    assert_eq!(refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap(), 0);
}

#[tokio::test]
async fn one_tokens_error_skips_only_that_token() {
    let Some(db) = support::TestDb::new("via_pd_skip").await else {
        return;
    };
    let pool = &db.pool;
    seed_pairs(pool).await;
    let (mock, s) = two_issuers(pool, abi_string("bUSD")).await;
    {
        let mut m = mock.lock().unwrap();
        usdt_answers(&mut m);
        eth_answers(&mut m);
    }
    // The database refuses one pair's facts and one issuer token's facts.
    let refuse = format!(
        "ALTER TABLE rome_via.solgate_pair_detail ADD CONSTRAINT refused
         CHECK (NOT (kind = 'open' AND origin_address = '{USDT}') AND NOT (kind = 'issuer' AND origin_address = '{CTRL}'))"
    );
    sqlx::raw_sql(&refuse).execute(pool).await.unwrap();
    assert_eq!(refresh_pairs(pool, CHAIN, &s, &client()).await.unwrap(), 1);
    assert_eq!(facts(pool, "open", 0, ZERO).await.decimals, Some(18));
    assert_eq!(refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap(), 1);
    assert!(facts(pool, "issuer", i64::from(ROME_NET), CTRL2).await.counterpart.is_some());

    // And one whose check cannot be stored.
    sqlx::raw_sql("DELETE FROM rome_via.solgate_issuer_tokens; DELETE FROM rome_via.solgate_pair_detail")
        .execute(pool)
        .await
        .unwrap();
    sqlx::raw_sql(&format!(
        "ALTER TABLE rome_via.solgate_issuer_tokens ADD CONSTRAINT refused CHECK (controller <> '{CTRL}')"
    ))
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap(), 1);
    let rows = issuer_names(pool).await;
    assert_eq!(rows.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(), vec![CTRL2]);
}

#[tokio::test]
async fn a_remote_or_solana_url_never_reaches_a_log_or_an_error() {
    // Stands for the key a provider URL carries.
    const MARKER: &str = "zq81marker";
    let Some(db) = support::TestDb::new("via_pd_secret").await else {
        return;
    };
    let pool = &db.pool;
    seed_pairs(pool).await;
    tx(pool, 101, "0x0101", Some("0xf5efcd79"), ok(vec![claim_event(0, GATEWAY2, CTRL2)])).await;
    sqlx::query("INSERT INTO rome_via.evm_tx_sol_tx (chain_id, evm_tx_hash, sol_signature, slot_number) VALUES ($1, '0x0101', 'sig-claim', 1101)")
        .bind(CHAIN)
        .execute(pool)
        .await
        .unwrap();
    let mock: Shared = Default::default();
    {
        let mut m = mock.lock().unwrap();
        usdt_answers(&mut m);
        issuer_answers(&mut m);
        m.down.insert("solana".into());
    }
    let base = serve(mock.clone()).await;

    #[derive(Clone, Default)]
    struct Buf(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let buf = Buf::default();
    let writer = buf.clone();
    let guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .finish(),
    );

    // A closed port (transport errors) and a mock that answers 500.
    for remote_base in [format!("http://127.0.0.1:1/{MARKER}"), format!("{base}/{MARKER}")] {
        let toml = config_toml(&base, 60, &remote_base).replace("/solana\"", &format!("/solana?k={MARKER}\""));
        let s = settings_of(&toml);
        assert!(!format!("{s:?}").contains(MARKER), "Debug of the settings");
        let cfg = ViaEnrichConfig::parse_toml(&toml).unwrap();
        assert!(!format!("{:?}", cfg.solgate).contains(MARKER), "Debug of the config table");
        drain(pool, &s).await;
        refresh_pairs(pool, CHAIN, &s, &client()).await.unwrap();
        refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap();
        sqlx::query("UPDATE rome_via.solgate_pair_detail SET read_at = NOW() - INTERVAL '1 day'").execute(pool).await.unwrap();
        sqlx::query("UPDATE rome_via.solgate_issuer_tokens SET checked_at = NOW() - INTERVAL '1 day'").execute(pool).await.unwrap();
    }
    drop(guard);
    let logs = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("solgate_pair_detail"), "the failures are logged");
    assert!(!logs.contains(MARKER), "a secret URL reached a log:\n{logs}");
    let stored: Vec<String> = sqlx::query_scalar("SELECT facts::text FROM rome_via.solgate_pair_detail")
        .fetch_all(pool)
        .await
        .unwrap();
    assert!(stored.iter().all(|f| !f.contains(MARKER)));
}

#[tokio::test]
async fn with_the_switch_off_no_worker_is_spawned() {
    let Some(db) = support::TestDb::new("via_pd_off").await else {
        return;
    };
    let toml = config_toml("http://127.0.0.1:1", 1800, "http://127.0.0.1:1")
        .replace("solgate_pair_detail = true", "solgate_pair_detail = false");
    let cfg = ViaEnrichConfig::parse_toml(&toml).unwrap();
    cfg.validate().unwrap();
    assert!(settings(&cfg).is_none());
    assert!(spawn(&db.pool, &cfg).is_none());
    for table in ["solgate_pair_detail", "solgate_issuer_tokens", "solgate_pair_events"] {
        let n: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM rome_via.{table}"))
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(n, 0, "{table}");
    }
}

#[tokio::test]
async fn migration_0252_goes_down_and_up_again() {
    let Some(db) = support::TestDb::new("via_pd_migration").await else {
        return;
    };
    let down = include_str!("../migrations/0252_solgate_pair_detail.down.sql");
    let up = include_str!("../migrations/0252_solgate_pair_detail.up.sql");
    for sql in [down, down, up, up] {
        sqlx::raw_sql(sql).execute(&db.pool).await.unwrap();
    }
}

// ── The Solana-issuer path: the contract's PDA owns an escrow ───────────────
//
// Three Solana issuer gateways with synthetic addresses and keys: one classic SPL Token mint and
// two Token-2022 mints. Each gateway names its mint and escrow with `MintSet`, its PDA owns the
// escrow, `receiver` is the destination of its messages on network 0, and the mint authority and
// freeze authority are what MintReader reports.

const MINT_SET_ESCROW: &str = "0x02e3bf8da1f6c080ea4b461e68b14048315b911a0a455c602266318268a0a547";
const SPL_TOKEN: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const SPL_2022: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
/// The wallet that holds all three mint powers to mint more.
const ISSUER_MINTER: &str = "c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1";

struct Gateway {
    address: &'static str,
    receiver: &'static str,
    mint: &'static str,
    program: &'static str,
    program_id: &'static str,
    decimals: u8,
    supply: u64,
    escrow: &'static str,
    pda: &'static str,
    freeze: &'static str,
}

const ZERO_WORD: &str = "0000000000000000000000000000000000000000000000000000000000000000";

const GATEWAYS: [Gateway; 3] = [
    Gateway {
        address: "0x00000000000000000000000000000000000e0001",
        receiver: "0x00000000000000000000000000000000000f0001",
        mint: "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1",
        program: "06ddf6e1d765a193d9cbe146ceeb79ac1cb485ed5f5b37913a8cf5857eff00a9",
        program_id: SPL_TOKEN,
        decimals: 6,
        supply: 10_000_000,
        escrow: "b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1b1",
        pda: "d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1",
        freeze: "f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1",
    },
    Gateway {
        address: "0x00000000000000000000000000000000000e0002",
        receiver: "0x00000000000000000000000000000000000f0002",
        mint: "a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2",
        program: "06ddf6e1ee758fde18425dbce46ccddab61afc4d83b90d27febdf928d8a18bfc",
        program_id: SPL_2022,
        decimals: 9,
        supply: 10_000_000_000,
        escrow: "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2",
        pda: "d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2",
        freeze: ZERO_WORD,
    },
    Gateway {
        address: "0x00000000000000000000000000000000000e0003",
        receiver: "0x00000000000000000000000000000000000f0003",
        mint: "a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3",
        program: "06ddf6e1ee758fde18425dbce46ccddab61afc4d83b90d27febdf928d8a18bfc",
        program_id: SPL_2022,
        decimals: 6,
        supply: 10_000_000,
        escrow: "b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3",
        pda: "d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3",
        freeze: "f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3f3",
    },
];

fn bytes32(hex: &str) -> [u8; 32] {
    let mut out = [0u8; 32];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap();
    }
    out
}
fn key58(hex: &str) -> String {
    bs58::encode(bytes32(hex)).into_string()
}

/// `MintSet(bytes32 mint, bytes32 splProgram, uint8 decimals, bytes32 escrow)`, as the gateway emits it.
fn mint_set_escrow(g: &Gateway) -> Value {
    log(
        g.address,
        vec![MINT_SET_ESCROW.to_string()],
        format!("0x{}{}{}{}", g.mint, g.program, w_u(u128::from(g.decimals)), g.escrow),
    )
}

/// A `getTokenAccountsByOwner` answer: `(account, mint, amount)`.
fn token_accounts(accounts: &[(&str, &str, u64)]) -> Value {
    let value: Vec<Value> = accounts
        .iter()
        .map(|(account, mint, amount)| {
            json!({ "pubkey": account, "account": { "data": { "parsed": { "info": {
                "mint": mint, "tokenAmount": { "amount": amount.to_string() }
            } } } } })
        })
        .collect();
    json!({ "context": { "slot": 1 }, "value": value })
}

/// The proxy and Solana answers of one gateway: its PDA, its mint and its escrow holding `held`.
fn gateway_answers(m: &mut Mock, g: &Gateway, held: u64) {
    let (pda, mint, escrow) = (key58(g.pda), key58(g.mint), key58(g.escrow));
    m.call("proxy", BOOK, "0x4935195d", address(READER));
    m.other("proxy", "eth_getCode", g.address, json!("0x6001"));
    m.call("proxy", HELPER, &format!("0x8854a299{}", w_a(g.address)), json!(format!("0x{}", g.pda)));
    m.call(
        "proxy",
        READER,
        &format!("0x61da1439{}", g.mint),
        mint_info(g.supply, g.decimals, bytes32(ISSUER_MINTER), bytes32(g.freeze)),
    );
    let one = token_accounts(&[(&escrow, &mint, held)]);
    m.other("solana", "getTokenAccountsByOwner", &format!("{pda}|{}", g.program_id), one.clone());
    m.other("solana", "getTokenAccountsByOwner", &format!("{pda}|{mint}"), one);
}

async fn issuer_born(pool: &PgPool) -> Vec<(String, String, String, i64, String)> {
    sqlx::query_as(
        "SELECT controller, mint, born, counterpart_network, counterpart_address
         FROM rome_via.solgate_issuer_tokens WHERE chain_id = $1 AND mint IS NOT NULL
         ORDER BY first_slot, mint",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn issuer_facts(pool: &PgPool, controller: &str, mint: &str) -> PairFacts {
    let v: Value = sqlx::query_scalar(
        "SELECT facts FROM rome_via.solgate_pair_detail
         WHERE chain_id = $1 AND kind = 'issuer' AND origin_address = $2 AND mint = $3",
    )
    .bind(CHAIN)
    .bind(controller)
    .bind(mint)
    .fetch_one(pool)
    .await
    .unwrap();
    serde_json::from_value(v).unwrap()
}

async fn recheck(pool: &PgPool) {
    sqlx::raw_sql(
        "UPDATE rome_via.solgate_issuer_tokens SET checked_at = NOW() - INTERVAL '1 day';
         UPDATE rome_via.solgate_pair_detail SET read_at = NOW() - INTERVAL '1 day'",
    )
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn solana_issuer_gateways_are_listed_by_the_escrow_their_pda_owns() {
    let Some(db) = support::TestDb::new("via_pd_escrow").await else {
        return;
    };
    let pool = &db.pool;
    for (i, g) in GATEWAYS.iter().enumerate() {
        let n = 100 + 2 * i as i64;
        // `useMint` names the mint and the escrow; `issue` sends a message to the Controller.
        tx(pool, n, &format!("0x0{n}"), None, ok(vec![mint_set_escrow(g)])).await;
        tx(pool, n + 1, &format!("0x0{}", n + 1), None, ok(vec![bridge_event(BRIDGE, 1, g.address, 0, g.receiver)])).await;
    }
    let mock: Shared = Default::default();
    {
        let mut m = mock.lock().unwrap();
        for g in &GATEWAYS {
            gateway_answers(&mut m, g, 4_000_000);
        }
        // A junk token account anyone can open for the PDA adds no row: the gateway names its mint.
        let g = &GATEWAYS[0];
        let junk = token_accounts(&[(&key58(g.escrow), &key58(g.mint), 4_000_000), (&b58(40), &b58(41), 1)]);
        m.other("solana", "getTokenAccountsByOwner", &format!("{}|{SPL_TOKEN}", key58(g.pda)), junk);
        // The junk mint reads like any other, so only the `MintSet` rule keeps it out.
        m.call(
            "proxy",
            READER,
            &format!("0x61da1439{}", &hex_of(&b32(41))[2..]),
            mint_info(1, 0, bytes32(ISSUER_MINTER), [0; 32]),
        );
        // The first Controller names its token; the others do not answer.
        m.call("eth", g.receiver, "0x82bfefc8", address(ISSUER_TOKEN));
        m.call("eth", ISSUER_TOKEN, "0x95d89b41", abi_string("cUSD"));
        m.call("eth", ISSUER_TOKEN, "0x313ce567", uint(18));
        m.call("eth", ISSUER_TOKEN, "0x18160ddd", uint(3_000_000_000_000_000_000));
        m.call("eth", ISSUER_TOKEN, "0x5c975abb", uint(0));
    }
    let base = serve(mock.clone()).await;
    let s = settings_of(&config_toml(&base, 1800, &base));
    drain(pool, &s).await;

    let escrows: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT subject, value, escrow FROM rome_via.solgate_pair_events
         WHERE chain_id = $1 AND kind = 'escrow_set' ORDER BY slot_number",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(
        escrows,
        GATEWAYS.map(|g| (g.address.to_string(), key58(g.mint), Some(key58(g.escrow)))).to_vec()
    );

    assert_eq!(refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap(), 3);
    assert_eq!(
        issuer_born(pool).await,
        GATEWAYS
            .map(|g| (g.address.to_string(), key58(g.mint), "solana".to_string(), 0, g.receiver.to_string()))
            .to_vec()
    );

    let g = &GATEWAYS[0];
    let f = issuer_facts(pool, g.address, &key58(g.mint)).await;
    assert_eq!(f.pda, Some(key58(g.pda)));
    assert_eq!(f.decimals, Some(6), "the mint's: born on Solana");
    let mint = f.mint.unwrap();
    assert_eq!((mint.supply.as_str(), mint.mint_authority), ("10000000", Some(key58(ISSUER_MINTER))));
    assert_eq!(f.escrow.unwrap().amount, "4000000");
    let c = f.counterpart.unwrap();
    assert_eq!((c.address.as_str(), c.symbol.as_deref(), c.decimals), (ISSUER_TOKEN, Some("cUSD"), Some(18)));
    assert_eq!(c.supply.unwrap().amount, "3000000000000000000");

    let f = issuer_facts(pool, GATEWAYS[1].address, &key58(GATEWAYS[1].mint)).await;
    assert_eq!((f.decimals, f.counterpart), (Some(9), None), "no TOKEN() answer: not shown");
    assert_eq!(f.escrow.unwrap().amount, "4000000");

    // The Solana RPC goes down: the listing and the last escrow balance stay.
    mock.lock().unwrap().down.insert("solana".into());
    recheck(pool).await;
    sqlx::query("UPDATE rome_via.solgate_pair_detail SET facts = jsonb_set(facts, '{escrow,as_of}', '1000')")
        .execute(pool)
        .await
        .unwrap();
    assert_eq!(refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap(), 3);
    assert_eq!(issuer_born(pool).await.len(), 3);
    let f = issuer_facts(pool, g.address, &key58(g.mint)).await;
    assert_eq!(f.escrow.map(|e| (e.amount, e.as_of)), Some(("4000000".to_string(), 1000)));
}

#[tokio::test]
async fn with_no_mint_set_the_pdas_token_accounts_name_the_mints_one_row_each() {
    let Some(db) = support::TestDb::new("via_pd_scan").await else {
        return;
    };
    let pool = &db.pool;
    let (first, second) = (&GATEWAYS[0], &GATEWAYS[2]);
    tx(pool, 100, "0x0100", None, ok(vec![bridge_event(BRIDGE, 1, first.address, 0, first.receiver)])).await;
    let mock: Shared = Default::default();
    let pda = key58(first.pda);
    {
        let mut m = mock.lock().unwrap();
        gateway_answers(&mut m, first, 4_000_000);
        gateway_answers(&mut m, second, 7_000_000);
        // The same contract owns an account of both mints, one under each token program.
        let other = token_accounts(&[(&key58(second.escrow), &key58(second.mint), 7_000_000)]);
        m.other("solana", "getTokenAccountsByOwner", &format!("{pda}|{SPL_2022}"), other.clone());
        m.other("solana", "getTokenAccountsByOwner", &format!("{pda}|{}", key58(second.mint)), other);
        m.call("eth", first.receiver, "0x82bfefc8", address(ISSUER_TOKEN));
        m.call("eth", ISSUER_TOKEN, "0x18160ddd", uint(1));
    }
    let base = serve(mock.clone()).await;
    let s = settings_of(&config_toml(&base, 1800, &base));
    drain(pool, &s).await;
    assert_eq!(refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap(), 2);

    let mut mints: Vec<(String, String)> =
        issuer_born(pool).await.into_iter().map(|r| (r.1, r.2)).collect();
    mints.sort();
    let mut expected = vec![(key58(first.mint), "solana".to_string()), (key58(second.mint), "solana".to_string())];
    expected.sort();
    assert_eq!(mints, expected);
    for (g, held) in [(first, "4000000"), (second, "7000000")] {
        let f = issuer_facts(pool, first.address, &key58(g.mint)).await;
        assert_eq!(f.escrow.unwrap().amount, held);
        assert_eq!(f.counterpart, None, "one TOKEN() cannot be told apart between two mints");
    }

    // The second account is closed: its row goes; the other stays.
    {
        let mut m = mock.lock().unwrap();
        m.other("solana", "getTokenAccountsByOwner", &format!("{pda}|{SPL_2022}"), token_accounts(&[]));
    }
    recheck(pool).await;
    assert_eq!(refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap(), 1);
    assert_eq!(issuer_born(pool).await.into_iter().map(|r| r.1).collect::<Vec<_>>(), vec![key58(first.mint)]);

    // No account left at all: nothing is listed.
    {
        let mut m = mock.lock().unwrap();
        m.other("solana", "getTokenAccountsByOwner", &format!("{pda}|{SPL_TOKEN}"), token_accounts(&[]));
    }
    recheck(pool).await;
    assert_eq!(refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap(), 0);
    assert!(issuer_born(pool).await.is_empty());
}

#[tokio::test]
async fn a_contract_that_holds_the_mint_authority_stays_born_on_the_other_chain() {
    let Some(db) = support::TestDb::new("via_pd_born_evm").await else {
        return;
    };
    let pool = &db.pool;
    let (_mock, s) = two_issuers(pool, abi_string("bUSD")).await;
    refresh_issuers(pool, CHAIN, &s, &client()).await.unwrap();
    let born: Vec<String> = issuer_born(pool).await.into_iter().map(|r| r.2).collect();
    assert_eq!(born, vec!["evm", "evm"]);
}

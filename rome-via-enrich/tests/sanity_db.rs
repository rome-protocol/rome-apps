// The `sanity` worker (`[features] sanity_checks`) against a real Postgres: the four checks on
// seeded rows, each with a case that must raise and the mutation that must not (a collided hash
// raises `hash_multi_slot`, a wrong `from` raises `signer_vs_from`, ...), the 2-in-a-row rules
// through the stored state, and the switch off running nothing at all.
//
// Needs a Postgres (see tests/support): each test gets a fresh database; it skips without one
// outside CI and fails under GitHub Actions.

mod support;

use rome_via_enrich::config::ViaEnrichConfig;
use rome_via_enrich::workers::sanity::{
    check_hash_multi_slot, check_hercules, check_nonce, check_signer, hash_hits, load_prev, run_once, sender_rows_capped, sent_count, settings,
    spawn, via_window_counts, HerculesCounts, NonceSource, SolanaTxSource, WindowCounts, Settings, Prev, Outcome, CHECK_HASH,
    CHECK_HERCULES, CHECK_NONCE, CHECK_SIGNER, OK, PENDING, SKIPPED, VIOLATION,
};
use rome_via_enrich::workers::sanity_logic::{derive_sender, ED25519_PROGRAM};
use serde_json::{json, Value};
use sqlx::PgPool;
use std::collections::HashMap;
use std::future::Future;

const CHAIN: i64 = 7700;
const ROME: &str = "RomeEvm1111111111111111111111111111111111";
const KEY_A: &str = "9wJGNGWdFaotGrqBEuAkujhnRi94vyadDS4vz8YeiAds";
const KEY_B: &str = "HmhootYjpEQjivKVnBy3d7E684YCwdcSi5moo3Y9keMM";
const H1: &str = "0x8c1701c5ef907d2fc092dd20a532b1d3a96db67ffbc720a42c3c29975b3355d4";
const H2: &str = "0xd8d3dd6e88befa23aa7dceed336f537dc4ec71ba4bba359452649e23b33a678f";
const H3: &str = "0x09fee94aa0c9878f08a5c286bf307e811756d1845fbc56c6566179ef66125b8f";

fn settings_for_tests() -> Settings {
    Settings { rome_evm_program_id: ROME.to_string(), ..Settings::defaults() }
}

// ─── seeding ─────────────────────────────────────────────────────────────────

async fn cursors(pool: &PgPool, tip: i64) {
    for t in ["evm_tx", "eth_block_txs", "evm_tx_result"] {
        sqlx::query("INSERT INTO rome_via.sync_cursors (chain_id, table_name, last_synced_slot) VALUES ($1, $2, $3)")
            .bind(CHAIN)
            .bind(t)
            .bind(tip)
            .execute(pool)
            .await
            .unwrap();
    }
}

async fn block_tx(pool: &PgPool, slot: i64, idx: i32, hash: &str) {
    sqlx::query("INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx) VALUES ($1, $2, $3, $4, 0)")
        .bind(CHAIN)
        .bind(slot)
        .bind(idx)
        .bind(hash)
        .execute(pool)
        .await
        .unwrap();
}

async fn result(pool: &PgPool, slot: i64, hash: &str, body: Value) {
    sqlx::query("INSERT INTO rome_via.evm_tx_result (chain_id, slot_number, tx_hash, tx_result) VALUES ($1, $2, $3, $4)")
        .bind(CHAIN)
        .bind(slot)
        .bind(hash)
        .bind(body)
        .execute(pool)
        .await
        .unwrap();
}

async fn evm_tx(pool: &PgPool, hash: &str, from: &str, origination: &str, signer: Option<&str>) {
    sqlx::query(
        "INSERT INTO rome_via.evm_tx (chain_id, tx_hash, from_addr, from_address, origination, solana_signer)
         VALUES ($1, $2, $3, $3, $4, $5) ON CONFLICT DO NOTHING",
    )
    .bind(CHAIN)
    .bind(hash)
    .bind(from)
    .bind(origination)
    .bind(signer)
    .execute(pool)
    .await
    .unwrap();
}

async fn sol_sig(pool: &PgPool, hash: &str, sig: &str, slot: i64) {
    sqlx::query("INSERT INTO rome_via.evm_tx_sol_tx (chain_id, evm_tx_hash, sol_signature, slot_number) VALUES ($1, $2, $3, $4)")
        .bind(CHAIN)
        .bind(hash)
        .bind(sig)
        .bind(slot)
        .execute(pool)
        .await
        .unwrap();
}

async fn stored(pool: &PgPool, check: &str) -> (String, i32, i32) {
    sqlx::query_as("SELECT status, violations, streak FROM rome_via.sanity_checks WHERE chain_id = $1 AND check_name = $2")
        .bind(CHAIN)
        .bind(check)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Store an outcome the way the worker does, so the next run starts from it.
async fn carry(pool: &PgPool, check: &str, o: &Outcome) -> Prev {
    sqlx::query(
        "INSERT INTO rome_via.sanity_checks (chain_id, check_name, severity, status, violations, streak, state_json)
         VALUES ($1, $2, 'x', $3, $4, $5, $6)
         ON CONFLICT (chain_id, check_name) DO UPDATE SET status = EXCLUDED.status, violations = EXCLUDED.violations,
             streak = EXCLUDED.streak, state_json = EXCLUDED.state_json",
    )
    .bind(CHAIN)
    .bind(check)
    .bind(o.status)
    .bind(o.violations)
    .bind(o.streak)
    .bind(&o.state)
    .execute(pool)
    .await
    .unwrap();
    if let Some((w, c)) = o.cursor {
        sqlx::query(
            "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed) VALUES ($1, $2, $3)
             ON CONFLICT (chain_id, worker) DO UPDATE SET last_processed = EXCLUDED.last_processed",
        )
        .bind(CHAIN)
        .bind(w)
        .bind(c)
        .execute(pool)
        .await
        .unwrap();
    }
    load_prev(pool, CHAIN, check).await.unwrap()
}

// ─── fakes ───────────────────────────────────────────────────────────────────

#[derive(Default)]
struct FakeSol(HashMap<String, Value>);
impl SolanaTxSource for FakeSol {
    fn get_transaction(&self, sig: &str) -> impl Future<Output = anyhow::Result<Value>> + Send {
        let r = self.0.get(sig).cloned();
        async move { r.ok_or_else(|| anyhow::anyhow!("rpc down")) }
    }
}

#[derive(Default)]
struct FakeNonce(HashMap<String, i64>);
impl NonceSource for FakeNonce {
    fn nonce(&self, address: &str) -> impl Future<Output = anyhow::Result<i64>> + Send {
        let r = self.0.get(address).copied();
        async move { r.ok_or_else(|| anyhow::anyhow!("rpc down")) }
    }
}

struct FakeHerc(WindowCounts);
impl HerculesCounts for FakeHerc {
    fn counts(&self, _lo: i64, _hi: i64) -> impl Future<Output = anyhow::Result<WindowCounts>> + Send {
        let c = self.0;
        async move { Ok(c) }
    }
}

fn key_bytes(b58: &str) -> [u8; 32] {
    let mut k = [0u8; 32];
    k.copy_from_slice(&bs58::decode(b58).into_vec().unwrap());
    k
}

/// An Ed25519 verifier instruction body: one inline entry over a raw 32-byte hash message.
fn verifier(pubkey: &[u8; 32]) -> Vec<u8> {
    let header = 16u16;
    let mut d = vec![1u8, 0u8];
    for v in [header, u16::MAX, header + 64, u16::MAX, header + 96, 32, u16::MAX] {
        d.extend_from_slice(&v.to_le_bytes());
    }
    d.extend_from_slice(&[0u8; 64]);
    d.extend_from_slice(pubkey);
    d.extend_from_slice(&[9u8; 32]);
    d
}

/// A `getTransaction` result of an external-V1 tx: `payer` pays, `signer` is verified.
fn v1_tx(payer: &str, signer: &str) -> Value {
    json!({"transaction": {"message": {
        "accountKeys": [payer, ED25519_PROGRAM, ROME],
        "instructions": [
            {"programIdIndex": 1, "accounts": [], "data": bs58::encode(verifier(&key_bytes(signer))).into_string()},
            {"programIdIndex": 2, "accounts": [0], "data": "3Bxs4h24hBtQy9rw"}
        ]}}, "meta": {"err": null}})
}

// ─── the switch ──────────────────────────────────────────────────────────────

const CFG_BASE: &str = r#"
    chain_id = 7700
    db_url = "postgres://user@127.0.0.1:1/none"
    rome_evm_program_id = "RomeEvm1111111111111111111111111111111111"
"#;

#[tokio::test]
async fn switch_off_spawns_nothing_and_touches_no_database() {
    // A pool that cannot connect: any query would fail, and nothing may even try.
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_millis(200))
        .connect_lazy("postgres://nobody@127.0.0.1:1/none")
        .unwrap();
    let off = ViaEnrichConfig::parse_toml(CFG_BASE).unwrap();
    assert!(settings(&off).is_none());
    assert!(spawn(&pool, &off).is_none(), "no task with the switch off");
    let explicit_off = ViaEnrichConfig::parse_toml(&format!("{CFG_BASE}\n[features]\nsanity_checks = false\n")).unwrap();
    assert!(spawn(&pool, &explicit_off).is_none());
    assert_eq!(pool.size(), 0, "no connection was opened");
}

#[tokio::test]
async fn switch_on_spawns_a_task_and_off_leaves_the_table_empty() {
    let Some(db) = support::TestDb::new("sanity_sw").await else {
        return;
    };
    let off = ViaEnrichConfig::parse_toml(CFG_BASE).unwrap();
    assert!(spawn(&db.pool, &off).is_none());
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM rome_via.sanity_checks").fetch_one(&db.pool).await.unwrap();
    assert_eq!(n, 0);
    let on = ViaEnrichConfig::parse_toml(&format!("{CFG_BASE}\n[features]\nsanity_checks = true\n")).unwrap();
    let handle = spawn(&db.pool, &on).expect("the switch on spawns the worker");
    handle.abort();
}

// ─── (a) one hash in several slots ───────────────────────────────────────────

#[tokio::test]
async fn a_hash_in_two_slots_is_critical_and_a_single_slot_is_not() {
    let Some(db) = support::TestDb::new("sanity_a").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    block_tx(&db.pool, 500, 0, H1).await; // the collision: H1 in 500 and 700
    block_tx(&db.pool, 700, 0, H1).await;
    block_tx(&db.pool, 600, 0, H2).await; // ordinary
    block_tx(&db.pool, 610, 0, H3).await; // same slot, two block indexes: not several slots
    block_tx(&db.pool, 610, 1, H3).await;
    let s = Settings { hash_lookback: 1000, ..settings_for_tests() };
    let o = check_hash_multi_slot(&db.pool, CHAIN, &s, &Prev::default()).await.unwrap();
    assert_eq!((o.status, o.violations), (VIOLATION, 1));
    assert_eq!(o.cursor, Some(("sanity_hash_multi_slot", 1000)));
    assert_eq!(o.lines.len(), 1);
    assert!(o.lines[0].starts_with("via sanity violation check=hash_multi_slot severity=critical "), "{}", o.lines[0]);
    assert!(o.lines[0].contains(H1) && o.lines[0].contains("slots=500,700"), "{}", o.lines[0]);
}

#[tokio::test]
async fn a_hash_with_results_in_two_slots_is_found_through_evm_tx_result() {
    let Some(db) = support::TestDb::new("sanity_a2").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    result(&db.pool, 500, H1, json!({"timestamp": 1})).await;
    result(&db.pool, 800, H1, json!({"timestamp": 2})).await;
    result(&db.pool, 800, H2, json!({"timestamp": 2})).await;
    let s = Settings { hash_lookback: 1000, ..settings_for_tests() };
    let o = check_hash_multi_slot(&db.pool, CHAIN, &s, &Prev::default()).await.unwrap();
    assert_eq!((o.status, o.violations), (VIOLATION, 1));
    assert!(o.lines[0].contains(H1));
}

#[tokio::test]
async fn the_allowlist_silences_known_hashes_and_nothing_else() {
    let Some(db) = support::TestDb::new("sanity_a3").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    for h in [H1, H2] {
        block_tx(&db.pool, 500, 0, h).await;
        block_tx(&db.pool, 700, 0, h).await;
    }
    let s = Settings { hash_lookback: 1000, allowlist: vec![H1.to_uppercase().replace("0X", "0x")], ..settings_for_tests() };
    let o = check_hash_multi_slot(&db.pool, CHAIN, &s, &Prev::default()).await.unwrap();
    assert_eq!(o.violations, 1, "H2 still raises");
    assert!(o.lines.len() == 1 && o.lines[0].contains(H2) && !o.lines[0].contains(H1));
    let all = Settings { allowlist: vec![H1.into(), H2.into()], ..s };
    let o = check_hash_multi_slot(&db.pool, CHAIN, &all, &Prev::default()).await.unwrap();
    assert_eq!((o.status, o.violations, o.lines.len()), (OK, 0, 0));
}

#[tokio::test]
async fn the_cursor_reads_new_slots_only_but_the_probe_sees_old_copies() {
    let Some(db) = support::TestDb::new("sanity_a4").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    block_tx(&db.pool, 100, 0, H1).await; // old copy, below the cursor
    block_tx(&db.pool, 900, 0, H1).await; // new copy, above it
    block_tx(&db.pool, 100, 0, H2).await; // both copies below the cursor: never read again
    block_tx(&db.pool, 110, 0, H2).await;
    sqlx::query("INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed) VALUES ($1, 'sanity_hash_multi_slot', 800)")
        .bind(CHAIN)
        .execute(&db.pool)
        .await
        .unwrap();
    let o = check_hash_multi_slot(&db.pool, CHAIN, &settings_for_tests(), &Prev::default()).await.unwrap();
    assert_eq!(o.violations, 1);
    assert!(o.lines[0].contains(H1) && !o.lines[0].contains(H2));
    // caught up: nothing new to read, the stored violation stays
    let prev = carry(&db.pool, CHECK_HASH, &o).await;
    let again = check_hash_multi_slot(&db.pool, CHAIN, &settings_for_tests(), &prev).await.unwrap();
    assert_eq!((again.violations, again.lines.len()), (1, 0), "sticky, and not logged twice");
    assert_eq!(again.status, VIOLATION);
}

#[tokio::test]
async fn hash_hits_ranges_are_half_open_on_the_cursor() {
    let Some(db) = support::TestDb::new("sanity_a5").await else {
        return;
    };
    block_tx(&db.pool, 100, 0, H1).await;
    block_tx(&db.pool, 200, 0, H1).await;
    assert!(hash_hits(&db.pool, CHAIN, 100, 150, 5000).await.unwrap().is_empty(), "slot 100 is the cursor: read already; 200 is out");
    assert_eq!(hash_hits(&db.pool, CHAIN, 99, 100, 5000).await.unwrap().len(), 1);
    assert_eq!(hash_hits(&db.pool, CHAIN, 150, 200, 5000).await.unwrap()[0].slots, vec![100, 200]);
}

// ─── (d) Solana signer against from ──────────────────────────────────────────

#[tokio::test]
async fn signer_matching_from_is_ok_and_a_wrong_from_is_confirmed_on_the_second_run() {
    let Some(db) = support::TestDb::new("sanity_d").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    let from_a = derive_sender(KEY_A).unwrap();
    // H1 is right (wallet A signed it); H2 carries wallet A's sender but wallet B signed it.
    evm_tx(&db.pool, H1, &from_a, "solana_unsigned", Some(KEY_A)).await;
    block_tx(&db.pool, 900, 0, H1).await;
    sol_sig(&db.pool, H1, "sigH1", 900).await;
    evm_tx(&db.pool, H2, &from_a, "solana_unsigned", Some(KEY_A)).await;
    block_tx(&db.pool, 901, 0, H2).await;
    sol_sig(&db.pool, H2, "sigH2", 901).await;
    // an ecdsa tx is never sampled, whatever its from
    evm_tx(&db.pool, H3, "0x00000000000000000000000000000000000000aa", "ecdsa", None).await;
    block_tx(&db.pool, 902, 0, H3).await;
    sol_sig(&db.pool, H3, "sigH3", 902).await;
    let mut sol = FakeSol::default();
    sol.0.insert("sigH1".into(), v1_tx(KEY_B, KEY_A)); // relay: the proxy (B) pays, wallet A signs
    sol.0.insert("sigH2".into(), v1_tx(KEY_A, KEY_B)); // wallet B signed, A's sender
    sol.0.insert("sigH3".into(), v1_tx(KEY_B, KEY_B));
    let s = settings_for_tests();

    let first = check_signer(&db.pool, CHAIN, &s, &Prev::default(), &sol).await.unwrap();
    assert_eq!((first.status, first.violations), (PENDING, 0), "one mismatch is a suspect, not yet a violation");
    assert!(first.lines.is_empty());
    assert_eq!(first.state["suspects"].as_array().unwrap().len(), 1);
    assert_eq!(first.state["suspects"][0]["txHash"], H2);

    let prev = carry(&db.pool, CHECK_SIGNER, &first).await;
    let second = check_signer(&db.pool, CHAIN, &s, &prev, &sol).await.unwrap();
    assert_eq!((second.status, second.violations), (VIOLATION, 1));
    assert_eq!(second.lines.len(), 1);
    assert!(second.lines[0].starts_with("via sanity violation check=signer_vs_from severity=critical "));
    assert!(second.lines[0].contains(H2) && second.lines[0].contains(&derive_sender(KEY_B).unwrap()), "{}", second.lines[0]);

    // sticky: a third run keeps the confirmed violation and does not log it again
    let prev = carry(&db.pool, CHECK_SIGNER, &second).await;
    let third = check_signer(&db.pool, CHAIN, &s, &prev, &sol).await.unwrap();
    assert_eq!((third.violations, third.lines.len()), (1, 0));
}

#[tokio::test]
async fn a_mismatch_that_goes_away_on_the_second_read_is_never_a_violation() {
    let Some(db) = support::TestDb::new("sanity_d2").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    let from_a = derive_sender(KEY_A).unwrap();
    evm_tx(&db.pool, H1, &from_a, "solana_unsigned", Some(KEY_A)).await;
    block_tx(&db.pool, 900, 0, H1).await;
    sol_sig(&db.pool, H1, "sigH1", 900).await;
    let s = settings_for_tests();
    let mut sol = FakeSol::default();
    sol.0.insert("sigH1".into(), v1_tx(KEY_A, KEY_B)); // a blip: a wrong answer once
    let first = check_signer(&db.pool, CHAIN, &s, &Prev::default(), &sol).await.unwrap();
    assert_eq!(first.status, PENDING);
    sol.0.insert("sigH1".into(), v1_tx(KEY_B, KEY_A));
    let prev = carry(&db.pool, CHECK_SIGNER, &first).await;
    let second = check_signer(&db.pool, CHAIN, &s, &prev, &sol).await.unwrap();
    assert_eq!((second.status, second.violations), (OK, 0));
    assert!(second.lines.is_empty());
}

#[tokio::test]
async fn an_unreachable_rpc_judges_nothing() {
    let Some(db) = support::TestDb::new("sanity_d3").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    evm_tx(&db.pool, H1, "0x00000000000000000000000000000000000000aa", "solana_unsigned", Some(KEY_A)).await;
    block_tx(&db.pool, 900, 0, H1).await;
    sol_sig(&db.pool, H1, "sigH1", 900).await;
    let o = check_signer(&db.pool, CHAIN, &settings_for_tests(), &Prev::default(), &FakeSol::default()).await.unwrap();
    assert_eq!((o.status, o.violations), (OK, 0), "a blip is not a mismatch");
    assert!(o.state["suspects"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn do_tx_unsigned_without_a_verifier_is_judged_by_the_fee_payer() {
    let Some(db) = support::TestDb::new("sanity_d4").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    evm_tx(&db.pool, H1, &derive_sender(KEY_A).unwrap(), "solana_unsigned", Some(KEY_A)).await;
    block_tx(&db.pool, 900, 0, H1).await;
    sol_sig(&db.pool, H1, "sigH1", 900).await;
    // instruction tag 17 = DoTxUnsigned, the one leg whose fee payer is the sender
    let plain = |payer: &str| json!({"transaction": {"message": {"accountKeys": [payer, ROME],
        "instructions": [{"programIdIndex": 1, "accounts": [0], "data": bs58::encode([17u8, 0, 0]).into_string()}]}}});
    let mut sol = FakeSol::default();
    sol.0.insert("sigH1".into(), plain(KEY_A));
    let ok = check_signer(&db.pool, CHAIN, &settings_for_tests(), &Prev::default(), &sol).await.unwrap();
    assert_eq!(ok.status, OK);
    sol.0.insert("sigH1".into(), plain(KEY_B));
    let bad = check_signer(&db.pool, CHAIN, &settings_for_tests(), &Prev::default(), &sol).await.unwrap();
    assert_eq!(bad.status, PENDING);
}

/// A holder tx: `n` proxy-paid chunk legs (tag 1) at slots 800.., and the verified execute leg
/// last by name and by slot. Returns the signature names.
async fn holder_tx(pool: &PgPool, hash: &str, from: &str, chunks: usize) -> Vec<String> {
    evm_tx(pool, hash, from, "solana_unsigned", Some(KEY_A)).await;
    block_tx(pool, 900, 0, hash).await;
    let mut names = Vec::new();
    for i in 0..chunks {
        let n = format!("chunk{i:02}");
        sol_sig(pool, hash, &n, 800 + i as i64).await;
        names.push(n);
    }
    sol_sig(pool, hash, "zexec", 900).await;
    names.push("zexec".into());
    names
}

fn chunk_leg(payer: &str) -> Value {
    json!({"transaction": {"message": {"accountKeys": [payer, ROME],
        "instructions": [{"programIdIndex": 1, "accounts": [0], "data": bs58::encode([1u8, 9, 9]).into_string()}]}}})
}

#[tokio::test]
async fn a_holder_tx_with_proxy_paid_chunk_legs_is_never_a_mismatch() {
    let Some(db) = support::TestDb::new("sanity_d5").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    let from_a = derive_sender(KEY_A).unwrap();
    // 14 legs, the signature limit is 12: the execute leg sorts last by name, first by slot
    let names = holder_tx(&db.pool, H1, &from_a, 13).await;
    let mut sol = FakeSol::default();
    for n in &names {
        sol.0.insert(n.clone(), chunk_leg(KEY_B)); // the proxy pays every chunk
    }
    sol.0.insert("zexec".into(), v1_tx(KEY_B, KEY_A)); // relay: proxy pays, wallet A verified
    let s = settings_for_tests();
    let first = check_signer(&db.pool, CHAIN, &s, &Prev::default(), &sol).await.unwrap();
    assert_eq!((first.status, first.violations), (OK, 0), "execute leg read first: Match");
    assert!(first.state["suspects"].as_array().unwrap().is_empty());
    let second = check_signer(&db.pool, CHAIN, &s, &first_prev(&db, &first).await, &sol).await.unwrap();
    assert_eq!((second.status, second.violations), (OK, 0));
    assert!(second.lines.is_empty());

    // only the chunks readable (the execute leg is not): no evidence, never a suspect
    let mut chunks_only = FakeSol::default();
    for n in names.iter().filter(|n| *n != "zexec") {
        chunks_only.0.insert(n.clone(), chunk_leg(KEY_B));
    }
    let o = check_signer(&db.pool, CHAIN, &s, &Prev::default(), &chunks_only).await.unwrap();
    assert_eq!((o.status, o.violations), (OK, 0));
    assert!(o.state["suspects"].as_array().unwrap().is_empty(), "a holder tx read only as chunks is not a suspect");
    assert!(o.lines.is_empty());
}

async fn first_prev(db: &support::TestDb, o: &Outcome) -> Prev {
    carry(&db.pool, CHECK_SIGNER, o).await
}

// ─── (b) sent count against the nonce ────────────────────────────────────────

async fn sender_with_txs(pool: &PgPool, sender: &str, n: usize, slot: i64, tag: &str) {
    for i in 0..n {
        let hash = format!("0x{tag}{i:060x}");
        evm_tx(pool, &hash, sender, "ecdsa", None).await;
        block_tx(pool, slot, i as i32, &hash).await;
    }
}

const S1: &str = "0x00000000000000000000000000000000000000a1";
const S2: &str = "0x00000000000000000000000000000000000000a2";
const S3: &str = "0x00000000000000000000000000000000000000a3";

#[tokio::test]
async fn nonce_drift_needs_two_addresses_in_two_runs_in_a_row() {
    let Some(db) = support::TestDb::new("sanity_b").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    sender_with_txs(&db.pool, S1, 30, 990, "a1").await; // 30 sent, nonce 4: a breach
    sender_with_txs(&db.pool, S2, 30, 991, "a2").await;
    sender_with_txs(&db.pool, S3, 5, 992, "a3").await; // fine: 5 sent, nonce 5
    let nonces = FakeNonce([(S1.to_string(), 4), (S2.to_string(), 4), (S3.to_string(), 5)].into());
    let s = settings_for_tests();

    let first = check_nonce(&db.pool, CHAIN, &s, &Prev::default(), &nonces, 1).await.unwrap();
    assert_eq!((first.status, first.violations, first.streak), (PENDING, 0, 1));
    assert!(first.lines.is_empty());
    let prev = carry(&db.pool, CHECK_NONCE, &first).await;
    let second = check_nonce(&db.pool, CHAIN, &s, &prev, &nonces, 2).await.unwrap();
    assert_eq!((second.status, second.violations, second.streak), (VIOLATION, 2, 2));
    assert_eq!(second.lines.len(), 2);
    assert!(second.lines[0].starts_with("via sanity violation check=nonce_drift severity=warning "));
    assert!(second.lines.iter().any(|l| l.contains(S1) && l.contains("via_sent=30 nonce=4")));

    // healed (nonces caught up): back to ok, streak 0
    let healed = FakeNonce([(S1.to_string(), 30), (S2.to_string(), 30), (S3.to_string(), 5)].into());
    let prev = carry(&db.pool, CHECK_NONCE, &second).await;
    let third = check_nonce(&db.pool, CHAIN, &s, &prev, &healed, 3).await.unwrap();
    assert_eq!((third.status, third.violations, third.streak), (OK, 0, 0));
}

#[tokio::test]
async fn one_breaching_address_never_raises_and_resets_the_streak() {
    let Some(db) = support::TestDb::new("sanity_b2").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    sender_with_txs(&db.pool, S1, 30, 990, "a1").await;
    sender_with_txs(&db.pool, S3, 5, 992, "a3").await;
    let nonces = FakeNonce([(S1.to_string(), 4), (S3.to_string(), 5)].into());
    let prev = Prev { streak: 1, ..Default::default() };
    let o = check_nonce(&db.pool, CHAIN, &settings_for_tests(), &prev, &nonces, 1).await.unwrap();
    assert_eq!((o.status, o.violations, o.streak), (OK, 0, 0));
}

#[tokio::test]
async fn huge_senders_and_unreadable_nonces_are_skipped() {
    let Some(db) = support::TestDb::new("sanity_b3").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    sender_with_txs(&db.pool, S1, 6, 990, "a1").await;
    let s = Settings { nonce_max_sent: 5, ..settings_for_tests() };
    let o = check_nonce(&db.pool, CHAIN, &s, &Prev::default(), &FakeNonce([(S1.to_string(), 0)].into()), 1).await.unwrap();
    assert_eq!(o.status, SKIPPED, "the only sender is above the cap");
    let o = check_nonce(&db.pool, CHAIN, &settings_for_tests(), &Prev::default(), &FakeNonce::default(), 1).await.unwrap();
    assert_eq!(o.status, SKIPPED, "no nonce could be read");
}

#[tokio::test]
async fn sent_count_leaves_out_the_zero_gas_timestamp_zero_rows_and_is_capped() {
    let Some(db) = support::TestDb::new("sanity_b4").await else {
        return;
    };
    sender_with_txs(&db.pool, S1, 6, 990, "a1").await;
    // 5 of the 6 have a result with timestamp = 0 (the nonce-0 extra rows), one a normal result
    for i in 0..5 {
        result(&db.pool, 990, &format!("0xa1{i:060x}"), json!({"timestamp": 0, "gas_report": {"gas_value": "0x0"}})).await;
    }
    result(&db.pool, 990, &format!("0xa1{:060x}", 5), json!({"timestamp": 1_700_000_000})).await;
    assert_eq!(sent_count(&db.pool, CHAIN, S1, 10_000, 5000).await.unwrap(), 1);
    sender_with_txs(&db.pool, S2, 8, 991, "a2").await;
    assert_eq!(sent_count(&db.pool, CHAIN, S2, 3, 5000).await.unwrap(), 4, "LIMIT cap + 1");
    assert_eq!(sent_count(&db.pool, CHAIN + 1, S2, 100, 5000).await.unwrap(), 0, "another chain's rows never count");
}

/// The shape the check is for: `hashes` hashes of one sender, each in `slots` slots.
async fn sender_with_collisions(pool: &PgPool, sender: &str, hashes: usize, slots: usize, tag: &str) {
    for i in 0..hashes {
        let hash = format!("0x{tag}{i:060x}");
        evm_tx(pool, &hash, sender, "ecdsa", None).await;
        for k in 0..slots {
            block_tx(pool, 950 + k as i64, i as i32, &hash).await;
        }
    }
}

#[tokio::test]
async fn nonce_drift_sees_four_hashes_in_eleven_slots_each() {
    let Some(db) = support::TestDb::new("sanity_b5").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    sender_with_collisions(&db.pool, S1, 4, 11, "b1").await; // 4 hashes x 11 slots = 44 rows
    sender_with_collisions(&db.pool, S2, 4, 11, "b2").await;
    sender_with_txs(&db.pool, S3, 4, 940, "b3").await; // healthy: 4 hashes, 1 slot each
    assert_eq!(sent_count(&db.pool, CHAIN, S1, 10_000, 5000).await.unwrap(), 44);
    assert_eq!(sent_count(&db.pool, CHAIN, S3, 10_000, 5000).await.unwrap(), 4);
    let nonces = FakeNonce([(S1.to_string(), 4), (S2.to_string(), 4), (S3.to_string(), 4)].into());
    let s = settings_for_tests();
    let first = check_nonce(&db.pool, CHAIN, &s, &Prev::default(), &nonces, 1).await.unwrap();
    assert_eq!((first.status, first.streak), (PENDING, 1), "44 against nonce 4 breaches: {first:?}");
    let prev = carry(&db.pool, CHECK_NONCE, &first).await;
    let second = check_nonce(&db.pool, CHAIN, &s, &prev, &nonces, 2).await.unwrap();
    assert_eq!((second.status, second.violations), (VIOLATION, 2));
    assert!(second.lines.iter().any(|l| l.contains(S1) && l.contains("via_sent=44 nonce=4")), "{:?}", second.lines);
    assert!(!second.lines.iter().any(|l| l.contains(S3)));
}

#[tokio::test]
async fn a_big_sender_is_skipped_by_the_cheap_precount_and_a_failing_one_does_not_fail_the_check() {
    let Some(db) = support::TestDb::new("sanity_b6").await else {
        return;
    };
    cursors(&db.pool, 1000).await;
    sender_with_txs(&db.pool, S1, 6, 990, "c1").await;
    sender_with_txs(&db.pool, S2, 2, 991, "c2").await;
    assert_eq!(sender_rows_capped(&db.pool, CHAIN, S1, 5, 5000).await.unwrap(), 6, "cap + 1");
    assert_eq!(sender_rows_capped(&db.pool, CHAIN, S2, 5, 5000).await.unwrap(), 2);
    assert_eq!(sender_rows_capped(&db.pool, CHAIN + 1, S1, 5, 5000).await.unwrap(), 0);
    let nonces = FakeNonce([(S1.to_string(), 0), (S2.to_string(), 2)].into());
    let s = Settings { nonce_max_sent: 5, ..settings_for_tests() };
    let o = check_nonce(&db.pool, CHAIN, &s, &Prev::default(), &nonces, 1).await.unwrap();
    assert_eq!(o.status, OK);
    assert!(o.message.starts_with("1 sender(s) compared") && o.message.contains("1 too large"), "{}", o.message);

    // the costly count fails for every sender (its table is gone): skipped, the check does not error
    sqlx::query("DROP TABLE rome_via.evm_tx_result").execute(&db.pool).await.unwrap();
    let o = check_nonce(&db.pool, CHAIN, &settings_for_tests(), &Prev::default(), &nonces, 1).await.unwrap();
    assert_eq!(o.status, SKIPPED, "{}", o.message);
    assert!(o.message.contains("2 too slow"), "{}", o.message);
}

// ─── (h) Hercules against Via ────────────────────────────────────────────────

#[tokio::test]
async fn hercules_mismatch_is_confirmed_only_when_the_same_window_still_differs() {
    let Some(db) = support::TestDb::new("sanity_h").await else {
        return;
    };
    cursors(&db.pool, 5000).await; // window [3000, 4000]
    for (i, slot) in [3100, 3200, 3300].into_iter().enumerate() {
        block_tx(&db.pool, slot, 0, &format!("0x{i:064x}")).await;
        result(&db.pool, slot, &format!("0x{i:064x}"), json!({"timestamp": 1})).await;
    }
    block_tx(&db.pool, 4100, 0, &format!("0x{:064x}", 99)).await; // outside the window
    let s = settings_for_tests();
    let counts = via_window_counts(&db.pool, CHAIN, 3000, 4000, 5000).await.unwrap();
    assert_eq!(counts, WindowCounts { eth_block_txs: 3, evm_tx_result: 3 });

    let same = FakeHerc(counts);
    let o = check_hercules(&db.pool, CHAIN, &s, &Prev::default(), Some(&same)).await.unwrap();
    assert_eq!((o.status, o.violations), (OK, 0));
    assert_eq!(o.sample["window"], json!([3000, 4000]));

    // Hercules has a row Via lacks
    let ahead = FakeHerc(WindowCounts { eth_block_txs: 4, evm_tx_result: 3 });
    let first = check_hercules(&db.pool, CHAIN, &s, &Prev::default(), Some(&ahead)).await.unwrap();
    assert_eq!((first.status, first.violations, first.streak), (PENDING, 0, 1));
    assert!(first.lines.is_empty());
    let prev = carry(&db.pool, CHECK_HERCULES, &first).await;

    // via-sync caught up: the same window now agrees, nothing raised
    let healed = check_hercules(&db.pool, CHAIN, &s, &prev, Some(&same)).await.unwrap();
    assert_eq!((healed.status, healed.violations), (OK, 0));
    assert!(healed.state.get("pending").is_none());

    // still different on the re-read of the same window: confirmed
    let second = check_hercules(&db.pool, CHAIN, &s, &prev, Some(&ahead)).await.unwrap();
    assert_eq!((second.status, second.violations, second.streak), (VIOLATION, 1, 2));
    assert_eq!(second.lines.len(), 1);
    assert!(second.lines[0].starts_with("via sanity violation check=hercules_counts severity=warning "));
    assert!(second.lines[0].contains("window=3000-4000") && second.lines[0].contains("eth_block_txs via=3 hercules=4"));
}

#[tokio::test]
async fn hercules_check_is_skipped_without_a_source_and_on_a_young_chain() {
    let Some(db) = support::TestDb::new("sanity_h2").await else {
        return;
    };
    cursors(&db.pool, 1500).await;
    let s = settings_for_tests();
    let none = check_hercules::<FakeHerc>(&db.pool, CHAIN, &s, &Prev::default(), None).await.unwrap();
    assert_eq!(none.status, SKIPPED);
    let young = check_hercules(&db.pool, CHAIN, &s, &Prev::default(), Some(&FakeHerc(WindowCounts { eth_block_txs: 0, evm_tx_result: 0 }))).await.unwrap();
    assert_eq!(young.status, SKIPPED);
}

#[tokio::test]
async fn the_hercules_count_query_counts_a_pkey_range_without_a_chain_column() {
    let Some(db) = support::TestDb::new("sanity_h3").await else {
        return;
    };
    // The Hercules database: no chain_id, tables in the default schema.
    sqlx::query("CREATE TABLE public.eth_block_txs (slot_number BIGINT, slot_block_idx INT, tx_hash TEXT)").execute(&db.pool).await.unwrap();
    sqlx::query("CREATE TABLE public.evm_tx_result (slot_number BIGINT, tx_hash TEXT)").execute(&db.pool).await.unwrap();
    for slot in [10i64, 20, 30, 40] {
        sqlx::query("INSERT INTO public.eth_block_txs VALUES ($1, 0, 'x')").bind(slot).execute(&db.pool).await.unwrap();
    }
    sqlx::query("INSERT INTO public.evm_tx_result VALUES (20, 'x'), (30, 'y')").execute(&db.pool).await.unwrap();
    let c = rome_via_enrich::workers::hercules_source::count_window(&db.pool, 20, 30).await.unwrap();
    assert_eq!(c, WindowCounts { eth_block_txs: 2, evm_tx_result: 2 });
}

// ─── The whole pass ──────────────────────────────────────────────────────────

#[tokio::test]
async fn run_once_stores_a_row_per_check_and_survives_a_check_that_cannot_run() {
    let Some(db) = support::TestDb::new("sanity_run").await else {
        return;
    };
    cursors(&db.pool, 5000).await;
    block_tx(&db.pool, 4900, 0, H1).await;
    block_tx(&db.pool, 4950, 0, H1).await; // a collision
    let s = Settings { hash_lookback: 5000, ..settings_for_tests() };
    run_once(&db.pool, CHAIN, &s, &FakeSol::default(), &FakeNonce::default(), None::<&FakeHerc>, 1).await;
    assert_eq!(stored(&db.pool, CHECK_HASH).await, ("violation".to_string(), 1, 0));
    assert_eq!(stored(&db.pool, CHECK_SIGNER).await.0, "ok");
    assert_eq!(stored(&db.pool, CHECK_NONCE).await.0, "skipped", "no senders in the window");
    assert_eq!(stored(&db.pool, CHECK_HERCULES).await.0, "skipped", "no Hercules source");
    let cursor: i64 = sqlx::query_scalar("SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = 'sanity_hash_multi_slot'")
        .bind(CHAIN)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(cursor, 5000);
    // the second pass keeps the sticky violation
    run_once(&db.pool, CHAIN, &s, &FakeSol::default(), &FakeNonce::default(), None::<&FakeHerc>, 2).await;
    assert_eq!(stored(&db.pool, CHECK_HASH).await, ("violation".to_string(), 1, 0));
}

#[tokio::test]
async fn without_the_sync_cursors_every_check_is_skipped_and_nothing_is_scanned() {
    let Some(db) = support::TestDb::new("sanity_nocur").await else {
        return;
    };
    let s = settings_for_tests();
    run_once(&db.pool, CHAIN, &s, &FakeSol::default(), &FakeNonce::default(), None::<&FakeHerc>, 1).await;
    for c in [CHECK_HASH, CHECK_SIGNER, CHECK_NONCE, CHECK_HERCULES] {
        assert_eq!(stored(&db.pool, c).await.0, "skipped", "{c}");
    }
}

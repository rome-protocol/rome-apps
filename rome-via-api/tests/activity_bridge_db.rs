// The activity stats (from the per-minute rollup) and the Solgate bridge stats (from the tables
// rome-via-enrich fills) against seeded rows. Each test has its own database (tests/support).

mod support;

use axum::{extract::State, response::IntoResponse};
use rome_via_api::api::activity::{compute, compute_with};
use rome_via_api::api::apps::{bridge, bridge_stats, list_apps};
use rome_via_api::config::{Features, SolgateApiConfig, SolgateNetwork};
use support::{seed_block, state, TestDb};

const CHAIN: i64 = 991003;

// ─── Activity ────────────────────────────────────────────────────────────────

async fn seed_minute(
    pool: &sqlx::PgPool,
    chain: i64,
    minute: i64,
    txs: i64,
    app: i64,
    evm: i64,
    blocks: i64,
) {
    sqlx::query(
        "INSERT INTO rome_via.activity_minute (chain_id, minute_ts, txs, app_txs, evm_blocks, blocks)
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(chain)
    .bind(minute)
    .bind(txs)
    .bind(app)
    .bind(evm)
    .bind(blocks)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn activity_sums_the_rollup_windows_and_zero_fills_the_sparkline() {
    let Some(db) = TestDb::new("act").await else {
        return;
    };
    let now: i64 = 1_700_003_605;
    let cur = now - now.rem_euclid(60);
    // (minutes back, txs, app txs, evm blocks, blocks)
    let rows: [(i64, i64, i64, i64, i64); 6] = [
        (0, 100, 60, 5, 6), // the current partial minute
        (1, 10, 8, 4, 5),
        (2, 20, 20, 2, 3),
        (30, 7, 7, 1, 1),                // 30 min back: the oldest sparkline bar
        (120, 1_000, 900, 10, 12),       // 2 h back: in the 24 h window, not in the hour
        (25 * 60, 5_000, 5_000, 50, 50), // 25 h back: outside the 24 h window
    ];
    for (back, txs, app, evm, blocks) in rows {
        seed_minute(&db.pool, CHAIN, cur - back * 60, txs, app, evm, blocks).await;
    }
    // Another chain's rows never count.
    seed_minute(&db.pool, CHAIN + 1, cur, 999_999, 999_999, 1, 1).await;
    // The record window (rank 1) ended at block 777, stamped 1_699_999_000.
    seed_block(&db.pool, CHAIN, 5, 0, 777, 1_699_999_000, 0).await;
    sqlx::query(
        "INSERT INTO rome_via.throughput_peak_windows
            (chain_id, rank, from_block, to_block, from_slot, to_slot, elapsed_seconds, total_txs, app_txs, total_tps, app_tps)
         VALUES ($1, 1, 760, 777, 1, 5, 4, 50, 40, 12.5, 10.0)",
    )
    .bind(CHAIN)
    .execute(&db.pool)
    .await
    .unwrap();

    let a = compute(&db.pool, CHAIN, now)
        .await
        .unwrap()
        .expect("a rollup");
    assert_eq!(a.txs_24h, 100 + 10 + 20 + 7 + 1_000);
    assert_eq!(a.app_txs_24h, 60 + 8 + 20 + 7 + 900);
    assert_eq!(a.evm_blocks_24h, 5 + 4 + 2 + 1 + 10);
    assert!(
        (a.tps_1h - 137.0 / 3600.0).abs() < 1e-9,
        "the hour holds 100+10+20+7"
    );
    assert!((a.app_tps_1h - 95.0 / 3600.0).abs() < 1e-9);
    assert_eq!(a.peak_tps, Some(12.5));
    assert_eq!(a.peak_at.as_deref(), Some("2023-11-14T21:56:40Z"));
    assert_eq!(a.as_of, "2023-11-14T23:13:00Z");
    assert_eq!(a.rollup_lag_secs, 0, "the newest row is the current minute");

    assert_eq!(a.sparkline.len(), 30);
    assert_eq!(
        a.sparkline.last().unwrap().t,
        cur - 60,
        "ends with the last complete minute"
    );
    assert_eq!(a.sparkline.last().unwrap().txs, 10);
    assert_eq!(a.sparkline[a.sparkline.len() - 2].txs, 20);
    assert_eq!(
        a.sparkline[a.sparkline.len() - 3].txs,
        0,
        "a minute without a row is 0"
    );
    assert_eq!(a.sparkline[0].t, cur - 30 * 60);
    assert_eq!(a.sparkline[0].txs, 7);
    assert!(
        a.sparkline.iter().all(|p| p.t != cur),
        "the partial minute is not a bar"
    );
}

#[tokio::test]
async fn activity_is_none_while_the_rollup_is_empty_and_reports_lag() {
    let Some(db) = TestDb::new("act_empty").await else {
        return;
    };
    let now: i64 = 1_700_003_605;
    let cur = now - now.rem_euclid(60);
    assert!(
        compute(&db.pool, CHAIN, now).await.unwrap().is_none(),
        "never filled"
    );

    seed_minute(&db.pool, CHAIN, cur - 30 * 3600, 5, 5, 1, 1).await;
    assert!(
        compute(&db.pool, CHAIN, now).await.unwrap().is_none(),
        "rows older than 24 h only: nothing to show"
    );

    seed_minute(&db.pool, CHAIN, cur - 300, 4, 4, 1, 1).await;
    let a = compute(&db.pool, CHAIN, now).await.unwrap().unwrap();
    assert_eq!(a.txs_24h, 4);
    assert_eq!(
        a.rollup_lag_secs,
        now - (cur - 300 + 60),
        "the rollup stopped 5 minutes ago"
    );
    assert!(
        a.peak_tps.is_none() && a.peak_at.is_none(),
        "no record window yet"
    );
}

#[tokio::test]
async fn a_stalled_rollup_is_404_only_with_the_stale_guard_on() {
    let Some(db) = TestDb::new("act_stale").await else {
        return;
    };
    let now: i64 = 1_700_003_605;
    let cur = now - now.rem_euclid(60);
    // Newest minute 10 minutes back: lag 565 s, no sync watermark: judged against now.
    seed_minute(&db.pool, CHAIN, cur - 600, 4, 4, 1, 1).await;
    assert!(compute_with(&db.pool, CHAIN, now, false).await.unwrap().is_some(), "off: served as today");
    assert!(compute(&db.pool, CHAIN, now).await.unwrap().is_some());
    assert!(compute_with(&db.pool, CHAIN, now, true).await.unwrap().is_none(), "on: stale is 404");

    // A rollup 5 minutes behind (lag 265 s) is still served with the guard on.
    seed_minute(&db.pool, CHAIN, cur - 300, 6, 6, 1, 1).await;
    let a = compute_with(&db.pool, CHAIN, now, true).await.unwrap().unwrap();
    assert_eq!(a.rollup_lag_secs, now - (cur - 300 + 60));
}

async fn set_sync_cursor(pool: &sqlx::PgPool, table: &str, slot: i64) {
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

#[tokio::test]
async fn the_stale_guard_judges_the_rollup_against_the_sync_watermark_not_the_clock() {
    let Some(db) = TestDb::new("act_stale_wm").await else {
        return;
    };
    // The last tx is at slot 100, in a block stamped t_last; the rollup folded through it.
    let t_last: i64 = 1_700_000_040;
    let newest_minute = t_last - t_last.rem_euclid(60);
    seed_minute(&db.pool, CHAIN, newest_minute, 4, 4, 1, 1).await;
    seed_block(&db.pool, CHAIN, 100, 0, 500, t_last, 0).await;
    // Empty blocks after the last tx: via-sync's tx cursors stay at slot 100.
    seed_block(&db.pool, CHAIN, 101, 0, 501, t_last + 400, 0).await;
    set_sync_cursor(&db.pool, "evm_tx", 100).await;
    set_sync_cursor(&db.pool, "eth_block_txs", 100).await;

    // An idle chain, 10 minutes after the last tx: the rollup is as fresh as the data allows.
    let now = t_last + 600;
    let idle = compute_with(&db.pool, CHAIN, now, true).await.unwrap().expect("idle chain: served");
    assert!(
        idle.rollup_lag_secs <= 300,
        "guard on: lag is judged against the watermark, got {}",
        idle.rollup_lag_secs
    );
    let idle_off = compute_with(&db.pool, CHAIN, now, false).await.unwrap().unwrap();
    assert_eq!(
        idle_off.rollup_lag_secs,
        now - (newest_minute + 60),
        "guard off: lag is clock-based as before"
    );

    // The watermark moves on to slot 200, 15 minutes later, but the rollup does not: stalled.
    seed_block(&db.pool, CHAIN, 200, 0, 600, t_last + 900, 0).await;
    set_sync_cursor(&db.pool, "evm_tx", 200).await;
    set_sync_cursor(&db.pool, "eth_block_txs", 200).await;
    assert!(
        compute_with(&db.pool, CHAIN, t_last + 910, true).await.unwrap().is_none(),
        "worker behind the watermark: 404"
    );
    assert!(
        compute_with(&db.pool, CHAIN, t_last + 910, false).await.unwrap().is_some(),
        "off: served as today"
    );

    // One cursor missing: the two must agree, so the clock is the reference again.
    sqlx::query("DELETE FROM rome_via.sync_cursors WHERE chain_id = $1 AND table_name = 'evm_tx'")
        .bind(CHAIN)
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(compute_with(&db.pool, CHAIN, t_last + 910, true).await.unwrap().is_none());
    assert!(compute_with(&db.pool, CHAIN, t_last + 100, true).await.unwrap().is_some());
}

// ─── Bridge ──────────────────────────────────────────────────────────────────

const TOKEN_A: &str = "0x00000000000000000000000000000000000000a1";
const TOKEN_B: &str = "0x00000000000000000000000000000000000000b2";
const USER_1: &str = "0x00000000000000000000000000000000000000c1";
const USER_2: &str = "0x00000000000000000000000000000000000000c2";
const USER_3: &str = "0x00000000000000000000000000000000000000c3";
const BRIDGE: &str = "0x5366000000000000000000000000000000000af1";

#[allow(clippy::too_many_arguments)]
async fn seed_transfer(
    pool: &sqlx::PgPool,
    direction: &str,
    reference: &str,
    slot: i64,
    network: i64,
    token: Option<&str>,
    user: Option<&str>,
    amount: &str,
) {
    sqlx::query(
        "INSERT INTO rome_via.solgate_transfers
             (chain_id, direction, ref, slot_number, tx_hash, log_index, network_id,
              origin_network, origin_address, rome_token, rome_address, amount, block_ts)
         VALUES ($1, $2, $3::numeric, $4, $5, 0, $6, $6, $7, $8, $9, $10::numeric, $11)",
    )
    .bind(CHAIN)
    .bind(direction)
    .bind(reference)
    .bind(slot)
    .bind(format!("0x{slot:064x}"))
    .bind(network)
    .bind(token.unwrap_or("0x00000000000000000000000000000000000000ff"))
    .bind(token)
    .bind(user)
    .bind(amount)
    .bind(1_700_000_000 + slot)
    .execute(pool)
    .await
    .unwrap();
}

fn sg() -> SolgateApiConfig {
    SolgateApiConfig {
        bridge_address: BRIDGE.to_string(),
        network_id: Some(74),
        start_block: 100,
        name: None,
        app_url: Some("https://bridge.example".to_string()),
        networks: vec![SolgateNetwork {
            id: 0,
            name: "Ethereum".to_string(),
        }],
    }
}

async fn seed_bridge(pool: &sqlx::PgPool) {
    for (addr, sym, dec) in [(TOKEN_A, "USDC", 6i16), (TOKEN_B, "WETH", 18)] {
        sqlx::query(
            "INSERT INTO rome_via.token_metadata (chain_id, address, symbol, decimals, kind) VALUES ($1,$2,$3,$4,'ERC-20')",
        )
        .bind(CHAIN)
        .bind(addr)
        .bind(sym)
        .bind(dec)
        .execute(pool)
        .await
        .unwrap();
    }
    seed_transfer(
        pool,
        "out",
        "1",
        10,
        0,
        Some(TOKEN_A),
        Some(USER_1),
        "1000000",
    )
    .await;
    seed_transfer(
        pool,
        "out",
        "2",
        11,
        0,
        Some(TOKEN_A),
        Some(USER_1),
        "2000000",
    )
    .await;
    // Sent by a relayer: stored without a user, never counted as one.
    seed_transfer(
        pool,
        "out",
        "3",
        12,
        1,
        Some(TOKEN_B),
        None,
        "500000000000000000",
    )
    .await;
    seed_transfer(
        pool,
        "in",
        "100",
        13,
        0,
        Some(TOKEN_A),
        Some(USER_2),
        "500000",
    )
    .await;
    // A token the bridge has no Rome token for.
    seed_transfer(pool, "in", "101", 14, 1, None, Some(USER_3), "42").await;
    // Another chain's transfer never counts.
    sqlx::query(
        "INSERT INTO rome_via.solgate_transfers
             (chain_id, direction, ref, slot_number, tx_hash, log_index, network_id,
              origin_network, origin_address, rome_token, rome_address, amount, block_ts)
         VALUES ($1, 'out', 9, 1, '0x01', 0, 5, 5, $2, $2, $3, 777, 1)",
    )
    .bind(CHAIN + 1)
    .bind(TOKEN_A)
    .bind(USER_1)
    .execute(pool)
    .await
    .unwrap();
    for (token, raw, kind) in [
        (TOKEN_A, "7777", "held"),
        (TOKEN_B, "123456789", "wrapped_supply"),
    ] {
        sqlx::query(
            "INSERT INTO rome_via.solgate_held (chain_id, rome_token, held_raw, held_kind, read_at)
             VALUES ($1, $2, $3::numeric, $4, '2026-11-14T10:00:00Z')",
        )
        .bind(CHAIN)
        .bind(token)
        .bind(raw)
        .bind(kind)
        .execute(pool)
        .await
        .unwrap();
    }
    // The seeded transfers carry origin network 0 for TOKEN_A and 1 for TOKEN_B.
    for (network, token) in [(0, TOKEN_A), (1, TOKEN_B)] {
        seed_token(pool, network, token, token, "rome", None, None).await;
    }
    // The block the bridge stats start from (config start_block 100).
    seed_block(pool, CHAIN, 5, 0, 150, 1_699_999_999, 0).await;
}

/// The current mapping of an origin token and its form row.
async fn seed_token(
    pool: &sqlx::PgPool,
    origin_network: i64,
    origin: &str,
    rome_token: &str,
    kind: &str,
    symbol: Option<(&str, i32)>,
    wrapper: Option<&str>,
) {
    sqlx::query(
        "INSERT INTO rome_via.solgate_tokens
             (chain_id, origin_network, origin_address, rome_token, kind, set_slot, symbol, decimals, wrapper)
         VALUES ($1, $2, $3, $4, $5, 1, $6, $7, $8)",
    )
    .bind(CHAIN)
    .bind(origin_network)
    .bind(origin)
    .bind(rome_token)
    .bind(kind)
    .bind(symbol.map(|s| s.0))
    .bind(symbol.map(|s| s.1))
    .bind(wrapper)
    .execute(pool)
    .await
    .unwrap();
    seed_form(pool, origin_network, origin, rome_token, kind, None).await;
}

async fn seed_form(
    pool: &sqlx::PgPool,
    origin_network: i64,
    origin: &str,
    rome_token: &str,
    kind: &str,
    removed_slot: Option<i64>,
) {
    sqlx::query(
        "INSERT INTO rome_via.solgate_token_forms
             (chain_id, rome_token, origin_network, origin_address, kind, first_slot, removed_slot)
         VALUES ($1, $2, $3, $4, $5, 1, $6)",
    )
    .bind(CHAIN)
    .bind(rome_token)
    .bind(origin_network)
    .bind(origin)
    .bind(kind)
    .bind(removed_slot)
    .execute(pool)
    .await
    .unwrap();
}

async fn seed_held(pool: &sqlx::PgPool, token: &str, raw: &str, kind: &str, read_at: &str) {
    sqlx::query(
        "INSERT INTO rome_via.solgate_held (chain_id, rome_token, held_raw, held_kind, read_at)
         VALUES ($1, $2, $3::numeric, $4, $5::timestamptz)",
    )
    .bind(CHAIN)
    .bind(token)
    .bind(raw)
    .bind(kind)
    .bind(read_at)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn bridge_aggregates_are_correct_on_seeded_transfers() {
    let Some(db) = TestDb::new("bridge").await else {
        return;
    };
    seed_bridge(&db.pool).await;
    let s = bridge_stats(&db.pool, CHAIN, &sg()).await.unwrap();

    assert_eq!(s.name, "Solgate", "the default product name");
    assert_eq!(s.url.as_deref(), Some("https://bridge.example"));
    assert_eq!(s.bridge, BRIDGE);
    assert_eq!(s.network_id, 74);
    assert_eq!(s.since.block, 100);
    assert_eq!(s.since.ts.as_deref(), Some("2023-11-14T22:13:19Z"));

    assert_eq!((s.totals.out, s.totals.in_), (3, 2));
    assert_eq!(
        s.totals.distinct_addresses, 3,
        "USER_1, USER_2, USER_3; the relayer-sent transfer has no user"
    );
    assert_eq!(s.totals.connected_chains, 2);

    assert_eq!(s.assets.len(), 3);
    let a = &s.assets[0];
    assert_eq!(a.token.as_deref(), Some(TOKEN_A));
    assert_eq!((a.symbol.as_str(), a.decimals), ("USDC", Some(6)));
    assert_eq!((a.out.count, a.out.amount.as_deref()), (2, Some("3000000")));
    assert_eq!((a.in_.count, a.in_.amount.as_deref()), (1, Some("500000")));
    let held = a.held.as_ref().unwrap();
    assert_eq!((held.amount.as_str(), held.kind.as_str()), ("7777", "held"));
    assert_eq!(held.read_at, "2026-11-14T10:00:00Z");

    let b = &s.assets[1];
    assert_eq!(b.token.as_deref(), Some(TOKEN_B));
    assert_eq!(
        (b.out.count, b.out.amount.as_deref()),
        (1, Some("500000000000000000"))
    );
    assert_eq!((b.in_.count, b.in_.amount.as_deref()), (0, Some("0")));
    assert_eq!(
        b.held.as_ref().unwrap().kind,
        "wrapped",
        "wrapped_supply is named wrapped"
    );

    let other = &s.assets[2];
    assert!(other.token.is_none() && other.decimals.is_none() && other.held.is_none());
    assert_eq!(other.symbol, "Other tokens");
    assert_eq!((other.out.count, other.in_.count), (0, 1));
    assert!(
        other.out.amount.is_none() && other.in_.amount.is_none(),
        "no common unit for unmapped tokens"
    );

    assert_eq!(s.chains.len(), 2);
    assert_eq!(
        (s.chains[0].network_id, s.chains[0].name.as_str()),
        (0, "Ethereum")
    );
    assert_eq!((s.chains[0].out, s.chains[0].in_), (2, 1));
    assert_eq!(
        (s.chains[1].network_id, s.chains[1].name.as_str()),
        (1, "Network 1")
    );
    assert_eq!((s.chains[1].out, s.chains[1].in_), (1, 1));

    assert_eq!(s.recent.len(), 5);
    assert_eq!(s.recent[0].direction, "in");
    assert_eq!(s.recent[0].amount, "42");
    assert!(s.recent[0].token.is_none() && s.recent[0].symbol.is_none());
    assert_eq!(s.recent[0].rome_address.as_deref(), Some(USER_3));
    assert_eq!(s.recent[2].direction, "out");
    assert!(
        s.recent[2].rome_address.is_none(),
        "the relayer-sent transfer shows no user"
    );
    assert_eq!(s.recent[3].symbol.as_deref(), Some("USDC"));
    assert_eq!(
        s.recent[0].block_ts.as_deref(),
        Some("2023-11-14T22:13:34Z")
    );
    assert!(s.recent[0].tx_hash.starts_with("0x"));

    // The JSON names are the ones the UI client reads, with `in` as a plain key.
    let v = serde_json::to_value(&s).unwrap();
    assert_eq!(v["totals"]["in"], 2);
    assert_eq!(v["assets"][0]["in"]["count"], 1);
    assert_eq!(v["chains"][0]["in"], 1);
    assert_eq!(v["totals"]["distinctAddresses"], 3);
    assert!(v["assets"][0]["held"]["readAt"].is_string());
}

const DAI_ORIGIN: &str = "0x00000000000000000000000000000000000000d1";
const DAI_F1: &str = "0x00000000000000000000000000000000000000f1";
const DAI_F2: &str = "0x00000000000000000000000000000000000000f2";
const DAI_F3: &str = "0x00000000000000000000000000000000000000f3";
const DAI_WRAPPER: &str = "0x00000000000000000000000000000000000000f4";
const GONE_1: &str = "0x00000000000000000000000000000000000000e1";
const GONE_2: &str = "0x00000000000000000000000000000000000000e2";

async fn seed_dai_transfer(
    pool: &sqlx::PgPool,
    direction: &str,
    reference: &str,
    slot: i64,
    form: Option<&str>,
    amount: &str,
) {
    sqlx::query(
        "INSERT INTO rome_via.solgate_transfers
             (chain_id, direction, ref, slot_number, tx_hash, log_index, network_id,
              origin_network, origin_address, rome_token, rome_address, amount, block_ts)
         VALUES ($1, $2, $3::numeric, $4, $5, 0, 1, 1, $6, $7, $8, $9::numeric, $10)",
    )
    .bind(CHAIN)
    .bind(direction)
    .bind(reference)
    .bind(slot)
    .bind(format!("0x{slot:064x}"))
    .bind(DAI_ORIGIN)
    .bind(form)
    .bind(USER_1)
    .bind(amount)
    .bind(1_700_000_000 + slot)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn an_origin_token_across_re_pointed_forms_is_one_asset() {
    let Some(db) = TestDb::new("bridge_forms").await else {
        return;
    };
    let pool = &db.pool;
    // The wrapper users hold has the metadata the adapter lacks.
    sqlx::query(
        "INSERT INTO rome_via.token_metadata (chain_id, address, symbol, decimals, kind) VALUES ($1,$2,'WDAI',9,'ERC-20')",
    )
    .bind(CHAIN)
    .bind(DAI_WRAPPER)
    .execute(pool)
    .await
    .unwrap();
    // DAI: three forms, F3 current (an adapter whose wrapper is DAI_WRAPPER), F2 removed.
    seed_form(pool, 1, DAI_ORIGIN, DAI_F1, "sovereign", None).await;
    seed_form(pool, 1, DAI_ORIGIN, DAI_F2, "sovereign", Some(500)).await;
    seed_token(
        pool,
        1,
        DAI_ORIGIN,
        DAI_F3,
        "sovereign",
        Some(("DAI", 18)),
        Some(DAI_WRAPPER),
    )
    .await;
    // The first claim was stored before its mapping (rome_token NULL), then the form changed.
    seed_dai_transfer(pool, "in", "1", 20, None, "10000000000000000000").await;
    seed_dai_transfer(pool, "in", "2", 21, Some(DAI_F1), "20000000000000000000").await;
    seed_dai_transfer(pool, "in", "3", 22, Some(DAI_F3), "5000000000000000000").await;
    seed_dai_transfer(pool, "out", "1", 23, Some(DAI_F2), "4000000000000000000").await;
    seed_held(
        pool,
        DAI_F1,
        "20000000000000000000",
        "wrapped_supply",
        "2026-11-14T10:00:00Z",
    )
    .await;
    seed_held(
        pool,
        DAI_F2,
        "999",
        "wrapped_supply",
        "2026-11-14T10:00:00Z",
    )
    .await;
    seed_held(
        pool,
        DAI_F3,
        "5000000000000000000",
        "wrapped_supply",
        "2026-11-14T10:05:00Z",
    )
    .await;
    // Two origins the bridge never mapped: one "Other tokens" group.
    seed_transfer(pool, "in", "200", 30, 1, None, Some(USER_3), "42").await;
    sqlx::query(
        "INSERT INTO rome_via.solgate_transfers
             (chain_id, direction, ref, slot_number, tx_hash, log_index, network_id,
              origin_network, origin_address, rome_token, rome_address, amount, block_ts)
         VALUES ($1, 'out', 201, 31, '0x31', 0, 0, 0, $2, NULL, $3, 7, 1), ($1, 'out', 202, 32, '0x32', 0, 0, 0, $4, NULL, $3, 8, 1)",
    )
    .bind(CHAIN)
    .bind(GONE_1)
    .bind(USER_3)
    .bind(GONE_2)
    .execute(pool)
    .await
    .unwrap();

    let s = bridge_stats(pool, CHAIN, &sg()).await.unwrap();
    assert_eq!(
        s.assets.len(),
        2,
        "DAI once, plus Other tokens: {:?}",
        s.assets.iter().map(|a| &a.symbol).collect::<Vec<_>>()
    );
    let dai = &s.assets[0];
    assert_eq!(
        dai.token.as_deref(),
        Some(DAI_WRAPPER),
        "the wrapper users hold, not an adapter"
    );
    assert_eq!((dai.symbol.as_str(), dai.decimals), ("DAI", Some(18)));
    assert_eq!(
        (dai.in_.count, dai.in_.amount.as_deref()),
        (3, Some("35000000000000000000"))
    );
    assert_eq!(
        (dai.out.count, dai.out.amount.as_deref()),
        (1, Some("4000000000000000000"))
    );
    let held = dai.held.as_ref().unwrap();
    assert_eq!(
        held.amount, "25000000000000000000",
        "F1 + F3; the removed F2 is not read"
    );
    assert_eq!(held.read_at, "2026-11-14T10:00:00Z", "the oldest read");

    let other = &s.assets[1];
    assert_eq!(other.symbol, "Other tokens");
    assert_eq!(
        (other.in_.count, other.out.count),
        (1, 2),
        "every unmapped origin counts here"
    );
    assert!(other.held.is_none());

    let newest_dai = s
        .recent
        .iter()
        .find(|t| t.amount == "5000000000000000000")
        .unwrap();
    assert_eq!(newest_dai.token.as_deref(), Some(DAI_WRAPPER));
    assert_eq!(newest_dai.symbol.as_deref(), Some("DAI"));
    let first_claim = s
        .recent
        .iter()
        .find(|t| t.amount == "10000000000000000000")
        .unwrap();
    assert_eq!(
        first_claim.symbol.as_deref(),
        Some("DAI"),
        "a transfer stored with no token still shows its asset"
    );
}

#[tokio::test]
async fn an_empty_bridge_is_zeros_not_an_error() {
    let Some(db) = TestDb::new("bridge_empty").await else {
        return;
    };
    let s = bridge_stats(&db.pool, CHAIN, &sg()).await.unwrap();
    assert_eq!(
        (
            s.totals.out,
            s.totals.in_,
            s.totals.distinct_addresses,
            s.totals.connected_chains
        ),
        (0, 0, 0, 0)
    );
    assert!(s.assets.is_empty() && s.chains.is_empty() && s.recent.is_empty());
    assert!(s.since.ts.is_none());
}

#[tokio::test]
async fn the_bridge_endpoint_and_the_app_tab_follow_their_switch_and_config() {
    let Some(db) = TestDb::new("bridge_h").await else {
        return;
    };
    seed_bridge(&db.pool).await;

    let off = state(db.pool.clone(), CHAIN).with_apps(None, Some(sg()));
    assert_eq!(
        bridge(State(off)).await.into_response().status().as_u16(),
        404
    );

    let on = state(db.pool.clone(), CHAIN)
        .with_features(Features {
            solgate_stats: true,
            ..Features::default()
        })
        .with_apps(None, Some(sg()));
    let resp = bridge(State(on.clone())).await.into_response();
    assert_eq!(resp.status().as_u16(), 200);
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(v["networkId"], 74);
    assert_eq!(v["totals"]["out"], 3);

    let resp = list_apps(State(on)).await.into_response();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        v,
        serde_json::json!({"apps": [{"key": "bridge", "title": "Bridge", "name": "Solgate", "url": "https://bridge.example"}]})
    );

    // On, but no [solgate] table: 404 and no tab.
    let no_table = state(db.pool.clone(), CHAIN).with_features(Features {
        solgate_stats: true,
        ..Features::default()
    });
    assert_eq!(
        bridge(State(no_table))
            .await
            .into_response()
            .status()
            .as_u16(),
        404
    );
}

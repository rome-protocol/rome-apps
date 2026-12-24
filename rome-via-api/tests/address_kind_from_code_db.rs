// Integration test for the `address_kind_from_code` switch.
//
// A contract nobody has called has no `address_stats` row, so the API used to
// report it as a wallet (kind "eoa") even though `contract_labels.has_code` is
// true. With the switch on, confirmed code makes it a contract on every
// endpoint that reports a kind or `isContract`: GET /addresses/:address,
// GET /addresses (rows and the `kind=` filter) and the `contracts` count in
// GET /stats/overview. With the switch off, nothing changes.
//
// Requires HERCULES_TEST_DATABASE_URL pointing at a throwaway/dev Postgres,
// like the other *_db.rs tests. Skips cleanly when unset.

use axum::extract::{Path, Query, State};
use rome_via_api::api::address_kind::AddressKind;
use rome_via_api::api::addresses::{get_address, list_addresses, PaginationQuery as AddrQuery};
use rome_via_api::api::stats::{overview_compute, overview_compute_with};
use rome_via_api::state::AppState;
use sqlx::postgres::PgPoolOptions;
use std::collections::HashMap;
use std::sync::Arc;

const THROWAWAY_CHAIN_ID: i64 = 990021;

// Named contract nobody has called: label row with code, no address_stats row.
const NO_STATS: &str = "0xd6e0b13ea70aea0d44db083544f01d8b7693a759";
// Contract with an address_stats row that still says is_contract = false.
const STATS_FALSE: &str = "0x0000000000000000000000000000000000d002";
// Plain wallet: stats row, no label row.
const WALLET: &str = "0x0000000000000000000000000000000000d003";
// Label row that was probed and has no code: not a contract.
const NO_CODE: &str = "0x0000000000000000000000000000000000d004";
// A Rome precompile that has a label row with code: kind must not change.
const PRECOMPILE: &str = "0xff00000000000000000000000000000000000007";

fn test_db_url() -> Option<String> {
    std::env::var("HERCULES_TEST_DATABASE_URL").ok()
}

async fn setup_schema(pool: &sqlx::PgPool) {
    let mut sync_migrator = sqlx::migrate!("../rome-via-sync/migrations");
    sync_migrator.set_ignore_missing(true);
    sync_migrator.run(pool).await.expect("rome-via-sync migrations");

    let mut enrich_migrator = sqlx::migrate!("../rome-via-enrich/migrations");
    enrich_migrator.set_ignore_missing(true);
    enrich_migrator.run(pool).await.expect("rome-via-enrich migrations");
}

fn app_state(pool: sqlx::PgPool, from_code: bool) -> AppState {
    AppState::new(
        pool,
        THROWAWAY_CHAIN_ID,
        vec![0u8; 32],
        "http://127.0.0.1:1".to_string(),
        None,
        Arc::new(HashMap::new()),
        Arc::new(HashMap::new()),
    )
    .with_address_kind_from_code(from_code)
}

async fn cleanup(pool: &sqlx::PgPool) {
    for sql in [
        "DELETE FROM rome_via.contract_labels WHERE chain_id=$1",
        "DELETE FROM rome_via.address_stats WHERE chain_id=$1",
    ] {
        sqlx::query(sql)
            .bind(THROWAWAY_CHAIN_ID)
            .execute(pool)
            .await
            .expect("cleanup");
    }
}

async fn seed(pool: &sqlx::PgPool) {
    for (addr, is_contract) in [
        (STATS_FALSE, false),
        (WALLET, false),
        (NO_CODE, false),
        (PRECOMPILE, false),
    ] {
        sqlx::query(
            "INSERT INTO rome_via.address_stats (chain_id, address, tx_count, is_contract)
             VALUES ($1, $2, 1, $3)
             ON CONFLICT (chain_id, address) DO UPDATE SET is_contract = EXCLUDED.is_contract",
        )
        .bind(THROWAWAY_CHAIN_ID)
        .bind(addr)
        .bind(is_contract)
        .execute(pool)
        .await
        .expect("seed address_stats");
    }
    for (addr, has_code) in [
        (NO_STATS, true),
        (STATS_FALSE, true),
        (NO_CODE, false),
        (PRECOMPILE, true),
    ] {
        sqlx::query(
            "INSERT INTO rome_via.contract_labels (chain_id, address, display_label, has_code)
             VALUES ($1, $2, 'Test', $3)
             ON CONFLICT (chain_id, address) DO UPDATE SET has_code = EXCLUDED.has_code",
        )
        .bind(THROWAWAY_CHAIN_ID)
        .bind(addr)
        .bind(has_code)
        .execute(pool)
        .await
        .expect("seed contract_labels");
    }
}

async fn kind_of(state: &AppState, addr: &str) -> (AddressKind, bool) {
    let d = get_address(State(state.clone()), Path(addr.to_string()))
        .await
        .unwrap_or_else(|e| panic!("get_address {addr}: {e:?}"));
    (d.kind, d.is_contract)
}

async fn listed(state: &AppState, kind: &str) -> Vec<String> {
    let page = list_addresses(
        State(state.clone()),
        Query(AddrQuery {
            cursor: None,
            limit: Some(100),
            kind: Some(kind.to_string()),
            q: None,
        }),
    )
    .await
    .unwrap_or_else(|e| panic!("list_addresses kind={kind}: {e:?}"));
    page.items.iter().map(|a| a.address.clone()).collect()
}

#[tokio::test]
async fn switch_off_is_todays_behaviour_everywhere() {
    let Some(url) = test_db_url() else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let pool = PgPoolOptions::new().max_connections(4).connect(&url).await.expect("connect");
    setup_schema(&pool).await;
    cleanup(&pool).await;
    seed(&pool).await;
    let state = app_state(pool.clone(), false);

    // Detail: every address without an is_contract stats row is a wallet.
    assert_eq!(kind_of(&state, NO_STATS).await, (AddressKind::Eoa, false));
    assert_eq!(kind_of(&state, STATS_FALSE).await, (AddressKind::Eoa, false));
    assert_eq!(kind_of(&state, WALLET).await, (AddressKind::Eoa, false));
    assert_eq!(kind_of(&state, PRECOMPILE).await, (AddressKind::PrecompileRome, false));

    // List: nothing is a contract, the three stats rows are all EOAs.
    assert!(listed(&state, "contract").await.is_empty());
    let eoas = listed(&state, "eoa").await;
    for a in [STATS_FALSE, WALLET, NO_CODE] {
        assert!(eoas.iter().any(|x| x == a), "{a} should list as eoa");
    }

    // Tile: no contracts. The unchanged entry point agrees with the switch-off one.
    let stats = overview_compute(&pool, THROWAWAY_CHAIN_ID).await.expect("stats");
    assert_eq!(stats["addressTypeCounts"]["contracts"].as_i64(), Some(0));
    let stats_off = overview_compute_with(&pool, THROWAWAY_CHAIN_ID, false).await.expect("stats");
    assert_eq!(stats_off["addressTypeCounts"], stats["addressTypeCounts"]);

    cleanup(&pool).await;
}

#[tokio::test]
async fn switch_on_confirmed_code_is_a_contract_everywhere() {
    let Some(url) = test_db_url() else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let pool = PgPoolOptions::new().max_connections(4).connect(&url).await.expect("connect");
    setup_schema(&pool).await;
    cleanup(&pool).await;
    seed(&pool).await;
    let state = app_state(pool.clone(), true);

    // Detail: confirmed code is a contract, with or without a stats row.
    assert_eq!(kind_of(&state, NO_STATS).await, (AddressKind::Contract, true));
    assert_eq!(kind_of(&state, STATS_FALSE).await, (AddressKind::Contract, true));
    // Wallet and probed-no-code stay wallets.
    assert_eq!(kind_of(&state, WALLET).await, (AddressKind::Eoa, false));
    assert_eq!(kind_of(&state, NO_CODE).await, (AddressKind::Eoa, false));
    // A precompile keeps its kind and its isContract even though a label row
    // says it has code.
    assert_eq!(kind_of(&state, PRECOMPILE).await, (AddressKind::PrecompileRome, false));

    // List rows and the kind= filter follow the same rule. (NO_STATS has no
    // address_stats row, so it is not a row of this list at all.)
    let contracts = listed(&state, "contract").await;
    assert_eq!(contracts, vec![STATS_FALSE.to_string()]);
    let eoas = listed(&state, "eoa").await;
    assert!(!eoas.iter().any(|x| x == STATS_FALSE));
    for a in [WALLET, NO_CODE, PRECOMPILE] {
        assert!(eoas.iter().any(|x| x == a), "{a} should list as eoa");
    }

    // The tile matches the filtered list, as it does with the switch off.
    let stats = overview_compute_with(&pool, THROWAWAY_CHAIN_ID, true).await.expect("stats");
    let tile = &stats["addressTypeCounts"];
    assert_eq!(tile["contracts"].as_i64(), Some(contracts.len() as i64));
    assert_eq!(tile["eoas"].as_i64(), Some(eoas.len() as i64));

    cleanup(&pool).await;
}

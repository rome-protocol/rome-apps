// Integration test for the `arena_app_names` and `proxy_name_resolution` switches:
// the API returns the stored Arena app name and proxy implementation only with the
// switch on, and nothing new with both off.
//
// Requires HERCULES_TEST_DATABASE_URL (throwaway/dev Postgres); skips cleanly when unset.

use axum::extract::{Path, Query, State};
use rome_via_api::api::addresses::{get_address, list_addresses, PaginationQuery as AddrQuery};
use rome_via_api::api::names::{address_names, app_names};
use rome_via_api::state::AppState;
use sqlx::postgres::PgPoolOptions;
use std::collections::HashMap;
use std::sync::Arc;

const CHAIN: i64 = 990045;
const APP: &str = "0x000000000000000000000000000000000000d001";
const PROXY: &str = "0x000000000000000000000000000000000000d002";
const PLAIN: &str = "0x000000000000000000000000000000000000d003";
const IMPL: &str = "0x56cc14735053405d202b8f9b2ff321cdd4119e14";

async fn pool() -> Option<sqlx::PgPool> {
    let url = std::env::var("HERCULES_TEST_DATABASE_URL").ok()?;
    let pool = PgPoolOptions::new().max_connections(4).connect(&url).await.expect("connect");
    let mut sync = sqlx::migrate!("../rome-via-sync/migrations");
    sync.set_ignore_missing(true);
    sync.run(&pool).await.expect("sync migrations");
    let mut enrich = sqlx::migrate!("../rome-via-enrich/migrations");
    enrich.set_ignore_missing(true);
    enrich.run(&pool).await.expect("enrich migrations");
    for sql in [
        "DELETE FROM rome_via.contract_labels WHERE chain_id=$1",
        "DELETE FROM rome_via.address_stats WHERE chain_id=$1",
    ] {
        sqlx::query(sql).bind(CHAIN).execute(&pool).await.unwrap();
    }
    for a in [APP, PROXY, PLAIN] {
        sqlx::query("INSERT INTO rome_via.address_stats (chain_id, address, tx_count, is_contract) VALUES ($1,$2,1,true)")
            .bind(CHAIN).bind(a).execute(&pool).await.unwrap();
    }
    sqlx::query("INSERT INTO rome_via.contract_labels (chain_id, address, display_label, app_name) VALUES ($1,$2,'LenderV2','Lender')")
        .bind(CHAIN).bind(APP).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO rome_via.contract_labels (chain_id, address, display_label, provenance, proxy_impl) VALUES ($1,$2,'LenderV2 (proxy)','proxy',$3)")
        .bind(CHAIN).bind(PROXY).bind(IMPL).execute(&pool).await.unwrap();
    Some(pool)
}

fn state(pool: sqlx::PgPool, arena: bool, proxy: bool) -> AppState {
    AppState::new(
        pool,
        CHAIN,
        vec![0u8; 32],
        "http://127.0.0.1:1".to_string(),
        None,
        Arc::new(HashMap::new()),
        Arc::new(HashMap::new()),
    )
    .with_arena_app_names(arena)
    .with_proxy_name_resolution(proxy)
}

#[tokio::test]
async fn switches_off_return_no_new_field() {
    let Some(pool) = pool().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let s = state(pool, false, false);
    assert!(app_names(&s, &[APP.to_string()]).await.is_empty());
    assert_eq!(address_names(&s, APP).await, (None, None));
    let d = get_address(State(s.clone()), Path(APP.to_string())).await.unwrap().0;
    let json = serde_json::to_value(&d).unwrap();
    assert!(json.get("appName").is_none() && json.get("proxyImpl").is_none(), "{json}");
    let page = list_addresses(State(s), Query(AddrQuery { cursor: None, limit: Some(100), kind: None, q: None }))
        .await
        .unwrap();
    let json = serde_json::to_value(&page.items).unwrap();
    assert!(!json.to_string().contains("appName"), "{json}");
}

#[tokio::test]
async fn arena_switch_returns_the_app_name_but_not_the_proxy_implementation() {
    let Some(pool) = pool().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let s = state(pool, true, false);
    let names = app_names(&s, &[APP.to_string(), PLAIN.to_string()]).await;
    assert_eq!(names.get(APP).map(String::as_str), Some("Lender"));
    assert!(!names.contains_key(PLAIN));
    let d = get_address(State(s.clone()), Path(APP.to_string())).await.unwrap().0;
    assert_eq!(d.app_name.as_deref(), Some("Lender"));
    assert_eq!(d.proxy_impl, None);
    assert_eq!(d.label.as_deref(), Some("LenderV2"), "the label is unchanged");
    let page = list_addresses(State(s), Query(AddrQuery { cursor: None, limit: Some(100), kind: None, q: None }))
        .await
        .unwrap();
    let by = |a: &str| page.items.iter().find(|i| i.address == a).unwrap().app_name.clone();
    assert_eq!(by(APP).as_deref(), Some("Lender"));
    assert_eq!(by(PLAIN), None);
}

#[tokio::test]
async fn proxy_switch_returns_the_implementation_but_not_the_app_name() {
    let Some(pool) = pool().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let s = state(pool, false, true);
    let d = get_address(State(s.clone()), Path(PROXY.to_string())).await.unwrap().0;
    assert_eq!(d.proxy_impl.as_deref(), Some(IMPL));
    assert_eq!(d.app_name, None);
    assert_eq!(d.label.as_deref(), Some("LenderV2 (proxy)"));
    let plain = get_address(State(s), Path(PLAIN.to_string())).await.unwrap().0;
    assert_eq!((plain.proxy_impl, plain.app_name), (None, None));
}

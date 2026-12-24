// Database side of the three Via naming rules: the proxy worker's candidate query
// and rank-guarded write, the Arena name writer (set, clear, partial read) and the
// token-first heal of already-verified rows.
//
// Requires HERCULES_TEST_DATABASE_URL pointing at a throwaway/dev Postgres, like
// `verified_labels_db.rs`; skips cleanly when unset. Each test owns its chain_id.

use std::collections::BTreeMap;

use rome_via_enrich::workers::arena_apps::{apply, Gallery};
use rome_via_enrich::workers::proxy_names::{proxy_candidates_sql, stamp_proxy_checked, upsert_proxy};
use rome_via_enrich::workers::verified_labels::{heal_token_first, verified_candidates_sql};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;

async fn connect() -> Option<PgPool> {
    let url = std::env::var("HERCULES_TEST_DATABASE_URL").ok()?;
    let pool = PgPoolOptions::new().connect(&url).await.expect("connect");
    let mut sync = sqlx::migrate!("../rome-via-sync/migrations");
    sync.set_ignore_missing(true);
    sync.run(&pool).await.expect("sync migrations");
    let mut enrich = sqlx::migrate!("../rome-via-enrich/migrations");
    enrich.set_ignore_missing(true);
    enrich.run(&pool).await.expect("enrich migrations");
    Some(pool)
}

async fn cleanup(pool: &PgPool, chain_id: i64) {
    sqlx::query("DELETE FROM rome_via.contract_labels WHERE chain_id = $1")
        .bind(chain_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("DELETE FROM rome_via.address_stats WHERE chain_id = $1")
        .bind(chain_id)
        .execute(pool)
        .await
        .unwrap();
}

#[allow(clippy::too_many_arguments)]
async fn seed(
    pool: &PgPool,
    chain_id: i64,
    addr: &str,
    label: Option<&str>,
    provenance: &str,
    has_code: bool,
    raw_name: Option<&str>,
    raw_symbol: Option<&str>,
    proxy_checked: Option<&str>,
) {
    let checked = proxy_checked.unwrap_or("NULL");
    let sql = format!(
        "INSERT INTO rome_via.contract_labels
            (chain_id, address, display_label, provenance, has_code, raw_name, raw_symbol, proxy_checked_at, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, {checked}, NOW())
         ON CONFLICT (chain_id, address) DO UPDATE
           SET display_label = EXCLUDED.display_label, provenance = EXCLUDED.provenance,
               has_code = EXCLUDED.has_code, raw_name = EXCLUDED.raw_name,
               raw_symbol = EXCLUDED.raw_symbol, proxy_checked_at = {checked}"
    );
    sqlx::query(&sql)
        .bind(chain_id)
        .bind(addr)
        .bind(label)
        .bind(provenance)
        .bind(has_code)
        .bind(raw_name)
        .bind(raw_symbol)
        .execute(pool)
        .await
        .expect("seed");
}

#[derive(Debug, PartialEq)]
struct Row {
    label: Option<String>,
    detail: Option<String>,
    provenance: String,
    app_name: Option<String>,
    proxy_impl: Option<String>,
    stamped: bool,
}

async fn row(pool: &PgPool, chain_id: i64, addr: &str) -> Option<Row> {
    let r: Option<(Option<String>, Option<String>, String, Option<String>, Option<String>, bool)> =
        sqlx::query_as(
            "SELECT display_label, display_label_detail, provenance, app_name, proxy_impl,
                    proxy_checked_at IS NOT NULL
               FROM rome_via.contract_labels WHERE chain_id = $1 AND address = $2",
        )
        .bind(chain_id)
        .bind(addr)
        .fetch_optional(pool)
        .await
        .unwrap();
    r.map(|(label, detail, provenance, app_name, proxy_impl, stamped)| Row {
        label,
        detail,
        provenance,
        app_name,
        proxy_impl,
        stamped,
    })
}

async fn set_proxy_impl(pool: &PgPool, chain_id: i64, addr: &str, implementation: &str) {
    sqlx::query("UPDATE rome_via.contract_labels SET proxy_impl = $3 WHERE chain_id = $1 AND address = $2")
        .bind(chain_id)
        .bind(addr)
        .bind(implementation)
        .execute(pool)
        .await
        .unwrap();
}

async fn set_tx_count(pool: &PgPool, chain_id: i64, addr: &str, tx_count: i64) {
    sqlx::query(
        "INSERT INTO rome_via.address_stats (chain_id, address, tx_count) VALUES ($1, $2, $3)
         ON CONFLICT (chain_id, address) DO UPDATE SET tx_count = EXCLUDED.tx_count",
    )
    .bind(chain_id)
    .bind(addr)
    .bind(tx_count)
    .execute(pool)
    .await
    .unwrap();
}

/// The candidates in the order the worker reads them.
async fn proxy_candidates_ordered(pool: &PgPool, chain_id: i64, limit: i64) -> Vec<String> {
    let v: Vec<(String,)> = sqlx::query_as(proxy_candidates_sql())
        .bind(chain_id)
        .bind(24i64 * 3600)
        .bind(limit)
        .fetch_all(pool)
        .await
        .unwrap();
    v.into_iter().map(|r| r.0).collect()
}

async fn proxy_candidates(pool: &PgPool, chain_id: i64) -> Vec<String> {
    let mut v: Vec<(String,)> = sqlx::query_as(proxy_candidates_sql())
        .bind(chain_id)
        .bind(24i64 * 3600)
        .bind(50i64)
        .fetch_all(pool)
        .await
        .unwrap();
    v.sort();
    v.into_iter().map(|r| r.0).collect()
}

const A1: &str = "0x0000000000000000000000000000000000000a01";
const A2: &str = "0x0000000000000000000000000000000000000a02";
const A3: &str = "0x0000000000000000000000000000000000000a03";
const A4: &str = "0x0000000000000000000000000000000000000a04";
const A5: &str = "0x0000000000000000000000000000000000000a05";
const A6: &str = "0x0000000000000000000000000000000000000a06";
const A7: &str = "0x0000000000000000000000000000000000000a07";
const A8: &str = "0x0000000000000000000000000000000000000a08";
const IMPL: &str = "0x56cc14735053405d202b8f9b2ff321cdd4119e14";

#[tokio::test]
async fn proxy_candidates_are_the_unnamed_contracts_not_read_in_a_day() {
    let Some(pool) = connect().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let c = 990040;
    cleanup(&pool, c).await;
    seed(&pool, c, A1, None, "onchain", true, Some(""), None, None).await; // unnamed: yes
    seed(&pool, c, A2, Some("ETH / USD"), "onchain", true, Some(""), None, None).await; // on-chain label: no
    seed(&pool, c, A3, Some("TransparentUpgradeableProxy"), "verified", true, Some(""), None, None).await; // proxy's own verified name: yes
    seed(&pool, c, A4, Some("SPL_ERC20_cached"), "verified", true, Some("Rome Wrapped USDC"), Some("wUSDC"), None).await; // a token: no
    seed(&pool, c, A5, Some("Registry Name"), "registry", true, None, None, None).await; // registry: no
    seed(&pool, c, A6, None, "onchain", true, Some(""), None, Some("NOW() - INTERVAL '1 hour'")).await; // read an hour ago: no
    seed(&pool, c, A7, None, "onchain", true, Some(""), None, Some("NOW() - INTERVAL '10 days'")).await; // read long ago, a proxy: yes
    set_proxy_impl(&pool, c, A7, IMPL).await;
    seed(&pool, c, A8, None, "onchain", false, Some(""), None, None).await; // EOA: no
    assert_eq!(proxy_candidates(&pool, c).await, vec![A1, A3, A7]);
    cleanup(&pool, c).await;
}

#[tokio::test]
async fn proxy_label_is_written_through_the_rank_guard_and_the_verified_worker_leaves_it() {
    let Some(pool) = connect().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let c = 990041;
    cleanup(&pool, c).await;
    seed(&pool, c, A1, None, "onchain", true, Some(""), None, None).await;
    seed(&pool, c, A3, Some("TransparentUpgradeableProxy"), "verified", true, Some(""), None, None).await;
    seed(&pool, c, A5, Some("Registry Name"), "registry", true, None, None, None).await;

    upsert_proxy(&pool, c, A1, "LenderV2 (proxy)", IMPL).await;
    upsert_proxy(&pool, c, A3, "LenderV2 (proxy)", IMPL).await;
    upsert_proxy(&pool, c, A5, "LenderV2 (proxy)", IMPL).await;

    let r1 = row(&pool, c, A1).await.unwrap();
    assert_eq!(r1.label.as_deref(), Some("LenderV2 (proxy)"));
    assert_eq!((r1.provenance.as_str(), r1.proxy_impl.as_deref(), r1.stamped), ("proxy", Some(IMPL), true));
    // A verified proxy-contract name gives way to the implementation's (same rank).
    assert_eq!(row(&pool, c, A3).await.unwrap().label.as_deref(), Some("LenderV2 (proxy)"));
    // A registry label is never touched; the refused write only stamps the read.
    let r5 = row(&pool, c, A5).await.unwrap();
    assert_eq!((r5.label.as_deref(), r5.provenance.as_str(), r5.stamped), (Some("Registry Name"), "registry", true));

    // The verified worker never selects a proxy row again (it would put the generic name back).
    let verified: Vec<(String,)> = sqlx::query_as(verified_candidates_sql())
        .bind(c)
        .bind(0i64)
        .bind(50i64)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(verified.is_empty(), "{verified:?}");
    // And the proxy worker re-reads only after the day: stamped rows leave the candidates.
    assert!(proxy_candidates(&pool, c).await.is_empty());
    cleanup(&pool, c).await;
}

#[tokio::test]
async fn an_implementation_without_a_name_is_stamped_with_its_address_and_keeps_the_label() {
    let Some(pool) = connect().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let c = 990042;
    cleanup(&pool, c).await;
    seed(&pool, c, A1, None, "onchain", true, Some(""), None, None).await;
    stamp_proxy_checked(&pool, c, A1, Some(IMPL)).await;
    let r = row(&pool, c, A1).await.unwrap();
    assert_eq!((r.label, r.provenance.as_str(), r.proxy_impl.as_deref(), r.stamped), (None, "onchain", Some(IMPL), true));
    // Not a proxy: the address is cleared.
    stamp_proxy_checked(&pool, c, A1, None).await;
    assert_eq!(row(&pool, c, A1).await.unwrap().proxy_impl, None);
    cleanup(&pool, c).await;
}

fn gallery(pairs: &[(&str, &str)], complete: bool) -> Gallery {
    Gallery {
        names: pairs.iter().map(|(a, n)| (a.to_string(), n.to_string())).collect::<BTreeMap<_, _>>(),
        complete,
    }
}

#[tokio::test]
async fn arena_names_are_set_cleared_only_after_a_complete_read_and_touch_no_label() {
    let Some(pool) = connect().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let c = 990043;
    cleanup(&pool, c).await;
    seed(&pool, c, A1, Some("LenderV2"), "verified", true, Some(""), None, None).await;

    // Names an existing row and an address Via has no row for yet.
    let (set, cleared) = apply(&pool, c, &gallery(&[(A1, "Lender"), (A2, "Ticketing")], true)).await.unwrap();
    assert_eq!((set, cleared), (2, 0));
    let r1 = row(&pool, c, A1).await.unwrap();
    assert_eq!((r1.app_name.as_deref(), r1.label.as_deref(), r1.provenance.as_str()), (Some("Lender"), Some("LenderV2"), "verified"));
    let r2 = row(&pool, c, A2).await.unwrap();
    assert_eq!((r2.app_name.as_deref(), r2.label), (Some("Ticketing"), None));
    let has_code: Option<bool> = sqlx::query_scalar("SELECT has_code FROM rome_via.contract_labels WHERE chain_id=$1 AND address=$2")
        .bind(c).bind(A2).fetch_one(&pool).await.unwrap();
    assert_eq!(has_code, None, "left for the label worker's has_code backfill");

    // Same names again: nothing is rewritten.
    assert_eq!(apply(&pool, c, &gallery(&[(A1, "Lender"), (A2, "Ticketing")], true)).await.unwrap(), (0, 0));

    // A partial read renames but clears nothing.
    assert_eq!(apply(&pool, c, &gallery(&[(A1, "Lender Protocol")], false)).await.unwrap(), (1, 0));
    assert_eq!(row(&pool, c, A1).await.unwrap().app_name.as_deref(), Some("Lender Protocol"));
    assert_eq!(row(&pool, c, A2).await.unwrap().app_name.as_deref(), Some("Ticketing"));

    // A complete read that no longer lists A2 clears it.
    assert_eq!(apply(&pool, c, &gallery(&[(A1, "Lender Protocol")], true)).await.unwrap(), (0, 1));
    assert_eq!(row(&pool, c, A2).await.unwrap().app_name, None);
    assert_eq!(row(&pool, c, A1).await.unwrap().app_name.as_deref(), Some("Lender Protocol"));
    cleanup(&pool, c).await;
}

#[tokio::test]
async fn token_heal_gives_a_verified_wrapper_its_symbol_once() {
    let Some(pool) = connect().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let c = 990044;
    cleanup(&pool, c).await;
    // A wrapper verified as the generic name, a verified app contract without a symbol, and an
    // on-chain-labelled token that was never verified.
    seed(&pool, c, A1, Some("SPL_ERC20_cached"), "verified", true, Some("Rome Wrapped USDC"), Some("wUSDC"), None).await;
    seed(&pool, c, A2, Some("LenderV2"), "verified", true, Some(""), None, None).await;
    seed(&pool, c, A3, Some("wETH"), "onchain", true, Some("Rome Wrapped ETH"), Some("wETH"), None).await;

    heal_token_first(&pool, c).await;
    let r1 = row(&pool, c, A1).await.unwrap();
    assert_eq!((r1.label.as_deref(), r1.detail.as_deref(), r1.provenance.as_str()), (Some("wUSDC"), Some("SPL_ERC20_cached"), "verified"));
    let r2 = row(&pool, c, A2).await.unwrap();
    assert_eq!((r2.label.as_deref(), r2.detail), (Some("LenderV2"), None));
    let r3 = row(&pool, c, A3).await.unwrap();
    assert_eq!((r3.label.as_deref(), r3.provenance.as_str()), (Some("wETH"), "onchain"));

    // Idempotent: the healed row's label is its token label, so a second pass leaves it.
    heal_token_first(&pool, c).await;
    assert_eq!(row(&pool, c, A1).await.unwrap(), r1);
    cleanup(&pool, c).await;
}

#[tokio::test]
async fn a_non_proxy_is_stamped_once_and_a_proxy_is_re_read_after_the_ttl() {
    let Some(pool) = connect().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let c = 990045;
    cleanup(&pool, c).await;
    seed(&pool, c, A1, None, "onchain", true, Some(""), None, None).await;
    seed(&pool, c, A2, None, "onchain", true, Some(""), None, None).await;
    assert_eq!(proxy_candidates(&pool, c).await, vec![A1, A2]);

    // A1 is read and is not a proxy; A2 is a proxy.
    stamp_proxy_checked(&pool, c, A1, None).await;
    stamp_proxy_checked(&pool, c, A2, Some(IMPL)).await;
    assert!(proxy_candidates(&pool, c).await.is_empty(), "both just read");

    // Ten days on: the proxy is read again (its implementation can change), the non-proxy never.
    for a in [A1, A2] {
        sqlx::query("UPDATE rome_via.contract_labels SET proxy_checked_at = NOW() - INTERVAL '10 days' WHERE chain_id = $1 AND address = $2")
            .bind(c)
            .bind(a)
            .execute(&pool)
            .await
            .unwrap();
    }
    assert_eq!(proxy_candidates(&pool, c).await, vec![A2]);

    // A proxy whose implementation has no name yet is stamped with its address, so it stays a re-check candidate.
    seed(&pool, c, A3, None, "onchain", true, Some(""), None, None).await;
    stamp_proxy_checked(&pool, c, A3, Some(IMPL)).await;
    sqlx::query("UPDATE rome_via.contract_labels SET proxy_checked_at = NOW() - INTERVAL '2 days' WHERE chain_id = $1 AND address = $2")
        .bind(c)
        .bind(A3)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(proxy_candidates(&pool, c).await, vec![A2, A3]);
    cleanup(&pool, c).await;
}

#[tokio::test]
async fn proxy_candidates_come_busiest_first_then_the_rest_never_read_before_stale() {
    let Some(pool) = connect().await else {
        eprintln!("SKIP: HERCULES_TEST_DATABASE_URL unset");
        return;
    };
    let c = 990046;
    cleanup(&pool, c).await;
    for a in [A1, A2, A3, A4, A5, A6] {
        seed(&pool, c, a, None, "onchain", true, Some(""), None, None).await;
    }
    set_tx_count(&pool, c, A3, 5_000).await;
    set_tx_count(&pool, c, A5, 40).await;
    set_tx_count(&pool, c, A2, 0).await; // a stats row without traffic ranks with "no row"
    // A6 is a stale proxy with no traffic: behind the never-read A1, A2 (same traffic).
    stamp_proxy_checked(&pool, c, A6, Some(IMPL)).await;
    sqlx::query("UPDATE rome_via.contract_labels SET proxy_checked_at = NOW() - INTERVAL '3 days' WHERE chain_id = $1 AND address = $2")
        .bind(c)
        .bind(A6)
        .execute(&pool)
        .await
        .unwrap();

    // A4 has no stats row at all (a freshly seen contract) and still is a candidate.
    assert_eq!(proxy_candidates_ordered(&pool, c, 50).await, vec![A3, A5, A1, A2, A4, A6]);
    // The per-poll bound keeps the busiest.
    assert_eq!(proxy_candidates_ordered(&pool, c, 2).await, vec![A3, A5]);
    cleanup(&pool, c).await;
}

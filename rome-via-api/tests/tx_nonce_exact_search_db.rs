// `[features] tx_nonce_position`: `GET /txs/:hash` carries `nonce` and `txIndex`.
// `[features] search_exact_ids`: a full 0x tx hash or address in `GET /search` is an exact lookup.
// With a switch off the response is what it was before. Each test has its own database.

mod support;

use axum::extract::{Query, State};
use rome_via_api::api::models::SearchResults;
use rome_via_api::api::search::{
    search, SearchQuery, SEARCH_EXACT_ADDRESS_SQL, SEARCH_EXACT_TX_SQL, SEARCH_LEGACY_SQL,
};
use rome_via_api::api::txs::get_tx_internal;
use rome_via_api::config::Features;
use rome_via_api::state::AppState;
use sqlx::PgPool;
use support::{seed_block, state, TestDb};

const CHAIN: i64 = 991070;
const HASH: &str = "0x00000000000000000000000000000000000000000000000000000000000d0001";
const HASH_NO_NONCE: &str = "0x00000000000000000000000000000000000000000000000000000000000d0002";
const HASH_NO_BLOCK: &str = "0x00000000000000000000000000000000000000000000000000000000000d0003";
const FROM: &str = "0x00000000000000000000000000000000000d0f01";
const ROUTER: &str = "0x00000000000000000000000000000000000d0a01";
const TOKEN: &str = "0x00000000000000000000000000000000000d0a02";
const PLAIN: &str = "0x00000000000000000000000000000000000d0a03";

fn with(st: &AppState, f: Features) -> AppState {
    st.clone().with_features(f)
}

async fn seed_txs(pool: &PgPool) {
    seed_block(pool, CHAIN, 5000, 0, 7000, 1_700_000_000, 0).await;
    for (hash, nonce, idx) in [
        (HASH, Some(41_i64), Some(3_i32)),
        (HASH_NO_NONCE, None, Some(0)),
    ] {
        sqlx::query("INSERT INTO rome_via.evm_tx (chain_id, tx_hash, from_addr, nonce) VALUES ($1, $2, $3, $4)")
            .bind(CHAIN)
            .bind(hash)
            .bind(FROM)
            .bind(nonce)
            .execute(pool)
            .await
            .expect("evm_tx");
        sqlx::query(
            "INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx)
             VALUES ($1, 5000, 0, $2, $3)",
        )
        .bind(CHAIN)
        .bind(hash)
        .bind(idx)
        .execute(pool)
        .await
        .expect("eth_block_txs");
    }
    // In evm_tx but in no block: the tx page does not serve it either.
    sqlx::query("INSERT INTO rome_via.evm_tx (chain_id, tx_hash, from_addr) VALUES ($1, $2, $3)")
        .bind(CHAIN)
        .bind(HASH_NO_BLOCK)
        .bind(FROM)
        .execute(pool)
        .await
        .expect("evm_tx no block");
}

#[tokio::test]
async fn nonce_and_position_follow_the_switch() {
    let Some(db) = TestDb::new("via_np").await else {
        return;
    };
    seed_txs(&db.pool).await;
    let base = state(db.pool.clone(), CHAIN);

    let off = get_tx_internal(&base, HASH).await.expect("off");
    let off_json = serde_json::to_value(&off).unwrap();
    assert!(off.nonce.is_none() && off.tx_index.is_none());
    assert!(off_json.get("nonce").is_none() && off_json.get("txIndex").is_none());

    let on_state = with(
        &base,
        Features {
            tx_nonce_position: true,
            ..Default::default()
        },
    );
    let on = get_tx_internal(&on_state, HASH).await.expect("on");
    let on_json = serde_json::to_value(&on).unwrap();
    assert_eq!(on_json["nonce"], 41);
    assert!(on_json["nonce"].is_number(), "a number, not a string");
    assert_eq!(on_json["txIndex"], 3);
    assert!(on_json["txIndex"].is_number());
    // Everything but the two keys is what the switch-off response holds.
    let mut stripped = on_json.clone();
    stripped.as_object_mut().unwrap().remove("nonce");
    stripped.as_object_mut().unwrap().remove("txIndex");
    assert_eq!(stripped, off_json);

    // First in the block is 0 (present, not dropped); no stored nonce leaves the key out.
    let first =
        serde_json::to_value(get_tx_internal(&on_state, HASH_NO_NONCE).await.unwrap()).unwrap();
    assert_eq!(first["txIndex"], 0);
    assert!(first.get("nonce").is_none());
}

#[tokio::test]
async fn the_other_switch_does_not_turn_nonce_on() {
    let Some(db) = TestDb::new("via_np_alone").await else {
        return;
    };
    seed_txs(&db.pool).await;
    let st = with(
        &state(db.pool.clone(), CHAIN),
        Features {
            search_exact_ids: true,
            search_contains: true,
            ..Default::default()
        },
    );
    let j = serde_json::to_value(get_tx_internal(&st, HASH).await.unwrap()).unwrap();
    assert!(j.get("nonce").is_none() && j.get("txIndex").is_none());
}

async fn put(pool: &PgPool, chain: i64, kind: &str, id: &str, label: &str, weight: i32) {
    sqlx::query(
        "INSERT INTO rome_via.search_index (chain_id, entity_type, entity_id, display_label, weight)
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(chain)
    .bind(kind)
    .bind(id)
    .bind(label)
    .bind(weight)
    .execute(pool)
    .await
    .unwrap();
}

async fn seed_index(pool: &PgPool) {
    put(pool, CHAIN, "address", ROUTER, "SwapRouter", 60).await;
    // A token is indexed twice: as a token and, once labelled, as a contract. Both rows answer.
    put(
        pool,
        CHAIN,
        "token",
        TOKEN,
        &format!("USDC USD Coin {TOKEN}"),
        80,
    )
    .await;
    put(pool, CHAIN, "address", TOKEN, "USDC", 60).await;
    put(pool, CHAIN, "address", PLAIN, PLAIN, 50).await;
    // The same ids on another chain.
    put(pool, CHAIN + 1, "address", ROUTER, "Other chain router", 60).await;
    sqlx::query("INSERT INTO rome_via.token_metadata (chain_id, address, symbol, decimals) VALUES ($1, $2, 'USDC', 6)")
        .bind(CHAIN)
        .bind(TOKEN)
        .execute(pool)
        .await
        .unwrap();
}

async fn ask(st: &AppState, q: &str) -> SearchResults {
    search(State(st.clone()), Query(SearchQuery { q: q.to_string() }))
        .await
        .unwrap_or_else(|_| panic!("search {q}"))
        .0
}

fn exact_on(st: &AppState, contains: bool) -> AppState {
    with(
        st,
        Features {
            search_exact_ids: true,
            search_contains: contains,
            ..Default::default()
        },
    )
}

#[tokio::test]
async fn a_full_tx_hash_is_found_by_its_key_whatever_the_index_holds() {
    let Some(db) = TestDb::new("via_ex_tx").await else {
        return;
    };
    seed_txs(&db.pool).await;
    let base = state(db.pool.clone(), CHAIN);
    for contains in [false, true] {
        let st = exact_on(&base, contains);
        // Not in search_index at all (the indexer has not reached it): still found.
        let r = ask(&st, HASH).await;
        assert_eq!(r.results.len(), 1, "contains={contains}");
        assert_eq!(r.results[0].entity_type, "tx");
        assert_eq!(r.results[0].entity_id, HASH);
        assert_eq!(r.results[0].display_label, HASH);
        assert_eq!(r.results[0].url, format!("/tx/{HASH}"));
        assert!(r.results[0].kind.is_none());
        assert!(!r.partial);
        // Upper-case digits and surrounding spaces find the same tx.
        let up = format!(" 0x{} ", HASH[2..].to_uppercase());
        assert_eq!(ask(&st, &up).await.results[0].entity_id, HASH);
        // In no block, or unknown: empty, not partial, no scan.
        for miss in [HASH_NO_BLOCK, &format!("0x{}", "f".repeat(64))] {
            let r = ask(&st, miss).await;
            assert!(r.results.is_empty() && !r.partial, "{miss}");
        }
    }
    // Another chain does not see it.
    let other = exact_on(&state(db.pool.clone(), CHAIN + 1), false);
    assert!(ask(&other, HASH).await.results.is_empty());
}

#[tokio::test]
async fn a_full_address_returns_the_token_and_the_contract_with_their_labels() {
    let Some(db) = TestDb::new("via_ex_addr").await else {
        return;
    };
    seed_index(&db.pool).await;
    let base = state(db.pool.clone(), CHAIN);
    for contains in [false, true] {
        let st = exact_on(&base, contains);
        let r = ask(&st, ROUTER).await;
        assert_eq!(
            r.results.len(),
            1,
            "a labelled contract's own address, contains={contains}"
        );
        assert_eq!(r.results[0].entity_type, "address");
        assert_eq!(r.results[0].display_label, "SwapRouter");
        assert_eq!(r.results[0].url, format!("/address/{ROUTER}"));
        assert!(r.results[0].kind.is_none());

        // Checksum-style mixed case finds it.
        let mixed = format!("0x{}", ROUTER[2..].to_uppercase());
        assert_eq!(ask(&st, &mixed).await.results[0].entity_id, ROUTER);

        // The token row first (higher weight) with its kind lookup, then the contract row.
        let t = ask(&st, TOKEN).await;
        let kinds: Vec<_> = t
            .results
            .iter()
            .map(|h| (h.entity_type.as_str(), h.display_label.as_str()))
            .collect();
        assert_eq!(kinds[0].0, "token", "{kinds:?}");
        assert_eq!(kinds[1], ("address", "USDC"));
        assert_eq!(t.results.len(), 2);
        assert_eq!(t.results[0].url, format!("/token/{TOKEN}"));

        // A plain address with no label.
        let p = ask(&st, PLAIN).await;
        assert_eq!(
            (p.results.len(), p.results[0].display_label.as_str()),
            (1, PLAIN)
        );

        // Unknown address: empty and complete.
        let none = ask(&st, &format!("0x{}", "e".repeat(40))).await;
        assert!(none.results.is_empty() && !none.partial);
    }
}

#[tokio::test]
async fn anything_else_still_takes_the_name_scan() {
    let Some(db) = TestDb::new("via_ex_scan").await else {
        return;
    };
    seed_index(&db.pool).await;
    let st = exact_on(&state(db.pool.clone(), CHAIN), true);
    assert_eq!(ask(&st, "swaprouter").await.results[0].entity_id, ROUTER);
    // A prefix of an address is not a full id: scanned as before.
    let part = ask(&st, &PLAIN[..30]).await;
    assert!(
        part.results.iter().any(|h| h.entity_id == PLAIN),
        "contains scan, not exact"
    );
    // 65 characters: not an id of either kind.
    let r = ask(&st, &format!("0x{}", "a".repeat(63))).await;
    assert!(r.results.is_empty());
}

/// Switch off: the response is the original query's, whatever the input looks like.
#[tokio::test]
async fn switch_off_runs_the_original_query_for_full_ids() {
    let Some(db) = TestDb::new("via_ex_off").await else {
        return;
    };
    seed_txs(&db.pool).await;
    seed_index(&db.pool).await;
    put(&db.pool, CHAIN, "tx", HASH, HASH, 100).await;
    let st = state(db.pool.clone(), CHAIN);
    for q in [HASH, ROUTER, TOKEN, PLAIN] {
        let got = ask(&st, q).await;
        let want: Vec<(String, String)> = sqlx::query_as(
            "SELECT entity_type, entity_id FROM (SELECT si.entity_type, si.entity_id,
                    similarity(si.display_label, $2) AS sim, si.weight
               FROM rome_via.search_index si WHERE si.chain_id = $1 AND similarity(si.display_label, $2) > 0.05
               ORDER BY sim DESC, si.weight DESC LIMIT 20) t",
        )
        .bind(CHAIN)
        .bind(q)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        let got: Vec<_> = got
            .results
            .into_iter()
            .map(|h| (h.entity_type, h.entity_id))
            .collect();
        assert_eq!(got, want, "{q}");
    }
    // Contains on, exact off: the contains query alone (a labelled contract's address finds
    // nothing).
    let contains = with(
        &st,
        Features {
            search_contains: true,
            ..Default::default()
        },
    );
    assert!(ask(&contains, ROUTER).await.results.is_empty());
}

#[test]
fn the_original_query_text_is_unchanged() {
    assert!(SEARCH_LEGACY_SQL.contains("similarity(si.display_label, $2) > 0.05"));
    assert!(!SEARCH_LEGACY_SQL.contains("entity_id ="));
}

/// Both exact queries are served by primary-key indexes, never a scan of the big tables.
#[tokio::test]
async fn the_exact_queries_use_primary_key_indexes() {
    let Some(db) = TestDb::new("via_ex_plan").await else {
        return;
    };
    let pool = &db.pool;
    sqlx::query(
        "INSERT INTO rome_via.search_index (chain_id, entity_type, entity_id, display_label, weight)
         SELECT 7, 'tx', '0x' || md5(g::text), '0x' || md5(g::text), 100 FROM generate_series(1, 30000) g",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rome_via.evm_tx (chain_id, tx_hash)
         SELECT 7, '0x' || md5(g::text) FROM generate_series(1, 30000) g",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx)
         SELECT 7, g, 0, '0x' || md5(g::text), 0 FROM generate_series(1, 30000) g",
    )
    .execute(pool)
    .await
    .unwrap();
    for t in ["search_index", "evm_tx", "eth_block_txs"] {
        sqlx::raw_sql(&format!("ANALYZE rome_via.{t}"))
            .execute(pool)
            .await
            .unwrap();
    }
    let mut tx = pool.begin().await.unwrap();
    for (sql, id) in [
        (SEARCH_EXACT_TX_SQL, format!("0x{}", "ab".repeat(32))),
        (SEARCH_EXACT_ADDRESS_SQL, format!("0x{}", "cd".repeat(20))),
    ] {
        let plan: Vec<(String,)> = sqlx::query_as(&format!(
            "EXPLAIN {}",
            sql.replace("$1", "7").replace("$2", &format!("'{id}'"))
        ))
        .fetch_all(&mut *tx)
        .await
        .unwrap();
        let plan = plan.into_iter().map(|r| r.0).collect::<Vec<_>>().join("\n");
        assert!(!plan.contains("Seq Scan on search_index"), "{plan}");
        assert!(!plan.contains("Seq Scan on evm_tx"), "{plan}");
        assert!(!plan.contains("Seq Scan on eth_block_txs"), "{plan}");
        assert!(!plan.contains("Bitmap Heap Scan on search_index"), "{plan}");
    }
}

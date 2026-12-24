// `[features] search_contains`: name search matches names that CONTAIN what was typed, through a
// query the trigram index serves, best match first. With the switch off the original similarity
// query runs, byte for byte.

mod support;

use axum::extract::{Query, State};
use rome_via_api::api::models::SearchResults;
use rome_via_api::api::search::{
    search, SearchQuery, SEARCH_CONTAINS_SHORT_SQL, SEARCH_CONTAINS_SQL, SEARCH_LEGACY_SQL,
};
use rome_via_api::config::Features;
use rome_via_api::state::AppState;
use sqlx::PgPool;
use support::{state, TestDb};

const CHAIN: i64 = 991030;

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

async fn seed(pool: &PgPool) {
    put(pool, CHAIN, "token", "0xa1", "USDC USD Coin 0xa1", 80).await;
    put(pool, CHAIN, "token", "0xa2", "wUSDC Wrapped USDC 0xa2", 80).await;
    put(pool, CHAIN, "address", "0xa3", "USDC Adapter", 60).await;
    put(pool, CHAIN, "address", "0xa4", "SwapRouter", 60).await;
    put(pool, CHAIN, "address", "0xa5", "100% Pure", 60).await;
    put(pool, CHAIN, "address", "0xa6", "100x Pure", 60).await;
    put(pool, CHAIN, "address", "0xa7", "a_b", 60).await;
    put(pool, CHAIN, "address", "0xa8", "axb", 60).await;
    put(pool, CHAIN, "address", "0xa9", "Plus Adapter", 60).await;
    put(pool, CHAIN, "token", "0xaa", "US Dollar Stable 0xaa", 80).await;
    put(pool, CHAIN + 1, "token", "0xb1", "USDC other chain", 80).await;
}

fn on(st: &AppState) -> AppState {
    st.clone().with_features(Features {
        search_contains: true,
        ..Default::default()
    })
}

async fn ask(st: AppState, q: &str) -> SearchResults {
    search(State(st), Query(SearchQuery { q: q.to_string() }))
        .await
        .unwrap_or_else(|_| panic!("search {q}"))
        .0
}

fn ids(r: &SearchResults) -> Vec<String> {
    r.results.iter().map(|h| h.entity_id.clone()).collect()
}

#[tokio::test]
async fn contains_finds_names_that_hold_what_was_typed_best_match_first() {
    let Some(db) = TestDb::new("via_sc_find").await else {
        return;
    };
    seed(&db.pool).await;
    let st = on(&state(db.pool.clone(), CHAIN));
    for q in ["usdc", "USDC", "UsDc"] {
        let r = ask(st.clone(), q).await;
        let mut got = ids(&r);
        // The closest label (shortest around the match) first; ties by weight.
        assert_eq!(got[0], "0xa3", "{q}: {got:?}");
        got.sort();
        assert_eq!(
            got,
            vec!["0xa1", "0xa2", "0xa3"],
            "{q}: only this chain, only names holding it"
        );
        assert!(!r.partial);
    }
    assert_eq!(ids(&ask(st.clone(), "SwapRouter").await), vec!["0xa4"]);
    assert_eq!(
        ids(&ask(st.clone(), "router").await),
        vec!["0xa4"],
        "a word inside the name"
    );
    assert!(ask(st, "nothing like it").await.results.is_empty());
}

#[tokio::test]
async fn like_wildcards_in_the_input_are_literal() {
    let Some(db) = TestDb::new("via_sc_esc").await else {
        return;
    };
    seed(&db.pool).await;
    let st = on(&state(db.pool.clone(), CHAIN));
    assert_eq!(ids(&ask(st.clone(), "100% ").await), vec!["0xa5"]);
    assert_eq!(
        ids(&ask(st.clone(), "a_b").await),
        vec!["0xa7"],
        "_ is not a one-char wildcard"
    );
    assert_eq!(
        ids(&ask(st, "\\").await),
        Vec::<String>::new(),
        "a backslash is literal"
    );
}

/// Under three characters there are no trigrams to serve; only token names are searched, so the
/// query stays on the small set instead of reading the whole table.
#[tokio::test]
async fn a_one_or_two_character_query_searches_token_names_only() {
    let Some(db) = TestDb::new("via_sc_short").await else {
        return;
    };
    seed(&db.pool).await;
    let st = on(&state(db.pool.clone(), CHAIN));
    let mut got = ids(&ask(st, "us").await);
    got.sort();
    assert_eq!(
        got,
        vec!["0xa1", "0xa2", "0xaa"],
        "no address-type row (0xa9 Plus Adapter)"
    );
}

#[tokio::test]
async fn a_full_page_is_partial() {
    let Some(db) = TestDb::new("via_sc_partial").await else {
        return;
    };
    for i in 0..25 {
        put(
            &db.pool,
            CHAIN,
            "token",
            &format!("0x{i:02}"),
            &format!("Alpha token {i}"),
            80,
        )
        .await;
    }
    let r = ask(on(&state(db.pool.clone(), CHAIN)), "alpha").await;
    assert_eq!(r.results.len(), 20);
    assert!(r.partial);
}

/// Switch off: the handler returns what the original query returns.
#[tokio::test]
async fn switch_off_runs_the_original_similarity_query() {
    let Some(db) = TestDb::new("via_sc_off").await else {
        return;
    };
    seed(&db.pool).await;
    let st = state(db.pool.clone(), CHAIN);
    let r = ask(st, "usdc").await;
    let want: Vec<(String,)> = sqlx::query_as(
        "SELECT entity_id FROM (SELECT si.entity_id, similarity(si.display_label, $2) AS sim, si.weight
           FROM rome_via.search_index si WHERE si.chain_id = $1 AND similarity(si.display_label, $2) > 0.05
           ORDER BY sim DESC, si.weight DESC LIMIT 20) t",
    )
    .bind(CHAIN)
    .bind("usdc")
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(ids(&r), want.into_iter().map(|r| r.0).collect::<Vec<_>>());
    // Fuzzy (non-contained) matches are what the original returns and the new query does not.
    let fuzzy = ask(state(db.pool.clone(), CHAIN), "usdcoin").await;
    assert!(!fuzzy.results.is_empty(), "the original is fuzzy");
}

#[test]
fn the_original_query_text_is_unchanged() {
    assert_eq!(
        SEARCH_LEGACY_SQL,
        "SELECT si.entity_type, si.entity_id, si.display_label, si.weight,
                tm.kind AS token_kind,
                similarity(si.display_label, $2) AS sim
         FROM rome_via.search_index si
         LEFT JOIN rome_via.token_metadata tm
           ON tm.chain_id = $1 AND tm.address = lower(si.entity_id)
         WHERE si.chain_id = $1
           AND similarity(si.display_label, $2) > 0.05
         ORDER BY sim DESC, si.weight DESC
         LIMIT 20"
    );
}

/// The contains query is served by the trigram index (no sequential scan of search_index).
#[tokio::test]
async fn the_contains_query_uses_the_trigram_index() {
    let Some(db) = TestDb::new("via_sc_plan").await else {
        return;
    };
    let pool = &db.pool;
    sqlx::query(
        "INSERT INTO rome_via.search_index (chain_id, entity_type, entity_id, display_label, weight)
         SELECT 7, 'tx', '0x' || md5(g::text), '0x' || md5(g::text) || md5((g + 1)::text), 100 FROM generate_series(1, 30000) g",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::raw_sql("ANALYZE rome_via.search_index")
        .execute(pool)
        .await
        .unwrap();
    // The index must be usable; whether the planner prefers it on this small table is its call.
    let mut tx = pool.begin().await.unwrap();
    sqlx::raw_sql("SET LOCAL enable_seqscan = off")
        .execute(&mut *tx)
        .await
        .unwrap();
    let plan: Vec<(String,)> = sqlx::query_as(&format!(
        "EXPLAIN {}",
        SEARCH_CONTAINS_SQL
            .replace("$1", "7")
            .replace("$2", "'usdc'")
            .replace("$3", "'usdc'")
    ))
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    let plan = plan.into_iter().map(|r| r.0).collect::<Vec<_>>().join("\n");
    assert!(plan.contains("ix_search_index_trgm"), "{plan}");
    assert!(!plan.contains("Seq Scan on search_index"), "{plan}");
    assert!(SEARCH_CONTAINS_SHORT_SQL.contains("entity_type = 'token'"));
}

/// A typed block number opens that block even when the index holds no block rows
/// (`search_no_block_rows`): hex-holding tx hashes and token addresses must not outrank it,
/// because the header opens the first hit on Enter.
#[tokio::test]
async fn an_all_digit_input_puts_that_block_first_without_block_rows() {
    let Some(db) = TestDb::new("via_sc_block").await else {
        return;
    };
    let pool = &db.pool;
    let hash = format!("0x{}1234{}", "ab", "cd".repeat(30));
    put(pool, CHAIN, "tx", &hash, &hash, 100).await;
    put(pool, CHAIN, "token", "0xd42e", "TKN Token 0xd42e", 80).await;
    let st = on(&state(pool.clone(), CHAIN));

    let r = ask(st.clone(), "1234").await;
    assert_eq!(r.results[0].url, "/block/1234", "{:?}", ids(&r));
    assert_eq!(r.results[0].entity_type, "block");
    assert_eq!(r.results[0].display_label, concat!("Block #", "1234"));
    assert!(r.results[0].kind.is_none());
    assert_eq!(r.results[1].entity_id, hash, "the database hits follow");

    let r = ask(st.clone(), "42").await;
    assert_eq!(r.results[0].url, "/block/42", "short path: {:?}", ids(&r));
    assert_eq!(r.results[1].entity_id, "0xd42e");

    // Not all digits: no block hit.
    assert!(ask(st, "12x4").await.results.iter().all(|h| h.entity_type != "block"));
}

/// A block row that is still indexed (cleanup not finished) is not listed twice.
#[tokio::test]
async fn a_leftover_block_row_is_not_listed_twice() {
    let Some(db) = TestDb::new("via_sc_block_dup").await else {
        return;
    };
    let pool = &db.pool;
    put(pool, CHAIN, "block", "1234", concat!("Block #", "1234"), 90).await;
    put(pool, CHAIN, "block", "12345", "Block #12345", 90).await;
    let st = on(&state(pool.clone(), CHAIN));
    let r = ask(st, "1234").await;
    let urls: Vec<_> = r.results.iter().map(|h| h.url.clone()).collect();
    assert_eq!(urls[0], "/block/1234");
    assert_eq!(urls.iter().filter(|u| *u == "/block/1234").count(), 1, "{urls:?}");
    assert!(urls.contains(&"/block/12345".to_string()), "other blocks stay: {urls:?}");
}

/// Switch off: no synthetic block hit; the original query's rows only.
#[tokio::test]
async fn switch_off_adds_no_block_hit() {
    let Some(db) = TestDb::new("via_sc_block_off").await else {
        return;
    };
    let pool = &db.pool;
    put(pool, CHAIN, "token", "0xd42e", "TKN Token 0xd42e", 80).await;
    let r = ask(state(pool.clone(), CHAIN), "42").await;
    assert!(r.results.iter().all(|h| h.entity_type != "block"));
}

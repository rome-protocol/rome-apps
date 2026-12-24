// The search_indexer switches (`search_indexer_quiet`, `search_no_block_rows`) and the two list
// indexes built in the background (`transfers_list_index`, `cross_chain_list_index`).
//
// With every switch off the worker writes what it always wrote (a row per block, every row again
// on every poll); with them on it writes only what changed, no block row, and rests when a wrap
// finds nothing. Needs a Postgres whose user may update pg_index (the CI service is a superuser,
// see tests/support); skips without one outside CI.

mod support;

use std::time::Duration;

use rome_via_enrich::workers::background_index::{
    self as bi, IndexSpec, IndexState, Outcome, Settings, CROSS_CHAIN_LIST, TOKEN_TRANSFERS_LIST,
};
use rome_via_enrich::workers::search_indexer::{self as si, Options, State};
use sqlx::{ConnectOptions, Connection, PgConnection, PgPool};

const CHAIN: i64 = 7;
const OTHER_CHAIN: i64 = 8;

fn off() -> Options {
    Options::default()
}

fn quiet() -> Options {
    Options {
        quiet: true,
        ..Options::default()
    }
}

async fn token(pool: &PgPool, addr: &str, symbol: &str, name: &str) {
    sqlx::query(
        "INSERT INTO rome_via.token_metadata (chain_id, address, name, symbol) VALUES ($1, $2, $3, $4)
         ON CONFLICT (chain_id, address) DO UPDATE SET name = EXCLUDED.name, symbol = EXCLUDED.symbol",
    )
    .bind(CHAIN)
    .bind(addr)
    .bind(name)
    .bind(symbol)
    .execute(pool)
    .await
    .unwrap();
}

async fn address(pool: &PgPool, addr: &str) {
    sqlx::query("INSERT INTO rome_via.address_stats (chain_id, address, tx_count, is_contract) VALUES ($1, $2, 1, false)")
        .bind(CHAIN)
        .bind(addr)
        .execute(pool)
        .await
        .unwrap();
}

async fn label(pool: &PgPool, addr: &str, text: &str) {
    sqlx::query(
        "INSERT INTO rome_via.contract_labels (chain_id, address, display_label) VALUES ($1, $2, $3)
         ON CONFLICT (chain_id, address) DO UPDATE SET display_label = EXCLUDED.display_label",
    )
    .bind(CHAIN)
    .bind(addr)
    .bind(text)
    .execute(pool)
    .await
    .unwrap();
}

/// `(entity_type, entity_id, display_label, weight)` of this chain's rows.
async fn rows(pool: &PgPool) -> Vec<(String, String, String, i32)> {
    sqlx::query_as(
        "SELECT entity_type, entity_id, display_label, weight FROM rome_via.search_index
         WHERE chain_id = $1 ORDER BY entity_type, entity_id",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

/// `(entity_type, entity_id, ctid, xmin, xmax)`: changes when a row is rewritten or locked.
async fn versions(pool: &PgPool) -> Vec<(String, String, String, String, String)> {
    sqlx::query_as(
        "SELECT entity_type, entity_id, ctid::text, xmin::text, xmax::text FROM rome_via.search_index
         WHERE chain_id = $1 ORDER BY entity_type, entity_id",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn seed_world(pool: &PgPool) {
    token(pool, "0xaaaa", "USDC", "USD Coin").await;
    token(pool, "0xbbbb", "wUSDC", "Wrapped USDC").await;
    address(pool, "0x0001").await;
    address(pool, "0x0002").await;
    address(pool, "0x0003").await;
    label(pool, "0x0002", "USDC Adapter").await;
    support::seed_block(pool, CHAIN, 10, 0, 100, 1_000).await;
    support::seed_block(pool, CHAIN, 11, 0, 101, 1_001).await;
    support::seed_tx(pool, CHAIN, 10, 0, 0, "0xt1", None, None).await;
    support::seed_tx(pool, CHAIN, 11, 0, 0, "0xt2", None, None).await;
}

async fn poll(pool: &PgPool, opts: Options, st: &mut State) {
    si::poll_once(pool, CHAIN, 500, opts, st)
        .await
        .expect("poll");
}

#[tokio::test]
async fn all_switches_off_writes_what_it_always_wrote() {
    let Some(db) = support::TestDb::new("via_sl_off").await else {
        return;
    };
    let pool = &db.pool;
    seed_world(pool).await;
    let mut st = State::new();
    poll(pool, off(), &mut st).await;

    let got = rows(pool).await;
    let kinds: Vec<&str> = got.iter().map(|r| r.0.as_str()).collect();
    assert_eq!(
        kinds.iter().filter(|k| **k == "block").count(),
        2,
        "a row per block: {got:?}"
    );
    assert!(got.contains(&("block".into(), "100".into(), concat!("Block #", "100").into(), 90)));
    assert!(got.contains(&("tx".into(), "0xt1".into(), "0xt1".into(), 100)));
    assert!(got.contains(&(
        "token".into(),
        "0xaaaa".into(),
        "USDC USD Coin 0xaaaa".into(),
        80
    )));
    assert!(got.contains(&("address".into(), "0x0001".into(), "0x0001".into(), 50)));
    assert!(
        got.contains(&("address".into(), "0x0002".into(), "USDC Adapter".into(), 60)),
        "label wins"
    );

    // The keyset passes write every row again on the next poll, whether or not it changed.
    let before = versions(pool).await;
    poll(pool, off(), &mut st).await;
    let after = versions(pool).await;
    let rewritten = before
        .iter()
        .zip(&after)
        .filter(|(b, a)| b.3 != a.3)
        .count();
    assert!(
        rewritten >= 4,
        "off: unchanged rows are rewritten ({rewritten})"
    );
}

#[tokio::test]
async fn quiet_writes_the_same_rows_and_then_leaves_them_alone() {
    let Some(db) = support::TestDb::new("via_sl_quiet").await else {
        return;
    };
    let pool = &db.pool;
    seed_world(pool).await;
    let mut st = State::new();
    poll(pool, quiet(), &mut st).await;
    let first = rows(pool).await;

    let legacy = support::TestDb::new("via_sl_quiet_ref").await.unwrap();
    seed_world(&legacy.pool).await;
    poll(&legacy.pool, off(), &mut State::new()).await;
    assert_eq!(
        first,
        rows(&legacy.pool).await,
        "quiet and off end with the same table"
    );

    let before = versions(pool).await;
    poll(pool, quiet(), &mut st).await;
    poll(pool, quiet(), &mut st).await;
    assert_eq!(
        before,
        versions(pool).await,
        "no row rewritten, none even locked"
    );
}

#[tokio::test]
async fn quiet_writes_only_the_row_that_changed() {
    let Some(db) = support::TestDb::new("via_sl_one").await else {
        return;
    };
    let pool = &db.pool;
    seed_world(pool).await;
    let mut st = State::new();
    poll(pool, quiet(), &mut st).await;
    poll(pool, quiet(), &mut st).await;
    let before = versions(pool).await;

    token(pool, "0xaaaa", "USDC", "USD Coin (bridged)").await;
    // The idle rest (an empty wrap above) is over for a fresh state.
    let mut fresh = State::new();
    poll(pool, quiet(), &mut fresh).await;
    let after = versions(pool).await;
    let changed: Vec<_> = before
        .iter()
        .zip(&after)
        .filter(|(b, a)| b != a)
        .map(|(b, _)| b.1.clone())
        .collect();
    assert_eq!(changed, vec!["0xaaaa".to_string()]);
    assert!(rows(pool).await.contains(&(
        "token".into(),
        "0xaaaa".into(),
        "USDC USD Coin (bridged) 0xaaaa".into(),
        80
    )));
}

#[tokio::test]
async fn quiet_never_turns_a_labelled_contract_back_into_its_bare_address() {
    let Some(db) = support::TestDb::new("via_sl_label").await else {
        return;
    };
    let pool = &db.pool;
    seed_world(pool).await;
    let mut st = State::new();
    for _ in 0..3 {
        poll(pool, quiet(), &mut st).await;
        assert!(rows(pool).await.contains(&(
            "address".into(),
            "0x0002".into(),
            "USDC Adapter".into(),
            60
        )));
    }
    // A label that arrives after the address row exists upgrades it once.
    address(pool, "0x0004").await;
    let mut st = State::new();
    poll(pool, quiet(), &mut st).await;
    label(pool, "0x0004", "Router").await;
    let mut st = State::new();
    poll(pool, quiet(), &mut st).await;
    assert!(rows(pool)
        .await
        .contains(&("address".into(), "0x0004".into(), "Router".into(), 60)));
}

#[tokio::test]
async fn quiet_survives_one_tx_hash_in_two_slots_of_one_page() {
    let Some(db) = support::TestDb::new("via_sl_dup").await else {
        return;
    };
    let pool = &db.pool;
    support::seed_block(pool, CHAIN, 10, 0, 100, 1).await;
    support::seed_block(pool, CHAIN, 11, 0, 101, 2).await;
    sqlx::query("INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx) VALUES ($1, 10, 0, '0xdup', 0), ($1, 11, 0, '0xdup', 0)")
        .bind(CHAIN)
        .execute(pool)
        .await
        .unwrap();
    let mut st = State::new();
    poll(pool, quiet(), &mut st).await;
    let (n,): (i64,) = sqlx::query_as(
        "SELECT count(*) FROM rome_via.search_index WHERE chain_id = $1 AND entity_id = '0xdup'",
    )
    .bind(CHAIN)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(n, 1);
    let (cursor,): (i64,) = sqlx::query_as("SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = 'search_indexer'")
        .bind(CHAIN)
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(cursor, 11, "the cursor moved past the page");
}

#[tokio::test]
async fn no_block_rows_skips_the_block_pass_and_nothing_else() {
    let Some(db) = support::TestDb::new("via_sl_noblock").await else {
        return;
    };
    let pool = &db.pool;
    seed_world(pool).await;
    let mut st = State::new();
    poll(
        pool,
        Options {
            no_block_rows: true,
            ..off()
        },
        &mut st,
    )
    .await;
    let got = rows(pool).await;
    assert!(got.iter().all(|r| r.0 != "block"), "{got:?}");
    assert!(
        got.iter().any(|r| r.0 == "tx")
            && got.iter().any(|r| r.0 == "token")
            && got.iter().any(|r| r.0 == "address")
    );
    let (n,): (i64,) = sqlx::query_as("SELECT count(*) FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = 'search_indexer_blocks'")
        .bind(CHAIN)
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(n, 0, "the block cursor is not touched");
}

#[tokio::test]
async fn an_empty_wrap_rests_the_keyset_passes_but_not_the_tx_pass() {
    let Some(db) = support::TestDb::new("via_sl_idle").await else {
        return;
    };
    let pool = &db.pool;
    seed_world(pool).await;
    let opts = Options {
        quiet: true,
        idle: Duration::from_secs(3600),
        ..off()
    };
    let mut st = State::new();
    poll(pool, opts, &mut st).await; // wrap with writes
    poll(pool, opts, &mut st).await; // wrap with none: rest

    token(pool, "0xcccc", "NEW", "New Token").await;
    address(pool, "0x0009").await;
    support::seed_tx(pool, CHAIN, 12, 0, 0, "0xt3", None, None).await;
    poll(pool, opts, &mut st).await;
    let got = rows(pool).await;
    assert!(
        got.iter().any(|r| r.1 == "0xt3"),
        "a new tx is still indexed at once"
    );
    assert!(
        got.iter().all(|r| r.1 != "0xcccc" && r.1 != "0x0009"),
        "the keyset passes rest: {got:?}"
    );
}

#[tokio::test]
async fn the_keyset_passes_resume_when_the_rest_is_over() {
    let Some(db) = support::TestDb::new("via_sl_resume").await else {
        return;
    };
    let pool = &db.pool;
    seed_world(pool).await;
    let opts = Options {
        quiet: true,
        idle: Duration::ZERO,
        ..off()
    };
    let mut st = State::new();
    poll(pool, opts, &mut st).await;
    poll(pool, opts, &mut st).await;
    token(pool, "0xcccc", "NEW", "New Token").await;
    poll(pool, opts, &mut st).await;
    assert!(rows(pool).await.iter().any(|r| r.1 == "0xcccc"));
}

#[tokio::test]
async fn the_block_cleanup_deletes_only_block_rows_in_bounded_batches() {
    let Some(db) = support::TestDb::new("via_sl_clean").await else {
        return;
    };
    let pool = &db.pool;
    sqlx::query(
        "INSERT INTO rome_via.search_index (chain_id, entity_type, entity_id, display_label, weight)
         SELECT c, 'block', g::text, 'Block #' || g, 90 FROM generate_series(1, 25) g, unnest(ARRAY[7, 8]::bigint[]) c",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO rome_via.search_index VALUES (7, 'tx', '0xt', '0xt', 100), (7, 'token', '0xa', 'A', 80), (7, 'address', '0x1', '0x1', 50)")
        .execute(pool)
        .await
        .unwrap();

    let (n, last) = si::delete_block_rows_batch(pool, CHAIN, 10, "")
        .await
        .unwrap();
    assert_eq!(n, 10, "one batch is bounded");
    assert!(!last.is_empty());
    let total = si::cleanup_block_rows(
        pool,
        CHAIN,
        10,
        Duration::from_millis(1),
        Duration::from_millis(10),
    )
    .await;
    assert_eq!(total, 15, "the rest of this chain's block rows");
    let left: Vec<(i64, String, i64)> = sqlx::query_as(
        "SELECT chain_id, entity_type, count(*) FROM rome_via.search_index GROUP BY 1, 2 ORDER BY 1, 2",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(
        left,
        vec![
            (CHAIN, "address".to_string(), 1),
            (CHAIN, "token".to_string(), 1),
            (CHAIN, "tx".to_string(), 1),
            (OTHER_CHAIN, "block".to_string(), 25),
        ]
    );
    assert_eq!(
        si::delete_block_rows_batch(pool, CHAIN, 10, "")
            .await
            .unwrap()
            .0,
        0,
        "nothing left is a no-op"
    );
}

// ── background list indexes ─────────────────────────────────────────────────────────────────

fn fast() -> Settings {
    Settings {
        lock_timeout: Duration::from_secs(1),
        max_attempts: 2,
        backoff_initial: Duration::from_millis(50),
        backoff_max: Duration::from_millis(100),
    }
}

async fn conn(pool: &PgPool) -> PgConnection {
    (*pool.connect_options())
        .clone()
        .connect()
        .await
        .expect("connect")
}

async fn valid(pool: &PgPool, spec: IndexSpec) -> Option<bool> {
    sqlx::query_scalar("SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass($1)")
        .bind(spec.index)
        .fetch_optional(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn no_migration_builds_the_list_indexes_and_the_task_builds_each() {
    let Some(db) = support::TestDb::new("via_bi_build").await else {
        return;
    };
    let pool = &db.pool;
    for spec in [TOKEN_TRANSFERS_LIST, CROSS_CHAIN_LIST] {
        assert_eq!(
            valid(pool, spec).await,
            None,
            "{}: no migration builds it",
            spec.index
        );
        let mut c = conn(pool).await;
        assert_eq!(
            bi::index_state(&mut c, spec).await.unwrap(),
            IndexState::Missing
        );
        assert_eq!(
            bi::ensure_once(&mut c, spec, fast()).await.unwrap(),
            Outcome::Built {
                dropped_invalid: false
            }
        );
        assert_eq!(valid(pool, spec).await, Some(true));
        assert_eq!(
            bi::ensure_once(&mut c, spec, fast()).await.unwrap(),
            Outcome::AlreadyValid
        );
    }
    let (def,): (String,) = sqlx::query_as("SELECT pg_get_indexdef(to_regclass($1))")
        .bind(TOKEN_TRANSFERS_LIST.index)
        .fetch_one(pool)
        .await
        .unwrap();
    assert!(
        def.contains("(chain_id, token_address, block_number DESC, log_index DESC)"),
        "{def}"
    );
    let (def,): (String,) = sqlx::query_as("SELECT pg_get_indexdef(to_regclass($1))")
        .bind(CROSS_CHAIN_LIST.index)
        .fetch_one(pool)
        .await
        .unwrap();
    assert!(def.contains("(chain_id, block_number DESC)"), "{def}");
}

#[tokio::test]
async fn an_invalid_list_index_is_dropped_and_rebuilt_and_the_two_locks_are_apart() {
    let Some(db) = support::TestDb::new("via_bi_invalid").await else {
        return;
    };
    let pool = &db.pool;
    let mut c = conn(pool).await;
    bi::ensure_once(&mut c, TOKEN_TRANSFERS_LIST, fast())
        .await
        .unwrap();
    sqlx::query("UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass($1)")
        .bind(TOKEN_TRANSFERS_LIST.index)
        .execute(pool)
        .await
        .unwrap();
    assert_eq!(
        bi::index_state(&mut c, TOKEN_TRANSFERS_LIST).await.unwrap(),
        IndexState::Invalid
    );

    // Another process holds the OTHER index's lock: it does not block this one.
    let mut other = conn(pool).await;
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(CROSS_CHAIN_LIST.advisory_key)
        .execute(&mut other)
        .await
        .unwrap();
    assert_eq!(
        bi::ensure_once(&mut c, TOKEN_TRANSFERS_LIST, fast())
            .await
            .unwrap(),
        Outcome::Built {
            dropped_invalid: true
        }
    );
    let out = bi::ensure_once(&mut c, CROSS_CHAIN_LIST, fast())
        .await
        .unwrap();
    assert!(
        matches!(out, Outcome::Waiting(_)),
        "its own lock is held: {out:?}"
    );
    other.close().await.unwrap();
}

/// The token transfer list and the unfiltered cross-chain list read their page from the new
/// index with no Sort node.
#[tokio::test]
async fn the_two_list_queries_are_served_from_their_indexes_without_a_sort() {
    let Some(db) = support::TestDb::new("via_bi_plan").await else {
        return;
    };
    let pool = &db.pool;
    sqlx::query(
        "INSERT INTO rome_via.token_transfers (chain_id, tx_hash, log_index, token_address, from_addr, to_addr, amount, block_number)
         SELECT 7, '0x' || g, g % 5, '0xaa0' || (g % 3), '0xf', '0xt', 1, g FROM generate_series(1, 20000) g",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rome_via.cross_chain_correlations (chain_id, tx_hash, rome_tx_type, block_number)
         SELECT 7, '0x' || g, CASE WHEN g % 2 = 0 THEN 'Rhea' ELSE 'Romulus' END, g FROM generate_series(1, 20000) g",
    )
    .execute(pool)
    .await
    .unwrap();
    let mut c = conn(pool).await;
    for spec in [TOKEN_TRANSFERS_LIST, CROSS_CHAIN_LIST] {
        bi::ensure_once(&mut c, spec, fast()).await.unwrap();
    }
    sqlx::raw_sql("ANALYZE rome_via.token_transfers; ANALYZE rome_via.cross_chain_correlations")
        .execute(pool)
        .await
        .unwrap();

    let cases = [
        (
            "ix_rv_token_transfers_list",
            "SELECT tx_hash FROM rome_via.token_transfers WHERE chain_id = 7 AND token_address = '0xaa01' \
             ORDER BY block_number DESC, log_index DESC LIMIT 11",
        ),
        (
            "ix_rv_cross_chain_list",
            "SELECT tx_hash FROM rome_via.cross_chain_correlations WHERE chain_id = 7 \
             AND (NULL::TEXT IS NULL OR rome_tx_type = NULL::TEXT) ORDER BY block_number DESC LIMIT 21 OFFSET 0",
        ),
    ];
    for (index, sql) in cases {
        let mut tx = pool.begin().await.unwrap();
        sqlx::raw_sql("SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off")
            .execute(&mut *tx)
            .await
            .unwrap();
        let plan: Vec<(String,)> = sqlx::query_as(&format!("EXPLAIN {sql}"))
            .fetch_all(&mut *tx)
            .await
            .unwrap();
        let plan = plan.into_iter().map(|r| r.0).collect::<Vec<_>>().join("\n");
        assert!(plan.contains(index), "{plan}");
        assert!(!plan.contains("Sort"), "{plan}");
    }
}

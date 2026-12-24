// `[features] address_txs_bounded`: GET /addresses/:a/txs reads a page from
// `rome_via.address_txs` and answers exactly what the original query answers, page by page with the
// same cursors, with the result join on `(tx_hash)` and on `(tx_hash, slot)`, for an address whose
// whole history is indexed (small), for one whose index holds only its newest txs before the fill's
// start slot S0 plus every tx since (big), and for the pages of the big one that lie below that
// range (they fall back to the original query). An address without a cover record, a fill that
// trails the head, and the switch off all use the original query. Each test has its own database
// (tests/support).

mod support;

use axum::extract::{Path, Query, State};
use rome_via_api::api::addresses::{
    address_txs_bounded_sql, address_txs_sql, list_address_txs, AddressTxsQuery, Cover,
};
use rome_via_api::config::Features;
use rome_via_api::state::AppState;
use sqlx::PgPool;
use support::{seed_block, state, TestDb};

const CHAIN: i64 = 991007;

const A: &str = "0x00000000000000000000000000000000000000a1";
const B: &str = "0x00000000000000000000000000000000000000b2";
const C: &str = "0x00000000000000000000000000000000000000c3";
const NOBODY: &str = "0x00000000000000000000000000000000000000ee";

fn hash(n: u32) -> String {
    format!("0x{n:064x}")
}

async fn tx(
    pool: &PgPool,
    slot: i64,
    tx_idx: i32,
    n: u32,
    from: &str,
    to: Option<&str>,
    fee: Option<&str>,
) {
    let h = hash(n);
    sqlx::query(
        "INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx)
         VALUES ($1, $2, 0, $3, $4)",
    )
    .bind(CHAIN).bind(slot).bind(&h).bind(tx_idx)
    .execute(pool).await.unwrap();
    sqlx::query(
        "INSERT INTO rome_via.evm_tx (chain_id, tx_hash, from_addr, to_addr, value_wei)
         VALUES ($1, $2, $3, $4, 7)",
    )
    .bind(CHAIN)
    .bind(&h)
    .bind(from)
    .bind(to)
    .execute(pool)
    .await
    .unwrap();
    if let Some(fee) = fee {
        let result = serde_json::json!({
            "exit_reason": { "code": 0 },
            "gas_report": { "gas_recipient": fee.to_uppercase().replacen("0X", "0x", 1) }
        });
        sqlx::query(
            "INSERT INTO rome_via.evm_tx_result (chain_id, slot_number, tx_hash, tx_result)
             VALUES ($1, $2, $3, $4)",
        )
        .bind(CHAIN)
        .bind(slot)
        .bind(&h)
        .bind(result)
        .execute(pool)
        .await
        .unwrap();
    }
}

/// 27 txs over 20 slots (a second tx in every third slot, at a lower `tx_idx` and inserted later): A holds every
/// role, including both sender and recipient of one tx and recipient plus fee recipient of another.
async fn seed(pool: &PgPool) {
    for s in 0..20i64 {
        seed_block(pool, CHAIN, 5000 + s, 0, 900 + s, 1_700_000_000 + s, 21_000).await;
    }
    let mut n = 0u32;
    for s in 0..20i64 {
        let slot = 5000 + s;
        let (a, b, c) = (Some(A), Some(B), Some(C));
        let (from, to, fee) = match s % 5 {
            0 => (A, b, None), // sender
            1 => (B, a, None), // recipient
            2 => (B, b, a),    // fee recipient only
            3 => (A, a, None), // sender == recipient
            _ => (C, a, a),    // recipient == fee recipient
        };
        n += 1;
        tx(pool, slot, 1, n, from, to, fee).await;
        if s % 3 == 0 {
            n += 1;
            // Same slot, lower tx_idx, inserted second: the order is by (slot, tx_idx), not insertion.
            tx(pool, slot, 0, n, C, c, b).await;
        }
    }
    // A tx A is not a party to.
    n += 1;
    tx(pool, 5010, 5, n, B, Some(C), Some(B)).await;
}

/// The index as the two fills leave it, in plain SQL (the workers live in rome-via-enrich): every
/// row of every address from slot `s0` on, plus the newest `n` rows before `s0` per address, a
/// cover record per address (complete when it has at most `n` rows before `s0`), and the forward
/// cursor at `cursor`. A hash is expanded to all its slots with the roles of every result it has.
async fn fill_index(pool: &PgPool, s0: i64, n: i64, cursor: i64) {
    let roles = "WITH roles AS (
            SELECT t.chain_id, a.addr, t.slot_number, t.tx_idx, t.tx_hash, t.slot_block_idx
              FROM rome_via.eth_block_txs t
              JOIN rome_via.evm_tx tx ON tx.chain_id = t.chain_id AND tx.tx_hash = t.tx_hash
             CROSS JOIN LATERAL (
                   SELECT tx.from_addr::text AS addr
                   UNION SELECT tx.to_addr::text
                   UNION SELECT lower((r.tx_result -> 'gas_report') ->> 'gas_recipient')
                           FROM rome_via.evm_tx_result r
                          WHERE r.chain_id = t.chain_id AND r.tx_hash = t.tx_hash) a
             WHERE t.chain_id = $1 AND a.addr IS NOT NULL),
         ranked AS (
            SELECT *, row_number() OVER (PARTITION BY addr, slot_number < $2
                                         ORDER BY slot_number DESC, tx_idx DESC) AS rn
              FROM roles)";
    sqlx::query(&format!(
        "{roles} INSERT INTO rome_via.address_txs
                (chain_id, address, slot_number, tx_idx, tx_hash, slot_block_idx)
         SELECT chain_id, addr, slot_number, tx_idx, tx_hash, slot_block_idx FROM ranked
          WHERE slot_number >= $2 OR rn <= $3"
    ))
    .bind(CHAIN)
    .bind(s0)
    .bind(n)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(&format!(
        "{roles} INSERT INTO rome_via.address_txs_cover (chain_id, address, complete, from_slot, from_tx_idx)
         SELECT $1, addr, count(*) FILTER (WHERE slot_number < $2) <= $3,
                CASE WHEN count(*) FILTER (WHERE slot_number < $2) > $3
                     THEN max(slot_number) FILTER (WHERE slot_number < $2 AND rn = $3) END,
                CASE WHEN count(*) FILTER (WHERE slot_number < $2) > $3
                     THEN max(tx_idx) FILTER (WHERE slot_number < $2 AND rn = $3) END
           FROM ranked GROUP BY addr"
    ))
    .bind(CHAIN).bind(s0).bind(n)
    .execute(pool).await.unwrap();
    // An address with no tx is complete and empty.
    sqlx::query(
        "INSERT INTO rome_via.address_txs_cover (chain_id, address, complete) VALUES ($1, $2, true)",
    )
    .bind(CHAIN).bind(NOBODY)
    .execute(pool).await.unwrap();
    sqlx::query(
        "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed)
         VALUES ($1, 'address_txs', $2)
         ON CONFLICT (chain_id, worker) DO UPDATE SET last_processed = EXCLUDED.last_processed",
    )
    .bind(CHAIN)
    .bind(cursor)
    .execute(pool)
    .await
    .unwrap();
}

async fn cover_of(pool: &PgPool, addr: &str) -> (bool, Option<i64>, Option<i32>) {
    sqlx::query_as("SELECT complete, from_slot, from_tx_idx FROM rome_via.address_txs_cover WHERE chain_id = $1 AND address = $2")
        .bind(CHAIN).bind(addr).fetch_one(pool).await.unwrap()
}

fn on(st: AppState) -> AppState {
    st.with_features(Features {
        address_txs_bounded: true,
        ..Features::default()
    })
}

/// The same state with the result join by `(tx_hash, slot)` (`address_txs_join_by_slot`).
fn by_slot(st: AppState, bounded: bool) -> AppState {
    st.with_features(Features {
        address_txs_bounded: bounded,
        address_txs_join_by_slot: true,
        ..Features::default()
    })
}

/// Every page of an address, `limit` at a time: the JSON of each page and its cursor.
async fn pages(st: &AppState, addr: &str, limit: i64) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..100 {
        let page = list_address_txs(
            State(st.clone()),
            Path(addr.to_string()),
            Query(AddressTxsQuery {
                cursor: cursor.clone(),
                limit: Some(limit),
            }),
        )
        .await
        .unwrap()
        .0;
        let v = serde_json::to_value(&page).unwrap();
        cursor = v["nextCursor"].as_str().map(str::to_string);
        out.push(v);
        if cursor.is_none() {
            return out;
        }
    }
    panic!("never ended");
}

fn hashes(pages: &[serde_json::Value]) -> Vec<String> {
    pages
        .iter()
        .flat_map(|p| {
            p["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t["hash"].as_str().unwrap().to_string())
        })
        .collect()
}

const SMALL: &str = "0x00000000000000000000000000000000000000d4";

/// `SMALL` is a party to three txs only, all before any start slot used below.
async fn seed_small(pool: &PgPool) {
    for (slot, n) in [(5002i64, 50u32), (5007, 51), (5011, 52)] {
        tx(pool, slot, 7, n, SMALL, Some(B), None).await;
    }
}

/// A tx A is not a party to, and its hash: the marker row below points at it.
const MARKER_HASH: u32 = 28;

/// A row only the index has, in the covered range of A: the page that carries it came from the index.
async fn mark_index(pool: &PgPool) -> String {
    sqlx::query(
        "INSERT INTO rome_via.address_txs (chain_id, address, slot_number, tx_idx, tx_hash, slot_block_idx)
         VALUES ($1, $2, 5018, 9, $3, 0)",
    )
    .bind(CHAIN).bind(A).bind(hash(MARKER_HASH))
    .execute(pool).await.unwrap();
    hash(MARKER_HASH)
}

const ADDRS: [&str; 5] = [A, B, C, SMALL, NOBODY];

async fn same_pages(db: &TestDb, what: &str) {
    for by_slot_join in [false, true] {
        let off = if by_slot_join {
            by_slot(state(db.pool.clone(), CHAIN), false)
        } else {
            state(db.pool.clone(), CHAIN)
        };
        let bounded = if by_slot_join {
            by_slot(state(db.pool.clone(), CHAIN), true)
        } else {
            on(state(db.pool.clone(), CHAIN))
        };
        for addr in ADDRS {
            for limit in [1, 3, 4, 7, 50] {
                assert_eq!(
                    pages(&bounded, addr, limit).await,
                    pages(&off, addr, limit).await,
                    "{what}: address {addr}, limit {limit}, slot join {by_slot_join}: same items, order and cursors"
                );
            }
        }
    }
}

#[tokio::test]
async fn the_bounded_feed_is_the_original_feed_page_for_page_inside_and_beyond_the_covered_range() {
    // S0 = 5015, N = 4: A (20 txs) holds slots 5011.. only; B and C too; SMALL (3 txs) is complete.
    let Some(db) = TestDb::new("addrbounded").await else {
        return;
    };
    seed(&db.pool).await;
    seed_small(&db.pool).await;
    fill_index(&db.pool, 5015, 4, 5019).await;
    assert_eq!(
        cover_of(&db.pool, SMALL).await,
        (true, None, None),
        "three txs: the whole history"
    );
    let a = cover_of(&db.pool, A).await;
    assert!(
        !a.0 && a.1 == Some(5011),
        "A: complete from its 4th newest tx before S0, {a:?}"
    );
    same_pages(&db, "S0 5015, N 4").await;

    // Not vacuous: A has more txs than the table holds, and every page of SMALL is the index's.
    let indexed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM rome_via.address_txs WHERE chain_id = $1 AND address = $2",
    )
    .bind(CHAIN)
    .bind(A)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert!(indexed < 20, "A: {indexed} of 20 rows indexed");
    assert_eq!(
        hashes(&pages(&on(state(db.pool.clone(), CHAIN)), A, 4).await).len(),
        20,
        "the whole feed of A"
    );
}

#[tokio::test]
async fn every_cover_shape_gives_the_original_pages() {
    for (s0, n) in [
        (5000i64, 1i64),
        (5010, 3),
        (5019, 2),
        (5005, 100),
        (6000, 5),
    ] {
        let Some(db) = TestDb::new("addrbounded").await else {
            return;
        };
        seed(&db.pool).await;
        seed_small(&db.pool).await;
        seed_multi_slot_hash(&db.pool).await;
        fill_index(&db.pool, s0, n, 5019).await;
        same_pages(&db, &format!("S0 {s0}, N {n}")).await;
    }
}

#[tokio::test]
async fn txs_above_the_forward_cursor_are_on_the_page_as_on_the_original_path() {
    // The forward fill has reached slot 5014 only: slots 5015..=5019 come from the tail.
    let Some(db) = TestDb::new("addrbounded").await else {
        return;
    };
    seed(&db.pool).await;
    seed_small(&db.pool).await;
    fill_index(&db.pool, 5008, 3, 5019).await;
    sqlx::query("DELETE FROM rome_via.address_txs WHERE chain_id = $1 AND slot_number > 5014")
        .bind(CHAIN)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE rome_via.enrich_cursors SET last_processed = 5014 WHERE chain_id = $1 AND worker = 'address_txs'")
        .bind(CHAIN).execute(&db.pool).await.unwrap();
    same_pages(&db, "forward cursor 5014").await;
    let page1 = pages(&on(state(db.pool.clone(), CHAIN)), A, 3).await;
    let slots: Vec<i64> = page1[0]["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["blockNumber"].as_i64().unwrap() - 900 + 5000)
        .collect();
    assert!(
        slots.iter().all(|s| *s > 5014),
        "page 1 of A is entirely the newest, unindexed txs: {slots:?}"
    );
}

/// One hash in three slots, a result in each, a fee recipient (A) in the third only: the index
/// expands the hash to every slot, the result join decides the rows.
async fn seed_multi_slot_hash(pool: &PgPool) -> String {
    let h = hash(100);
    for (slot, idx) in [(5003i64, 7i32), (5008, 7), (5012, 7)] {
        sqlx::query("INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx) VALUES ($1, $2, 0, $3, $4)")
            .bind(CHAIN).bind(slot).bind(&h).bind(idx).execute(pool).await.unwrap();
        let result = if slot == 5012 {
            serde_json::json!({ "exit_reason": { "code": 0 }, "gas_report": { "gas_recipient": A } })
        } else {
            serde_json::json!({ "exit_reason": { "code": 0 }, "gas_report": { "gas_used": slot } })
        };
        sqlx::query("INSERT INTO rome_via.evm_tx_result (chain_id, slot_number, tx_hash, tx_result) VALUES ($1, $2, $3, $4)")
            .bind(CHAIN).bind(slot).bind(&h).bind(result).execute(pool).await.unwrap();
    }
    sqlx::query("INSERT INTO rome_via.evm_tx (chain_id, tx_hash, from_addr, to_addr, value_wei) VALUES ($1, $2, $3, $4, 1)")
        .bind(CHAIN).bind(&h).bind(C).bind(B).execute(pool).await.unwrap();
    h
}

#[tokio::test]
async fn a_hash_in_several_slots_gives_the_original_rows_with_the_slot_join_off_and_on() {
    let Some(db) = TestDb::new("addrbounded").await else {
        return;
    };
    seed(&db.pool).await;
    seed_small(&db.pool).await;
    let h = seed_multi_slot_hash(&db.pool).await;
    fill_index(&db.pool, 5010, 100, 5019).await;
    let in_a: i64 = sqlx::query_scalar("SELECT count(*) FROM rome_via.address_txs WHERE chain_id = $1 AND address = $2 AND tx_hash = $3")
        .bind(CHAIN).bind(A).bind(&h).fetch_one(&db.pool).await.unwrap();
    assert_eq!(
        in_a, 3,
        "A is the fee recipient of one result: the hash is listed in all three of its slots"
    );
    same_pages(&db, "multi-slot hash, whole history indexed").await;

    // Not vacuous: the old join really multiplies (3 slots x 3 results), the slot join does not.
    let off = state(db.pool.clone(), CHAIN);
    let count = |p: Vec<serde_json::Value>| hashes(&p).iter().filter(|x| **x == h).count();
    assert_eq!(count(pages(&on(off.clone()), A, 50).await), 9);
    assert_eq!(count(pages(&by_slot(off, true), A, 50).await), 3);
}

#[tokio::test]
async fn the_index_is_used_only_when_on_caught_up_and_covered() {
    let Some(db) = TestDb::new("addrbounded").await else {
        return;
    };
    seed(&db.pool).await;
    fill_index(&db.pool, 5015, 4, 5019).await;
    // A row only the index has, in A's covered range, and another for NOBODY (complete, no txs)
    // far below the lagging cursor used further down.
    let marker = mark_index(&db.pool).await;
    sqlx::query(
        "INSERT INTO rome_via.address_txs (chain_id, address, slot_number, tx_idx, tx_hash, slot_block_idx)
         VALUES ($1, $2, 4000, 1, $3, 0)",
    )
    .bind(CHAIN).bind(NOBODY).bind(&marker)
    .execute(&db.pool).await.unwrap();
    let first_page =
        |st: AppState, addr: &'static str| async move { hashes(&pages(&st, addr, 4).await[..1]) };

    let off = state(db.pool.clone(), CHAIN);
    assert!(
        !first_page(off.clone(), A).await.contains(&marker),
        "switch off: the original query"
    );
    assert!(first_page(off.clone(), NOBODY).await.is_empty());

    let bounded = on(off.clone());
    assert!(
        first_page(bounded.clone(), A).await.contains(&marker),
        "on, caught up, covered: the index"
    );
    assert_eq!(
        first_page(bounded.clone(), NOBODY).await,
        vec![marker.clone()]
    );

    // The forward fill trails the head by more than the setting: the original query answers again.
    sqlx::query("UPDATE rome_via.enrich_cursors SET last_processed = 5019 - 601 WHERE chain_id = $1 AND worker = 'address_txs'")
        .bind(CHAIN).execute(&db.pool).await.unwrap();
    assert!(
        first_page(bounded.clone(), NOBODY).await.is_empty(),
        "trailing fill: the original query"
    );
    let lenient = bounded.clone().with_address_txs_max_lag_slots(601);
    assert_eq!(
        first_page(lenient, NOBODY).await,
        vec![marker.clone()],
        "within the lag setting: the index"
    );
    sqlx::query("UPDATE rome_via.enrich_cursors SET last_processed = 5019 WHERE chain_id = $1 AND worker = 'address_txs'")
        .bind(CHAIN).execute(&db.pool).await.unwrap();

    // An address without a cover record is not filled yet: the original query.
    sqlx::query("DELETE FROM rome_via.address_txs_cover WHERE chain_id = $1 AND address = $2")
        .bind(CHAIN)
        .bind(A)
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        !first_page(bounded.clone(), A).await.contains(&marker),
        "no cover record: the original query"
    );
    sqlx::query("INSERT INTO rome_via.address_txs_cover (chain_id, address, complete, from_slot, from_tx_idx) VALUES ($1, $2, false, 5011, 0)")
        .bind(CHAIN).bind(A).execute(&db.pool).await.unwrap();
    assert!(
        first_page(bounded.clone(), A).await.contains(&marker),
        "a cover record: the index"
    );

    // Pages that reach below the cover (5011) come from the original query: the feed of A, plus
    // the marker row that only the first page carries.
    let all = hashes(&pages(&bounded, A, 4).await);
    assert_eq!(all.len(), 20 + 1);
    assert_eq!(all.iter().filter(|h| **h == marker).count(), 1);

    // No worker cursor row at all (the worker never ran): the original query.
    sqlx::query(
        "DELETE FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = 'address_txs'",
    )
    .bind(CHAIN)
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(
        !first_page(bounded.clone(), A).await.contains(&marker),
        "no worker cursor: the original query"
    );
    assert!(first_page(bounded, NOBODY).await.is_empty());
}

#[tokio::test]
async fn an_empty_chain_answers_an_empty_page_either_way() {
    let Some(db) = TestDb::new("addrbounded").await else {
        return;
    };
    let off = state(db.pool.clone(), CHAIN);
    for st in [off.clone(), on(off)] {
        let p = pages(&st, A, 5).await;
        assert_eq!(p.len(), 1);
        assert!(p[0]["items"].as_array().unwrap().is_empty());
        assert_eq!(p[0]["hasMore"], false);
    }
}

#[tokio::test]
async fn a_bounded_page_reads_address_txs_by_a_backward_scan_of_its_pkey_with_no_seq_scan() {
    let Some(db) = TestDb::new("addrbounded").await else {
        return;
    };
    seed(&db.pool).await;
    fill_index(&db.pool, 5015, 4, 5019).await;
    sqlx::query("ANALYZE rome_via.address_txs")
        .execute(&db.pool)
        .await
        .unwrap();

    // On one connection, with the planner kept off a sequential scan (the table is tiny): the page
    // must be read in index order and stop at the LIMIT, whatever the size of the address.
    let mut conn = db.pool.acquire().await.unwrap();
    sqlx::query("SET enable_seqscan = off")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("SET enable_bitmapscan = off")
        .execute(&mut *conn)
        .await
        .unwrap();
    let plan: Vec<String> = sqlx::query_scalar(&format!(
        "EXPLAIN (COSTS OFF) {} SELECT * FROM page",
        rome_via_api::api::addresses::ADDRESS_TXS_BOUNDED_PAGE
    ))
    .bind(CHAIN)
    .bind(A)
    .bind(51i64)
    .bind(i64::MAX)
    .bind(i32::MAX)
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    let plan = plan.join("\n");
    assert!(
        plan.contains("Index Scan Backward using address_txs_pkey"),
        "plan:\n{plan}"
    );
    assert!(!plan.contains("Seq Scan on address_txs"), "plan:\n{plan}");
}

#[test]
fn a_cover_serves_a_page_only_when_the_page_lies_within_it() {
    let full = Cover { from: None };
    assert!(
        full.serves(&[], 51),
        "a complete address serves any page, short or empty"
    );
    assert!(full.serves(&[(9, 1)], 51));

    let part = Cover {
        from: Some((100, 3)),
    };
    let p = |v: &[(i64, i32)]| part.serves(v, 3);
    assert!(
        p(&[(120, 0), (110, 0), (100, 3)]),
        "a full page ending exactly at the cover position"
    );
    assert!(
        p(&[(120, 0), (110, 0), (100, 9)]),
        "above the position within the slot"
    );
    assert!(
        !p(&[(120, 0), (110, 0), (100, 2)]),
        "ends below the position"
    );
    assert!(
        !p(&[(120, 0), (110, 0)]),
        "a short page reaches below what the index holds"
    );
    assert!(!p(&[]));
    // Rows the decoration multiplied (a hash in several slots) count once per position.
    assert!(!p(&[(120, 0), (120, 0), (120, 0)]));
    assert!(p(&[(120, 0), (120, 0), (110, 0), (105, 0)]));
}

#[test]
fn with_the_switch_off_the_list_sql_is_byte_for_byte_the_live_text() {
    // The two fixtures are the text `address_txs_sql` has with the switch off.
    assert_eq!(
        address_txs_sql(false),
        include_str!("fixtures/address_txs_sql_by_hash.txt")
    );
    assert_eq!(
        address_txs_sql(true),
        include_str!("fixtures/address_txs_sql_by_slot.txt")
    );
    // The bounded text shares the decoration and the join of the original.
    for by_slot_join in [false, true] {
        let original = address_txs_sql(by_slot_join);
        let bounded = address_txs_bounded_sql(by_slot_join);
        let decoration = &original[original.find("         SELECT tx.tx_hash,").unwrap()..];
        assert!(bounded.ends_with(decoration), "slot join {by_slot_join}");
    }
}

#[tokio::test]
async fn with_the_switch_off_the_list_touches_none_of_the_new_tables() {
    let Some(db) = TestDb::new("addrbounded").await else {
        return;
    };
    seed(&db.pool).await;
    let off = state(db.pool.clone(), CHAIN);
    let before = pages(&off, A, 7).await;
    sqlx::query("DROP TABLE rome_via.address_txs_cover")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("DROP TABLE rome_via.address_txs")
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        pages(&off, A, 7).await,
        before,
        "the list answers without either table"
    );
}

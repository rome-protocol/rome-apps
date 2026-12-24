// The `address_txs` forward fill writes, from the start slot S0 on, exactly the txs the address feed
// finds for an address through its three matches (sender, recipient, fee recipient), one row per
// address and tx, whatever the window size, a hash that sits in several slots in all of them, and a
// pass run twice changes nothing. The history fill adds, per address, its newest N txs before S0
// and a cover record that says from where down the table is complete. Each test has its own
// database (tests/support); skips without Postgres outside CI.

mod support;

use std::collections::{BTreeSet, HashSet};

use rome_via_enrich::workers::address_txs::{start_slot, step, Settings, START_WORKER, WORKER};
use rome_via_enrich::workers::address_txs_history::{self as history, groups};
use sqlx::postgres::PgConnectOptions;
use sqlx::PgPool;
use sqlx::{Connection, PgConnection};
use support::TestDb;

const CHAIN: i64 = 992001;

const A: &str = "0x00000000000000000000000000000000000000a1";
const B: &str = "0x00000000000000000000000000000000000000b2";
const C: &str = "0x00000000000000000000000000000000000000c3";
const D: &str = "0x00000000000000000000000000000000000000d4";

fn hash(n: u32) -> String {
    format!("0x{n:064x}")
}

/// One tx: its block row, and (unless `evm_tx` is None) its decoded row and result.
async fn tx(
    pool: &PgPool,
    slot: i64,
    tx_idx: i32,
    n: u32,
    evm_tx: Option<(Option<&str>, Option<&str>)>,
    fee: Option<&str>,
) {
    let h = hash(n);
    sqlx::query(
        "INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx)
         VALUES ($1, $2, 0, $3, $4)",
    )
    .bind(CHAIN)
    .bind(slot)
    .bind(&h)
    .bind(tx_idx)
    .execute(pool)
    .await
    .unwrap();
    if let Some((from, to)) = evm_tx {
        sqlx::query(
            "INSERT INTO rome_via.evm_tx (chain_id, tx_hash, from_addr, to_addr) VALUES ($1, $2, $3, $4)",
        )
        .bind(CHAIN)
        .bind(&h)
        .bind(from)
        .bind(to)
        .execute(pool)
        .await
        .unwrap();
    }
    if let Some(fee) = fee {
        // Mixed case on purpose: the feed lowercases the recipient before it compares.
        let result = serde_json::json!({ "gas_report": { "gas_recipient": fee.to_uppercase().replacen("0X", "0x", 1) } });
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

async fn seed(pool: &PgPool) {
    // slots 1000..=1011, two txs in some slots. Roles of A, B, C, D:
    tx(pool, 1000, 0, 1, Some((Some(A), Some(B))), Some(C)).await; // all three roles, three addresses
    tx(pool, 1000, 1, 2, Some((Some(A), Some(A))), None).await; // from == to
    tx(pool, 1001, 0, 3, Some((Some(B), Some(A))), Some(A)).await; // A is recipient AND fee recipient
    tx(pool, 1002, 0, 4, Some((Some(C), None)), None).await; // creation: no recipient
    tx(pool, 1003, 0, 5, Some((Some(D), Some(B))), Some(D)).await; // from == fee recipient
    tx(pool, 1004, 0, 6, None, Some(A)).await; // no evm_tx row: not in the feed
    tx(pool, 1005, 0, 7, Some((Some(A), Some(C))), None).await; // no result row
    tx(pool, 1006, 2, 8, Some((Some(B), Some(C))), Some(B)).await;
    tx(pool, 1006, 1, 9, Some((Some(C), Some(B))), None).await;
    tx(pool, 1008, 0, 10, Some((Some(A), Some(B))), None).await;
    tx(pool, 1011, 0, 11, Some((Some(D), Some(A))), Some(C)).await;
}

/// The feed's `hit` CTE of `list_address_txs`, narrowed to what the feed shows: a hit that has an
/// `eth_block_txs` row and an `evm_tx` row, as `(slot, tx_idx, tx_hash)`.
async fn old_feed_set(pool: &PgPool, addr: &str) -> BTreeSet<(i64, i32, String)> {
    let rows: Vec<(i64, i32, String)> = sqlx::query_as(
        "WITH hit AS MATERIALIZED (
                  SELECT tx_hash FROM rome_via.evm_tx WHERE chain_id = $1 AND from_addr = $2
                  UNION
                  SELECT tx_hash FROM rome_via.evm_tx WHERE chain_id = $1 AND to_addr = $2
                  UNION
                  SELECT tx_hash FROM rome_via.evm_tx_result
                   WHERE chain_id = $1
                     AND lower((tx_result -> 'gas_report') ->> 'gas_recipient') = $2
              )
         SELECT ebt.slot_number, ebt.tx_idx, ebt.tx_hash
           FROM hit
           JOIN rome_via.eth_block_txs ebt ON ebt.tx_hash = hit.tx_hash AND ebt.chain_id = $1
           JOIN rome_via.evm_tx tx ON tx.tx_hash = hit.tx_hash AND tx.chain_id = $1",
    )
    .bind(CHAIN)
    .bind(addr)
    .fetch_all(pool)
    .await
    .unwrap();
    rows.into_iter().collect()
}

async fn table_set(pool: &PgPool, addr: &str) -> BTreeSet<(i64, i32, String)> {
    let rows: Vec<(i64, i32, String)> = sqlx::query_as(
        "SELECT slot_number, tx_idx, tx_hash FROM rome_via.address_txs
          WHERE chain_id = $1 AND address = $2",
    )
    .bind(CHAIN)
    .bind(addr)
    .fetch_all(pool)
    .await
    .unwrap();
    rows.into_iter().collect()
}

async fn count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM rome_via.address_txs WHERE chain_id = $1")
        .bind(CHAIN)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn cursor(pool: &PgPool) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2",
    )
    .bind(CHAIN)
    .bind(WORKER)
    .fetch_one(pool)
    .await
    .unwrap()
}

fn settings(batch_rows: i64, overlap_slots: i64) -> Settings {
    Settings {
        batch_rows,
        overlap_slots,
        ..Settings::default()
    }
}

/// Fixes S0 as the first forward pass would, at `slot`, with the cursor just below it.
async fn start_at(pool: &PgPool, slot: i64) {
    sqlx::query(
        "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed) VALUES ($1, $2, $3)",
    )
    .bind(CHAIN)
    .bind(START_WORKER)
    .bind(slot)
    .execute(pool)
    .await
    .unwrap();
}

/// Runs passes until caught up; returns how many it took.
async fn catch_up(pool: &PgPool, s: &Settings) -> usize {
    for n in 1..=200 {
        if step(pool, CHAIN, s).await.expect("pass").caught_up() {
            return n;
        }
    }
    panic!("never caught up");
}

#[tokio::test]
async fn the_table_holds_the_feeds_set_for_every_address_and_every_window_size() {
    for (batch, overlap) in [(1i64, 0i64), (3, 2), (20_000, 16)] {
        let Some(db) = TestDb::new("addrtxs").await else {
            return;
        };
        seed(&db.pool).await;
        start_at(&db.pool, 1000).await;
        let rounds = catch_up(&db.pool, &settings(batch, overlap)).await;
        if batch == 1 {
            assert!(
                rounds > 5,
                "one slot per pass walks the range in several passes"
            );
        }
        for addr in [A, B, C, D, "0x00000000000000000000000000000000000000ee"] {
            assert_eq!(
                table_set(&db.pool, addr).await,
                old_feed_set(&db.pool, addr).await,
                "address {addr}, window of {batch} txs"
            );
        }
        // Spot checks, so that the sets are not both empty and the roles collapse to one row:
        // A holds tx 1 (from), 2 (from == to: one row), 3 (to and fee: one row), 7, 10 and 11.
        let mut got = Vec::new();
        for a in [A, B, C, D] {
            got.push(table_set(&db.pool, a).await.len());
        }
        assert_eq!(got, [6, 6, 6, 2]);
        assert!(
            table_set(&db.pool, A).await.iter().all(|r| r.2 != hash(6)),
            "no evm_tx row: no feed row"
        );
        assert_eq!(count(&db.pool).await, 20);
    }
}

#[tokio::test]
async fn a_second_pass_changes_nothing_and_the_cursor_only_moves_forward() {
    let Some(db) = TestDb::new("addrtxs").await else {
        return;
    };
    seed(&db.pool).await;
    start_at(&db.pool, 1000).await;
    let s = settings(4, 2);
    catch_up(&db.pool, &s).await;
    let before = count(&db.pool).await;
    let c1 = cursor(&db.pool).await;
    let again = step(&db.pool, CHAIN, &s).await.unwrap();
    assert_eq!(again.rows, 0, "an overlap re-read writes no new row");
    assert_eq!(count(&db.pool).await, before);
    assert_eq!(cursor(&db.pool).await, c1);
    assert_eq!(c1, 1011, "the cursor stands at the head once caught up");
}

#[tokio::test]
async fn a_tx_whose_rows_land_late_is_picked_up_inside_the_overlap() {
    let Some(db) = TestDb::new("addrtxs").await else {
        return;
    };
    seed(&db.pool).await;
    start_at(&db.pool, 1000).await;
    let s = settings(20_000, 16);
    catch_up(&db.pool, &s).await;

    // A new block row arrives first; its evm_tx row and result land after the pass that saw it.
    tx(&db.pool, 1012, 0, 12, None, None).await;
    step(&db.pool, CHAIN, &s).await.unwrap();
    assert!(table_set(&db.pool, D).await.iter().all(|r| r.2 != hash(12)));
    sqlx::query("INSERT INTO rome_via.evm_tx (chain_id, tx_hash, from_addr, to_addr) VALUES ($1, $2, $3, $4)")
        .bind(CHAIN)
        .bind(hash(12))
        .bind(D)
        .bind(B)
        .execute(&db.pool)
        .await
        .unwrap();
    // The next pass reads back over the overlap, even though no new slot arrived.
    let st = step(&db.pool, CHAIN, &s).await.unwrap();
    assert_eq!(st.rows, 2, "sender and recipient of the late tx");
    for addr in [D, B] {
        assert_eq!(
            table_set(&db.pool, addr).await,
            old_feed_set(&db.pool, addr).await
        );
    }
}

#[tokio::test]
async fn an_empty_chain_does_nothing() {
    let Some(db) = TestDb::new("addrtxs").await else {
        return;
    };
    let st = step(&db.pool, CHAIN, &Settings::default()).await.unwrap();
    assert_eq!((st.rows, st.head), (0, None));
    assert!(st.caught_up());
    assert_eq!(count(&db.pool).await, 0);
}

async fn set_sync_cursor(pool: &PgPool, table: &str, slot: i64) {
    sqlx::query(
        "INSERT INTO rome_via.sync_cursors (chain_id, table_name, last_synced_slot)
         VALUES ($1, $2, $3)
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
async fn a_window_never_passes_the_evm_tx_copy_even_when_its_rows_land_long_after_the_overlap() {
    let Some(db) = TestDb::new("addrtxs").await else {
        return;
    };
    seed(&db.pool).await;
    start_at(&db.pool, 1000).await;
    let s = settings(20_000, 2); // an overlap far shorter than the gap below
    set_sync_cursor(&db.pool, "evm_tx", 1011).await;
    set_sync_cursor(&db.pool, "evm_tx_result", 1011).await;
    catch_up(&db.pool, &s).await;

    // via-sync copied the block rows of slots 1012..=1030 but not their evm_tx rows yet.
    for (i, slot) in (1012..=1030i64).enumerate() {
        tx(&db.pool, slot, 0, 100 + i as u32, None, None).await;
    }
    for _ in 0..5 {
        let st = step(&db.pool, CHAIN, &s).await.unwrap();
        assert_eq!(st.head, Some(1011), "the head is held to the evm_tx copy");
        assert!(st.caught_up());
    }
    assert_eq!(
        cursor(&db.pool).await,
        1011,
        "the cursor does not pass the evm_tx copy"
    );

    // The evm_tx rows land much later than the overlap (30 slots); then the copy moves on.
    for (i, slot) in (1012..=1030i64).enumerate() {
        let _ = slot;
        sqlx::query("INSERT INTO rome_via.evm_tx (chain_id, tx_hash, from_addr, to_addr) VALUES ($1, $2, $3, $4)")
            .bind(CHAIN)
            .bind(hash(100 + i as u32))
            .bind(D)
            .bind(B)
            .execute(&db.pool)
            .await
            .unwrap();
    }
    set_sync_cursor(&db.pool, "evm_tx", 1030).await;
    set_sync_cursor(&db.pool, "evm_tx_result", 1030).await;
    catch_up(&db.pool, &s).await;
    assert_eq!(cursor(&db.pool).await, 1030);
    for addr in [A, B, C, D] {
        assert_eq!(
            table_set(&db.pool, addr).await,
            old_feed_set(&db.pool, addr).await,
            "address {addr}"
        );
    }
    assert!(
        table_set(&db.pool, D).await.iter().any(|r| r.0 == 1012),
        "the late tx of slot 1012 is there"
    );
}

#[tokio::test]
async fn the_slowest_of_the_two_copies_caps_the_window() {
    let Some(db) = TestDb::new("addrtxs").await else {
        return;
    };
    seed(&db.pool).await;
    start_at(&db.pool, 1000).await;
    set_sync_cursor(&db.pool, "evm_tx", 1011).await;
    set_sync_cursor(&db.pool, "evm_tx_result", 1004).await;
    let st = step(&db.pool, CHAIN, &settings(20_000, 0)).await.unwrap();
    assert_eq!((st.head, st.cursor), (Some(1004), 1004));
}

// ── start slot, expansion of multi-slot hashes ────────────────────────────────────────────────

#[tokio::test]
async fn the_first_pass_fixes_s0_at_the_head_and_a_cursor_reset_refills_from_it() {
    let Some(db) = TestDb::new("addrtxs").await else {
        return;
    };
    seed(&db.pool).await;
    let s = settings(20_000, 16);
    assert_eq!(start_slot(&db.pool, CHAIN).await.unwrap(), None);

    let st = step(&db.pool, CHAIN, &s).await.unwrap();
    assert_eq!(
        start_slot(&db.pool, CHAIN).await.unwrap(),
        Some(1011),
        "S0 = the head of the first pass"
    );
    assert_eq!(
        (st.cursor, st.rows),
        (1011, 3),
        "only slot 1011: sender, recipient and fee recipient of tx 11"
    );
    assert_eq!(
        count(&db.pool).await,
        3,
        "nothing below S0 is written, whatever the overlap"
    );

    tx(&db.pool, 1012, 0, 20, Some((Some(A), Some(B))), None).await;
    tx(&db.pool, 1013, 0, 21, Some((Some(D), Some(A))), None).await;
    catch_up(&db.pool, &s).await;
    assert_eq!(cursor(&db.pool).await, 1013);
    let after = count(&db.pool).await;
    assert_eq!(after, 3 + 2 + 2);

    // An operator resets the forward cursor: the fill restarts at S0, not at a new head.
    sqlx::query("DELETE FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2")
        .bind(CHAIN)
        .bind(WORKER)
        .execute(&db.pool)
        .await
        .unwrap();
    tx(&db.pool, 1014, 0, 22, Some((Some(B), Some(B))), None).await;
    catch_up(&db.pool, &s).await;
    assert_eq!(
        start_slot(&db.pool, CHAIN).await.unwrap(),
        Some(1011),
        "S0 never moves"
    );
    assert_eq!(cursor(&db.pool).await, 1014);
    assert_eq!(count(&db.pool).await, after + 1);
    for addr in [A, B, D] {
        let post: BTreeSet<_> = old_feed_set(&db.pool, addr)
            .await
            .into_iter()
            .filter(|r| r.0 >= 1011)
            .collect();
        assert_eq!(
            table_set(&db.pool, addr).await,
            post,
            "address {addr}: every tx from S0 on"
        );
    }
}

#[tokio::test]
async fn a_hash_in_several_slots_gets_its_rows_in_all_of_them_with_every_roles_address() {
    let Some(db) = TestDb::new("addrtxs").await else {
        return;
    };
    // One hash in slot 1000 (A -> B, no result) and again in slot 1500, where its result names C.
    tx(&db.pool, 1000, 0, 30, Some((Some(A), Some(B))), None).await;
    sqlx::query(
        "INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx)
         VALUES ($1, 1500, 0, $2, 3)",
    )
    .bind(CHAIN)
    .bind(hash(30))
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rome_via.evm_tx_result (chain_id, slot_number, tx_hash, tx_result) VALUES ($1, 1500, $2, $3)",
    )
    .bind(CHAIN)
    .bind(hash(30))
    .bind(serde_json::json!({ "gas_report": { "gas_recipient": C } }))
    .execute(&db.pool)
    .await
    .unwrap();
    start_at(&db.pool, 1499).await; // S0 = 1499: only slot 1500 is in the window
    catch_up(&db.pool, &settings(20_000, 16)).await;
    for addr in [A, B, C] {
        let want = old_feed_set(&db.pool, addr).await;
        assert_eq!(
            want.len(),
            2,
            "the feed lists the hash in both slots for {addr}"
        );
        assert_eq!(
            table_set(&db.pool, addr).await,
            want,
            "address {addr}: both slots, by the feed's hash match"
        );
    }
}

#[tokio::test]
async fn a_window_holds_about_batch_rows_txs_and_never_splits_a_slot() {
    let Some(db) = TestDb::new("addrtxs").await else {
        return;
    };
    seed(&db.pool).await;
    start_at(&db.pool, 1000).await;
    // Slot 1006 holds two txs; with 3 txs per window the passes end at slots holding the 3rd, 6th... tx.
    let s = settings(3, 0);
    let mut cursors = Vec::new();
    for _ in 0..20 {
        let st = step(&db.pool, CHAIN, &s).await.unwrap();
        cursors.push(st.cursor);
        if st.caught_up() {
            break;
        }
    }
    // Txs by slot: 1000:2, 1001, 1002, 1003, 1004, 1005, 1006:2, 1008, 1011.
    assert_eq!(cursors, vec![1001, 1004, 1006, 1011], "{cursors:?}");
}

// ── the history fill and the cover record ─────────────────────────────────────────────────────

const NOBODY: &str = "0x00000000000000000000000000000000000000ee";

async fn add_stats(pool: &PgPool, addrs: &[&str]) {
    for a in addrs {
        sqlx::query(
            "INSERT INTO rome_via.address_stats (chain_id, address, tx_count) VALUES ($1, $2, 1)
             ON CONFLICT DO NOTHING",
        )
        .bind(CHAIN)
        .bind(a)
        .execute(pool)
        .await
        .unwrap();
    }
}

async fn conn(pool: &PgPool) -> PgConnection {
    let opts: PgConnectOptions = (*pool.connect_options()).clone();
    PgConnection::connect_with(&opts).await.unwrap()
}

async fn cover(pool: &PgPool, addr: &str) -> Option<(bool, Option<i64>, Option<i32>)> {
    sqlx::query_as(
        "SELECT complete, from_slot, from_tx_idx FROM rome_via.address_txs_cover
          WHERE chain_id = $1 AND address = $2",
    )
    .bind(CHAIN)
    .bind(addr)
    .fetch_optional(pool)
    .await
    .unwrap()
}

/// What the index and the cover must hold for `addr`: every feed row from `s0` on, plus the newest
/// `n` before it; complete when there are at most `n` before it.
async fn expected(
    pool: &PgPool,
    addr: &str,
    s0: i64,
    n: usize,
) -> (
    BTreeSet<(i64, i32, String)>,
    (bool, Option<i64>, Option<i32>),
) {
    let all = old_feed_set(pool, addr).await;
    let mut pre: Vec<_> = all.iter().filter(|r| r.0 < s0).cloned().collect();
    pre.sort_by(|a, b| (b.0, b.1).cmp(&(a.0, a.1)));
    let mut want: BTreeSet<_> = all.iter().filter(|r| r.0 >= s0).cloned().collect();
    want.extend(pre.iter().take(n).cloned());
    let cov = if pre.len() <= n {
        (true, None, None)
    } else {
        (false, Some(pre[n - 1].0), Some(pre[n - 1].1))
    };
    (want, cov)
}

/// Seeds the chain, fixes S0 with a first forward pass (at the head, 1011), adds txs after it and
/// catches the forward fill up. Returns S0.
async fn seed_with_s0(pool: &PgPool) -> i64 {
    seed(pool).await;
    let s = settings(20_000, 16);
    step(pool, CHAIN, &s).await.unwrap();
    let s0 = start_slot(pool, CHAIN).await.unwrap().unwrap();
    tx(pool, 1012, 0, 20, Some((Some(A), Some(B))), Some(C)).await;
    tx(pool, 1013, 0, 21, Some((Some(D), Some(A))), None).await;
    tx(pool, 1015, 0, 22, Some((Some(B), Some(B))), None).await;
    catch_up(pool, &s).await;
    s0
}

fn hs(newest: i64) -> history::Settings {
    history::Settings {
        newest,
        pause: std::time::Duration::from_millis(0),
        ..history::Settings::default()
    }
}

#[tokio::test]
async fn history_keeps_the_newest_n_before_s0_and_a_cover_that_says_from_where() {
    for n in [1i64, 2, 3, 100] {
        let Some(db) = TestDb::new("addrtxs").await else {
            return;
        };
        let s0 = seed_with_s0(&db.pool).await;
        assert_eq!(s0, 1011);
        add_stats(&db.pool, &[A, B, C, D, NOBODY]).await;
        let mut c = conn(&db.pool).await;
        let done = history::sweep(&mut c, CHAIN, s0, &hs(n), &mut Default::default())
            .await
            .unwrap();
        assert_eq!((done.covered, done.skipped), (5, 0));
        for addr in [A, B, C, D, NOBODY] {
            let (want_rows, want_cover) = expected(&db.pool, addr, s0, n as usize).await;
            assert_eq!(
                table_set(&db.pool, addr).await,
                want_rows,
                "address {addr}, N {n}: the rows"
            );
            assert_eq!(
                cover(&db.pool, addr).await,
                Some(want_cover),
                "address {addr}, N {n}: the cover"
            );
        }
        // Not vacuous: with N = 2 the address A has older txs that are NOT in the table, and with
        // N = 100 every address is complete.
        if n == 2 {
            assert_eq!(cover(&db.pool, A).await.map(|c| c.0), Some(false));
            assert!(table_set(&db.pool, A).await.len() < old_feed_set(&db.pool, A).await.len());
        }
        if n == 100 {
            for addr in [A, B, C, D, NOBODY] {
                assert_eq!(cover(&db.pool, addr).await, Some((true, None, None)));
                assert_eq!(
                    table_set(&db.pool, addr).await,
                    old_feed_set(&db.pool, addr).await
                );
            }
        }
        // An address with no txs at all is complete and empty: its pages need no original query.
        assert_eq!(cover(&db.pool, NOBODY).await, Some((true, None, None)));
    }
}

#[tokio::test]
async fn history_is_resumable_idempotent_and_the_same_in_small_groups() {
    let Some(db) = TestDb::new("addrtxs").await else {
        return;
    };
    let s0 = seed_with_s0(&db.pool).await;
    add_stats(&db.pool, &[A, B, C, D, NOBODY]).await;
    let mut c = conn(&db.pool).await;
    // One address per fetch and per statement.
    let small = history::Settings {
        page: 1,
        group_rows: 1,
        ..hs(2)
    };
    let done = history::sweep(&mut c, CHAIN, s0, &small, &mut Default::default())
        .await
        .unwrap();
    assert_eq!(done.covered, 5);
    let mut first = Vec::new();
    for addr in [A, B, C, D, NOBODY] {
        first.push((table_set(&db.pool, addr).await, cover(&db.pool, addr).await));
        let (rows, cov) = expected(&db.pool, addr, s0, 2).await;
        assert_eq!(first.last().unwrap(), &(rows, Some(cov)), "address {addr}");
    }
    // A second sweep finds nothing to do and changes nothing.
    let rows_before = count(&db.pool).await;
    let again = history::sweep(&mut c, CHAIN, s0, &hs(2), &mut Default::default())
        .await
        .unwrap();
    assert_eq!((again.covered, again.skipped), (0, 0));
    assert_eq!(count(&db.pool).await, rows_before);

    // A restart in the middle: the cover of one address is gone, its rows stay; the next sweep
    // covers only it, and the rows do not double.
    sqlx::query("DELETE FROM rome_via.address_txs_cover WHERE chain_id = $1 AND address = $2")
        .bind(CHAIN)
        .bind(B)
        .execute(&db.pool)
        .await
        .unwrap();
    let resumed = history::sweep(&mut c, CHAIN, s0, &hs(2), &mut Default::default())
        .await
        .unwrap();
    assert_eq!(resumed.covered, 1);
    assert_eq!(count(&db.pool).await, rows_before);
    assert_eq!(cover(&db.pool, B).await, first[1].1);
}

#[tokio::test]
async fn a_later_sweep_covers_an_address_that_appeared_since() {
    let Some(db) = TestDb::new("addrtxs").await else {
        return;
    };
    let s0 = seed_with_s0(&db.pool).await;
    add_stats(&db.pool, &[A]).await;
    let mut c = conn(&db.pool).await;
    assert_eq!(
        history::sweep(&mut c, CHAIN, s0, &hs(2), &mut Default::default())
            .await
            .unwrap()
            .covered,
        1
    );
    assert!(
        cover(&db.pool, D).await.is_none(),
        "an address not in address_stats has no cover yet"
    );
    add_stats(&db.pool, &[D]).await;
    assert_eq!(
        history::sweep(&mut c, CHAIN, s0, &hs(2), &mut Default::default())
            .await
            .unwrap()
            .covered,
        1
    );
    assert!(cover(&db.pool, D).await.is_some());
}

async fn set_counts(pool: &PgPool, counts: &[(&str, i64)]) {
    for (a, n) in counts {
        sqlx::query(
            "INSERT INTO rome_via.address_stats (chain_id, address, tx_count) VALUES ($1, $2, $3)
             ON CONFLICT (chain_id, address) DO UPDATE SET tx_count = EXCLUDED.tx_count",
        )
        .bind(CHAIN)
        .bind(a)
        .bind(n)
        .execute(pool)
        .await
        .unwrap();
    }
}

/// The addresses with a cover record, in the order they were filled (one statement each).
async fn filled_order(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT address::text FROM rome_via.address_txs_cover WHERE chain_id = $1
          ORDER BY filled_at, address",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

const COUNTS: [(&str, i64); 6] = [(A, 7), (B, 7), (C, 3), (D, 3), (NOBODY, 50), (MIDDLE, 7)];
const MIDDLE: &str = "0x00000000000000000000000000000000000000a5";
const BUSIEST_FIRST: [&str; 6] = [NOBODY, A, MIDDLE, B, C, D];

#[tokio::test]
async fn history_covers_the_busiest_addresses_first_ties_by_address_for_every_page_size() {
    let Some(db) = TestDb::new("addrtxs").await else {
        return;
    };
    let s0 = seed_with_s0(&db.pool).await;
    set_counts(&db.pool, &COUNTS).await;
    let mut c = conn(&db.pool).await;
    // Page size 1 and 2 cut the tie group of count 7 in the middle; 500 reads it whole.
    for page in [1, 2, 500] {
        sqlx::query("DELETE FROM rome_via.address_txs_cover WHERE chain_id = $1")
            .bind(CHAIN)
            .execute(&db.pool)
            .await
            .unwrap();
        let one_each = history::Settings {
            page,
            group_rows: 1,
            ..hs(2)
        };
        let done = history::sweep(&mut c, CHAIN, s0, &one_each, &mut Default::default())
            .await
            .unwrap();
        assert_eq!(done.covered, 6, "page {page}");
        assert_eq!(filled_order(&db.pool).await, BUSIEST_FIRST, "page {page}");
    }
    // The pages themselves: descending count, ties by address, none repeated or missed.
    let mut cur = history::start_cursor();
    sqlx::query("DELETE FROM rome_via.address_txs_cover WHERE chain_id = $1")
        .bind(CHAIN)
        .execute(&db.pool)
        .await
        .unwrap();
    let mut seen = Vec::new();
    loop {
        let page = history::next_page(&mut c, CHAIN, &cur, 2).await.unwrap();
        let Some((a, n)) = page.last() else { break };
        cur = (*n, a.clone());
        seen.extend(page.iter().map(|(a, _)| a.clone()));
    }
    assert_eq!(seen, BUSIEST_FIRST);
}

#[tokio::test]
async fn history_resumes_in_count_order_from_the_covers_already_there() {
    let Some(db) = TestDb::new("addrtxs").await else {
        return;
    };
    let s0 = seed_with_s0(&db.pool).await;
    set_counts(&db.pool, &COUNTS).await;
    let mut c = conn(&db.pool).await;
    let one_each = history::Settings {
        page: 2,
        group_rows: 1,
        ..hs(2)
    };
    // A first run that stopped after the two busiest: their covers stay.
    for addr in [NOBODY, A] {
        sqlx::query(history::FILL_SQL)
            .bind(CHAIN)
            .bind(s0)
            .bind(vec![addr.to_string()])
            .bind(2i64)
            .execute(&db.pool)
            .await
            .unwrap();
    }
    assert_eq!(filled_order(&db.pool).await, [NOBODY, A]);
    let done = history::sweep(&mut c, CHAIN, s0, &one_each, &mut Default::default())
        .await
        .unwrap();
    assert_eq!(done.covered, 4, "only the four still without a cover");
    assert_eq!(filled_order(&db.pool).await, BUSIEST_FIRST);
    // An address that gets busier after its turn is picked up by the next pass, which asks again.
    set_counts(&db.pool, &[(D, 99)]).await;
    sqlx::query("DELETE FROM rome_via.address_txs_cover WHERE chain_id = $1 AND address = $2")
        .bind(CHAIN)
        .bind(D)
        .execute(&db.pool)
        .await
        .unwrap();
    let again = history::sweep(&mut c, CHAIN, s0, &one_each, &mut Default::default())
        .await
        .unwrap();
    assert_eq!(again.covered, 1);
}

#[tokio::test]
async fn a_failing_single_address_group_runs_its_statement_once_and_is_skipped() {
    let Some(db) = TestDb::new("addrtxs").await else {
        return;
    };
    let s0 = seed_with_s0(&db.pool).await;
    add_stats(&db.pool, &[A, B]).await;
    // Every fill statement fails (not a connection error): the cover insert breaks this check.
    sqlx::query(
        "ALTER TABLE rome_via.address_txs_cover ADD CONSTRAINT never CHECK (address = 'none')",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let mut c = conn(&db.pool).await;

    // One address per group: one statement each, no second run of the same statement.
    let single = history::Settings {
        group_rows: 1,
        ..hs(2)
    };
    let mut skip = HashSet::new();
    let done = history::sweep(&mut c, CHAIN, s0, &single, &mut skip)
        .await
        .unwrap();
    assert_eq!(
        (done.covered, done.skipped, done.statements),
        (0, 2, 2),
        "a failing single-address group runs once and is skipped"
    );
    assert_eq!(skip.len(), 2);

    // A group of two that fails: the group once, then each address once.
    let mut c2 = conn(&db.pool).await;
    let pair = history::Settings {
        group_rows: 1_000_000,
        ..hs(2)
    };
    let done = history::sweep(&mut c2, CHAIN, s0, &pair, &mut Default::default())
        .await
        .unwrap();
    assert_eq!((done.covered, done.skipped, done.statements), (0, 2, 3));
}

#[test]
fn history_groups_split_by_the_row_budget_and_keep_a_big_address_alone() {
    let b: Vec<(String, i64)> = [
        ("a", 10),
        ("b", 20),
        ("c", 100),
        ("d", 5),
        ("e", 5),
        ("f", 0),
    ]
    .iter()
    .map(|(a, n)| (a.to_string(), *n))
    .collect();
    let g = groups(&b, 30);
    assert_eq!(g, vec![vec!["a", "b"], vec!["c"], vec!["d", "e", "f"]]);
    assert_eq!(
        groups(&b, 1_000_000),
        vec![vec!["a", "b", "c", "d", "e", "f"]]
    );
    assert_eq!(
        groups(&b, 1).len(),
        6,
        "a budget below every count: one address per group"
    );
    assert!(groups(&[], 10).is_empty());
}

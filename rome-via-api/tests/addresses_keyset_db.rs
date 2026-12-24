// `[features] addresses_keyset`: the address list pages by keyset (a signed token for the last
// row's (tx_count, address)) instead of offset. These tests check, on a database with ties on
// tx_count, that walking the list by keyset returns exactly the rows (and order) the offset walk
// does for every kind filter, that a small numeric cursor still works and a large one is refused,
// that a search pages by the same token, and that with the switch off nothing changes.

mod support;

use axum::extract::{Query, State};
use rome_via_api::api::addresses::{list_addresses, list_addresses_route, PaginationQuery};
use rome_via_api::config::Features;
use rome_via_api::error::AppError;
use rome_via_api::state::AppState;
use support::{state, TestDb};

const CHAIN: i64 = 991020;

fn addr(i: i64) -> String {
    format!("0x{i:040x}")
}

/// 30 addresses; tx_count falls by one every four addresses, so every count is shared by four
/// rows (ties are ordered by address). Every third is a contract; every fifth is labelled.
async fn seed(pool: &sqlx::PgPool) {
    for i in 0..30_i64 {
        sqlx::query(
            "INSERT INTO rome_via.address_stats (chain_id, address, tx_count, is_contract)
             VALUES ($1, $2, $3, $4)",
        )
        .bind(CHAIN)
        .bind(addr(i))
        .bind(100 - i / 4)
        .bind(i % 3 == 0)
        .execute(pool)
        .await
        .unwrap();
    }
    for i in (0..30_i64).filter(|i| i % 5 == 0) {
        sqlx::query(
            "INSERT INTO rome_via.contract_labels (chain_id, address, display_label)
             VALUES ($1, $2, $3)",
        )
        .bind(CHAIN)
        .bind(addr(i))
        .bind(format!("Label {i}"))
        .execute(pool)
        .await
        .unwrap();
    }
    // Labelled addresses nobody has called: no address_stats row, listed by `named` with a zero
    // count after the called ones (the COALESCE(tx_count, 0) = 0 tie group).
    for i in 100..103_i64 {
        sqlx::query(
            "INSERT INTO rome_via.contract_labels (chain_id, address, display_label)
             VALUES ($1, $2, $3)",
        )
        .bind(CHAIN)
        .bind(addr(i))
        .bind(format!("Label {i}"))
        .execute(pool)
        .await
        .unwrap();
    }
}

fn keyset_on(st: &AppState) -> AppState {
    st.clone().with_features(Features { addresses_keyset: true, ..Default::default() })
}

fn query(kind: Option<&str>, q: Option<&str>, cursor: Option<&str>, limit: i64) -> PaginationQuery {
    PaginationQuery {
        cursor: cursor.map(str::to_string),
        limit: Some(limit),
        kind: kind.map(str::to_string),
        q: q.map(str::to_string),
    }
}

/// Walk the whole list page by page following `nextCursor`; returns the addresses in order and
/// the nextCursors seen.
async fn walk(st: &AppState, kind: Option<&str>, limit: i64) -> (Vec<String>, Vec<String>) {
    walk_q(st, kind, None, limit).await
}

async fn walk_q(st: &AppState, kind: Option<&str>, q: Option<&str>, limit: i64) -> (Vec<String>, Vec<String>) {
    let mut out = Vec::new();
    let mut cursors = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..400 {
        let page = list_addresses(State(st.clone()), Query(query(kind, q, cursor.as_deref(), limit)))
            .await
            .unwrap()
            .0;
        assert!(page.items.len() as i64 <= limit);
        out.extend(page.items.iter().map(|a| a.address.clone()));
        match page.next_cursor {
            Some(c) => {
                assert!(page.has_more);
                cursors.push(c.clone());
                cursor = Some(c);
            }
            None => {
                assert!(!page.has_more, "no cursor means the last page");
                return (out, cursors);
            }
        }
    }
    panic!("the walk did not end");
}

#[tokio::test]
async fn keyset_pages_equal_offset_pages_for_every_kind_with_ties() {
    let Some(db) = TestDb::new("addr_keyset_eq").await else { return };
    seed(&db.pool).await;
    let off = state(db.pool.clone(), CHAIN);
    let on = keyset_on(&off);

    for kind in [None, Some("contract"), Some("eoa"), Some("named")] {
        for limit in [1, 4, 5, 7, 100] {
            let (by_offset, offset_cursors) = walk(&off, kind, limit).await;
            let (by_keyset, keyset_cursors) = walk(&on, kind, limit).await;
            assert_eq!(by_keyset, by_offset, "kind {kind:?} limit {limit}");
            let mut sorted = by_offset.clone();
            sorted.dedup();
            assert_eq!(sorted.len(), by_offset.len(), "no row twice");
            assert!(offset_cursors.iter().all(|c| c.parse::<i64>().is_ok()), "off: numeric");
            assert!(keyset_cursors.iter().all(|c| c.parse::<i64>().is_err() && c.contains('.')), "on: tokens");
        }
    }
    let (all, _) = walk(&on, None, 7).await;
    assert_eq!(all.len(), 30, "the walk covers every row");
    let (named, _) = walk(&on, Some("named"), 4).await;
    assert_eq!(named.len(), 9, "six called + three never called");
    assert!(named[6..].iter().all(|a| *a >= addr(100)), "the zero-count group comes last, by address");
}

#[tokio::test]
async fn the_last_page_has_no_cursor_and_an_exact_fit_is_not_more() {
    let Some(db) = TestDb::new("addr_keyset_last").await else { return };
    seed(&db.pool).await;
    let on = keyset_on(&state(db.pool.clone(), CHAIN));
    // 30 rows, limit 10: three pages, the third is the last and says so.
    let p1 = list_addresses(State(on.clone()), Query(query(None, None, None, 10))).await.unwrap().0;
    let p2 = list_addresses(State(on.clone()), Query(query(None, None, p1.next_cursor.as_deref(), 10))).await.unwrap().0;
    let p3 = list_addresses(State(on.clone()), Query(query(None, None, p2.next_cursor.as_deref(), 10))).await.unwrap().0;
    assert_eq!((p1.items.len(), p2.items.len(), p3.items.len()), (10, 10, 10));
    assert!(p1.has_more && p2.has_more && !p3.has_more && p3.next_cursor.is_none());
}

#[tokio::test]
async fn a_small_numeric_cursor_is_read_and_a_large_one_is_refused_with_the_switch_on() {
    let Some(db) = TestDb::new("addr_keyset_legacy").await else { return };
    seed(&db.pool).await;
    let off = state(db.pool.clone(), CHAIN);
    let on = keyset_on(&off);

    let via_off = list_addresses(State(off.clone()), Query(query(None, None, Some("8"), 4))).await.unwrap().0;
    let via_on = list_addresses(State(on.clone()), Query(query(None, None, Some("8"), 4))).await.unwrap().0;
    let addrs = |p: &rome_via_api::api::models::Page<rome_via_api::api::addresses::AddressSummary>| {
        p.items.iter().map(|a| a.address.clone()).collect::<Vec<_>>()
    };
    assert_eq!(addrs(&via_on), addrs(&via_off));
    // The page hands the client over to the token, and the token continues where the offset left.
    let token = via_on.next_cursor.clone().expect("more rows");
    assert!(token.parse::<i64>().is_err());
    let next = list_addresses(State(on.clone()), Query(query(None, None, Some(&token), 4))).await.unwrap().0;
    let next_off = list_addresses(State(off.clone()), Query(query(None, None, Some("12"), 4))).await.unwrap().0;
    assert_eq!(addrs(&next), addrs(&next_off));

    let err = list_addresses(State(on.clone()), Query(query(None, None, Some("1001"), 4))).await.unwrap_err();
    assert!(matches!(&err, AppError::BadRequest(m) if m.contains("nextCursor")), "{err:?}");
    let _ = list_addresses(State(on.clone()), Query(query(None, None, Some("1000"), 4))).await.expect("1000 is the edge");
    // Off, a deep offset still works and a token is refused.
    let _ = list_addresses(State(off.clone()), Query(query(None, None, Some("5000"), 4))).await.expect("off: no cap");
    let err = list_addresses(State(off), Query(query(None, None, Some(&token), 4))).await.unwrap_err();
    assert!(matches!(err, AppError::BadRequest(_)));

    // An altered token and a token of another chain.
    let mut altered = token.clone();
    altered.push('A');
    let err = list_addresses(State(on.clone()), Query(query(None, None, Some(&altered), 4))).await.unwrap_err();
    assert!(matches!(err, AppError::CursorInvalid(_)), "{err:?}");
    let foreign = rome_via_api::cursor::encode(
        &rome_via_api::cursor::AddressCursor { chain_id: CHAIN + 1, last_tx_count: 1, last_address: addr(1) },
        &[7u8; 32],
    )
    .unwrap();
    let err = list_addresses(State(on), Query(query(None, None, Some(&foreign), 4))).await.unwrap_err();
    assert!(matches!(err, AppError::ChainNotSupported(_)), "{err:?}");
}

#[tokio::test]
async fn a_search_pages_by_token_and_equals_the_offset_walk() {
    let Some(db) = TestDb::new("addr_keyset_search").await else { return };
    // 130 addresses sharing a prefix, with ties on tx_count, plus the seeded labelled rows.
    sqlx::query(
        "INSERT INTO rome_via.address_stats (chain_id, address, tx_count, is_contract)
         SELECT $1, '0x7' || lpad(to_hex(g), 39, '0'), 500 - g / 3, false FROM generate_series(1, 130) g",
    )
    .bind(CHAIN)
    .execute(&db.pool)
    .await
    .unwrap();
    seed(&db.pool).await;
    let off = state(db.pool.clone(), CHAIN);
    let on = keyset_on(&off);

    // The client's page size is kept (no hidden cap) and a search that has more says so.
    let page = list_addresses(State(on.clone()), Query(query(None, Some("0x7"), None, 50))).await.unwrap().0;
    assert_eq!(page.items.len(), 50);
    assert!(page.has_more, "130 matches, 50 shown");
    let token = page.next_cursor.clone().expect("a token");
    assert!(token.parse::<i64>().is_err());
    assert!(page.items.windows(2).all(|w| w[0].tx_count >= w[1].tx_count), "the list's order");

    // Walking a search by token equals the offset walk, for a term that matches address
    // prefixes, one that matches labels (named and not), and one that matches nothing.
    for (kind, term) in [(None, "0x7"), (None, "  0X7  "), (None, "label"), (Some("named"), "label"), (Some("contract"), "0x0"), (None, "zzz")] {
        for limit in [1, 7, 50, 100] {
            let (by_offset, _) = walk_q(&off, kind, Some(term), limit).await;
            let (by_keyset, cursors) = walk_q(&on, kind, Some(term), limit).await;
            assert_eq!(by_keyset, by_offset, "kind {kind:?} q {term:?} limit {limit}");
            assert!(cursors.iter().all(|c| c.parse::<i64>().is_err()), "tokens");
        }
    }
    let (all, _) = walk_q(&on, None, Some("0x7"), 100).await;
    assert_eq!(all.len(), 130);

    // A numeric cursor works with a search up to the legacy limit, and a token of another
    // search is just a position (the list's order is the same).
    let via_off = list_addresses(State(off), Query(query(None, Some("0x7"), Some("50"), 10))).await.unwrap().0;
    let via_on = list_addresses(State(on.clone()), Query(query(None, Some("0x7"), Some("50"), 10))).await.unwrap().0;
    assert_eq!(
        via_on.items.iter().map(|a| a.address.clone()).collect::<Vec<_>>(),
        via_off.items.iter().map(|a| a.address.clone()).collect::<Vec<_>>()
    );
    // Altered token.
    let mut altered = token;
    altered.push('A');
    let err = list_addresses(State(on), Query(query(None, Some("0x7"), Some(&altered), 10))).await.unwrap_err();
    assert!(matches!(err, AppError::CursorInvalid(_)), "{err:?}");
}

#[tokio::test]
async fn the_cached_route_pages_by_token_and_off_is_unchanged() {
    let Some(db) = TestDb::new("addr_keyset_route").await else { return };
    seed(&db.pool).await;
    let base = state(db.pool.clone(), CHAIN);
    let plain_off = list_addresses(State(base.clone()), Query(query(None, None, None, 4))).await.unwrap().0;

    // Cache on, keyset off: the same bytes as the plain handler, numeric nextCursor.
    let cache_only = base.clone().with_features(Features { addresses_list_cache: true, ..Default::default() });
    let routed = list_addresses_route(State(cache_only), Query(query(None, None, None, 4))).await.unwrap();
    let bytes = axum::body::to_bytes(routed.into_body(), usize::MAX).await.unwrap();
    assert_eq!(bytes.to_vec(), serde_json::to_vec(&plain_off).unwrap());

    // Cache on, keyset on: pages by token and equals the offset walk.
    let both = base.clone().with_features(Features {
        addresses_list_cache: true,
        addresses_keyset: true,
        ..Default::default()
    });
    let mut got = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let resp = list_addresses_route(State(both.clone()), Query(query(None, None, cursor.as_deref(), 4)))
            .await
            .unwrap();
        let v: serde_json::Value =
            serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap()).unwrap();
        got.extend(v["items"].as_array().unwrap().iter().map(|i| i["address"].as_str().unwrap().to_string()));
        match v["nextCursor"].as_str() {
            Some(c) => cursor = Some(c.to_string()),
            None => break,
        }
    }
    let (expected, _) = walk(&base, None, 4).await;
    assert_eq!(got, expected);
}

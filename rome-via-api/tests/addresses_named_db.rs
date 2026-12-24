// GET /addresses?kind=named is driven from the labelled contracts: a labelled contract nobody has
// called yet (no address_stats row) is listed, with a zero count after the called ones. Each test
// has its own database (tests/support).

mod support;

use axum::extract::{Query, State};
use rome_via_api::api::addresses::{list_addresses, PaginationQuery};
use support::{state, TestDb};

const CHAIN: i64 = 991005;

const CALLED_HIGH: &str = "0x000000000000000000000000000000000000b001";
const CALLED_LOW: &str = "0x000000000000000000000000000000000000b002";
const UNCALLED_A: &str = "0x000000000000000000000000000000000000b003";
const UNCALLED_B: &str = "0x000000000000000000000000000000000000b004";
const UNLABELLED_ROW: &str = "0x000000000000000000000000000000000000b005";

fn query(q: Option<&str>, cursor: Option<i64>, limit: Option<i64>) -> PaginationQuery {
    PaginationQuery {
        cursor: cursor.map(|c| c.to_string()),
        limit,
        kind: Some("named".to_string()),
        q: q.map(str::to_string),
    }
}

async fn seed(pool: &sqlx::PgPool) {
    for (addr, txs) in [(CALLED_HIGH, 40i64), (CALLED_LOW, 3), (UNLABELLED_ROW, 99)] {
        sqlx::query(
            "INSERT INTO rome_via.address_stats (chain_id, address, tx_count, is_contract) VALUES ($1,$2,$3,true)",
        )
        .bind(CHAIN)
        .bind(addr)
        .bind(txs)
        .execute(pool)
        .await
        .unwrap();
    }
    // Labels: two called contracts and two that nobody has called (no address_stats row).
    for (addr, label) in [
        (UNCALLED_B, "Multicall3"),
        (CALLED_LOW, "Router"),
        (UNCALLED_A, "Factory"),
        (CALLED_HIGH, "Lender"),
    ] {
        sqlx::query(
            "INSERT INTO rome_via.contract_labels (chain_id, address, display_label, raw_name, has_code)
             VALUES ($1,$2,$3,'x',true)",
        )
        .bind(CHAIN)
        .bind(addr)
        .bind(label)
        .execute(pool)
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn a_labelled_contract_nobody_has_called_is_listed_after_the_called_ones() {
    let Some(db) = TestDb::new("named").await else { return };
    seed(&db.pool).await;
    let st = state(db.pool.clone(), CHAIN);

    let page = list_addresses(State(st.clone()), Query(query(None, None, None))).await.unwrap().0;
    let got: Vec<(&str, i64)> = page.items.iter().map(|a| (a.address.as_str(), a.tx_count)).collect();
    assert_eq!(
        got,
        [(CALLED_HIGH, 40), (CALLED_LOW, 3), (UNCALLED_A, 0), (UNCALLED_B, 0)],
        "called by tx count, then the uncalled by address; an address without a label is not named"
    );
    let uncalled = &page.items[2];
    assert_eq!(uncalled.label.as_deref(), Some("Factory"));
    assert!(uncalled.first_seen.is_none() && uncalled.last_seen.is_none());
    assert!(!page.has_more && page.next_cursor.is_none());

    // The same offset cursor pages through the uncalled ones.
    let p1 = list_addresses(State(st.clone()), Query(query(None, None, Some(3)))).await.unwrap().0;
    assert_eq!(p1.items.len(), 3);
    assert!(p1.has_more);
    assert_eq!(p1.next_cursor.as_deref(), Some("3"));
    let p2 = list_addresses(State(st.clone()), Query(query(None, Some(3), Some(3)))).await.unwrap().0;
    assert_eq!(p2.items.len(), 1);
    assert_eq!(p2.items[0].address, UNCALLED_B);
    assert_eq!(p2.items[0].label.as_deref(), Some("Multicall3"));

    // The search box finds an uncalled contract by label and by address prefix.
    let by_label = list_addresses(State(st.clone()), Query(query(Some("multicall"), None, None)))
        .await
        .unwrap()
        .0;
    assert_eq!(by_label.items.len(), 1);
    assert_eq!(by_label.items[0].address, UNCALLED_B);
    let by_addr = list_addresses(State(st), Query(query(Some(UNCALLED_A), None, None))).await.unwrap().0;
    assert_eq!(by_addr.items.len(), 1);
    assert_eq!(by_addr.items[0].label.as_deref(), Some("Factory"));
}

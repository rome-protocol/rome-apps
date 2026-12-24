// GET /contracts (`[features] contracts_list`): `all` is today's `kind=contract` list plus every
// verified contract, `yes` is the verification table, `no` is `kind=contract` minus the table.
// Each test has its own database (tests/support).

mod support;

use axum::extract::{Query, State};
use axum::response::IntoResponse;
use rome_via_api::api::addresses::{list_addresses, PaginationQuery};
use rome_via_api::api::contracts::{
    list_contracts, list_contracts_page, ContractSummary, ContractsQuery,
};
use rome_via_api::config::Features;
use rome_via_api::error::AppError;
use rome_via_api::state::AppState;
use support::{seed_block, seed_txs, state, TestDb};

const CHAIN: i64 = 991030;

fn addr(i: i64) -> String {
    format!("0x{i:040x}")
}

fn on(st: &AppState) -> AppState {
    st.clone().with_features(Features {
        contracts_list: true,
        ..Default::default()
    })
}

/// Contracts a001..a008 and an EOA. Counts tie in pairs (50, 50, 30, 30, 10, 10, 10, 10).
///   a001 unverified            a002 verified exact_match, creator + creation tx, name from table
///   a003 unverified, labelled  a004 verified match, labelled (label wins over the table name)
///   a005 verified, no detail   a006 unverified
///   a007 unverified            a008 verified
/// Verified with no address_stats row: a101 (named by the table only), a102 (labelled).
/// a200 is an EOA, a300 a contract that only a label row (has_code) says has code.
async fn seed(pool: &sqlx::PgPool) {
    for (i, txs, is_contract) in [
        (1, 50, true),
        (2, 50, true),
        (3, 30, true),
        (4, 30, true),
        (5, 10, true),
        (6, 10, true),
        (7, 10, true),
        (8, 10, true),
        (200, 99, false),
        (300, 20, false),
    ] {
        sqlx::query(
            "INSERT INTO rome_via.address_stats (chain_id, address, tx_count, is_contract, last_seen)
             VALUES ($1, $2, $3, $4, '2026-11-01T00:00:00Z')",
        )
        .bind(CHAIN)
        .bind(addr(i))
        .bind(txs)
        .bind(is_contract)
        .execute(pool)
        .await
        .unwrap();
    }
    // (address, match_kind, name, compiler, compiler_version)
    for (i, kind, name, compiler, version) in [
        (
            2,
            "exact_match",
            Some("Pool"),
            Some("solc"),
            Some("0.8.20+commit.a1b79de6"),
        ),
        (
            4,
            "match",
            Some("LenderImpl"),
            Some("solc"),
            Some("0.8.24+commit.e11b9ed9"),
        ),
        (5, "match", None, None, None),
        (
            8,
            "exact_match",
            Some("Vault"),
            Some("solc"),
            Some("0.8.20+commit.a1b79de6"),
        ),
        (
            101,
            "exact_match",
            Some("ZeroTx"),
            Some("solc"),
            Some("0.8.19+commit.7dd6d404"),
        ),
        (
            102,
            "match",
            Some("Quiet"),
            Some("solc"),
            Some("0.8.19+commit.7dd6d404"),
        ),
    ] {
        sqlx::query(
            "INSERT INTO rome_via.contract_verification
                 (chain_id, address, match_kind, match_id, verified_at, name, compiler, compiler_version)
             VALUES ($1, $2, $3, $4, '2026-11-10T12:00:00Z', $5, $6, $7)",
        )
        .bind(CHAIN)
        .bind(addr(i))
        .bind(kind)
        .bind(i)
        .bind(name)
        .bind(compiler)
        .bind(version)
        .execute(pool)
        .await
        .unwrap();
    }
    for (i, label) in [(3, "Router"), (4, "Lender"), (102, "Archive")] {
        sqlx::query(
            "INSERT INTO rome_via.contract_labels (chain_id, address, display_label, raw_name, has_code)
             VALUES ($1, $2, $3, 'x', true)",
        )
        .bind(CHAIN)
        .bind(addr(i))
        .bind(label)
        .execute(pool)
        .await
        .unwrap();
    }
    // a300: has code per its label row only; a002: creator and creation tx, in a known block.
    sqlx::query(
        "INSERT INTO rome_via.contract_labels (chain_id, address, raw_name, has_code) VALUES ($1, $2, 'x', true)",
    )
    .bind(CHAIN)
    .bind(addr(300))
    .execute(pool)
    .await
    .unwrap();
    seed_block(pool, CHAIN, 700, 0, 70, 1_760_000_000, 1).await;
    seed_txs(pool, CHAIN, 700, 0, 1).await;
    let creation_tx = format!("0x{CHAIN:016x}{:016x}{:08x}{:024x}", 700, 0, 0);
    sqlx::query(
        "INSERT INTO rome_via.contract_labels (chain_id, address, raw_name, has_code, creator, creation_tx)
         VALUES ($1, $2, 'x', true, $3, $4)",
    )
    .bind(CHAIN)
    .bind(addr(2))
    .bind(addr(900))
    .bind(&creation_tx)
    .execute(pool)
    .await
    .unwrap();
}

fn q(
    verified: Option<&str>,
    search: Option<&str>,
    cursor: Option<&str>,
    limit: i64,
) -> ContractsQuery {
    ContractsQuery {
        cursor: cursor.map(str::to_string),
        limit: Some(limit),
        verified: verified.map(str::to_string),
        q: search.map(str::to_string),
    }
}

async fn page(
    st: &AppState,
    verified: Option<&str>,
    search: Option<&str>,
    cursor: Option<&str>,
    limit: i64,
) -> rome_via_api::api::models::Page<ContractSummary> {
    list_contracts_page(st.clone(), q(verified, search, cursor, limit))
        .await
        .unwrap()
}

async fn walk(
    st: &AppState,
    verified: Option<&str>,
    search: Option<&str>,
    limit: i64,
) -> Vec<ContractSummary> {
    let mut out = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..100 {
        let p = page(st, verified, search, cursor.as_deref(), limit).await;
        assert!(p.items.len() as i64 <= limit);
        out.extend(p.items);
        match p.next_cursor {
            Some(c) => {
                assert!(p.has_more);
                cursor = Some(c);
            }
            None => {
                assert!(!p.has_more);
                return out;
            }
        }
    }
    panic!("the walk did not end");
}

fn addrs(items: &[ContractSummary]) -> Vec<String> {
    items.iter().map(|c| c.address.clone()).collect()
}

/// `/addresses?kind=contract`, every row, with the switch `from_code` as given.
async fn kind_contract(st: &AppState) -> Vec<String> {
    let mut out = Vec::new();
    for off in (0..).step_by(100) {
        let p = list_addresses(
            State(st.clone()),
            Query(PaginationQuery {
                cursor: Some(off.to_string()),
                limit: Some(100),
                kind: Some("contract".to_string()),
                q: None,
            }),
        )
        .await
        .unwrap()
        .0;
        out.extend(p.items.into_iter().map(|a| a.address));
        if !p.has_more {
            return out;
        }
    }
    unreachable!()
}

#[tokio::test]
async fn off_the_route_is_404_and_the_other_routes_are_unchanged() {
    let Some(db) = TestDb::new("contracts_off").await else {
        return;
    };
    seed(&db.pool).await;
    let st = state(db.pool.clone(), CHAIN);
    let resp = list_contracts(State(st.clone()), Query(q(None, None, None, 10))).await;
    let err = resp.expect_err("switch off");
    assert!(matches!(err, AppError::NotFound(_)));
    assert_eq!(err.into_response().status().as_u16(), 404);
    // An invalid filter is still a 404 while off: nothing about the route is visible.
    let err = list_contracts(State(st.clone()), Query(q(Some("bogus"), None, None, 10)))
        .await
        .expect_err("off");
    assert!(matches!(err, AppError::NotFound(_)));
    // `/addresses?kind=contract` does not see the new table.
    assert_eq!(kind_contract(&st).await.len(), 8, "a001-a008");
    let resp = list_contracts(State(on(&st)), Query(q(None, None, None, 10)))
        .await
        .expect("on");
    assert_eq!(resp.status().as_u16(), 200);
}

#[tokio::test]
async fn the_three_filters_are_the_contract_list_and_the_verification_table() {
    let Some(db) = TestDb::new("contracts_sets").await else {
        return;
    };
    seed(&db.pool).await;
    for from_code in [false, true] {
        let st = state(db.pool.clone(), CHAIN).with_address_kind_from_code(from_code);
        let st = on(&st);
        let today: std::collections::BTreeSet<String> =
            kind_contract(&st).await.into_iter().collect();
        let table: std::collections::BTreeSet<String> =
            [2, 4, 5, 8, 101, 102].iter().map(|i| addr(*i)).collect();
        let all: std::collections::BTreeSet<String> = addrs(&walk(&st, None, None, 100).await)
            .into_iter()
            .collect();
        let yes: std::collections::BTreeSet<String> =
            addrs(&walk(&st, Some("yes"), None, 100).await)
                .into_iter()
                .collect();
        let no: std::collections::BTreeSet<String> = addrs(&walk(&st, Some("no"), None, 100).await)
            .into_iter()
            .collect();
        assert_eq!(
            addrs(&walk(&st, Some("all"), None, 100).await).len(),
            all.len(),
            "all is the default"
        );

        assert_eq!(
            yes, table,
            "yes is the table, including a101 and a102 with no stats row"
        );
        assert_eq!(
            all,
            today.union(&table).cloned().collect(),
            "all = kind=contract + table"
        );
        assert_eq!(
            no,
            today.difference(&table).cloned().collect(),
            "no = kind=contract - table"
        );
        assert!(today.is_subset(&all) && yes.is_subset(&all) && no.is_subset(&all));
        assert!(yes.is_disjoint(&no));
        assert!(!all.contains(&addr(200)), "an EOA is in none");
        assert_eq!(
            today.contains(&addr(300)),
            from_code,
            "a300 needs address_kind_from_code"
        );
        assert_eq!(no.contains(&addr(300)), from_code);
    }
}

#[tokio::test]
async fn rows_carry_the_verified_status_names_compiler_creator_and_created() {
    let Some(db) = TestDb::new("contracts_fields").await else {
        return;
    };
    seed(&db.pool).await;
    let st = on(&state(db.pool.clone(), CHAIN));
    let all = walk(&st, None, None, 100).await;
    let by = |i: i64| {
        all.iter()
            .find(|c| c.address == addr(i))
            .unwrap_or_else(|| panic!("a{i}"))
    };

    let a2 = by(2);
    assert!(a2.verified);
    assert_eq!(a2.verified_match.as_deref(), Some("exact_match"));
    assert_eq!(
        a2.name.as_deref(),
        Some("Pool"),
        "no label: the verified name"
    );
    assert_eq!(a2.label, None);
    assert_eq!(a2.verified_name.as_deref(), Some("Pool"));
    assert_eq!(
        (a2.compiler.as_deref(), a2.compiler_version.as_deref()),
        (Some("solc"), Some("0.8.20"))
    );
    assert_eq!(a2.verified_at.as_deref(), Some("2026-11-10T12:00:00Z"));
    assert_eq!(a2.creator.as_deref(), Some(addr(900).as_str()));
    assert!(a2.creation_tx.is_some());
    assert_eq!(
        a2.created.as_deref(),
        Some("2025-10-09T08:53:20Z"),
        "block time of the creation tx"
    );
    assert_eq!(a2.tx_count, 50);
    assert_eq!(a2.last_seen.as_deref(), Some("2026-11-01T00:00:00Z"));

    let a4 = by(4);
    assert_eq!(
        a4.name.as_deref(),
        Some("Lender"),
        "the label wins over the verified name"
    );
    assert_eq!(a4.label.as_deref(), Some("Lender"));
    assert_eq!(a4.verified_name.as_deref(), Some("LenderImpl"));
    assert_eq!(a4.verified_match.as_deref(), Some("match"));

    let a5 = by(5);
    assert!(
        a5.verified && a5.name.is_none() && a5.compiler_version.is_none(),
        "detail not read yet"
    );

    let a1 = by(1);
    assert!(!a1.verified && a1.verified_match.is_none() && a1.verified_at.is_none());
    assert!(
        a1.name.is_none()
            && a1.creator.is_none()
            && a1.created.is_none()
            && a1.compiler_version.is_none()
    );
    assert_eq!(by(3).name.as_deref(), Some("Router"));

    let a101 = by(101);
    assert_eq!(
        (a101.tx_count, a101.last_seen.as_deref()),
        (0, None),
        "no stats row: zero txs"
    );
    assert_eq!(a101.name.as_deref(), Some("ZeroTx"));
    assert!(a101.verified);
    assert_eq!(by(102).name.as_deref(), Some("Archive"));
}

#[tokio::test]
async fn pages_follow_tx_count_then_address_and_a_keyset_walk_equals_the_one_page_list() {
    let Some(db) = TestDb::new("contracts_walk").await else {
        return;
    };
    seed(&db.pool).await;
    let st = on(&state(db.pool.clone(), CHAIN));
    for verified in [None, Some("yes"), Some("no")] {
        let whole = walk(&st, verified, None, 100).await;
        let order: Vec<(i64, String)> = whole
            .iter()
            .map(|c| (-c.tx_count, c.address.clone()))
            .collect();
        let mut sorted = order.clone();
        sorted.sort();
        assert_eq!(order, sorted, "{verified:?}: tx_count DESC, address ASC");
        for limit in [1, 2, 3, 4, 5, 7] {
            let by_cursor = walk(&st, verified, None, limit).await;
            assert_eq!(
                addrs(&by_cursor),
                addrs(&whole),
                "{verified:?} limit {limit}"
            );
        }
    }
    // The all walk crosses between the verified and the other branch with ties on every count.
    let all = walk(&st, None, None, 3).await;
    let seq: Vec<&str> = all
        .iter()
        .map(|c| if c.verified { "v" } else { "n" })
        .collect();
    assert!(seq.windows(2).any(|w| w[0] != w[1]), "{seq:?}");
    assert_eq!(
        all.len(),
        10,
        "a001-a008, a101, a102 (a300 needs address_kind_from_code)"
    );
}

#[tokio::test]
async fn the_last_page_has_no_cursor_and_an_exact_fit_is_not_more() {
    let Some(db) = TestDb::new("contracts_last").await else {
        return;
    };
    seed(&db.pool).await;
    let st = on(&state(db.pool.clone(), CHAIN));
    let p = page(&st, Some("yes"), None, None, 6).await;
    assert_eq!(p.items.len(), 6);
    assert!(
        !p.has_more && p.next_cursor.is_none(),
        "six verified, limit six"
    );
    let p = page(&st, Some("yes"), None, None, 5).await;
    assert!(p.has_more && p.next_cursor.is_some());
}

#[tokio::test]
async fn search_matches_address_prefix_label_and_verified_name_and_composes_with_the_filter() {
    let Some(db) = TestDb::new("contracts_search").await else {
        return;
    };
    seed(&db.pool).await;
    let st = on(&state(db.pool.clone(), CHAIN));
    let one = |v: Vec<ContractSummary>| addrs(&v);

    assert_eq!(
        one(walk(&st, None, Some("lender"), 10).await),
        [addr(4)],
        "label"
    );
    assert_eq!(
        one(walk(&st, None, Some("LENDERIMPL"), 10).await),
        [addr(4)],
        "verified name, any case"
    );
    assert_eq!(
        one(walk(&st, None, Some("zerotx"), 10).await),
        [addr(101)],
        "verified name of a row with no stats"
    );
    assert_eq!(
        one(walk(&st, None, Some(&addr(6)), 10).await),
        [addr(6)],
        "address prefix"
    );
    assert_eq!(
        one(walk(
            &st,
            None,
            Some("0x0000000000000000000000000000000000000001"),
            10
        )
        .await),
        [addr(1)]
    );
    // Composes with the filter: a verified name finds nothing among the unverified.
    assert!(walk(&st, Some("no"), Some("lender"), 10).await.is_empty());
    assert!(walk(&st, Some("no"), Some("quiet"), 10).await.is_empty());
    assert_eq!(
        one(walk(&st, Some("yes"), Some("quiet"), 10).await),
        [addr(102)]
    );
    assert_eq!(
        one(walk(&st, Some("no"), Some("router"), 10).await),
        [addr(3)]
    );
    // The search pages by the same token.
    let all_pool = walk(&st, None, Some("0x00"), 2).await;
    assert_eq!(addrs(&all_pool), addrs(&walk(&st, None, None, 100).await));
    // % and _ are literal.
    assert!(walk(&st, None, Some("%"), 10).await.is_empty());
    assert!(walk(&st, None, Some("_"), 10).await.is_empty());
}

#[tokio::test]
async fn bad_parameters_and_altered_cursors_are_refused() {
    let Some(db) = TestDb::new("contracts_bad").await else {
        return;
    };
    seed(&db.pool).await;
    let st = on(&state(db.pool.clone(), CHAIN));
    for v in ["true", "YES", "", "verified"] {
        let e = list_contracts(State(st.clone()), Query(q(Some(v), None, None, 10)))
            .await
            .expect_err(v);
        assert!(matches!(e, AppError::BadRequest(_)), "{v:?}");
    }
    for l in [0, 101] {
        let e = list_contracts(State(st.clone()), Query(q(None, None, None, l)))
            .await
            .expect_err("limit");
        assert!(matches!(e, AppError::BadRequest(_)));
    }
    for c in ["5", "garbage", "a.b", "e30.AAAA"] {
        let e = list_contracts(State(st.clone()), Query(q(None, None, Some(c), 10)))
            .await
            .expect_err(c);
        assert!(matches!(e, AppError::CursorInvalid(_)), "{c:?}");
    }
    // A real token with a flipped signature byte.
    let p = page(&st, None, None, None, 2).await;
    let tok = p.next_cursor.unwrap();
    let altered = format!("{}x", tok);
    let e = list_contracts(State(st.clone()), Query(q(None, None, Some(&altered), 10)))
        .await
        .expect_err("altered");
    assert!(matches!(e, AppError::CursorInvalid(_)));
    // A token of another chain, signed with the same secret.
    let foreign_tok = rome_via_api::cursor::encode(
        &rome_via_api::cursor::AddressCursor {
            chain_id: CHAIN + 1,
            last_tx_count: 5,
            last_address: addr(1),
        },
        &st.cursor_secret,
    )
    .unwrap();
    let e = list_contracts(
        State(st.clone()),
        Query(q(None, None, Some(&foreign_tok), 10)),
    )
    .await
    .expect_err("foreign");
    assert!(matches!(e, AppError::ChainNotSupported(_)));
    // The genuine token still works.
    assert_eq!(page(&st, None, None, Some(&tok), 2).await.items.len(), 2);
}

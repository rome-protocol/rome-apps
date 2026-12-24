// `[features] method_abi_lookup`: the gap-fill that names raw selectors from the chain's verified
// ABIs (`contract_verification::fill_abi_names`), and its wiring into the verification pass.
//
// Needs a Postgres (see tests/support): each test gets a fresh database; it skips without one
// outside CI and fails under GitHub Actions.

mod support;

use rome_via_enrich::workers::contract_verification::{
    fill_abi_names, override_abi_names, run_pass, Detail, DetailResult, ListEntry, ListPage,
    Settings, VerifierSource,
};
use rome_via_enrich::workers::method_decoder::{
    seed_static, unknown_selectors_sql, UPSERT_RAW_PLACEHOLDER_SQL, UPSERT_RESOLVED_SQL,
};
use sqlx::PgPool;
use std::time::Duration;

const CHAIN: i64 = 7700;
const OTHER_CHAIN: i64 = 7701;

async fn sig(pool: &PgPool, selector: &str, signature: &str, source: &str) {
    sqlx::query(
        "INSERT INTO rome_via.method_signatures (selector, signature, source) VALUES ($1, $2, $3)",
    )
    .bind(selector)
    .bind(signature)
    .bind(source)
    .execute(pool)
    .await
    .unwrap();
}

async fn raw(pool: &PgPool, selector: &str) {
    sig(pool, selector, selector, "4byte").await;
}

async fn seen(pool: &PgPool, chain: i64, selector: &str, n: usize) {
    sqlx::query("INSERT INTO rome_via.evm_tx (chain_id, tx_hash, method_id) VALUES ($1, $2, $3)")
        .bind(chain)
        .bind(format!("0xtx{chain}{selector}{n}"))
        .bind(selector)
        .execute(pool)
        .await
        .unwrap();
}

/// One verified contract on `chain` whose ABI has these functions.
async fn verified(pool: &PgPool, chain: i64, address: &str, fns: &[(&str, &str)]) {
    let functions: Vec<serde_json::Value> = fns
        .iter()
        .map(|(s, n)| serde_json::json!({"selector": s, "signature": n}))
        .collect();
    sqlx::query(
        "INSERT INTO rome_via.contract_verification
                (chain_id, address, match_kind, match_id, functions, detail_match_id)
         VALUES ($1, $2, 'match', 1, $3, 1)",
    )
    .bind(chain)
    .bind(address)
    .bind(serde_json::Value::Array(functions))
    .execute(pool)
    .await
    .unwrap();
}

async fn row(pool: &PgPool, selector: &str) -> Option<(String, String)> {
    sqlx::query_as("SELECT signature, source FROM rome_via.method_signatures WHERE selector=$1")
        .bind(selector)
        .fetch_optional(pool)
        .await
        .unwrap()
}

fn is(s: &str, src: &str) -> Option<(String, String)> {
    Some((s.to_string(), src.to_string()))
}

#[tokio::test]
async fn a_seen_raw_placeholder_is_named_from_one_verified_abi() {
    let Some(db) = support::TestDb::new("abi_fill").await else {
        return;
    };
    let p = &db.pool;
    raw(p, "0xaa000001").await;
    seen(p, CHAIN, "0xaa000001", 0).await;
    verified(
        p,
        CHAIN,
        "0xc1",
        &[("0xaa000001", "bridgeOut(address,uint256)")],
    )
    .await;
    // The same name from a second ABI is still one distinct signature.
    verified(
        p,
        CHAIN,
        "0xc2",
        &[("0xaa000001", "bridgeOut(address,uint256)")],
    )
    .await;

    let st = fill_abi_names(p, CHAIN).await.unwrap();
    assert_eq!(st.named, 1);
    assert_eq!(
        row(p, "0xaa000001").await,
        is("bridgeOut(address,uint256)", "abi")
    );
    // A second pass has nothing left to do.
    assert_eq!(fill_abi_names(p, CHAIN).await.unwrap().named, 0);
}

#[tokio::test]
async fn an_existing_name_of_any_source_is_never_replaced() {
    let Some(db) = support::TestDb::new("abi_keep").await else {
        return;
    };
    let p = &db.pool;
    let cases = [
        ("0xaa000011", "seeded()", "seed"),
        ("0xaa000012", "manual()", "manual"),
        ("0xaa000013", "fromFourbyte()", "4byte"),
        ("0xaa000014", "fromOpenchain()", "openchain"),
    ];
    for (sel, name, src) in cases {
        sig(p, sel, name, src).await;
        seen(p, CHAIN, sel, 0).await;
        verified(p, CHAIN, &format!("0x{sel}"), &[(sel, "fromAbi()")]).await;
    }
    let st = fill_abi_names(p, CHAIN).await.unwrap();
    assert_eq!(st.named, 0);
    for (sel, name, src) in cases {
        assert_eq!(row(p, sel).await, is(name, src), "{sel}");
    }
    // Every one of them disagrees with its ABI, and that is counted.
    assert_eq!(st.disagree, 4);
}

#[tokio::test]
async fn no_row_is_created_and_other_chains_selectors_stay_raw() {
    let Some(db) = support::TestDb::new("abi_scope").await else {
        return;
    };
    let p = &db.pool;
    // 0xaa000021: seen on this chain but has no method_signatures row at all.
    seen(p, CHAIN, "0xaa000021", 0).await;
    // 0xaa000022: a raw placeholder that only another chain's txs use.
    raw(p, "0xaa000022").await;
    seen(p, OTHER_CHAIN, "0xaa000022", 0).await;
    // 0xaa000023: a raw placeholder no tx uses.
    raw(p, "0xaa000023").await;
    // 0xaa000024: named by an ABI of the other chain only.
    raw(p, "0xaa000024").await;
    seen(p, CHAIN, "0xaa000024", 0).await;
    verified(
        p,
        CHAIN,
        "0xc1",
        &[
            ("0xaa000021", "a()"),
            ("0xaa000022", "b()"),
            ("0xaa000023", "c()"),
        ],
    )
    .await;
    verified(p, OTHER_CHAIN, "0xc2", &[("0xaa000024", "d()")]).await;

    let st = fill_abi_names(p, CHAIN).await.unwrap();
    assert_eq!(st.named, 0);
    assert_eq!(row(p, "0xaa000021").await, None);
    for sel in ["0xaa000022", "0xaa000023", "0xaa000024"] {
        assert_eq!(row(p, sel).await, is(sel, "4byte"), "{sel}");
    }
}

#[tokio::test]
async fn a_selector_claimed_with_two_signatures_stays_raw() {
    let Some(db) = support::TestDb::new("abi_ambiguous").await else {
        return;
    };
    let p = &db.pool;
    raw(p, "0xaa000031").await;
    seen(p, CHAIN, "0xaa000031", 0).await;
    verified(p, CHAIN, "0xc1", &[("0xaa000031", "first(uint256)")]).await;
    verified(p, CHAIN, "0xc2", &[("0xaa000031", "second(address)")]).await;
    let st = fill_abi_names(p, CHAIN).await.unwrap();
    assert_eq!(st.named, 0);
    assert_eq!(row(p, "0xaa000031").await, is("0xaa000031", "4byte"));
}

#[tokio::test]
async fn an_abi_name_survives_4byte_upserts_and_leaves_the_unknown_list() {
    let Some(db) = support::TestDb::new("abi_stays").await else {
        return;
    };
    let p = &db.pool;
    raw(p, "0xaa000041").await;
    seen(p, CHAIN, "0xaa000041", 0).await;
    verified(p, CHAIN, "0xc1", &[("0xaa000041", "named(uint256)")]).await;
    // The raw placeholder is a fresh 4byte row; age it so only the gap-fill removes it from the list.
    sqlx::query("UPDATE rome_via.method_signatures SET added_at = NOW() - INTERVAL '31 days' WHERE selector = '0xaa000041'")
        .execute(p)
        .await
        .unwrap();
    let ask = |p: &PgPool| {
        let p = p.clone();
        async move {
            sqlx::query_as::<_, (String,)>(&unknown_selectors_sql())
                .bind(CHAIN)
                .bind(100i64)
                .fetch_all(&p)
                .await
                .unwrap()
        }
    };
    assert_eq!(ask(p).await, vec![("0xaa000041".to_string(),)]);

    assert_eq!(fill_abi_names(p, CHAIN).await.unwrap().named, 1);
    assert!(ask(p).await.is_empty(), "an abi row is not asked again");
    for q in [UPSERT_RESOLVED_SQL, UPSERT_RAW_PLACEHOLDER_SQL] {
        sqlx::query(q)
            .bind("0xaa000041")
            .bind("other()")
            .execute(p)
            .await
            .unwrap();
    }
    assert_eq!(row(p, "0xaa000041").await, is("named(uint256)", "abi"));
}

/// Serves one verified contract with one function.
struct One {
    selector: &'static str,
    signature: &'static str,
}

impl VerifierSource for One {
    async fn list_page(&self, after: i64) -> anyhow::Result<ListPage> {
        if after > 0 {
            return Ok(ListPage::default());
        }
        Ok(ListPage {
            entries: vec![ListEntry {
                address: "0xc1".into(),
                match_kind: "match".into(),
                creation_match: None,
                runtime_match: Some("match".into()),
                match_id: 1,
                verified_at: None,
            }],
            last_match_id: Some(1),
        })
    }
    async fn detail(&self, _address: &str) -> anyhow::Result<DetailResult> {
        Ok(DetailResult::Found(Detail {
            name: Some("Probe".into()),
            functions: vec![
                rome_via_enrich::workers::contract_verification::AbiFunction {
                    selector: self.selector.into(),
                    signature: self.signature.into(),
                },
            ],
            ..Default::default()
        }))
    }
}

fn settings(abi_names: bool) -> Settings {
    settings_with(abi_names, false)
}

fn settings_with(abi_names: bool, abi_override: bool) -> Settings {
    Settings {
        verifier_url: "http://unused".into(),
        interval: Duration::from_secs(120),
        detail_batch: 25,
        rate_gap: Duration::ZERO,
        abi_names,
        abi_override,
        abi_items: false,
    }
}

#[tokio::test]
async fn the_pass_names_selectors_only_with_the_switch_on() {
    let Some(db) = support::TestDb::new("abi_pass").await else {
        return;
    };
    let p = &db.pool;
    raw(p, "0xaa000051").await;
    seen(p, CHAIN, "0xaa000051", 0).await;
    let src = One {
        selector: "0xaa000051",
        signature: "viaPass(bytes32)",
    };

    let off = run_pass(p, CHAIN, &src, &settings(false)).await.unwrap();
    assert_eq!((off.details, off.abi_named, off.abi_disagree), (1, 0, 0));
    assert_eq!(row(p, "0xaa000051").await, is("0xaa000051", "4byte"));

    // The detail is already stored; the gap-fill still runs on the next pass once the switch is on.
    let on = run_pass(p, CHAIN, &src, &settings(true)).await.unwrap();
    assert_eq!((on.details, on.abi_named), (0, 1));
    assert_eq!(row(p, "0xaa000051").await, is("viaPass(bytes32)", "abi"));
}

// ─── `[features] method_abi_override` ────────────────────────────────────────

#[tokio::test]
async fn a_verified_abi_name_replaces_a_4byte_or_openchain_name() {
    let Some(db) = support::TestDb::new("abi_override").await else {
        return;
    };
    let p = &db.pool;
    // Real case: openchain names the selector one way, this chain's verified factories another.
    sig(
        p,
        "0xbb000001",
        "createFanToken(string,string,uint256,address)",
        "openchain",
    )
    .await;
    sig(p, "0xbb000002", "fromFourbyte()", "4byte").await;
    for sel in ["0xbb000001", "0xbb000002"] {
        seen(p, CHAIN, sel, 0).await;
    }
    let begin = "beginFromSolana(uint32,address,string,string,uint8,bytes32,bytes32)";
    verified(
        p,
        CHAIN,
        "0xc1",
        &[("0xbb000001", begin), ("0xbb000002", "viaAbi()")],
    )
    .await;
    // A second ABI repeating the same name is still one distinct signature.
    verified(p, CHAIN, "0xc2", &[("0xbb000001", begin)]).await;

    assert_eq!(override_abi_names(p, CHAIN).await.unwrap(), 2);
    assert_eq!(row(p, "0xbb000001").await, is(begin, "abi"));
    assert_eq!(row(p, "0xbb000002").await, is("viaAbi()", "abi"));
    // Nothing is left to replace, and the disagreement count is clear.
    assert_eq!(override_abi_names(p, CHAIN).await.unwrap(), 0);
    assert_eq!(fill_abi_names(p, CHAIN).await.unwrap().disagree, 0);
}

#[tokio::test]
async fn the_override_leaves_seed_manual_and_abi_rows() {
    let Some(db) = support::TestDb::new("abi_override_keep").await else {
        return;
    };
    let p = &db.pool;
    let cases = [
        ("0xbb000011", "seeded()", "seed"),
        ("0xbb000012", "manual()", "manual"),
        ("0xbb000013", "earlierAbi()", "abi"),
    ];
    for (sel, name, src) in cases {
        sig(p, sel, name, src).await;
        seen(p, CHAIN, sel, 0).await;
        verified(p, CHAIN, &format!("0x{sel}"), &[(sel, "fromAbi()")]).await;
    }
    assert_eq!(override_abi_names(p, CHAIN).await.unwrap(), 0);
    for (sel, name, src) in cases {
        assert_eq!(row(p, sel).await, is(name, src), "{sel}");
    }
    // The disagreements that remain are still counted.
    assert_eq!(fill_abi_names(p, CHAIN).await.unwrap().disagree, 3);
}

#[tokio::test]
async fn the_override_needs_one_abi_name_a_seen_selector_and_a_different_name() {
    let Some(db) = support::TestDb::new("abi_override_scope").await else {
        return;
    };
    let p = &db.pool;
    // Two verified ABIs disagree.
    sig(p, "0xbb000021", "known()", "openchain").await;
    seen(p, CHAIN, "0xbb000021", 0).await;
    verified(p, CHAIN, "0xc1", &[("0xbb000021", "first()")]).await;
    verified(p, CHAIN, "0xc2", &[("0xbb000021", "second()")]).await;
    // Not seen on this chain (only on another one).
    sig(p, "0xbb000022", "known()", "4byte").await;
    seen(p, OTHER_CHAIN, "0xbb000022", 0).await;
    verified(p, CHAIN, "0xc3", &[("0xbb000022", "viaAbi()")]).await;
    // The ABI name equals the stored one.
    sig(p, "0xbb000023", "same()", "openchain").await;
    seen(p, CHAIN, "0xbb000023", 0).await;
    verified(p, CHAIN, "0xc4", &[("0xbb000023", "same()")]).await;
    // Claimed by the other chain's ABI only.
    sig(p, "0xbb000024", "known()", "4byte").await;
    seen(p, CHAIN, "0xbb000024", 0).await;
    verified(p, OTHER_CHAIN, "0xc5", &[("0xbb000024", "viaAbi()")]).await;
    // A raw placeholder is the gap-fill's job, not the override's.
    raw(p, "0xbb000025").await;
    seen(p, CHAIN, "0xbb000025", 0).await;
    verified(p, CHAIN, "0xc6", &[("0xbb000025", "viaAbi()")]).await;

    assert_eq!(override_abi_names(p, CHAIN).await.unwrap(), 0);
    assert_eq!(row(p, "0xbb000021").await, is("known()", "openchain"));
    assert_eq!(row(p, "0xbb000022").await, is("known()", "4byte"));
    assert_eq!(row(p, "0xbb000023").await, is("same()", "openchain"));
    assert_eq!(row(p, "0xbb000024").await, is("known()", "4byte"));
    assert_eq!(row(p, "0xbb000025").await, is("0xbb000025", "4byte"));
}

#[tokio::test]
async fn a_replaced_name_survives_4byte_and_openchain_upserts_but_seed_still_wins() {
    let Some(db) = support::TestDb::new("abi_override_sticks").await else {
        return;
    };
    let p = &db.pool;
    sig(p, "0xbb000031", "wrong()", "openchain").await;
    seen(p, CHAIN, "0xbb000031", 0).await;
    verified(p, CHAIN, "0xc1", &[("0xbb000031", "right(uint256)")]).await;
    // A built-in seed selector that an openchain row and an ABI both disagree with.
    sig(p, "0xa9059cbb", "oddTransfer()", "openchain").await;
    seen(p, CHAIN, "0xa9059cbb", 0).await;
    verified(p, CHAIN, "0xc2", &[("0xa9059cbb", "abiTransfer()")]).await;

    assert_eq!(override_abi_names(p, CHAIN).await.unwrap(), 2);
    assert_eq!(row(p, "0xbb000031").await, is("right(uint256)", "abi"));
    for q in [UPSERT_RESOLVED_SQL, UPSERT_RAW_PLACEHOLDER_SQL] {
        sqlx::query(q)
            .bind("0xbb000031")
            .bind("wrong()")
            .execute(p)
            .await
            .unwrap();
    }
    sqlx::query(
        "INSERT INTO rome_via.method_signatures (selector, signature, source)
         VALUES ('0xbb000031', 'wrong()', 'openchain')
         ON CONFLICT (selector) DO UPDATE SET signature = EXCLUDED.signature
         WHERE method_signatures.signature = method_signatures.selector
           AND method_signatures.source = '4byte'",
    )
    .execute(p)
    .await
    .unwrap();
    assert_eq!(row(p, "0xbb000031").await, is("right(uint256)", "abi"));

    seed_static(p, false).await.unwrap();
    assert_eq!(
        row(p, "0xa9059cbb").await,
        is("transfer(address,uint256)", "seed")
    );
}

#[tokio::test]
async fn the_pass_replaces_names_only_with_both_switches_on() {
    let Some(db) = support::TestDb::new("abi_override_pass").await else {
        return;
    };
    let p = &db.pool;
    sig(p, "0xbb000041", "wrong()", "openchain").await;
    seen(p, CHAIN, "0xbb000041", 0).await;
    let src = One {
        selector: "0xbb000041",
        signature: "right()",
    };
    let was = is("wrong()", "openchain");

    // The override switch alone does nothing (needs method_abi_lookup).
    let r = run_pass(p, CHAIN, &src, &settings_with(false, true))
        .await
        .unwrap();
    assert_eq!(r.abi_replaced, 0);
    assert_eq!(row(p, "0xbb000041").await, was);
    // method_abi_lookup alone names gaps only: the real name stays and counts as a disagreement.
    let l = run_pass(p, CHAIN, &src, &settings_with(true, false))
        .await
        .unwrap();
    assert_eq!((l.abi_replaced, l.abi_disagree), (0, 1));
    assert_eq!(row(p, "0xbb000041").await, was);
    // Both on: replaced, and the disagreement is gone.
    let both = run_pass(p, CHAIN, &src, &settings_with(true, true))
        .await
        .unwrap();
    assert_eq!((both.abi_replaced, both.abi_disagree), (1, 0));
    assert_eq!(row(p, "0xbb000041").await, is("right()", "abi"));
}

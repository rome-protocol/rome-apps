// The `contract_verification` worker (`[features] contract_verification`) against a real Postgres:
// the walk into `rome_via.contract_verification`, the detail pass, idempotent upserts, a better
// match overwriting, a failed walk leaving every row, the switch off running nothing, and
// migration 0246 with its down file.
//
// Needs a Postgres (see tests/support): each test gets a fresh database; it skips without one
// outside CI and fails under GitHub Actions.

mod support;

use chrono::{TimeZone, Utc};
use rome_via_enrich::config::ViaEnrichConfig;
use rome_via_enrich::workers::contract_verification::{
    run_pass, settings, spawn, AbiFunction, Detail, DetailResult, ListEntry, ListPage, Settings,
    VerifierSource,
};
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

const CHAIN: i64 = 7700;

fn entry(addr: &str, match_id: i64, kind: &str) -> ListEntry {
    ListEntry {
        address: addr.to_string(),
        match_kind: kind.to_string(),
        creation_match: None,
        runtime_match: Some(kind.to_string()),
        match_id,
        verified_at: Some(Utc.with_ymd_and_hms(2026, 6, 26, 12, 0, 0).unwrap()),
    }
}

fn detail(name: &str) -> Detail {
    Detail {
        name: Some(name.to_string()),
        compiler: Some("solc".to_string()),
        compiler_version: Some("0.8.20+commit.a1b79de6".to_string()),
        functions: vec![AbiFunction {
            selector: "0xa9059cbb".into(),
            signature: "transfer(address,uint256)".into(),
        }],
        ..Default::default()
    }
}

/// Pages in match-id order; `fail_after_pages` makes the (n+1)th list call fail; details by address.
#[derive(Default)]
struct Fake {
    entries: Mutex<Vec<ListEntry>>,
    /// Match ids the list returns with a null `match`: they count for the cursor, not as entries.
    unverified_ids: Vec<i64>,
    page: usize,
    fail_after_pages: Option<usize>,
    list_calls: Mutex<Vec<i64>>,
    details: Mutex<HashMap<String, Detail>>,
    detail_calls: Mutex<Vec<String>>,
    detail_missing: Vec<String>,
    detail_fails: bool,
}

impl VerifierSource for Fake {
    async fn list_page(&self, after: i64) -> anyhow::Result<ListPage> {
        let mut calls = self.list_calls.lock().unwrap();
        if self.fail_after_pages == Some(calls.len()) {
            anyhow::bail!("verifier down");
        }
        calls.push(after);
        let mut rows: Vec<(i64, Option<ListEntry>)> = self
            .entries
            .lock()
            .unwrap()
            .iter()
            .map(|e| (e.match_id, Some(e.clone())))
            .chain(self.unverified_ids.iter().map(|i| (*i, None)))
            .filter(|(id, _)| *id > after)
            .collect();
        rows.sort_by_key(|(id, _)| *id);
        rows.truncate(self.page.max(1));
        Ok(ListPage {
            last_match_id: rows.iter().map(|(id, _)| *id).max(),
            entries: rows.into_iter().filter_map(|(_, e)| e).collect(),
        })
    }
    async fn detail(&self, address: &str) -> anyhow::Result<DetailResult> {
        if self.detail_fails {
            anyhow::bail!("verifier detail answered 503");
        }
        self.detail_calls.lock().unwrap().push(address.to_string());
        if self.detail_missing.iter().any(|a| a == address) {
            return Ok(DetailResult::Missing);
        }
        let d = self
            .details
            .lock()
            .unwrap()
            .get(address)
            .cloned()
            .unwrap_or_else(|| detail("Anon"));
        Ok(DetailResult::Found(d))
    }
}

fn s() -> Settings {
    Settings {
        verifier_url: "http://unused".into(),
        interval: Duration::from_secs(120),
        detail_batch: 25,
        rate_gap: Duration::ZERO,
        abi_names: false,
        abi_override: false,
        abi_items: false,
    }
}

async fn count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM rome_via.contract_verification WHERE chain_id = $1")
        .bind(CHAIN)
        .fetch_one(pool)
        .await
        .unwrap()
}

type Row = (
    String,
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<i64>,
);
async fn rows(pool: &PgPool) -> Vec<Row> {
    sqlx::query_as(
        "SELECT address, match_id, name, compiler, compiler_version, detail_match_id
           FROM rome_via.contract_verification WHERE chain_id = $1 ORDER BY match_id",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn xmins(pool: &PgPool) -> Vec<(String, String)> {
    sqlx::query_as(
        "SELECT address, xmin::text FROM rome_via.contract_verification ORDER BY address",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn walk_ends_on_an_empty_page_across_id_gaps_and_writes_every_row() {
    let Some(db) = support::TestDb::new("cv_walk").await else {
        return;
    };
    // Gaps (ids belong to every chain) and a page of 2: the walk must not stop on a short page.
    let src = Fake {
        page: 2,
        entries: Mutex::new(vec![
            entry("0xa1", 1, "match"),
            entry("0xa2", 5, "exact_match"),
            entry("0xa3", 229, "match"),
        ]),
        ..Default::default()
    };
    let st = run_pass(&db.pool, CHAIN, &src, &s()).await.unwrap();
    assert_eq!((st.listed, st.changed, st.details), (3, 3, 3));
    assert_eq!(count(&db.pool).await, 3);
    assert_eq!(
        *src.list_calls.lock().unwrap(),
        vec![0, 5, 229],
        "keyset by matchId, ends on the empty page"
    );
    let r = rows(&db.pool).await;
    assert_eq!(r[1].0, "0xa2");
    assert_eq!(r[1].2.as_deref(), Some("Anon"));
    assert_eq!(r[1].4.as_deref(), Some("0.8.20+commit.a1b79de6"));
    assert_eq!(r[1].5, Some(5), "detail read at the current match id");
    let (kind, fns): (String, serde_json::Value) = sqlx::query_as(
        "SELECT match_kind, functions FROM rome_via.contract_verification WHERE address = '0xa2'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(kind, "exact_match");
    assert_eq!(
        fns,
        serde_json::json!([{"selector": "0xa9059cbb", "signature": "transfer(address,uint256)"}])
    );
}

#[tokio::test]
async fn a_page_of_only_unverified_rows_does_not_end_the_walk() {
    let Some(db) = support::TestDb::new("cv_unverified_page").await else {
        return;
    };
    // Ids 2-4 are listed without a match, so the second page (3, 4) has no verified row at all.
    let src = Fake {
        page: 2,
        unverified_ids: vec![2, 3, 4],
        entries: Mutex::new(vec![entry("0xa1", 1, "match"), entry("0xa5", 5, "match")]),
        ..Default::default()
    };
    let st = run_pass(&db.pool, CHAIN, &src, &s()).await.unwrap();
    assert_eq!(st.listed, 2);
    assert_eq!(
        count(&db.pool).await,
        2,
        "the row after the unverified page is walked"
    );
    assert_eq!(*src.list_calls.lock().unwrap(), vec![0, 2, 4, 5]);
}

#[tokio::test]
async fn one_address_twice_on_a_page_keeps_the_highest_match_id() {
    let Some(db) = support::TestDb::new("cv_dup_address").await else {
        return;
    };
    let src = Fake {
        page: 10,
        entries: Mutex::new(vec![
            entry("0xa1", 3, "match"),
            entry("0xa1", 4, "exact_match"),
            entry("0xa2", 5, "match"),
        ]),
        ..Default::default()
    };
    run_pass(&db.pool, CHAIN, &src, &s()).await.unwrap();
    let r = rows(&db.pool).await;
    assert_eq!(r.len(), 2);
    assert_eq!((r[0].0.as_str(), r[0].5), ("0xa1", Some(4)));
}

#[tokio::test]
async fn a_second_pass_rewrites_nothing_and_rereads_no_detail() {
    let Some(db) = support::TestDb::new("cv_idem").await else {
        return;
    };
    let src = Fake {
        page: 200,
        entries: Mutex::new(vec![entry("0xa1", 1, "match"), entry("0xa2", 2, "match")]),
        ..Default::default()
    };
    run_pass(&db.pool, CHAIN, &src, &s()).await.unwrap();
    let before = xmins(&db.pool).await;
    let st = run_pass(&db.pool, CHAIN, &src, &s()).await.unwrap();
    assert_eq!((st.listed, st.changed, st.details), (2, 0, 0));
    assert_eq!(
        before,
        xmins(&db.pool).await,
        "an unchanged row is not rewritten"
    );
    assert_eq!(
        src.detail_calls.lock().unwrap().len(),
        2,
        "details were read once"
    );
}

#[tokio::test]
async fn a_better_match_overwrites_and_requeues_the_detail() {
    let Some(db) = support::TestDb::new("cv_upgrade").await else {
        return;
    };
    let src = Fake {
        page: 200,
        entries: Mutex::new(vec![entry("0xa1", 3, "match")]),
        ..Default::default()
    };
    src.details
        .lock()
        .unwrap()
        .insert("0xa1".into(), detail("Old"));
    run_pass(&db.pool, CHAIN, &src, &s()).await.unwrap();
    *src.entries.lock().unwrap() = vec![entry("0xa1", 9, "exact_match")];
    src.details
        .lock()
        .unwrap()
        .insert("0xa1".into(), detail("New"));
    let st = run_pass(&db.pool, CHAIN, &src, &s()).await.unwrap();
    assert_eq!((st.changed, st.details), (1, 1));
    let r = rows(&db.pool).await;
    assert_eq!(
        (r[0].1, r[0].2.as_deref(), r[0].5),
        (9, Some("New"), Some(9))
    );
    let kind: String = sqlx::query_scalar(
        "SELECT match_kind FROM rome_via.contract_verification WHERE address = '0xa1'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(kind, "exact_match");
}

#[tokio::test]
async fn a_failed_walk_or_detail_deletes_nothing_and_a_missing_detail_is_not_retried() {
    let Some(db) = support::TestDb::new("cv_fail").await else {
        return;
    };
    let mut src = Fake {
        page: 1,
        entries: Mutex::new(vec![
            entry("0xa1", 1, "match"),
            entry("0xa2", 2, "match"),
            entry("0xa3", 3, "match"),
        ]),
        ..Default::default()
    };
    run_pass(&db.pool, CHAIN, &src, &s()).await.unwrap();
    assert_eq!(count(&db.pool).await, 3);
    // The verifier answers one page, then fails: the pass errors, every row stays.
    src.fail_after_pages = Some(src.list_calls.lock().unwrap().len() + 1);
    src.entries.lock().unwrap().push(entry("0xa5", 5, "match"));
    assert!(run_pass(&db.pool, CHAIN, &src, &s()).await.is_err());
    assert_eq!(count(&db.pool).await, 3);
    // An empty list (a verifier that lost its data) removes nothing either.
    src.fail_after_pages = None;
    src.entries.lock().unwrap().clear();
    run_pass(&db.pool, CHAIN, &src, &s()).await.unwrap();
    assert_eq!(count(&db.pool).await, 3);
    // A detail outage errors the pass and leaves the row queued; a definitive "missing" settles it.
    src.entries.lock().unwrap().push(entry("0xb1", 10, "match"));
    src.detail_fails = true;
    assert!(run_pass(&db.pool, CHAIN, &src, &s()).await.is_err());
    let pending: Option<i64> = sqlx::query_scalar(
        "SELECT detail_match_id FROM rome_via.contract_verification WHERE address = '0xb1'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(pending, None);
    src.detail_fails = false;
    src.detail_missing = vec!["0xb1".into()];
    run_pass(&db.pool, CHAIN, &src, &s()).await.unwrap();
    let settled: (Option<String>, Option<i64>) = sqlx::query_as(
        "SELECT name, detail_match_id FROM rome_via.contract_verification WHERE address = '0xb1'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(settled, (None, Some(10)));
    let calls = src.detail_calls.lock().unwrap().len();
    run_pass(&db.pool, CHAIN, &src, &s()).await.unwrap();
    assert_eq!(
        src.detail_calls.lock().unwrap().len(),
        calls,
        "a settled row is not asked again"
    );
}

#[tokio::test]
async fn the_detail_pass_is_bounded_and_newest_first() {
    let Some(db) = support::TestDb::new("cv_batch").await else {
        return;
    };
    let ents: Vec<ListEntry> = (1..=5)
        .map(|i| entry(&format!("0xc{i}"), i, "match"))
        .collect();
    let src = Fake {
        page: 200,
        entries: Mutex::new(ents),
        ..Default::default()
    };
    let small = Settings {
        detail_batch: 2,
        ..s()
    };
    let st = run_pass(&db.pool, CHAIN, &src, &small).await.unwrap();
    assert_eq!(st.details, 2);
    assert_eq!(
        *src.detail_calls.lock().unwrap(),
        vec!["0xc5".to_string(), "0xc4".to_string()]
    );
}

#[tokio::test]
async fn chains_do_not_share_rows() {
    let Some(db) = support::TestDb::new("cv_chains").await else {
        return;
    };
    let src = Fake {
        page: 200,
        entries: Mutex::new(vec![entry("0xa1", 1, "match")]),
        ..Default::default()
    };
    run_pass(&db.pool, CHAIN, &src, &s()).await.unwrap();
    run_pass(&db.pool, CHAIN + 1, &src, &s()).await.unwrap();
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM rome_via.contract_verification")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(n, 2);
}

// ─── the switch ──────────────────────────────────────────────────────────────

const CFG_BASE: &str = r#"
    chain_id = 7700
    db_url = "postgres://user@127.0.0.1:1/none"
    rome_evm_program_id = "RomeEvm1111111111111111111111111111111111"
"#;

#[tokio::test]
async fn switch_off_or_no_verifier_spawns_nothing_and_touches_no_database() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(200))
        .connect_lazy("postgres://nobody@127.0.0.1:1/none")
        .unwrap();
    let v = "verifier_url = \"http://127.0.0.1:1\"\n";
    for extra in [
        String::new(),
        v.to_string(),
        format!("{v}[features]\ncontract_verification = false\n"),
        "[features]\ncontract_verification = true\n".to_string(),
    ] {
        let cfg = ViaEnrichConfig::parse_toml(&format!("{CFG_BASE}{extra}")).unwrap();
        assert!(settings(&cfg).is_none(), "{extra}");
        assert!(spawn(&pool, &cfg).is_none(), "{extra}");
    }
    assert_eq!(pool.size(), 0, "no connection was opened");
}

#[tokio::test]
async fn switch_on_with_a_verifier_spawns_a_task() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://nobody@127.0.0.1:1/none")
        .unwrap();
    let cfg = ViaEnrichConfig::parse_toml(&format!(
        "{CFG_BASE}verifier_url = \"http://127.0.0.1:1\"\n[features]\ncontract_verification = true\n"
    ))
    .unwrap();
    let handle = spawn(&pool, &cfg).expect("switch on and a verifier spawn the worker");
    handle.abort();
}

// ─── migration 0246 ──────────────────────────────────────────────────────────

#[tokio::test]
async fn migration_0246_creates_the_table_and_its_down_file_drops_it() {
    let Some(db) = support::TestDb::new("cv_mig").await else {
        return;
    };
    async fn exists(pool: &PgPool) -> bool {
        sqlx::query_scalar::<_, bool>(
            "SELECT to_regclass('rome_via.contract_verification') IS NOT NULL",
        )
        .fetch_one(pool)
        .await
        .unwrap()
    }
    assert!(exists(&db.pool).await);
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM rome_via.contract_verification")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(n, 0, "empty until the worker runs");
    sqlx::raw_sql(include_str!(
        "../migrations/0246_contract_verification.down.sql"
    ))
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(!exists(&db.pool).await);
    sqlx::raw_sql(include_str!(
        "../migrations/0246_contract_verification.up.sql"
    ))
    .execute(&db.pool)
    .await
    .unwrap();
    assert!(
        exists(&db.pool).await,
        "the up file applies again (IF NOT EXISTS)"
    );
}

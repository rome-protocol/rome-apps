// `[features] event_abi_sync`: the verification pass stores each verified ABI's events and
// functions (`abi_items`) and fills `event_signatures` from them. Off: nothing new is written or
// read. Each test has its own database (tests/support).

mod support;

use chrono::{TimeZone, Utc};
use rome_via_enrich::workers::contract_verification::{
    abi_items_from_abi, parse_detail, run_pass, run_pass_gated, Detail, DetailResult, ListEntry,
    ListPage, Settings, VerifierSource,
};
use serde_json::{json, Value};
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

const CHAIN: i64 = 7710;

fn entry(addr: &str, match_id: i64) -> ListEntry {
    ListEntry {
        address: addr.into(),
        match_kind: "exact_match".into(),
        creation_match: None,
        runtime_match: Some("exact_match".into()),
        match_id,
        verified_at: Some(Utc.with_ymd_and_hms(2026, 6, 26, 12, 0, 0).unwrap()),
    }
}

fn transfer(indexed: [bool; 3], names: [&str; 3]) -> Value {
    json!({"type": "event", "name": "Transfer", "anonymous": false, "inputs": [
        {"name": names[0], "type": "address", "indexed": indexed[0]},
        {"name": names[1], "type": "address", "indexed": indexed[1]},
        {"name": names[2], "type": "uint256", "indexed": indexed[2]},
    ]})
}

fn detail_of(abi: Value) -> Detail {
    Detail {
        name: Some("C".into()),
        abi_items: abi_items_from_abi(&abi),
        ..Default::default()
    }
}

#[derive(Default)]
struct Fake {
    entries: Mutex<Vec<ListEntry>>,
    details: Mutex<HashMap<String, Detail>>,
    detail_calls: Mutex<Vec<String>>,
}

impl VerifierSource for Fake {
    async fn list_page(&self, after: i64) -> anyhow::Result<ListPage> {
        let rows: Vec<ListEntry> = self
            .entries
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.match_id > after)
            .cloned()
            .collect();
        Ok(ListPage {
            last_match_id: rows.iter().map(|e| e.match_id).max(),
            entries: rows,
        })
    }
    async fn detail(&self, address: &str) -> anyhow::Result<DetailResult> {
        self.detail_calls.lock().unwrap().push(address.into());
        Ok(DetailResult::Found(
            self.details
                .lock()
                .unwrap()
                .get(address)
                .cloned()
                .unwrap_or_default(),
        ))
    }
}

fn s(abi_items: bool) -> Settings {
    Settings {
        verifier_url: "http://unused".into(),
        interval: Duration::from_secs(120),
        detail_batch: 25,
        rate_gap: Duration::ZERO,
        abi_names: false,
        abi_override: false,
        abi_items,
    }
}

async fn layouts(pool: &PgPool) -> Option<Value> {
    sqlx::query_scalar("SELECT abi_layouts FROM rome_via.event_signatures WHERE chain_id = $1 AND signature LIKE 'Transfer%'")
        .bind(CHAIN)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn sigs(pool: &PgPool) -> Vec<(String, String, String, Option<Value>)> {
    sqlx::query_as(
        "SELECT topic0, signature, source, abi_item FROM rome_via.event_signatures WHERE chain_id = $1 ORDER BY signature",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

#[test]
fn items_keep_events_and_functions_normalized_without_outputs() {
    let abi = json!([
        {"type": "constructor", "inputs": []},
        {"type": "event", "name": "Anon", "anonymous": true, "inputs": []},
        transfer([true, true, false], ["from", "to", "value"]),
        {"type": "function", "name": "swap", "stateMutability": "nonpayable",
         "inputs": [{"name": "legs", "type": "tuple[]", "components": [{"name": "a", "type": "address"}, {"name": "n", "type": "uint256"}]}],
         "outputs": [{"name": "", "type": "uint256"}]},
        {"type": "error", "name": "Nope", "inputs": []},
        {"type": "event", "name": "Broken", "inputs": "not an array"},
    ]);
    let items = abi_items_from_abi(&abi);
    assert_eq!(items.len(), 2, "one event and one function: {items:?}");
    let ev = items.iter().find(|i| i["type"] == "event").unwrap();
    assert_eq!(ev["signature"], "Transfer(address,address,uint256)");
    assert_eq!(
        ev["topic0"],
        "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
    );
    assert_eq!(ev["inputs"][0]["indexed"], true);
    let f = items.iter().find(|i| i["type"] == "function").unwrap();
    assert_eq!(f["signature"], "swap((address,uint256)[])");
    assert_eq!(
        f["outputs"],
        json!([]),
        "kept empty so the API reads the item back as a function"
    );
    assert_eq!(f["inputs"][0]["components"][1]["type"], "uint256");
    // The detail parser fills the same items next to the function list.
    let d = parse_detail(&json!({"match": "exact_match", "abi": abi}), "0xa").unwrap();
    assert_eq!(d.abi_items, items);
    assert!(abi_items_from_abi(&json!("nope")).is_empty());
}

#[test]
fn an_abi_over_the_caps_keeps_no_items() {
    let many: Vec<Value> = (0..501)
        .map(
            |i| json!({"type": "event", "name": format!("E{i}"), "anonymous": false, "inputs": []}),
        )
        .collect();
    assert!(abi_items_from_abi(&Value::Array(many)).is_empty());
}

#[tokio::test]
async fn the_pass_stores_items_and_one_signature_row_per_topic() {
    let Some(db) = support::TestDb::new("abi_events").await else {
        return;
    };
    let src = Fake::default();
    *src.entries.lock().unwrap() = vec![entry("0xa1", 1), entry("0xa2", 2), entry("0xa3", 3)];
    {
        let mut d = src.details.lock().unwrap();
        // a1 and a2 agree on the layout (names differ), a3 is an ERC-721 style Transfer.
        d.insert(
            "0xa1".into(),
            detail_of(json!([transfer(
                [true, true, false],
                ["from", "to", "value"]
            )])),
        );
        d.insert(
            "0xa2".into(),
            detail_of(
                json!([transfer([true, true, false], ["_from", "_to", "_value"]),
            {"type": "event", "name": "Paused", "anonymous": false, "inputs": []}]),
            ),
        );
        d.insert(
            "0xa3".into(),
            detail_of(json!([transfer([true, true, true], ["from", "to", "id"])])),
        );
    }
    let st = run_pass(&db.pool, CHAIN, &src, &s(true)).await.unwrap();
    assert_eq!(st.details, 3);
    assert_eq!(st.events_synced, 2, "Transfer and Paused");
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM rome_via.contract_verification WHERE abi_items <> '[]'::jsonb AND abi_items_match_id = match_id",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(n, 3);
    let rows = sigs(&db.pool).await;
    assert_eq!(rows.len(), 2);
    let paused = rows.iter().find(|r| r.1 == "Paused()").unwrap();
    assert_eq!(paused.2, "abi");
    assert!(paused.3.is_some(), "no inputs: the (empty) layouts agree");
    // The ERC-20 and ERC-721 layouts disagree: no single ABI item, the text signature stands.
    let t = rows
        .iter()
        .find(|r| r.1 == "Transfer(address,address,uint256)")
        .unwrap();
    assert_eq!(
        t.0,
        "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
    );
    assert!(t.3.is_none());
    // Both layouts are kept, one item each, the shared one with the alphabetically first names.
    let l = layouts(&db.pool).await.expect("layouts kept");
    let l = l.as_array().unwrap();
    assert_eq!(l.len(), 2);
    let indexed: Vec<usize> = l
        .iter()
        .map(|i| {
            i["inputs"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|p| p["indexed"] == true)
                .count()
        })
        .collect();
    assert!(indexed.contains(&2) && indexed.contains(&3));
    let erc20 = l
        .iter()
        .find(|i| i["inputs"][2]["indexed"] == false)
        .unwrap();
    assert_eq!(erc20["inputs"][0]["name"], "_from");

    // Without a1/a3, a2's names are kept when the remaining contracts agree.
    src.entries.lock().unwrap().retain(|e| e.address != "0xa3");
    sqlx::query("DELETE FROM rome_via.contract_verification WHERE address IN ('0xa3')")
        .execute(&db.pool)
        .await
        .unwrap();
    let st = run_pass(&db.pool, CHAIN, &src, &s(true)).await.unwrap();
    assert!(st.events_synced >= 1);
    let t = sigs(&db.pool)
        .await
        .into_iter()
        .find(|r| r.1.starts_with("Transfer"))
        .unwrap();
    // Alphabetically first item wins the names: "_from" sorts before "from".
    assert_eq!(t.3.unwrap()["inputs"][0]["name"], "_from");
    assert!(
        layouts(&db.pool).await.is_none(),
        "one layout left: no layouts column"
    );

    // A second pass with nothing new writes nothing.
    let st = run_pass(&db.pool, CHAIN, &src, &s(true)).await.unwrap();
    assert_eq!((st.details, st.events_synced), (0, 0));
}

#[tokio::test]
async fn a_verified_abi_replaces_a_looked_up_row_and_a_lookup_never_replaces_it() {
    let Some(db) = support::TestDb::new("abi_events_win").await else {
        return;
    };
    let topic = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";
    sqlx::query("INSERT INTO rome_via.event_signatures (chain_id, topic0, signature, source) VALUES ($1, $2, 'Transfer(address,address,uint256)', 'openchain')")
        .bind(CHAIN).bind(topic).execute(&db.pool).await.unwrap();
    let src = Fake::default();
    *src.entries.lock().unwrap() = vec![entry("0xa1", 1)];
    src.details.lock().unwrap().insert(
        "0xa1".into(),
        detail_of(json!([transfer(
            [true, true, false],
            ["from", "to", "value"]
        )])),
    );
    run_pass(&db.pool, CHAIN, &src, &s(true)).await.unwrap();
    let rows = sigs(&db.pool).await;
    assert_eq!((rows[0].2.as_str(), rows[0].3.is_some()), ("abi", true));
}

#[tokio::test]
async fn off_nothing_new_is_written_and_turning_on_later_reads_the_items_without_a_new_match() {
    let Some(db) = support::TestDb::new("abi_events_off").await else {
        return;
    };
    let src = Fake::default();
    *src.entries.lock().unwrap() = vec![entry("0xa1", 1)];
    src.details.lock().unwrap().insert(
        "0xa1".into(),
        detail_of(json!([transfer(
            [true, true, false],
            ["from", "to", "value"]
        )])),
    );

    let st = run_pass(&db.pool, CHAIN, &src, &s(false)).await.unwrap();
    assert_eq!((st.details, st.events_synced), (1, 0));
    let (items, item_match): (Value, Option<i64>) =
        sqlx::query_as("SELECT abi_items, abi_items_match_id FROM rome_via.contract_verification")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!((items, item_match), (json!([]), None));
    assert!(sigs(&db.pool).await.is_empty());
    // Off, a second pass reads no detail (the original pending rule).
    let st = run_pass(&db.pool, CHAIN, &src, &s(false)).await.unwrap();
    assert_eq!(st.details, 0);

    // On: the row is read again once, for its items.
    let st = run_pass(&db.pool, CHAIN, &src, &s(true)).await.unwrap();
    assert_eq!((st.details, st.events_synced), (1, 1));
    assert_eq!(src.detail_calls.lock().unwrap().len(), 2);
    let st = run_pass(&db.pool, CHAIN, &src, &s(true)).await.unwrap();
    assert_eq!(st.details, 0);
}

#[tokio::test]
async fn migration_0248_adds_the_column_and_tables_and_its_down_file_removes_them() {
    let Some(db) = support::TestDb::new("abi_events_mig").await else {
        return;
    };
    for t in ["event_signatures", "event_topic_queue"] {
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM information_schema.tables WHERE table_schema = 'rome_via' AND table_name = $1")
            .bind(t).fetch_one(&db.pool).await.unwrap();
        assert_eq!(n, 1, "{t}");
    }
    let down = include_str!("../migrations/0248_tx_decode.down.sql");
    sqlx::raw_sql(down)
        .execute(&db.pool)
        .await
        .expect("down runs");
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM information_schema.columns WHERE table_name = 'contract_verification' AND column_name LIKE 'abi_items%'")
        .fetch_one(&db.pool).await.unwrap();
    assert_eq!(n, 0);
    let up = include_str!("../migrations/0248_tx_decode.up.sql");
    sqlx::raw_sql(up)
        .execute(&db.pool)
        .await
        .expect("up runs again");
}

#[tokio::test]
async fn the_event_signature_refill_runs_only_when_forced_or_something_changed() {
    let Some(db) = support::TestDb::new("abi_events_gated").await else {
        return;
    };
    let src = Fake::default();
    src.entries.lock().unwrap().push(entry("0xa1", 1));
    src.details.lock().unwrap().insert(
        "0xa1".into(),
        detail_of(json!([transfer(
            [true, true, false],
            ["from", "to", "value"]
        )])),
    );
    let st = run_pass_gated(&db.pool, CHAIN, &src, &s(true), true)
        .await
        .unwrap();
    assert_eq!((st.details, st.events_synced), (1, 1));
    // Nothing new, not forced: the aggregation does not run (a deleted row stays deleted).
    sqlx::query("DELETE FROM rome_via.event_signatures WHERE chain_id = $1 AND source = 'abi'")
        .bind(CHAIN)
        .execute(&db.pool)
        .await
        .unwrap();
    let st = run_pass_gated(&db.pool, CHAIN, &src, &s(true), false)
        .await
        .unwrap();
    assert_eq!((st.details, st.events_synced), (0, 0));
    assert!(sigs(&db.pool).await.is_empty());
    // Forced (first pass after start, or after a failed pass): it runs and heals.
    let st = run_pass_gated(&db.pool, CHAIN, &src, &s(true), true)
        .await
        .unwrap();
    assert_eq!(st.events_synced, 1);
    // A pass that stores a detail fills without being forced.
    src.entries.lock().unwrap().push(entry("0xa2", 2));
    src.details.lock().unwrap().insert(
        "0xa2".into(),
        detail_of(json!([{"type": "event", "name": "Paused", "anonymous": false, "inputs": []}])),
    );
    let st = run_pass_gated(&db.pool, CHAIN, &src, &s(true), false)
        .await
        .unwrap();
    assert_eq!((st.details, st.events_synced), (1, 1));
}

fn transfer_fn(to_name: &str, amount_type: &str) -> Value {
    json!({"type": "function", "name": "transfer", "stateMutability": "nonpayable",
           "inputs": [{"name": to_name, "type": "address"}, {"name": "amount", "type": amount_type}],
           "outputs": []})
}

async fn fn_rows(pool: &PgPool) -> Vec<(String, String, Value)> {
    sqlx::query_as(
        "SELECT selector, signature, abi_item FROM rome_via.function_signatures WHERE chain_id = $1 ORDER BY selector",
    )
    .bind(CHAIN)
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn function_signatures_hold_the_agreed_selectors_with_the_most_common_naming() {
    let Some(db) = support::TestDb::new("abi_functions").await else {
        return;
    };
    let src = Fake::default();
    *src.entries.lock().unwrap() = vec![entry("0xa1", 1), entry("0xa2", 2), entry("0xa3", 3)];
    {
        let mut d = src.details.lock().unwrap();
        d.insert(
            "0xa1".into(),
            detail_of(json!([transfer_fn("recipient", "uint256")])),
        );
        d.insert(
            "0xa2".into(),
            detail_of(json!([transfer_fn("recipient", "uint256")])),
        );
        d.insert(
            "0xa3".into(),
            detail_of(json!([transfer_fn("dst", "uint256"),
                {"type": "function", "name": "pause", "inputs": [], "outputs": []}])),
        );
    }
    let st = run_pass(&db.pool, CHAIN, &src, &s(true)).await.unwrap();
    assert_eq!(st.functions_synced, 2, "transfer and pause");
    let rows = fn_rows(&db.pool).await;
    assert_eq!(rows.len(), 2);
    let t = rows
        .iter()
        .find(|r| r.1 == "transfer(address,uint256)")
        .unwrap();
    assert_eq!(t.0, "0xa9059cbb");
    assert_eq!(t.2["inputs"][0]["name"], "recipient", "two of three");
    // Nothing changed: a second fill writes nothing.
    assert_eq!(
        rome_via_enrich::workers::contract_verification::fill_function_signatures(&db.pool, CHAIN)
            .await
            .unwrap(),
        0
    );
    // A tie goes to the alphabetically first item.
    sqlx::query("DELETE FROM rome_via.contract_verification WHERE address = '0xa2'")
        .execute(&db.pool)
        .await
        .unwrap();
    rome_via_enrich::workers::contract_verification::fill_function_signatures(&db.pool, CHAIN)
        .await
        .unwrap();
    let t = fn_rows(&db.pool)
        .await
        .into_iter()
        .find(|r| r.0 == "0xa9059cbb")
        .unwrap();
    assert_eq!(t.2["inputs"][0]["name"], "dst");
    // An ABI that spells the selector's function otherwise (a real collision cannot be built here,
    // so a stored item with another signature stands in) removes the selector.
    sqlx::query("UPDATE rome_via.contract_verification SET abi_items = jsonb_set(abi_items, '{0,signature}', '\"other(uint8)\"') WHERE address = '0xa1'")
        .execute(&db.pool)
        .await
        .unwrap();
    rome_via_enrich::workers::contract_verification::fill_function_signatures(&db.pool, CHAIN)
        .await
        .unwrap();
    let rows = fn_rows(&db.pool).await;
    assert!(rows.iter().all(|r| r.0 != "0xa9059cbb"), "{rows:?}");
}

#[tokio::test]
async fn a_tuple_functions_component_names_reach_the_stored_items_and_the_chain_wide_row() {
    let Some(db) = support::TestDb::new("abi_functions_tuple").await else {
        return;
    };
    let src = Fake::default();
    *src.entries.lock().unwrap() = vec![entry("0xa1", 1)];
    src.details.lock().unwrap().insert(
        "0xa1".into(),
        detail_of(json!([{"type": "function", "name": "exactInputSingle", "stateMutability": "payable",
            "inputs": [{"name": "params", "type": "tuple", "components": [
                {"name": "tokenIn", "type": "address"}, {"name": "fee", "type": "uint24"}]}],
            "outputs": []}])),
    );
    run_pass(&db.pool, CHAIN, &src, &s(true)).await.unwrap();
    let stored: Value = sqlx::query_scalar("SELECT abi_items FROM rome_via.contract_verification WHERE address = '0xa1'")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(stored[0]["inputs"][0]["components"][0]["name"], "tokenIn");
    let rows = fn_rows(&db.pool).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1, "exactInputSingle((address,uint24))");
    assert_eq!(rows[0].2["inputs"][0]["name"], "params");
    assert_eq!(rows[0].2["inputs"][0]["components"][1]["name"], "fee");
}

#[tokio::test]
async fn function_signatures_stay_empty_while_the_switch_is_off_and_follow_the_gate() {
    let Some(db) = support::TestDb::new("abi_functions_gate").await else {
        return;
    };
    let src = Fake::default();
    src.entries.lock().unwrap().push(entry("0xa1", 1));
    src.details.lock().unwrap().insert(
        "0xa1".into(),
        detail_of(json!([transfer_fn("to", "uint256")])),
    );
    run_pass(&db.pool, CHAIN, &src, &s(false)).await.unwrap();
    assert!(fn_rows(&db.pool).await.is_empty());
    let st = run_pass_gated(&db.pool, CHAIN, &src, &s(true), true)
        .await
        .unwrap();
    assert_eq!(st.functions_synced, 1);
    // Nothing new and not forced: the aggregation does not run.
    sqlx::query("DELETE FROM rome_via.function_signatures WHERE chain_id = $1")
        .bind(CHAIN)
        .execute(&db.pool)
        .await
        .unwrap();
    let st = run_pass_gated(&db.pool, CHAIN, &src, &s(true), false)
        .await
        .unwrap();
    assert_eq!(st.functions_synced, 0);
    assert!(fn_rows(&db.pool).await.is_empty());
}

#[tokio::test]
async fn migration_0249_creates_the_table_and_its_down_file_drops_it() {
    let Some(db) = support::TestDb::new("abi_functions_mig").await else {
        return;
    };
    let exists = |pool: PgPool| async move {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM information_schema.tables WHERE table_schema = 'rome_via' AND table_name = 'function_signatures'")
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    assert_eq!(exists(db.pool.clone()).await, 1);
    sqlx::raw_sql(include_str!(
        "../migrations/0249_function_signatures.down.sql"
    ))
    .execute(&db.pool)
    .await
    .expect("down runs");
    assert_eq!(exists(db.pool.clone()).await, 0);
    sqlx::raw_sql(include_str!(
        "../migrations/0249_function_signatures.up.sql"
    ))
    .execute(&db.pool)
    .await
    .expect("up runs again");
}

#[tokio::test]
async fn migration_0249_has_stored_items_read_again() {
    let Some(db) = support::TestDb::new("abi_functions_reread").await else {
        return;
    };
    sqlx::query("INSERT INTO rome_via.contract_verification (chain_id, address, match_kind, match_id, abi_items, abi_items_match_id) VALUES ($1, '0xa1', 'exact_match', 5, $2, 5), ($1, '0xa2', 'exact_match', 6, '[]'::jsonb, 6)")
        .bind(CHAIN)
        .bind(json!([{"type": "function", "name": "f", "inputs": []}]))
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::raw_sql(include_str!("../migrations/0249_function_signatures.up.sql"))
        .execute(&db.pool)
        .await
        .unwrap();
    let ids: Vec<(String, Option<i64>)> = sqlx::query_as("SELECT address, abi_items_match_id FROM rome_via.contract_verification ORDER BY address")
        .fetch_all(&db.pool)
        .await
        .unwrap();
    assert_eq!(ids, vec![("0xa1".into(), None), ("0xa2".into(), Some(6))]);
}

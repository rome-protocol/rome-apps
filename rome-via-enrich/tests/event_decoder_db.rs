// `[features] event_decoder`: the lookup worker's pass against a real Postgres, with fake 4byte and
// openchain answers. The first pass starts at the head (no history), new transactions' topic0s
// and queued topic0s are asked once, 4byte before openchain, a transient failure writes nothing and
// holds the cursor, and a verified-ABI row is never replaced. Each test has its own database.

mod support;

use rome_via_enrich::workers::event_decoder::{step, EventLookup, Settings};
use serde_json::json;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

const CHAIN: i64 = 7720;

fn topic(sig: &str) -> String {
    format!(
        "0x{}",
        ethers::utils::hex::encode(ethers::utils::keccak256(sig.as_bytes()))
    )
}

#[derive(Default)]
struct Fake {
    fourbyte: HashMap<String, String>,
    openchain: HashMap<String, String>,
    fourbyte_fails: bool,
    openchain_fails: bool,
    fourbyte_calls: Mutex<Vec<String>>,
    openchain_calls: Mutex<Vec<Vec<String>>>,
}

impl EventLookup for Fake {
    async fn fourbyte(&self, t: &str) -> anyhow::Result<Option<String>> {
        self.fourbyte_calls.lock().unwrap().push(t.into());
        if self.fourbyte_fails {
            anyhow::bail!("4byte down");
        }
        Ok(self.fourbyte.get(t).cloned())
    }
    async fn openchain(&self, ts: &[String]) -> anyhow::Result<HashMap<String, String>> {
        self.openchain_calls.lock().unwrap().push(ts.to_vec());
        if self.openchain_fails {
            anyhow::bail!("openchain down");
        }
        Ok(ts
            .iter()
            .filter_map(|t| self.openchain.get(t).map(|n| (t.clone(), n.clone())))
            .collect())
    }
}

fn s() -> Settings {
    Settings {
        poll: Duration::ZERO,
        window_slots: 100,
        max_unknown: 200,
        gap: Duration::ZERO,
    }
}

async fn result(pool: &PgPool, slot: i64, n: u32, topics: &[&str]) {
    sqlx::query("INSERT INTO rome_via.evm_tx_result (chain_id, slot_number, tx_hash, tx_result) VALUES ($1, $2, $3, $4)")
        .bind(CHAIN)
        .bind(slot)
        .bind(format!("0x{slot:032x}{n:032x}"))
        .bind(json!({"logs": topics.iter().map(|t| json!({"address": "0xaa", "topics": [t], "data": "0x"})).collect::<Vec<_>>()}))
        .execute(pool)
        .await
        .unwrap();
}

async fn rows(pool: &PgPool) -> Vec<(String, String, String)> {
    sqlx::query_as("SELECT topic0, signature, source FROM rome_via.event_signatures WHERE chain_id = $1 ORDER BY topic0")
        .bind(CHAIN)
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn cursor(pool: &PgPool) -> Option<i64> {
    sqlx::query_scalar("SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = 'event_decoder'")
        .bind(CHAIN)
        .fetch_optional(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn the_first_pass_starts_at_the_head_and_reads_no_history() {
    let Some(db) = support::TestDb::new("evdec_start").await else {
        return;
    };
    let old = topic("Old(uint8)");
    result(&db.pool, 10, 0, &[&old]).await;
    let fake = Fake::default();
    let st = step(&db.pool, CHAIN, &fake, &s()).await.unwrap();
    assert_eq!((st.window_topics, st.asked), (0, 0));
    assert_eq!(cursor(&db.pool).await, Some(10));
    assert!(
        fake.fourbyte_calls.lock().unwrap().is_empty(),
        "the stored logs are never scanned"
    );

    // New transactions after the start are read.
    let new = topic("New(uint8)");
    result(&db.pool, 20, 0, &[&new, &new]).await;
    let mut fake = Fake::default();
    fake.fourbyte.insert(new.clone(), "New(uint8)".into());
    let st = step(&db.pool, CHAIN, &fake, &s()).await.unwrap();
    assert_eq!((st.window_topics, st.asked, st.named), (1, 1, 1));
    assert_eq!(
        rows(&db.pool).await,
        vec![(new.clone(), "New(uint8)".into(), "4byte".into())]
    );
    assert_eq!(cursor(&db.pool).await, Some(20));
    assert!(!fake.fourbyte_calls.lock().unwrap().contains(&old));
}

#[tokio::test]
async fn a_miss_goes_to_openchain_and_a_second_miss_is_a_placeholder_asked_again_only_after_30_days(
) {
    let Some(db) = support::TestDb::new("evdec_miss").await else {
        return;
    };
    result(&db.pool, 10, 0, &[]).await;
    step(&db.pool, CHAIN, &Fake::default(), &s()).await.unwrap();
    let named = topic("Named(uint8)");
    let nothing = topic("Nothing(uint8)");
    result(&db.pool, 20, 0, &[&named, &nothing]).await;
    let mut fake = Fake::default();
    fake.openchain.insert(named.clone(), "Named(uint8)".into());
    let st = step(&db.pool, CHAIN, &fake, &s()).await.unwrap();
    assert_eq!((st.named, st.raw), (1, 1));
    assert_eq!(
        fake.openchain_calls.lock().unwrap().len(),
        1,
        "one batched openchain request"
    );
    let r = rows(&db.pool).await;
    assert!(r.contains(&(named.clone(), "Named(uint8)".into(), "openchain".into())));
    assert!(
        r.contains(&(nothing.clone(), nothing.clone(), "4byte".into())),
        "raw placeholder"
    );

    // Seen again: neither is asked (a name, and a fresh placeholder).
    result(&db.pool, 30, 0, &[&named, &nothing]).await;
    let fake2 = Fake::default();
    let st = step(&db.pool, CHAIN, &fake2, &s()).await.unwrap();
    assert_eq!(st.asked, 0);
    // After 30 days the placeholder is asked again.
    sqlx::query("UPDATE rome_via.event_signatures SET added_at = NOW() - INTERVAL '31 days' WHERE topic0 = $1")
        .bind(&nothing).execute(&db.pool).await.unwrap();
    result(&db.pool, 40, 0, &[&nothing]).await;
    let mut fake3 = Fake::default();
    fake3
        .fourbyte
        .insert(nothing.clone(), "Nothing(uint8)".into());
    let st = step(&db.pool, CHAIN, &fake3, &s()).await.unwrap();
    assert_eq!((st.asked, st.named), (1, 1));
    assert!(rows(&db.pool)
        .await
        .contains(&(nothing, "Nothing(uint8)".into(), "4byte".into())));
}

#[tokio::test]
async fn a_failed_lookup_writes_nothing_and_holds_the_cursor_and_the_queue() {
    let Some(db) = support::TestDb::new("evdec_hold").await else {
        return;
    };
    result(&db.pool, 10, 0, &[]).await;
    step(&db.pool, CHAIN, &Fake::default(), &s()).await.unwrap();
    let t = topic("Held(uint8)");
    result(&db.pool, 20, 0, &[&t]).await;
    let queued = topic("Queued(uint8)");
    sqlx::query("INSERT INTO rome_via.event_topic_queue (chain_id, topic0) VALUES ($1, $2)")
        .bind(CHAIN)
        .bind(&queued)
        .execute(&db.pool)
        .await
        .unwrap();
    let down = Fake {
        fourbyte_fails: true,
        ..Default::default()
    };
    let st = step(&db.pool, CHAIN, &down, &s()).await.unwrap();
    assert!(st.held);
    assert!(
        rows(&db.pool).await.is_empty(),
        "an outage is never recorded as a miss"
    );
    assert_eq!(cursor(&db.pool).await, Some(10));
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM rome_via.event_topic_queue")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(left, 1);
    // openchain down after a clean 4byte miss holds as well.
    let half = Fake {
        openchain_fails: true,
        ..Default::default()
    };
    assert!(step(&db.pool, CHAIN, &half, &s()).await.unwrap().held);
    assert!(rows(&db.pool).await.is_empty());
    // Recovered: both are resolved, the queue is emptied, the cursor moves.
    let mut ok = Fake::default();
    ok.fourbyte.insert(t.clone(), "Held(uint8)".into());
    ok.fourbyte.insert(queued.clone(), "Queued(uint8)".into());
    let st = step(&db.pool, CHAIN, &ok, &s()).await.unwrap();
    assert!(!st.held);
    assert_eq!((st.named, st.queued), (2, 1));
    assert_eq!(cursor(&db.pool).await, Some(20));
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM rome_via.event_topic_queue")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(left, 0);
}

#[tokio::test]
async fn a_verified_abi_row_is_never_replaced_and_is_not_asked() {
    let Some(db) = support::TestDb::new("evdec_abi").await else {
        return;
    };
    result(&db.pool, 10, 0, &[]).await;
    step(&db.pool, CHAIN, &Fake::default(), &s()).await.unwrap();
    let t = topic("Mine(uint8)");
    sqlx::query("INSERT INTO rome_via.event_signatures (chain_id, topic0, signature, source) VALUES ($1, $2, 'Mine(uint8)', 'abi')")
        .bind(CHAIN).bind(&t).execute(&db.pool).await.unwrap();
    result(&db.pool, 20, 0, &[&t]).await;
    let mut fake = Fake::default();
    fake.fourbyte.insert(t.clone(), "Mine(uint8)".into());
    let st = step(&db.pool, CHAIN, &fake, &s()).await.unwrap();
    assert_eq!(st.asked, 0);
    assert_eq!(rows(&db.pool).await[0].2, "abi");
}

#[tokio::test]
async fn more_unknown_topics_than_the_cap_are_asked_over_several_passes() {
    let Some(db) = support::TestDb::new("evdec_cap").await else {
        return;
    };
    result(&db.pool, 10, 0, &[]).await;
    step(&db.pool, CHAIN, &Fake::default(), &s()).await.unwrap();
    let ts: Vec<String> = (0..5).map(|i| topic(&format!("E{i}(uint8)"))).collect();
    let refs: Vec<&str> = ts.iter().map(String::as_str).collect();
    result(&db.pool, 20, 0, &refs).await;
    let small = Settings {
        max_unknown: 2,
        ..s()
    };
    let mut fake = Fake::default();
    for (i, t) in ts.iter().enumerate() {
        fake.fourbyte.insert(t.clone(), format!("E{i}(uint8)"));
    }
    let a = step(&db.pool, CHAIN, &fake, &small).await.unwrap();
    assert!(a.held && a.asked == 2);
    assert_eq!(cursor(&db.pool).await, Some(10));
    let b = step(&db.pool, CHAIN, &fake, &small).await.unwrap();
    assert!(b.held && b.asked == 2);
    let c = step(&db.pool, CHAIN, &fake, &small).await.unwrap();
    assert!(!c.held && c.asked == 1);
    assert_eq!(rows(&db.pool).await.len(), 5);
    assert_eq!(cursor(&db.pool).await, Some(20));
}

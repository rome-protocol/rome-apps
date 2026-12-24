//! Event signature lookups (`[features] event_decoder`, off by default).
//!
//! Gives a topic0 a signature (`Transfer(address,address,uint256)`) in `rome_via.event_signatures`
//! so rome-via-api can name an event no verified ABI of the chain explains. Same pattern and rate
//! as the method decoder, and the same naming rules:
//! - Where a topic0 comes from, never a scan of the stored logs: the logs of transactions that
//!   arrive after the worker starts (a slot cursor in `enrich_cursors`, the first pass starts at
//!   the head), and `event_topic_queue`, where rome-via-api puts the topic0s of opened
//!   transaction pages.
//! - A topic0 is asked about only when it has no real row: not named, not from a verified ABI, and
//!   no raw placeholder younger than 30 days (a raw placeholder, `signature = topic0`, is a lookup
//!   that found nothing; it is asked again after 30 days).
//! - 4byte.directory first (the oldest sane signature that hashes to the topic0, at most 2 requests
//!   a second), openchain for a clean 4byte miss (one batched request; the name is kept only when
//!   exactly one keccak-valid candidate is marked verified there). Anything else stays raw.
//! - A name from a lookup never replaces a row from a verified ABI (`source = 'abi'`, written by
//!   `contract_verification`), and never a row of another lookup source.
//! - A transient failure (HTTP error, timeout) writes nothing and holds the cursor, so the topic is
//!   asked again; it is never recorded as a miss.
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::time::Duration;

use sqlx::PgPool;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use super::method_decoder::{hex_lower, openchain_name_shape_ok, pick_oldest_sane};
use crate::config::ViaEnrichConfig;
use crate::supervisor::supervise;

pub const WORKER: &str = "event_decoder";
const OPENCHAIN_LOOKUP_URL: &str = "https://api.openchain.xyz/signature-database/v1/lookup";
const OPENCHAIN_MAX_PER_REQUEST: usize = 100;

#[derive(Debug, Clone, Copy)]
pub struct Settings {
    /// Sleep between two passes once caught up.
    pub poll: Duration,
    /// Slots one pass reads of the stored logs, at most.
    pub window_slots: i64,
    /// Topics looked up per pass; the rest are asked next pass (the cursor holds meanwhile).
    pub max_unknown: usize,
    /// Gap between two outside requests (2 per second).
    pub gap: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            poll: Duration::from_secs(5),
            window_slots: 500,
            max_unknown: 200,
            gap: Duration::from_millis(500),
        }
    }
}

/// The lookups, so tests can feed answers.
pub trait EventLookup {
    /// `Ok(None)` is a clean miss; an error is transient.
    fn fourbyte(&self, topic0: &str)
        -> impl Future<Output = anyhow::Result<Option<String>>> + Send;
    /// The names openchain gives (verified rule applied); a topic0 it does not name is absent.
    fn openchain(
        &self,
        topics: &[String],
    ) -> impl Future<Output = anyhow::Result<HashMap<String, String>>> + Send;
}

/// What one pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Step {
    pub window_topics: usize,
    pub queued: usize,
    pub asked: usize,
    pub named: usize,
    pub raw: usize,
    /// A lookup failed transiently, or more topics were unknown than `max_unknown`: the cursor
    /// and the queue rows stay.
    pub held: bool,
    pub cursor: Option<i64>,
}

// ── the table ────────────────────────────────────────────────────────────────

/// Only a row 4byte authored (a name or a raw placeholder) is overwritten: never `abi` or `openchain`.
pub const UPSERT_RESOLVED_SQL: &str = "
    INSERT INTO rome_via.event_signatures (chain_id, topic0, signature, source)
    VALUES ($1, $2, $3, '4byte')
    ON CONFLICT (chain_id, topic0) DO UPDATE
       SET signature = EXCLUDED.signature, source = '4byte', added_at = NOW()
     WHERE event_signatures.source = '4byte'";

/// A clean miss: the raw topic as its own signature, starting the 30-day recheck.
pub const UPSERT_RAW_SQL: &str = "
    INSERT INTO rome_via.event_signatures (chain_id, topic0, signature, source, added_at)
    VALUES ($1, $2, $2, '4byte', NOW())
    ON CONFLICT (chain_id, topic0) DO UPDATE
       SET signature = EXCLUDED.signature, source = '4byte', added_at = NOW()
     WHERE event_signatures.source = '4byte'";

/// Fills only a raw 4byte placeholder, never a name already shown.
pub const UPSERT_OPENCHAIN_SQL: &str = "
    INSERT INTO rome_via.event_signatures (chain_id, topic0, signature, source, added_at)
    VALUES ($1, $2, $3, 'openchain', NOW())
    ON CONFLICT (chain_id, topic0) DO UPDATE
       SET signature = EXCLUDED.signature, source = 'openchain', added_at = NOW()
     WHERE event_signatures.signature = event_signatures.topic0 AND event_signatures.source = '4byte'";

/// The topics of `$2` that need a lookup: no row, or only a stale raw placeholder.
pub const UNKNOWN_SQL: &str = "
    SELECT t FROM unnest($2::text[]) AS t
     WHERE NOT EXISTS (
           SELECT 1 FROM rome_via.event_signatures es
            WHERE es.chain_id = $1 AND es.topic0 = t
              AND (es.signature <> es.topic0 OR es.source = 'abi'
                   OR es.added_at >= NOW() - INTERVAL '30 days'))
     ORDER BY t";

/// The topic0s of the logs of the transactions in a slot window.
pub const WINDOW_TOPICS_SQL: &str = "
    SELECT DISTINCT lower(l -> 'topics' ->> 0) AS topic0
      FROM rome_via.evm_tx_result r,
           jsonb_array_elements(CASE WHEN jsonb_typeof(r.tx_result -> 'logs') = 'array'
                                     THEN r.tx_result -> 'logs' ELSE '[]'::jsonb END) l
     WHERE r.chain_id = $1 AND r.slot_number > $2 AND r.slot_number <= $3
       AND l -> 'topics' ->> 0 IS NOT NULL";

fn is_topic0(t: &str) -> bool {
    t.len() == 66
        && t.starts_with("0x")
        && t[2..]
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn topic_of(signature: &str) -> String {
    format!(
        "0x{}",
        hex_lower(&ethers::utils::keccak256(signature.as_bytes()))
    )
}

// ── one pass ─────────────────────────────────────────────────────────────────

async fn cursor(pool: &PgPool, chain_id: i64) -> Result<Option<i64>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2",
    )
    .bind(chain_id)
    .bind(WORKER)
    .fetch_optional(pool)
    .await
}

async fn set_cursor(pool: &PgPool, chain_id: i64, slot: i64) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed, last_processed_at)
         VALUES ($1, $2, $3, NOW())
         ON CONFLICT (chain_id, worker) DO UPDATE
            SET last_processed = GREATEST(rome_via.enrich_cursors.last_processed, EXCLUDED.last_processed),
                last_processed_at = NOW()",
    )
    .bind(chain_id)
    .bind(WORKER)
    .bind(slot)
    .execute(pool)
    .await?;
    Ok(())
}

/// The newest slot a window may reach: the newest result row, held down to via-sync's
/// `evm_tx_result` cursor so a copy that lags cannot lose a row.
async fn head(pool: &PgPool, chain_id: i64) -> Result<Option<i64>, sqlx::Error> {
    let newest: Option<i64> = sqlx::query_scalar(
        "SELECT slot_number FROM rome_via.evm_tx_result WHERE chain_id = $1 ORDER BY slot_number DESC LIMIT 1",
    )
    .bind(chain_id)
    .fetch_optional(pool)
    .await?;
    let synced: Option<i64> = sqlx::query_scalar(
        "SELECT last_synced_slot FROM rome_via.sync_cursors WHERE chain_id = $1 AND table_name = 'evm_tx_result'",
    )
    .bind(chain_id)
    .fetch_optional(pool)
    .await?;
    Ok(newest.map(|n| synced.map_or(n, |s| s.min(n))))
}

pub async fn step<L: EventLookup + Sync>(
    pool: &PgPool,
    chain_id: i64,
    lookup: &L,
    s: &Settings,
) -> anyhow::Result<Step> {
    let mut out = Step::default();
    let head = head(pool, chain_id).await?;
    let mut window_topics: Vec<String> = Vec::new();
    let mut window_end = None;
    match (cursor(pool, chain_id).await?, head) {
        // The first pass starts at the head: no history is read.
        (None, Some(h)) => {
            set_cursor(pool, chain_id, h).await?;
            info!(
                worker = WORKER,
                start_slot = h,
                "event_decoder starts at the head"
            );
            out.cursor = Some(h);
        }
        (Some(c), Some(h)) if h > c => {
            let to = h.min(c + s.window_slots.max(1));
            window_topics = sqlx::query_scalar(WINDOW_TOPICS_SQL)
                .bind(chain_id)
                .bind(c)
                .bind(to)
                .fetch_all(pool)
                .await?;
            window_end = Some(to);
            out.cursor = Some(c);
        }
        (c, _) => out.cursor = c,
    }
    out.window_topics = window_topics.len();

    let queued: Vec<String> = sqlx::query_scalar(
        "SELECT topic0 FROM rome_via.event_topic_queue WHERE chain_id = $1 ORDER BY queued_at LIMIT $2",
    )
    .bind(chain_id)
    .bind(s.max_unknown as i64)
    .fetch_all(pool)
    .await?;
    out.queued = queued.len();

    let mut candidates: Vec<String> = window_topics
        .into_iter()
        .chain(queued.iter().cloned())
        .map(|t| t.to_ascii_lowercase())
        .filter(|t| is_topic0(t))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    candidates.sort();
    let mut unknown: Vec<String> = if candidates.is_empty() {
        Vec::new()
    } else {
        sqlx::query_scalar(UNKNOWN_SQL)
            .bind(chain_id)
            .bind(&candidates)
            .fetch_all(pool)
            .await?
    };
    if unknown.len() > s.max_unknown {
        unknown.truncate(s.max_unknown);
        out.held = true;
    }

    let mut misses: Vec<String> = Vec::new();
    for topic in &unknown {
        tokio::time::sleep(s.gap).await;
        out.asked += 1;
        match lookup.fourbyte(topic).await {
            Ok(Some(sig)) => {
                sqlx::query(UPSERT_RESOLVED_SQL)
                    .bind(chain_id)
                    .bind(topic)
                    .bind(&sig)
                    .execute(pool)
                    .await?;
                out.named += 1;
                debug!(%topic, %sig, "event resolved via 4byte.directory");
            }
            Ok(None) => misses.push(topic.clone()),
            Err(e) => {
                warn!(%topic, error = %e, "4byte.directory event lookup failed, will retry");
                out.held = true;
            }
        }
    }
    for batch in misses.chunks(OPENCHAIN_MAX_PER_REQUEST) {
        tokio::time::sleep(s.gap).await;
        match lookup.openchain(batch).await {
            Ok(names) => {
                for topic in batch {
                    match names.get(topic) {
                        Some(sig) => {
                            sqlx::query(UPSERT_OPENCHAIN_SQL)
                                .bind(chain_id)
                                .bind(topic)
                                .bind(sig)
                                .execute(pool)
                                .await?;
                            out.named += 1;
                        }
                        None => {
                            sqlx::query(UPSERT_RAW_SQL)
                                .bind(chain_id)
                                .bind(topic)
                                .execute(pool)
                                .await?;
                            out.raw += 1;
                        }
                    }
                }
            }
            Err(e) => {
                warn!(count = batch.len(), error = %e, "openchain event lookup failed, will retry");
                out.held = true;
            }
        }
    }

    if !out.held {
        if !queued.is_empty() {
            sqlx::query(
                "DELETE FROM rome_via.event_topic_queue WHERE chain_id = $1 AND topic0 = ANY($2)",
            )
            .bind(chain_id)
            .bind(&queued)
            .execute(pool)
            .await?;
        }
        if let Some(to) = window_end {
            set_cursor(pool, chain_id, to).await?;
            out.cursor = Some(to);
        }
    }
    Ok(out)
}

pub async fn run<L: EventLookup + Sync>(
    pool: PgPool,
    chain_id: i64,
    lookup: L,
    s: Settings,
) -> anyhow::Result<()> {
    // Let the boot settle (migrations, first sync cycle).
    tokio::time::sleep(Duration::from_secs(20)).await;
    let mut held = 0u32;
    loop {
        let st = step(&pool, chain_id, &lookup, &s).await?;
        if st.named > 0 || st.raw > 0 {
            info!(
                worker = WORKER,
                window_topics = st.window_topics,
                queued = st.queued,
                asked = st.asked,
                named = st.named,
                raw = st.raw,
                held = st.held,
                "event_decoder: pass"
            );
        }
        held = if st.held { held.saturating_add(1) } else { 0 };
        // A held pass (outside outage, or a backlog) waits longer, up to a minute.
        tokio::time::sleep(s.poll * (1 + held.min(11))).await;
    }
}

// ── the lookups over HTTP ────────────────────────────────────────────────────

pub struct HttpLookup {
    client: reqwest::Client,
}

impl HttpLookup {
    pub fn new() -> anyhow::Result<Self> {
        Ok(HttpLookup {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .user_agent("rome-via-enrich/0.1")
                .build()?,
        })
    }
}

/// A 4byte event-signatures answer: the oldest sane signature that hashes to `topic0`. A non-2xx
/// is an outage (an error), only a 200 with no usable result is a miss.
pub fn classify_fourbyte(
    status: reqwest::StatusCode,
    body: &str,
    topic0: &str,
) -> anyhow::Result<Option<String>> {
    if !status.is_success() {
        anyhow::bail!("4byte.directory returned HTTP {status}");
    }
    #[derive(serde::Deserialize)]
    struct Response {
        results: Vec<Item>,
    }
    #[derive(serde::Deserialize)]
    struct Item {
        id: i64,
        text_signature: String,
    }
    let parsed: Response = serde_json::from_str(body)?;
    Ok(pick_oldest_sane(
        parsed
            .results
            .into_iter()
            .filter(|r| {
                openchain_name_shape_ok(&r.text_signature) && topic_of(&r.text_signature) == topic0
            })
            .map(|r| (r.id, r.text_signature)),
    ))
}

/// An openchain answer as `topic0 -> name`: a topic0 is named only when exactly one candidate has
/// a sane shape, hashes to the topic0 and is marked `hasVerifiedContract`.
pub fn classify_openchain(
    status: reqwest::StatusCode,
    body: &str,
    topics: &[String],
) -> anyhow::Result<HashMap<String, String>> {
    if !status.is_success() {
        anyhow::bail!("openchain returned HTTP {status}");
    }
    #[derive(serde::Deserialize)]
    struct Response {
        ok: bool,
        result: Option<Result>,
    }
    #[derive(serde::Deserialize)]
    struct Result {
        event: HashMap<String, Option<Vec<Candidate>>>,
    }
    #[derive(serde::Deserialize)]
    struct Candidate {
        name: String,
        #[serde(rename = "hasVerifiedContract", default)]
        has_verified_contract: bool,
    }
    let parsed: Response = serde_json::from_str(body)?;
    if !parsed.ok {
        anyhow::bail!("openchain returned ok=false");
    }
    let Some(result) = parsed.result else {
        anyhow::bail!("openchain response has no result");
    };
    let by_topic: HashMap<String, Option<Vec<Candidate>>> = result
        .event
        .into_iter()
        .map(|(k, v)| (k.to_ascii_lowercase(), v))
        .collect();
    let mut out = HashMap::new();
    for topic in topics {
        let Some(Some(candidates)) = by_topic.get(topic) else {
            continue;
        };
        let mut verified = candidates
            .iter()
            .filter(|c| openchain_name_shape_ok(&c.name) && topic_of(&c.name) == *topic)
            .filter(|c| c.has_verified_contract);
        if let (Some(only), None) = (verified.next(), verified.next()) {
            out.insert(topic.clone(), only.name.clone());
        }
    }
    Ok(out)
}

impl EventLookup for HttpLookup {
    async fn fourbyte(&self, topic0: &str) -> anyhow::Result<Option<String>> {
        let url =
            format!("https://www.4byte.directory/api/v1/event-signatures/?hex_signature={topic0}");
        let resp = self.client.get(url).send().await?;
        let status = resp.status();
        let body = resp.text().await?;
        classify_fourbyte(status, &body, topic0)
    }

    async fn openchain(&self, topics: &[String]) -> anyhow::Result<HashMap<String, String>> {
        let url = format!("{OPENCHAIN_LOOKUP_URL}?event={}", topics.join(","));
        let resp = self.client.get(url).send().await?;
        let status = resp.status();
        let body = resp.text().await?;
        classify_openchain(status, &body, topics)
    }
}

/// Start the supervised worker; nothing is spawned with the switch off or `fourbyte_enabled` false.
pub fn spawn(pool: &PgPool, cfg: &ViaEnrichConfig) -> Option<JoinHandle<()>> {
    if !cfg.features.event_decoder {
        return None;
    }
    if !cfg.fourbyte_enabled {
        info!("event_decoder is on but fourbyte_enabled is off; worker disabled");
        return None;
    }
    let lookup = match HttpLookup::new() {
        Ok(l) => std::sync::Arc::new(l),
        Err(e) => {
            warn!(error = %e, "event_decoder: http client not built; worker disabled");
            return None;
        }
    };
    info!("event_decoder on");
    let pool = pool.clone();
    let chain_id = cfg.chain_id as i64;
    Some(supervise(WORKER, move || {
        run(pool.clone(), chain_id, lookup.clone(), Settings::default())
    }))
}

impl<T: EventLookup + Sync> EventLookup for std::sync::Arc<T> {
    fn fourbyte(
        &self,
        topic0: &str,
    ) -> impl Future<Output = anyhow::Result<Option<String>>> + Send {
        (**self).fourbyte(topic0)
    }
    fn openchain(
        &self,
        topics: &[String],
    ) -> impl Future<Output = anyhow::Result<HashMap<String, String>>> + Send {
        (**self).openchain(topics)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::StatusCode;

    const TRANSFER: &str = "Transfer(address,address,uint256)";

    #[test]
    fn a_fourbyte_answer_takes_the_oldest_signature_that_hashes_to_the_topic() {
        let topic = topic_of(TRANSFER);
        let body = serde_json::json!({"results": [
            {"id": 900, "text_signature": "Transfer(address,address,uint256)"},
            {"id": 100, "text_signature": "Transfer(address,address,uint256)"},
            {"id": 50, "text_signature": "Spam(uint8)"},
            {"id": 10, "text_signature": "not a signature"},
        ]})
        .to_string();
        assert_eq!(
            classify_fourbyte(StatusCode::OK, &body, &topic)
                .unwrap()
                .as_deref(),
            Some(TRANSFER)
        );
        let none = serde_json::json!({"results": []}).to_string();
        assert_eq!(
            classify_fourbyte(StatusCode::OK, &none, &topic).unwrap(),
            None
        );
        // An outage is an error, never a miss.
        assert!(classify_fourbyte(StatusCode::TOO_MANY_REQUESTS, "", &topic).is_err());
        assert!(classify_fourbyte(StatusCode::OK, "<html>", &topic).is_err());
    }

    #[test]
    fn openchain_names_a_topic_only_with_exactly_one_verified_candidate_that_hashes_to_it() {
        let topic = topic_of(TRANSFER);
        let other = topic_of("Approval(address,address,uint256)");
        let two = topic_of("Foo(uint256)");
        let unverified = topic_of("Bar(uint256)");
        let body = serde_json::json!({"ok": true, "result": {"event": {
            topic.clone(): [{"name": TRANSFER, "hasVerifiedContract": true}, {"name": "Spam(uint8)", "hasVerifiedContract": true}],
            other.clone(): null,
            two.clone(): [{"name": "Foo(uint256)", "hasVerifiedContract": true}, {"name": "Foo(uint256)", "hasVerifiedContract": true}],
            unverified.clone(): [{"name": "Bar(uint256)", "hasVerifiedContract": false}],
        }}})
        .to_string();
        let topics = vec![
            topic.clone(),
            other.clone(),
            two.clone(),
            unverified.clone(),
        ];
        let got = classify_openchain(StatusCode::OK, &body, &topics).unwrap();
        assert_eq!(got.get(&topic).map(String::as_str), Some(TRANSFER));
        assert!(
            !got.contains_key(&other) && !got.contains_key(&two) && !got.contains_key(&unverified)
        );
        assert!(classify_openchain(StatusCode::BAD_GATEWAY, "", &topics).is_err());
        assert!(classify_openchain(StatusCode::OK, r#"{"ok":false}"#, &topics).is_err());
    }

    #[test]
    fn a_topic0_is_lowercase_hex_of_32_bytes() {
        assert!(is_topic0(&topic_of(TRANSFER)));
        assert!(!is_topic0("0xABC"));
        assert!(!is_topic0(
            &topic_of(TRANSFER).to_uppercase().replace("0X", "0x")
        ));
    }
}

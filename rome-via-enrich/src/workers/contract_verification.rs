//! Verified-contract sync (`[features] contract_verification`, off by default).
//!
//! Copies the chain's own Sourcify list (`GET /v2/contracts/{chainId}`) into
//! `rome_via.contract_verification`, then reads each new or upgraded match once
//! (`GET /v2/contract/{chainId}/{address}?fields=compilation,abi`) for its name, compiler
//! version and function list. It writes only that table: `contract_labels` and
//! `verified_labels` are untouched.
//!
//! With `[features] method_abi_lookup` also on, each pass ends by naming raw selectors from the
//! stored function lists (see `fill_abi_names`). With `method_abi_override` also on, a verified
//! name replaces a 4byte/openchain one (see `override_abi_names`).
//!
//! Invariants:
//! - The walk ends on a page with no row at all. `matchId` is global across chains and has gaps,
//!   so a short page proves nothing, and neither does a page whose rows are all unverified: the
//!   cursor follows the highest `matchId` of the raw page. A full re-walk each interval costs
//!   about two requests.
//! - Rows are never deleted or downgraded: a failed pass stops and the next interval retries,
//!   doubling the wait up to an hour. A verifier that does not host the chain lands here too.
//! - Any non-null `match` counts as verified, like `verified_labels`.

use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use ethers::abi::{ethabi::Event, ethabi::Function, Abi, FunctionExt};
use serde_json::Value;
use sqlx::PgPool;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::config::ViaEnrichConfig;
use crate::supervisor::supervise;

/// Sourcify list page size (its maximum).
const PAGE_LIMIT: usize = 200;
/// Stops a verifier that ignores `afterMatchId` from looping us forever (200 000 contracts).
const MAX_PAGES: usize = 1000;
const MAX_SLEEP: Duration = Duration::from_secs(3600);

#[derive(Debug, Clone)]
pub struct Settings {
    pub verifier_url: String,
    pub interval: Duration,
    /// Contracts whose detail is read per pass, newest first.
    pub detail_batch: i64,
    /// Gap between two requests to the verifier (about 3 per second).
    pub rate_gap: Duration,
    /// `[features] method_abi_lookup`: after each pass, name raw selectors from the verified ABIs.
    pub abi_names: bool,
    /// `[features] method_abi_override`: with `abi_names`, a verified ABI name replaces a
    /// 4byte/openchain name.
    pub abi_override: bool,
    /// `[features] event_abi_sync`: also store the ABI's events and functions (`abi_items`) and
    /// fill `event_signatures` from them.
    pub abi_items: bool,
}

/// The settings when the switch is on and a verifier is configured, `None` (nothing runs) otherwise.
pub fn settings(cfg: &ViaEnrichConfig) -> Option<Settings> {
    if !cfg.features.contract_verification {
        return None;
    }
    let verifier_url = cfg.verifier_url.clone().filter(|u| !u.trim().is_empty())?;
    Some(Settings {
        verifier_url,
        interval: Duration::from_secs(120),
        detail_batch: 25,
        rate_gap: Duration::from_millis(300),
        abi_names: cfg.features.method_abi_lookup,
        abi_override: cfg.features.method_abi_override,
        abi_items: cfg.features.event_abi_sync,
    })
}

// ─── What the verifier says ──────────────────────────────────────────────────

/// One row of the verifier's list.
#[derive(Debug, Clone, PartialEq)]
pub struct ListEntry {
    pub address: String,
    pub match_kind: String,
    pub creation_match: Option<String>,
    pub runtime_match: Option<String>,
    pub match_id: i64,
    pub verified_at: Option<DateTime<Utc>>,
}

/// One function of a verified ABI.
#[derive(Debug, Clone, PartialEq)]
pub struct AbiFunction {
    pub selector: String,
    pub signature: String,
}

/// One page of the verifier's list: the verified rows, and the highest `matchId` of every row on
/// the page (verified or not) so the walk's cursor and end test do not depend on the filter.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ListPage {
    pub entries: Vec<ListEntry>,
    pub last_match_id: Option<i64>,
}

/// What the detail call tells us about one contract.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Detail {
    pub name: Option<String>,
    pub compiler: Option<String>,
    pub compiler_version: Option<String>,
    pub functions: Vec<AbiFunction>,
    /// The ABI's events and functions as JSON ABI items, see `abi_items_from_abi`.
    pub abi_items: Vec<Value>,
}

pub enum DetailResult {
    Found(Detail),
    /// The verifier has no (verified) record for the address: nothing more to read.
    Missing,
}

/// The verifier as the pass sees it, so tests can feed pages.
pub trait VerifierSource {
    /// Entries with `matchId` above `after_match_id` in ascending order, at most one page.
    fn list_page(
        &self,
        after_match_id: i64,
    ) -> impl Future<Output = anyhow::Result<ListPage>> + Send;
    /// An error means "ask again next pass" (outage, rate limit); a definitive no is `Missing`.
    fn detail(&self, address: &str) -> impl Future<Output = anyhow::Result<DetailResult>> + Send;
}

fn row_match_id(r: &Value) -> Option<i64> {
    match r.get("matchId")? {
        Value::String(s) => s.parse::<i64>().ok(),
        Value::Number(n) => n.as_i64(),
        _ => None,
    }
}

/// A list body: rows with a null `match` or no address are not entries, but every row with a
/// parseable matchId moves `last_match_id`.
pub fn parse_list(body: &Value) -> ListPage {
    let Some(rows) = body.get("results").and_then(Value::as_array) else {
        return ListPage::default();
    };
    let last_match_id = rows.iter().filter_map(row_match_id).max();
    let entries = rows
        .iter()
        .filter_map(|r| {
            let match_kind = r.get("match")?.as_str()?.to_string();
            let address = r.get("address")?.as_str()?.to_lowercase();
            let match_id = row_match_id(r)?;
            let text = |k: &str| r.get(k).and_then(Value::as_str).map(str::to_string);
            let verified_at = r
                .get("verifiedAt")
                .and_then(Value::as_str)
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map(|d| d.with_timezone(&Utc));
            Some(ListEntry {
                address,
                match_kind,
                creation_match: text("creationMatch"),
                runtime_match: text("runtimeMatch"),
                match_id,
                verified_at,
            })
        })
        .collect();
    ListPage {
        entries,
        last_match_id,
    }
}

/// The functions of a JSON ABI as `name(inputs)` plus the 4-byte selector, one per selector.
/// `abi_signature()` carries no outputs, which is the form `method_signatures` stores.
/// `None` when the ABI does not parse.
pub fn functions_from_abi(abi: &Value) -> Option<Vec<AbiFunction>> {
    let abi: Abi = serde_json::from_value(abi.clone()).ok()?;
    let mut out: Vec<AbiFunction> = abi
        .functions()
        .map(|f| AbiFunction {
            selector: format!(
                "0x{}",
                f.short_signature()
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>()
            ),
            signature: f.abi_signature(),
        })
        .collect();
    out.sort_by(|a, b| {
        a.selector
            .cmp(&b.selector)
            .then_with(|| a.signature.cmp(&b.signature))
    });
    out.dedup();
    Some(out)
}

/// Items kept per contract, and their serialized size; a bigger ABI keeps none (a marker row, not a loop).
const MAX_ABI_ITEMS: usize = 500;
const MAX_ABI_ITEMS_BYTES: usize = 256 * 1024;

/// A JSON ABI parameter reduced to `name`, `type`, `internalType` and, recursively, `components`.
/// ethabi's own serialization drops the names of tuple components, so function items keep the source.
fn clean_param(p: &Value, depth: usize) -> Value {
    let mut o = serde_json::Map::new();
    let name = p.get("name").filter(|n| n.is_string()).cloned();
    o.insert("name".into(), name.unwrap_or_else(|| Value::String(String::new())));
    o.insert("type".into(), p.get("type").cloned().unwrap_or(Value::Null));
    if let Some(t) = p.get("internalType").filter(|t| t.is_string()) {
        o.insert("internalType".into(), t.clone());
    }
    if let (Some(cs), true) = (p.get("components").and_then(Value::as_array), depth < 8) {
        let cs = cs.iter().map(|c| clean_param(c, depth + 1)).collect();
        o.insert("components".into(), Value::Array(cs));
    }
    Value::Object(o)
}

/// The events (not anonymous) and functions of a JSON ABI, normalized and without outputs, each
/// with the extra keys the readers use: events `topic0` and `signature`, functions `selector` and
/// `signature`. Function inputs keep their tuple component names. Sorted and de-duplicated; empty
/// when the ABI is over the caps.
pub fn abi_items_from_abi(abi: &Value) -> Vec<Value> {
    let Some(arr) = abi.as_array() else {
        return Vec::new();
    };
    let sig_of = |name: &str, kinds: Vec<String>| format!("{name}({})", kinds.join(","));
    let mut out: Vec<(String, Value)> = Vec::new();
    for item in arr {
        match item.get("type").and_then(Value::as_str) {
            Some("event") => {
                let Ok(e) = serde_json::from_value::<Event>(item.clone()) else { continue };
                if e.anonymous {
                    continue;
                }
                let sig = sig_of(&e.name, e.inputs.iter().map(|p| p.kind.to_string()).collect());
                let topic0 = format!("0x{}", ethers::utils::hex::encode(ethers::utils::keccak256(sig.as_bytes())));
                let v = serde_json::json!({
                    "type": "event", "name": e.name, "anonymous": false,
                    "inputs": serde_json::to_value(&e.inputs).unwrap_or(Value::Null),
                    "topic0": topic0, "signature": sig,
                });
                out.push((format!("e{topic0}"), v));
            }
            Some("function") | None => {
                let src_inputs = item.get("inputs").and_then(Value::as_array).cloned().unwrap_or_default();
                let mut item = item.clone();
                if let Some(o) = item.as_object_mut() {
                    o.entry("outputs").or_insert_with(|| Value::Array(Vec::new()));
                }
                let Ok(mut f) = serde_json::from_value::<Function>(item) else { continue };
                f.outputs.clear();
                let sig = sig_of(&f.name, f.inputs.iter().map(|p| p.kind.to_string()).collect());
                let selector = format!("0x{}", ethers::utils::hex::encode(&ethers::utils::keccak256(sig.as_bytes())[..4]));
                let v = serde_json::json!({
                    "type": "function", "name": f.name,
                    "inputs": src_inputs.iter().map(|p| clean_param(p, 0)).collect::<Vec<_>>(),
                    "outputs": [], "selector": selector, "signature": sig,
                });
                out.push((format!("f{selector}{sig}"), v));
            }
            _ => {}
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out.dedup_by(|a, b| a.0 == b.0);
    let items: Vec<Value> = out.into_iter().map(|(_, v)| v).collect();
    if items.len() > MAX_ABI_ITEMS || Value::Array(items.clone()).to_string().len() > MAX_ABI_ITEMS_BYTES {
        return Vec::new();
    }
    items
}

/// A detail body, or `None` when it is not a verified match. A bad ABI leaves the function list
/// empty and keeps the rest.
pub fn parse_detail(body: &Value, address: &str) -> Option<Detail> {
    if body.get("match").is_none_or(Value::is_null) {
        return None;
    }
    let comp = body.get("compilation");
    let text = |k: &str| {
        comp.and_then(|c| c.get(k))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let abi_items = body.get("abi").map(abi_items_from_abi).unwrap_or_default();
    let functions = match body.get("abi") {
        Some(abi) => functions_from_abi(abi).unwrap_or_else(|| {
            warn!(%address, "contract_verification: a verified ABI did not parse; its function list stays empty");
            Vec::new()
        }),
        None => Vec::new(),
    };
    Some(Detail {
        name: text("name"),
        compiler: text("compiler"),
        compiler_version: text("compilerVersion"),
        functions,
        abi_items,
    })
}

/// How long to wait after `failures` failed passes in a row: the interval, doubled per failure, at most an hour.
pub fn next_sleep(interval: Duration, failures: u32) -> Duration {
    let factor = 1u32.checked_shl(failures.min(16)).unwrap_or(u32::MAX);
    interval.saturating_mul(factor).min(MAX_SLEEP.max(interval))
}

// ─── The verifier over HTTP ──────────────────────────────────────────────────

pub struct HttpSource {
    client: reqwest::Client,
    base: String,
    chain_id: i64,
}

impl HttpSource {
    pub fn new(verifier_url: &str, chain_id: i64) -> anyhow::Result<Self> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .user_agent("rome-via-enrich/0.1")
            .build()?;
        Ok(Self {
            client,
            base: verifier_url.trim_end_matches('/').to_string(),
            chain_id,
        })
    }
}

impl VerifierSource for HttpSource {
    async fn list_page(&self, after_match_id: i64) -> anyhow::Result<ListPage> {
        let mut url = format!(
            "{}/v2/contracts/{}?sort=asc&limit={PAGE_LIMIT}",
            self.base, self.chain_id
        );
        if after_match_id > 0 {
            url.push_str(&format!("&afterMatchId={after_match_id}"));
        }
        let resp = self.client.get(&url).send().await?;
        let status = resp.status();
        if !status.is_success() {
            anyhow::bail!("verifier list answered {status}");
        }
        Ok(parse_list(&resp.json::<Value>().await?))
    }

    async fn detail(&self, address: &str) -> anyhow::Result<DetailResult> {
        let url = format!(
            "{}/v2/contract/{}/{}?fields=compilation,abi",
            self.base, self.chain_id, address
        );
        let resp = self.client.get(&url).send().await?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(DetailResult::Missing);
        }
        if !status.is_success() {
            anyhow::bail!("verifier detail answered {status}");
        }
        let body = resp.text().await?;
        match serde_json::from_str::<Value>(&body)
            .ok()
            .as_ref()
            .and_then(|v| parse_detail(v, address))
        {
            Some(d) => Ok(DetailResult::Found(d)),
            None => {
                warn!(%address, "contract_verification: detail body is not a verified match");
                Ok(DetailResult::Missing)
            }
        }
    }
}

// ─── The table ───────────────────────────────────────────────────────────────

/// One statement per page. A row that did not change writes nothing (so no dead tuple, no new
/// `updated_at`); a better match (new `match_id`) overwrites and leaves `detail_match_id` behind,
/// which queues the detail again.
pub const UPSERT_LIST_SQL: &str = "
    INSERT INTO rome_via.contract_verification
           (chain_id, address, match_kind, creation_match, runtime_match, match_id, verified_at)
    SELECT $1, a, m, c, r, i, v
      FROM UNNEST($2::text[], $3::text[], $4::text[], $5::text[], $6::bigint[], $7::timestamptz[])
           AS t(a, m, c, r, i, v)
    ON CONFLICT (chain_id, address) DO UPDATE
       SET match_kind = EXCLUDED.match_kind, creation_match = EXCLUDED.creation_match,
           runtime_match = EXCLUDED.runtime_match, match_id = EXCLUDED.match_id,
           verified_at = EXCLUDED.verified_at, updated_at = NOW()
     WHERE (contract_verification.match_kind, contract_verification.creation_match,
            contract_verification.runtime_match, contract_verification.match_id,
            contract_verification.verified_at)
           IS DISTINCT FROM
           (EXCLUDED.match_kind, EXCLUDED.creation_match, EXCLUDED.runtime_match,
            EXCLUDED.match_id, EXCLUDED.verified_at)";

/// Rows whose detail is missing or stale, newest first. The table is a few hundred rows.
pub const PENDING_DETAIL_SQL: &str = "
    SELECT address, match_id
      FROM rome_via.contract_verification
     WHERE chain_id = $1 AND detail_match_id IS DISTINCT FROM match_id
     ORDER BY match_id DESC
     LIMIT $2";

/// Guarded by `match_id`: a list update that landed meanwhile keeps the row queued.
pub const STORE_DETAIL_SQL: &str = "
    UPDATE rome_via.contract_verification
       SET name = $4, compiler = $5, compiler_version = $6, functions = $7,
           detail_match_id = $3, updated_at = NOW()
     WHERE chain_id = $1 AND address = $2 AND match_id = $3";

/// `event_abi_sync`: the same rows, also those whose items are missing or stale.
pub const PENDING_DETAIL_ITEMS_SQL: &str = "
    SELECT address, match_id
      FROM rome_via.contract_verification
     WHERE chain_id = $1
       AND (detail_match_id IS DISTINCT FROM match_id OR abi_items_match_id IS DISTINCT FROM match_id)
     ORDER BY match_id DESC
     LIMIT $2";

/// `event_abi_sync`: `STORE_DETAIL_SQL` plus the items, guarded the same way.
pub const STORE_DETAIL_ITEMS_SQL: &str = "
    UPDATE rome_via.contract_verification
       SET name = $4, compiler = $5, compiler_version = $6, functions = $7,
           detail_match_id = $3, abi_items = $8, abi_items_match_id = $3, updated_at = NOW()
     WHERE chain_id = $1 AND address = $2 AND match_id = $3";

/// `event_abi_sync`: one row per topic0 of the chain's verified events (`source = 'abi'`). The ABI
/// item is kept only when every verified ABI that has the event agrees on its parameter types,
/// indexed flags and tuple layout (names may differ: the alphabetically first item's are used);
/// otherwise it stays NULL. When the layouts differ (an ERC-20 and an ERC-721 `Transfer`), one item
/// per layout (at most 8) goes into `abi_layouts` and a reader picks the one whose indexed count
/// fits the log's topics; with none of them it decodes by the text signature alone. A row that did
/// not change writes nothing. A looked-up (4byte/openchain) row for the same topic0 is replaced: the
/// verified ABI wins.
pub const FILL_EVENT_SIGNATURES_SQL: &str = "
    INSERT INTO rome_via.event_signatures (chain_id, topic0, signature, source, abi_item, abi_layouts)
    SELECT $1, topic0, signature, 'abi',
           CASE WHEN count(*) = 1 THEN (array_agg(item))[1] END,
           CASE WHEN count(*) BETWEEN 2 AND 8 THEN jsonb_agg(item ORDER BY item::text) END
      FROM (SELECT topic0, signature, layout, (array_agg(item ORDER BY item::text))[1] AS item
              FROM (SELECT e->>'topic0' AS topic0, e->>'signature' AS signature, e AS item,
                           COALESCE((SELECT jsonb_agg(jsonb_build_array(i->'type', i->'indexed', i->'components'))
                                       FROM jsonb_array_elements(e->'inputs') i), '[]'::jsonb) AS layout
                      FROM rome_via.contract_verification cv, jsonb_array_elements(cv.abi_items) e
                     WHERE cv.chain_id = $1 AND e->>'type' = 'event' AND e->>'topic0' IS NOT NULL) x
             GROUP BY topic0, signature, layout) y
     GROUP BY topic0, signature
    ON CONFLICT (chain_id, topic0) DO UPDATE
       SET signature = EXCLUDED.signature, source = 'abi', abi_item = EXCLUDED.abi_item,
           abi_layouts = EXCLUDED.abi_layouts, added_at = NOW()
     WHERE (event_signatures.source, event_signatures.signature, event_signatures.abi_item, event_signatures.abi_layouts)
           IS DISTINCT FROM ('abi', EXCLUDED.signature, EXCLUDED.abi_item, EXCLUDED.abi_layouts)";

/// Runs `FILL_EVENT_SIGNATURES_SQL`; returns the rows written.
pub async fn fill_event_signatures(pool: &PgPool, chain_id: i64) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(FILL_EVENT_SIGNATURES_SQL)
        .bind(chain_id)
        .execute(pool)
        .await?
        .rows_affected())
}

/// The chain's verified functions that agree on one signature per selector, with their naming
/// counted: shared by the fill and the cleanup of `function_signatures`.
macro_rules! agreed_functions_cte {
    () => {
        "WITH fns AS (
            SELECT e->>'selector' AS selector, e->>'signature' AS signature, e AS item
              FROM rome_via.contract_verification cv, jsonb_array_elements(cv.abi_items) e
             WHERE cv.chain_id = $1 AND e->>'type' = 'function'
               AND e->>'selector' IS NOT NULL AND e->>'signature' IS NOT NULL),
         agreed AS (SELECT selector FROM fns GROUP BY selector HAVING count(DISTINCT signature) = 1)"
    };
}

/// `event_abi_sync`: one row per selector of the chain's verified functions. A selector is kept
/// only when every verified ABI that has it agrees on the signature; the item is the most common
/// naming of the parameters (the alphabetically first breaks a tie). A row that did not change
/// writes nothing.
pub const FILL_FUNCTION_SIGNATURES_SQL: &str = concat!(
    agreed_functions_cte!(),
    "
    INSERT INTO rome_via.function_signatures (chain_id, selector, signature, abi_item)
    SELECT $1, selector, signature, (array_agg(item ORDER BY n DESC, item::text))[1]
      FROM (SELECT selector, signature, item, count(*) AS n
              FROM fns WHERE selector IN (SELECT selector FROM agreed)
             GROUP BY selector, signature, item) x
     GROUP BY selector, signature
    ON CONFLICT (chain_id, selector) DO UPDATE
       SET signature = EXCLUDED.signature, abi_item = EXCLUDED.abi_item, added_at = NOW()
     WHERE (function_signatures.signature, function_signatures.abi_item)
           IS DISTINCT FROM (EXCLUDED.signature, EXCLUDED.abi_item)"
);

/// Drops the rows whose selector is no longer in the agreed set (a verified ABI that disagrees,
/// or one that went away).
pub const PRUNE_FUNCTION_SIGNATURES_SQL: &str = concat!(
    agreed_functions_cte!(),
    "
    DELETE FROM rome_via.function_signatures f
     WHERE f.chain_id = $1 AND f.selector NOT IN (SELECT selector FROM agreed)"
);

/// Runs the two statements above; returns the rows written and removed.
pub async fn fill_function_signatures(pool: &PgPool, chain_id: i64) -> Result<u64, sqlx::Error> {
    let written = sqlx::query(FILL_FUNCTION_SIGNATURES_SQL)
        .bind(chain_id)
        .execute(pool)
        .await?
        .rows_affected();
    let removed = sqlx::query(PRUNE_FUNCTION_SIGNATURES_SQL)
        .bind(chain_id)
        .execute(pool)
        .await?
        .rows_affected();
    Ok(written + removed)
}

/// One row per address, the highest `match_id`: the upsert cannot touch a row twice in a statement.
fn latest_per_address(page: &[ListEntry]) -> Vec<ListEntry> {
    let mut best: std::collections::HashMap<&str, &ListEntry> = std::collections::HashMap::new();
    for e in page {
        match best.get(e.address.as_str()) {
            Some(b) if b.match_id >= e.match_id => {}
            _ => {
                best.insert(e.address.as_str(), e);
            }
        }
    }
    let mut out: Vec<ListEntry> = best.into_values().cloned().collect();
    out.sort_by_key(|e| e.match_id);
    out
}

pub async fn upsert_page(
    pool: &PgPool,
    chain_id: i64,
    page: &[ListEntry],
) -> Result<u64, sqlx::Error> {
    let page = &latest_per_address(page)[..];
    let col = |f: fn(&ListEntry) -> Option<String>| page.iter().map(f).collect::<Vec<_>>();
    let res = sqlx::query(UPSERT_LIST_SQL)
        .bind(chain_id)
        .bind(page.iter().map(|e| e.address.clone()).collect::<Vec<_>>())
        .bind(
            page.iter()
                .map(|e| e.match_kind.clone())
                .collect::<Vec<_>>(),
        )
        .bind(col(|e| e.creation_match.clone()))
        .bind(col(|e| e.runtime_match.clone()))
        .bind(page.iter().map(|e| e.match_id).collect::<Vec<_>>())
        .bind(page.iter().map(|e| e.verified_at).collect::<Vec<_>>())
        .execute(pool)
        .await?;
    Ok(res.rows_affected())
}

async fn store_detail(
    pool: &PgPool,
    chain_id: i64,
    address: &str,
    match_id: i64,
    d: &Detail,
    with_items: bool,
) -> Result<(), sqlx::Error> {
    let functions = Value::Array(
        d.functions
            .iter()
            .map(|f| serde_json::json!({ "selector": f.selector, "signature": f.signature }))
            .collect(),
    );
    let q = sqlx::query(if with_items { STORE_DETAIL_ITEMS_SQL } else { STORE_DETAIL_SQL })
        .bind(chain_id)
        .bind(address)
        .bind(match_id)
        .bind(&d.name)
        .bind(&d.compiler)
        .bind(&d.compiler_version)
        .bind(functions);
    if with_items {
        q.bind(Value::Array(d.abi_items.clone())).execute(pool).await?;
    } else {
        q.execute(pool).await?;
    }
    Ok(())
}

// ─── Names from the verified ABIs ────────────────────────────────────────────

/// The functions every verified ABI of the chain claims, one row per (contract, function).
const CLAIMED_CTE: &str = "
    WITH claimed AS (
        SELECT f->>'selector' AS selector, f->>'signature' AS signature
          FROM rome_via.contract_verification cv, jsonb_array_elements(cv.functions) f
         WHERE cv.chain_id = $1
    )";

/// Fills a raw placeholder (`signature = selector`) only when the selector is already seen on this
/// chain (`method_signatures` has no chain id and every tx query joins it by selector alone) and
/// all verified ABIs agree on one signature. A real name of any source is never replaced, and a
/// selector without a row never gets one.
fn gap_fill_sql() -> String {
    format!(
        "{CLAIMED_CTE}
        UPDATE rome_via.method_signatures ms
           SET signature = f.signature, source = 'abi', added_at = NOW()
          FROM (SELECT selector, min(signature) AS signature
                  FROM claimed
                 GROUP BY selector
                HAVING count(DISTINCT signature) = 1) f
         WHERE ms.selector = f.selector
           AND ms.signature = ms.selector
           AND ms.source = '4byte'
           AND EXISTS (SELECT 1 FROM rome_via.evm_tx et
                        WHERE et.chain_id = $1 AND et.method_id = ms.selector)"
    )
}

/// `method_abi_override`: where this chain's verified ABIs agree on one signature for a selector
/// seen on this chain, that name replaces a resolved 4byte/openchain one. `seed` (built-in) and
/// `manual` (hand-corrected) rows, and rows already from an ABI, are never touched. Once a row is
/// `abi`, the 4byte/openchain upserts (they only write over `4byte` rows) cannot undo it, and
/// `seed_static` still overwrites it.
fn override_sql() -> String {
    format!(
        "{CLAIMED_CTE}
        UPDATE rome_via.method_signatures ms
           SET signature = f.signature, source = 'abi', added_at = NOW()
          FROM (SELECT selector, min(signature) AS signature
                  FROM claimed
                 GROUP BY selector
                HAVING count(DISTINCT signature) = 1) f
         WHERE ms.selector = f.selector
           AND ms.signature <> ms.selector
           AND ms.source IN ('4byte', 'openchain')
           AND ms.signature <> f.signature
           AND EXISTS (SELECT 1 FROM rome_via.evm_tx et
                        WHERE et.chain_id = $1 AND et.method_id = ms.selector)"
    )
}

/// Selectors where an ABI claims a signature other than the real name already stored.
fn disagree_sql() -> String {
    format!(
        "{CLAIMED_CTE}
        SELECT count(DISTINCT c.selector)
          FROM claimed c
          JOIN rome_via.method_signatures ms ON ms.selector = c.selector
         WHERE ms.signature <> ms.selector AND ms.signature <> c.signature"
    )
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct AbiNameStats {
    pub named: u64,
    pub disagree: i64,
}

/// Runs `method_abi_override`; returns the number of names replaced.
pub async fn override_abi_names(pool: &PgPool, chain_id: i64) -> Result<u64, sqlx::Error> {
    Ok(sqlx::query(&override_sql())
        .bind(chain_id)
        .execute(pool)
        .await?
        .rows_affected())
}

pub async fn fill_abi_names(pool: &PgPool, chain_id: i64) -> Result<AbiNameStats, sqlx::Error> {
    let named = sqlx::query(&gap_fill_sql())
        .bind(chain_id)
        .execute(pool)
        .await?
        .rows_affected();
    let disagree = sqlx::query_scalar(&disagree_sql())
        .bind(chain_id)
        .fetch_one(pool)
        .await?;
    Ok(AbiNameStats { named, disagree })
}

// ─── One pass ────────────────────────────────────────────────────────────────

#[derive(Debug, Default, PartialEq, Eq)]
pub struct PassStats {
    pub listed: usize,
    pub changed: u64,
    pub details: usize,
    pub abi_named: u64,
    pub abi_replaced: u64,
    pub abi_disagree: i64,
    /// `event_abi_sync`: `event_signatures` rows written.
    pub events_synced: u64,
    /// `event_abi_sync`: `function_signatures` rows written or removed.
    pub functions_synced: u64,
}

/// Walk the list into the table, then read a bounded batch of details. Any error stops the pass;
/// what was written stays. `event_signatures` is refilled on every pass (see `run_pass_gated`).
pub async fn run_pass<S: VerifierSource + Sync>(
    pool: &PgPool,
    chain_id: i64,
    src: &S,
    s: &Settings,
) -> anyhow::Result<PassStats> {
    run_pass_gated(pool, chain_id, src, s, true).await
}

/// `run_pass`, where the `event_abi_sync` refill of `event_signatures` and `function_signatures` (aggregations over every
/// verified ABI) runs only when `force_fill` is set or the pass changed the list or stored a
/// detail. The worker forces it on its first pass and after a failed one, so a refill that failed
/// after the details were stored is retried.
pub async fn run_pass_gated<S: VerifierSource + Sync>(
    pool: &PgPool,
    chain_id: i64,
    src: &S,
    s: &Settings,
    force_fill: bool,
) -> anyhow::Result<PassStats> {
    let mut stats = PassStats::default();
    let mut after = 0i64;
    for page_no in 0..MAX_PAGES {
        if page_no > 0 {
            tokio::time::sleep(s.rate_gap).await;
        }
        let page = src.list_page(after).await?;
        // The end is a page with no row at all; a page of only unverified rows still moves on.
        let Some(last) = page.last_match_id else {
            break;
        };
        anyhow::ensure!(last > after, "verifier ignored afterMatchId={after}");
        stats.listed += page.entries.len();
        if !page.entries.is_empty() {
            stats.changed += upsert_page(pool, chain_id, &page.entries).await?;
        }
        after = last;
    }
    let pending: Vec<(String, i64)> = sqlx::query_as(if s.abi_items {
        PENDING_DETAIL_ITEMS_SQL
    } else {
        PENDING_DETAIL_SQL
    })
        .bind(chain_id)
        .bind(s.detail_batch)
        .fetch_all(pool)
        .await?;
    for (address, match_id) in pending {
        tokio::time::sleep(s.rate_gap).await;
        let detail = match src.detail(&address).await? {
            DetailResult::Found(d) => d,
            DetailResult::Missing => Detail::default(),
        };
        store_detail(pool, chain_id, &address, match_id, &detail, s.abi_items).await?;
        stats.details += 1;
    }
    if s.abi_items && (force_fill || stats.details > 0 || stats.changed > 0) {
        stats.events_synced = fill_event_signatures(pool, chain_id).await?;
        stats.functions_synced = fill_function_signatures(pool, chain_id).await?;
    }
    if s.abi_names {
        // Before the disagreement count, so it only counts what remains.
        if s.abi_override {
            stats.abi_replaced = override_abi_names(pool, chain_id).await?;
        }
        let abi = fill_abi_names(pool, chain_id).await?;
        stats.abi_named = abi.named;
        stats.abi_disagree = abi.disagree;
    }
    Ok(stats)
}

pub async fn run<S: VerifierSource + Send + Sync>(
    pool: PgPool,
    chain_id: i64,
    src: S,
    s: Settings,
) -> anyhow::Result<()> {
    // Let the boot settle (migrations, first sync cycle) before the first pass.
    tokio::time::sleep(Duration::from_secs(15)).await;
    let mut failures = 0u32;
    let mut force_fill = true;
    loop {
        match run_pass_gated(&pool, chain_id, &src, &s, force_fill).await {
            Ok(stats) => {
                failures = 0;
                force_fill = false;
                if stats.changed > 0
                    || stats.details > 0
                    || stats.abi_named > 0
                    || stats.abi_replaced > 0
                    || stats.events_synced > 0
                    || stats.functions_synced > 0
                {
                    info!(
                        listed = stats.listed,
                        changed = stats.changed,
                        details = stats.details,
                        abi_named = stats.abi_named,
                        abi_replaced = stats.abi_replaced,
                        abi_disagree = stats.abi_disagree,
                        events_synced = stats.events_synced,
                        functions_synced = stats.functions_synced,
                        "contract_verification: pass"
                    );
                } else {
                    debug!(
                        listed = stats.listed,
                        abi_disagree = stats.abi_disagree,
                        "contract_verification: pass, nothing new"
                    );
                }
            }
            Err(e) => {
                failures = failures.saturating_add(1);
                force_fill = true;
                warn!(failures, error = %rome_via_classify::redact::redact_text(&e.to_string()), "contract_verification: pass failed, will retry");
            }
        }
        tokio::time::sleep(next_sleep(s.interval, failures)).await;
    }
}

/// Start the supervised worker. With the switch off, or no verifier configured, nothing is
/// spawned and boot is unaffected.
pub fn spawn(pool: &PgPool, cfg: &ViaEnrichConfig) -> Option<JoinHandle<()>> {
    if !cfg.features.contract_verification {
        return None;
    }
    let Some(s) = settings(cfg) else {
        info!("contract_verification is on but verifier_url is not configured; worker disabled");
        return None;
    };
    let chain_id = cfg.chain_id as i64;
    let src = match HttpSource::new(&s.verifier_url, chain_id) {
        Ok(src) => std::sync::Arc::new(src),
        Err(e) => {
            warn!(error = %e, "contract_verification: http client not built; worker disabled");
            return None;
        }
    };
    info!(verifier_url = %s.verifier_url, interval_secs = s.interval.as_secs(), "contract_verification on");
    let pool = pool.clone();
    Some(supervise("contract_verification", move || {
        run(pool.clone(), chain_id, src.clone(), s.clone())
    }))
}

impl<T: VerifierSource + Sync> VerifierSource for std::sync::Arc<T> {
    fn list_page(
        &self,
        after_match_id: i64,
    ) -> impl Future<Output = anyhow::Result<ListPage>> + Send {
        (**self).list_page(after_match_id)
    }
    fn detail(&self, address: &str) -> impl Future<Output = anyhow::Result<DetailResult>> + Send {
        (**self).detail(address)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn list_parse_lowercases_converts_ids_and_skips_unverified() {
        let body = json!({"results": [
            {"match": "exact_match", "creationMatch": "exact_match", "runtimeMatch": "match", "address": "0xB48064Db5C8f8810a1959441F2aE910386B18b97", "verifiedAt": "2026-06-26T12:28:15Z", "matchId": "17"},
            {"match": null, "address": "0xD9E323088561D40267767b52252595ea9cF1D5bD", "matchId": "18"},
            {"match": "match", "creationMatch": null, "runtimeMatch": "match", "address": "0xAAAAaaaaAAAAaaaaAAAAaaaaAAAAaaaaAAAAaaaa", "matchId": 229},
            {"match": "match", "address": "0xbbbb", "matchId": "not a number"},
        ]});
        let page = parse_list(&body);
        assert_eq!(
            page.last_match_id,
            Some(229),
            "unverified rows move the cursor too"
        );
        let rows = page.entries;
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows[0].address,
            "0xb48064db5c8f8810a1959441f2ae910386b18b97"
        );
        assert_eq!(rows[0].match_id, 17);
        assert_eq!(rows[0].match_kind, "exact_match");
        assert_eq!(rows[0].creation_match.as_deref(), Some("exact_match"));
        assert_eq!(rows[0].runtime_match.as_deref(), Some("match"));
        assert_eq!(
            rows[0].verified_at.unwrap().to_rfc3339(),
            "2026-06-26T12:28:15+00:00"
        );
        assert_eq!(rows[1].match_id, 229);
        assert_eq!(rows[1].creation_match, None);
        assert_eq!(parse_list(&json!({})), ListPage::default());
        assert_eq!(parse_list(&json!({"results": []})), ListPage::default());
        let only_null =
            parse_list(&json!({"results": [{"match": null, "address": "0xcc", "matchId": "9"}]}));
        assert!(only_null.entries.is_empty());
        assert_eq!(only_null.last_match_id, Some(9));
    }

    #[test]
    fn detail_parse_reads_name_compiler_version_and_functions() {
        let body = json!({
            "match": "match",
            "compilation": {"language": "Solidity", "compiler": "solc", "compilerVersion": "0.8.20+commit.a1b79de6", "name": " Probe "},
            "abi": [
                {"type": "constructor", "inputs": [{"name": "v", "type": "uint256", "internalType": "uint256"}], "stateMutability": "nonpayable"},
                {"type": "event", "name": "ValueSet", "inputs": [{"name": "who", "type": "address", "indexed": true}], "anonymous": false},
                {"type": "function", "name": "transfer", "inputs": [{"name": "to", "type": "address"}, {"name": "amount", "type": "uint256"}], "outputs": [{"name": "", "type": "bool"}], "stateMutability": "nonpayable"},
                {"type": "function", "name": "value", "inputs": [], "outputs": [{"name": "", "type": "uint256"}], "stateMutability": "view"},
                {"type": "function", "name": "fill", "inputs": [{"name": "o", "type": "tuple", "components": [{"name": "a", "type": "address"}, {"name": "b", "type": "uint256[]"}]}], "outputs": [], "stateMutability": "nonpayable"}
            ]
        });
        let d = parse_detail(&body, "0xa").unwrap();
        assert_eq!(d.name.as_deref(), Some("Probe"));
        assert_eq!(d.compiler.as_deref(), Some("solc"));
        assert_eq!(
            d.compiler_version.as_deref(),
            Some("0.8.20+commit.a1b79de6")
        );
        let sigs: Vec<(&str, &str)> = d
            .functions
            .iter()
            .map(|f| (f.selector.as_str(), f.signature.as_str()))
            .collect();
        // Events, errors and the constructor are not functions; outputs are not part of the signature.
        assert!(sigs.contains(&("0xa9059cbb", "transfer(address,uint256)")));
        assert!(sigs.contains(&("0x3fa4f245", "value()")));
        assert!(sigs.iter().any(|(_, s)| *s == "fill((address,uint256[]))"));
        assert_eq!(sigs.len(), 3);
        let mut sorted = d.functions.clone();
        sorted.sort_by(|a, b| a.selector.cmp(&b.selector));
        assert_eq!(
            sorted, d.functions,
            "functions are stored in selector order"
        );
    }

    #[test]
    fn detail_parse_survives_a_bad_abi_and_refuses_an_unverified_body() {
        let bad = json!({"match": "match", "compilation": {"name": "X", "compiler": "solc", "compilerVersion": "0.8.1"}, "abi": "nope"});
        let d = parse_detail(&bad, "0xa").unwrap();
        assert_eq!(d.name.as_deref(), Some("X"));
        assert!(d.functions.is_empty());
        assert!(
            parse_detail(&json!({"match": null, "compilation": {"name": "X"}}), "0xa").is_none()
        );
        assert!(parse_detail(&json!({"compilation": {"name": "X"}}), "0xa").is_none());
        assert_eq!(
            parse_detail(&json!({"match": "match"}), "0xa").unwrap(),
            Detail::default()
        );
    }

    #[test]
    fn abi_functions_are_stored_without_outputs_and_skip_events_and_errors() {
        let abi = json!([
            {"type": "function", "name": "value", "inputs": [], "outputs": [{"name": "", "type": "uint256"}], "stateMutability": "view"},
            {"type": "function", "name": "pair", "inputs": [{"name": "p", "type": "tuple", "components": [{"name": "a", "type": "tuple", "components": [{"name": "x", "type": "uint8"}]}, {"name": "b", "type": "bytes"}]}], "outputs": [{"name": "", "type": "tuple", "components": [{"name": "y", "type": "bool"}]}], "stateMutability": "nonpayable"},
            {"type": "event", "name": "Moved", "inputs": [], "anonymous": false},
            {"type": "error", "name": "Nope", "inputs": []},
            {"type": "fallback", "stateMutability": "payable"}
        ]);
        let f = functions_from_abi(&abi).unwrap();
        let got: Vec<(&str, &str)> = f
            .iter()
            .map(|f| (f.selector.as_str(), f.signature.as_str()))
            .collect();
        assert!(got.contains(&("0x3fa4f245", "value()")), "{got:?}");
        assert!(
            got.iter().any(|(_, s)| *s == "pair(((uint8),bytes))"),
            "{got:?}"
        );
        assert_eq!(got.len(), 2);
        assert!(functions_from_abi(&json!("nope")).is_none());
    }

    #[test]
    fn function_items_keep_tuple_component_names_and_events_stay_as_they_were() {
        let abi = json!([
            {"type": "function", "name": "exactInputSingle", "stateMutability": "payable",
             "inputs": [{"name": "params", "type": "tuple", "internalType": "struct X.P", "components": [
                 {"name": "tokenIn", "type": "address", "internalType": "address"},
                 {"name": "fee", "type": "uint24"},
                 {"name": "legs", "type": "tuple[]", "components": [{"name": "a", "type": "uint256"}]}]}],
             "outputs": [{"name": "amountOut", "type": "uint256"}]},
            {"type": "event", "name": "Swap", "anonymous": false, "inputs": [
                {"name": "p", "type": "tuple", "indexed": false, "components": [{"name": "x", "type": "uint8"}]}]}
        ]);
        let items = abi_items_from_abi(&abi);
        let f = items.iter().find(|i| i["type"] == "function").unwrap();
        assert_eq!(f["signature"], "exactInputSingle((address,uint24,(uint256)[]))");
        assert_eq!(f["outputs"], json!([]));
        let p = &f["inputs"][0];
        assert_eq!(p["name"], "params");
        assert_eq!(p["internalType"], "struct X.P");
        let names: Vec<&str> = p["components"].as_array().unwrap().iter().map(|c| c["name"].as_str().unwrap()).collect();
        assert_eq!(names, ["tokenIn", "fee", "legs"]);
        assert_eq!(p["components"][2]["components"][0]["name"], "a");
        // Events keep the ethabi form, so the event fill compares them as before.
        let e = items.iter().find(|i| i["type"] == "event").unwrap();
        assert!(e["inputs"][0]["components"][0].get("name").is_none());
        // The item still parses as a function.
        assert!(serde_json::from_value::<Function>(f.clone()).is_ok());
    }

    /// With `event_abi_sync` off the pass runs the statements it ran before the switch existed.
    #[test]
    fn the_statements_of_the_switch_off_path_are_unchanged() {
        assert_eq!(
            PENDING_DETAIL_SQL,
            "
    SELECT address, match_id
      FROM rome_via.contract_verification
     WHERE chain_id = $1 AND detail_match_id IS DISTINCT FROM match_id
     ORDER BY match_id DESC
     LIMIT $2"
        );
        assert_eq!(
            STORE_DETAIL_SQL,
            "
    UPDATE rome_via.contract_verification
       SET name = $4, compiler = $5, compiler_version = $6, functions = $7,
           detail_match_id = $3, updated_at = NOW()
     WHERE chain_id = $1 AND address = $2 AND match_id = $3"
        );
    }

    #[test]
    fn backoff_doubles_and_caps_at_an_hour() {
        let i = Duration::from_secs(120);
        assert_eq!(next_sleep(i, 0), i);
        assert_eq!(next_sleep(i, 1), Duration::from_secs(240));
        assert_eq!(next_sleep(i, 2), Duration::from_secs(480));
        assert_eq!(next_sleep(i, 5), Duration::from_secs(3600));
        assert_eq!(next_sleep(i, 100), Duration::from_secs(3600));
    }

    #[test]
    fn switch_off_or_no_verifier_gives_no_settings() {
        let base = "chain_id = 7700\ndb_url = \"postgres://u@h/d\"\nrome_evm_program_id = \"RomeEvm1111111111111111111111111111111111\"\n";
        let cfg = |extra: &str| ViaEnrichConfig::parse_toml(&format!("{base}{extra}")).unwrap();
        assert!(settings(&cfg("")).is_none());
        assert!(
            settings(&cfg("verifier_url = \"https://v.example\"\n")).is_none(),
            "switch off"
        );
        assert!(
            settings(&cfg("[features]\ncontract_verification = true\n")).is_none(),
            "no verifier_url"
        );
        let on = settings(&cfg(
            "verifier_url = \"https://v.example\"\n[features]\ncontract_verification = true\n",
        ))
        .unwrap();
        assert_eq!(
            (on.interval, on.detail_batch),
            (Duration::from_secs(120), 25)
        );
        assert!(!on.abi_names, "the ABI naming switch is its own");
        let both = settings(&cfg(
            "verifier_url = \"https://v.example\"\n[features]\ncontract_verification = true\nmethod_abi_lookup = true\n",
        ))
        .unwrap();
        assert!(
            both.abi_names && !both.abi_override,
            "the override switch is its own"
        );
        let over = settings(&cfg(
            "verifier_url = \"https://v.example\"\n[features]\ncontract_verification = true\nmethod_abi_override = true\n",
        ))
        .unwrap();
        assert!(over.abi_override && !over.abi_names);
        assert!(
            settings(&cfg(
                "verifier_url = \"https://v.example\"\n[features]\nmethod_abi_lookup = true\n"
            ))
            .is_none(),
            "needs contract_verification"
        );
    }
}

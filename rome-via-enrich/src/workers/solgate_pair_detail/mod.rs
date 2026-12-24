//! What the pair detail page shows, read ahead of time (switch `solgate_pair_detail`; needs
//! `solgate_solana`).
//!
//! Three jobs, one task:
//! - a tail over the stored logs (own cursor) that keeps, in `solgate_pair_events`, the bridge
//!   messages (who sends or receives one), the factories' `Begun` and every `MintSet` (both shapes);
//! - per live Solgate pair, at most every `pair_detail_interval_secs`: the mint through Solgate's
//!   MintReader, and on the `[[solgate.remotes]]` chains the home lock, total and controls and each
//!   copy's supply (`solgate_pair_detail`);
//! - the issuer path: a contract that sends or receives messages and whose Rome PDA holds a mint's
//!   mint or freeze authority (born on the other chain) or owns a token account of it, an escrow
//!   (born on Solana); one `solgate_issuer_tokens` row per mint, read the same way.
//!
//! A read that gets no answer keeps the last value with its time. RPC URLs carry keys, so they are
//! never logged and no transport error leaves [`reads`].

pub mod reads;

use self::reads::{
    address, decode_inspect_name, decode_mint_info, decode_symbol, decode_token_accounts, eth_call, probe_controls,
    rpc, uint, with_address, Answer, TokenAccount,
};
use super::solgate_bridge::{
    self, mint_bytes32, word_address, word_u32, words, Polled, SolanaSettings,
};
use crate::config::{SolgateRemote, ViaEnrichConfig};
use crate::supervisor::supervise;
use ethers::types::U256;
use rome_via_classify::derive_status;
use rome_via_classify::pair_detail::{
    CopyFacts, CounterpartToken, EvmControl, Figure, HomeFacts, MintFacts, PairFacts, Probe,
    LIVE_PAIRS_SQL, ZERO_ADDRESS,
};
use rome_via_classify::status::SUCCESS;
use serde_json::{json, Value};
use sqlx::PgPool;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

/// `enrich_cursors.worker` of the event tail.
pub const WORKER: &str = "solgate_pair_detail";
/// Its companion row: the fingerprint of the factory and book lists the tail read with.
const LISTS: &str = "solgate_pair_detail_lists";

/// `Begun(uint32 indexed originNetwork, address indexed originToken, address adapter, address caller)`.
const BEGUN_TOPIC: &str = "0x9eaaef61427b925690ff2ff53d51b4c50597a9f9c6a9296507c31d239332562c";
/// `MintSet(bytes32 mint)` of an issuer's controller.
const MINT_SET_TOPIC: &str = "0xb030bd1edeecd064fda9640768d7c31ebb47ce9ad08725db18b017eb28c08dcc";
/// `MintSet(bytes32 mint, bytes32 splProgram, uint8 decimals, bytes32 escrow)` of a Solana issuer's
/// gateway.
const MINT_SET_ESCROW_TOPIC: &str = "0x02e3bf8da1f6c080ea4b461e68b14048315b911a0a455c602266318268a0a547";
/// SPL Token and Token-2022.
const TOKEN_PROGRAMS: [&str; 2] = [
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
];

/// Rome's HelperProgram precompile and `pda(address)`.
const HELPER_PROGRAM: &str = "0xff00000000000000000000000000000000000009";
const SEL_PDA: &str = "0x8854a299";
/// The Asset Book's `mintReader()`, and the reader's `read(bytes32)` / `inspect(bytes32)`.
const SEL_MINT_READER: &str = "0x4935195d";
const SEL_READ: &str = "0x61da1439";
const SEL_INSPECT: &str = "0x5bd03563";
/// Bridge getters; the wrapped one is `getTokenWrappedAddress(uint32,address)`.
const SEL_GAS_TOKEN_NETWORK: &str = "0x3cbc795b";
const SEL_GAS_TOKEN_ADDRESS: &str = "0x3c351e10";
const SEL_WETH_TOKEN: &str = "0x4b2f336d";
const SEL_WRAPPED_TOKEN: &str = "0x22e95f2c";
/// The getters of a counterpart's token, `token()` and `TOKEN()`.
const TOKEN_GETTERS: [&str; 2] = ["0xfc0c546a", "0x82bfefc8"];

/// Txs of one candidate whose Solana legs are read for mints, and mints checked per candidate.
const CANDIDATE_TXS: i64 = 10;
const CANDIDATE_LEGS: i64 = 20;
const CANDIDATE_MINTS: usize = 16;

/// A URL that never prints.
#[derive(Clone)]
pub struct Secret(String);

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

#[derive(Debug, Clone)]
pub struct Settings {
    /// Rome's bridge, lowercase.
    pub bridge: String,
    pub network_id: i64,
    pub start_block: i64,
    pub factories: HashSet<String>,
    /// The first entry is the current book.
    pub books: Vec<String>,
    pub proxy_url: String,
    pub solana_rpc_url: Secret,
    pub remotes: Vec<SolgateRemote>,
    pub interval: Duration,
    pub batch_size: i64,
}

/// The settings when the worker is switched on and configured, `None` otherwise.
pub fn settings(cfg: &ViaEnrichConfig) -> Option<Settings> {
    if !(cfg.features.solgate_stats && cfg.features.solgate_solana && cfg.features.solgate_pair_detail) {
        return None;
    }
    let sg = cfg.solgate.as_ref()?;
    let lower = |l: &[String]| l.iter().map(|a| a.to_lowercase()).collect::<Vec<_>>();
    Some(Settings {
        bridge: sg.bridge_address.to_lowercase(),
        network_id: i64::try_from(sg.network_id?).ok()?,
        start_block: i64::try_from(sg.start_block).ok()?,
        factories: lower(&sg.factories).into_iter().collect(),
        books: lower(&sg.asset_books),
        proxy_url: cfg.proxy_url.clone(),
        solana_rpc_url: Secret(cfg.solana_rpc_url.clone()),
        remotes: sg.parsed_remotes().ok()?,
        interval: Duration::from_secs(cfg.pair_detail_interval_secs),
        batch_size: cfg.batch_size.max(1),
    })
}

/// Start the supervised worker. With the switch off nothing is spawned.
pub fn spawn(pool: &PgPool, cfg: &ViaEnrichConfig) -> Option<JoinHandle<()>> {
    let s = settings(cfg)?;
    let chain_id = cfg.chain_id as i64;
    let pool = pool.clone();
    Some(supervise(WORKER, move || {
        let pool = pool.clone();
        let s = s.clone();
        async move { run(pool, chain_id, s).await }
    }))
}

pub fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .user_agent("rome-via-enrich/0.1")
        .build()
        .unwrap_or_default()
}

async fn run(pool: PgPool, chain_id: i64, s: Settings) -> anyhow::Result<()> {
    let client = client();
    replay_on_new_lists(&pool, chain_id, &s).await?;
    info!(worker = WORKER, remotes = s.remotes.len(), "solgate_pair_detail started");
    let mut st = State::default();
    let mut caught_up = false;
    loop {
        match poll_events(&pool, chain_id, &s, &mut st).await? {
            Polled::Batch { full: true, .. } => continue,
            polled => caught_up |= matches!(polled, Polled::Idle | Polled::Batch { .. }),
        }
        // Only what is older than the interval is read, so this costs two queries when nothing is.
        if caught_up {
            if let Err(e) = refresh_pairs(&pool, chain_id, &s, &client).await {
                warn!(worker = WORKER, error = %e, "pair reads failed");
            }
            if let Err(e) = refresh_issuers(&pool, chain_id, &s, &client).await {
                warn!(worker = WORKER, error = %e, "issuer reads failed");
            }
        }
        tokio::time::sleep(solgate_bridge::POLL).await;
    }
}

/// A new factory or book in the config means earlier events were not looked for: the tail starts
/// over (its inserts are idempotent).
async fn replay_on_new_lists(pool: &PgPool, chain_id: i64, s: &Settings) -> anyhow::Result<()> {
    let fingerprint = SolanaSettings {
        factories: s.factories.clone(),
        books: s.books.clone(),
    }
    .fingerprint();
    let stored: Option<i64> = sqlx::query_scalar(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2",
    )
    .bind(chain_id)
    .bind(LISTS)
    .fetch_optional(pool)
    .await?;
    if stored == Some(fingerprint) {
        return Ok(());
    }
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2")
        .bind(chain_id)
        .bind(WORKER)
        .execute(&mut *tx)
        .await?;
    set_cursor(&mut tx, chain_id, LISTS, fingerprint).await?;
    tx.commit().await?;
    Ok(())
}

async fn set_cursor(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    chain_id: i64,
    worker: &str,
    value: i64,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed, last_processed_at)
         VALUES ($1, $2, $3, NOW())
         ON CONFLICT (chain_id, worker)
         DO UPDATE SET last_processed = EXCLUDED.last_processed, last_processed_at = NOW()",
    )
    .bind(chain_id)
    .bind(worker)
    .bind(value)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

// ─── The event tail ──────────────────────────────────────────────────────────

/// What the tail keeps between polls: how long it has waited for a claim's tx row.
#[derive(Default)]
pub struct State {
    waited: u32,
}

/// One `solgate_pair_events` row before its block time is known.
struct Event {
    kind: &'static str,
    subject: String,
    network_id: i64,
    address: String,
    value: String,
    /// `escrow_set` only: the escrow token account.
    escrow: Option<String>,
    slot: i64,
    tx_hash: String,
    /// A `ClaimEvent`: a message only when its tx called `claimMessage`.
    claim: bool,
}

/// Kind, subject, network, address, value (`None`: the tx hash), is a claim.
type Found = (&'static str, String, i64, String, Option<String>, bool);

/// A row of the bridge tail's sender query.
type SenderRow = (String, Option<String>, Option<String>, Option<String>, Option<String>);

fn events_of(s: &Settings, slot: i64, tx_hash: &str, result: &Value, out: &mut Vec<Event>) {
    if derive_status(Some(result)) != SUCCESS {
        return;
    }
    let Some(logs) = result.get("logs").and_then(Value::as_array) else {
        return;
    };
    for log in logs {
        let emitter = log.get("address").and_then(Value::as_str).unwrap_or_default().to_lowercase();
        let Some(topics) = log.get("topics").and_then(Value::as_array) else {
            continue;
        };
        let topic0 = topics.first().and_then(Value::as_str).unwrap_or_default().to_lowercase();
        let w = words(log.get("data").and_then(Value::as_str).unwrap_or("0x"));
        let found: Option<Found> =
            if emitter == s.bridge && topic0 == solgate_bridge::BRIDGE_EVENT_TOPIC {
                // leafType 1 sent from this chain: (originAddress -> destination).
                (w.len() >= 8 && word_u32(&w[0]) == Some(1) && word_u32(&w[1]) == Some(s.network_id))
                    .then(|| {
                        Some(("message", word_address(&w[2])?, word_u32(&w[3])?, word_address(&w[4])?, None, false))
                    })
                    .flatten()
            } else if emitter == s.bridge && topic0 == solgate_bridge::CLAIM_EVENT_TOPIC {
                (w.len() >= 5)
                    .then(|| {
                        Some(("message", word_address(&w[3])?, word_u32(&w[1])?, word_address(&w[2])?, None, true))
                    })
                    .flatten()
            } else if topic0 == BEGUN_TOPIC && s.factories.contains(&emitter) {
                (w.len() >= 2)
                    .then(|| {
                        let net = word_u32(&solgate_bridge::topic_word(topics, 1)?)?;
                        let token = word_address(&solgate_bridge::topic_word(topics, 2)?)?;
                        Some(("begun", emitter.clone(), net, token, Some(word_address(&w[1])?), false))
                    })
                    .flatten()
            } else if topic0 == MINT_SET_TOPIC && w.len() == 1 {
                let mint = bs58::encode(w[0]).into_string();
                Some(("mint_set", emitter.clone(), 0, String::new(), Some(mint), false))
            } else if topic0 == MINT_SET_ESCROW_TOPIC && w.len() == 4 {
                let mint = bs58::encode(w[0]).into_string();
                Some(("escrow_set", emitter.clone(), 0, String::new(), Some(mint), false))
            } else {
                None
            };
        let Some((kind, subject, network_id, address, value, claim)) = found else {
            continue;
        };
        out.push(Event {
            kind,
            subject,
            network_id,
            address,
            value: value.unwrap_or_else(|| tx_hash.to_string()),
            escrow: (kind == "escrow_set").then(|| bs58::encode(w[3]).into_string()),
            slot,
            tx_hash: tx_hash.to_string(),
            claim,
        });
    }
}

/// One poll: read the next batch above the cursor and keep its events.
pub async fn poll_events(
    pool: &PgPool,
    chain_id: i64,
    s: &Settings,
    st: &mut State,
) -> anyhow::Result<Polled> {
    let cursor: Option<i64> = sqlx::query_scalar(
        "SELECT last_processed FROM rome_via.enrich_cursors WHERE chain_id = $1 AND worker = $2",
    )
    .bind(chain_id)
    .bind(WORKER)
    .fetch_optional(pool)
    .await?;
    let cursor = match cursor {
        Some(c) => c,
        None => match solgate_bridge::resolve_start(pool, chain_id, s.start_block).await? {
            Some(c) => c,
            None => return Ok(Polled::WaitingForStart),
        },
    };
    let mut rows: Vec<(i64, String, Value)> = sqlx::query_as(solgate_bridge::TAIL_SQL)
        .bind(chain_id)
        .bind(cursor)
        .bind(s.batch_size)
        .fetch_all(pool)
        .await?;
    if rows.is_empty() {
        return Ok(Polled::Idle);
    }
    let slots: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let mut batch = super::batch_cursor::plan_batch(&slots, s.batch_size as usize);
    if batch.giant_slot {
        rows = sqlx::query_as(solgate_bridge::TAIL_SLOT_SQL)
            .bind(chain_id)
            .bind(slots[0])
            .fetch_all(pool)
            .await?;
        batch.process_count = rows.len();
        batch.new_cursor = slots[0];
    }
    let full = rows.len() as i64 >= s.batch_size;
    let mut events = Vec::new();
    for (slot, tx_hash, result) in &rows[..batch.process_count] {
        events_of(s, *slot, tx_hash, result, &mut events);
    }

    // A claim is a message only when its tx called `claimMessage`.
    let claims: Vec<String> = events.iter().filter(|e| e.claim).map(|e| e.tx_hash.clone()).collect();
    let mut methods: HashMap<String, Option<String>> = HashMap::new();
    if !claims.is_empty() {
        let found: Vec<SenderRow> =
            sqlx::query_as(solgate_bridge::SENDER_SQL)
                .bind(chain_id)
                .bind(&claims)
                .fetch_all(pool)
                .await?;
        methods.extend(found.into_iter().map(|r| (r.0, r.2)));
    }
    let mut new_cursor = batch.new_cursor;
    let mut held = false;
    // A claim whose tx row is not copied yet holds the cursor before its slot for a while.
    match events.iter().filter(|e| e.claim && !methods.contains_key(&e.tx_hash)).map(|e| e.slot).min() {
        Some(slot) if st.waited < solgate_bridge::MAX_HOLD => {
            st.waited += 1;
            held = true;
            events.retain(|e| e.slot < slot);
            new_cursor = slot - 1;
        }
        _ => st.waited = 0,
    }
    events.retain(|e| {
        !e.claim
            || solgate_bridge::is_message_claim(methods.get(&e.tx_hash).and_then(Option::as_deref))
    });

    let hashes: Vec<String> = events.iter().map(|e| e.tx_hash.clone()).collect();
    let event_slots: Vec<i64> = events.iter().map(|e| e.slot).collect();
    let times: HashMap<String, i64> = if events.is_empty() {
        HashMap::new()
    } else {
        sqlx::query_as::<_, (String, Option<i64>)>(solgate_bridge::BLOCK_TS_SQL)
            .bind(chain_id)
            .bind(&event_slots)
            .bind(&hashes)
            .fetch_all(pool)
            .await?
            .into_iter()
            .filter_map(|(h, t)| Some((h, t?)))
            .collect()
    };

    let mut tx = pool.begin().await?;
    for e in &events {
        sqlx::query(
            "INSERT INTO rome_via.solgate_pair_events
                 (chain_id, kind, subject, network_id, address, value, slot_number, tx_hash, block_ts, escrow)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
             ON CONFLICT DO NOTHING",
        )
        .bind(chain_id)
        .bind(e.kind)
        .bind(&e.subject)
        .bind(e.network_id)
        .bind(&e.address)
        .bind(&e.value)
        .bind(e.slot)
        .bind(&e.tx_hash)
        .bind(times.get(&e.tx_hash))
        .bind(&e.escrow)
        .execute(&mut *tx)
        .await?;
    }
    set_cursor(&mut tx, chain_id, WORKER, new_cursor).await?;
    tx.commit().await?;
    if held {
        return Ok(Polled::Held);
    }
    Ok(Polled::Batch {
        rows: batch.process_count,
        transfers: 0,
        full,
    })
}

// ─── The reads ───────────────────────────────────────────────────────────────

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

/// One refresh: the clients, and how many reads got no answer.
struct Run<'a> {
    s: &'a Settings,
    client: &'a reqwest::Client,
    failed: usize,
}

impl Run<'_> {
    async fn rome(&mut self, to: &str, data: &str) -> Answer {
        let a = eth_call(self.client, &self.s.proxy_url, to, data).await;
        if a == Answer::Failed {
            self.failed += 1;
        }
        a
    }

    async fn remote(&mut self, r: &SolgateRemote, to: &str, data: &str) -> Answer {
        let a = eth_call(self.client, &r.rpc_url, to, data).await;
        if a == Answer::Failed {
            self.failed += 1;
            debug!(worker = WORKER, network = %r.name, "a remote read got no answer");
        }
        a
    }

    async fn figure(&mut self, r: &SolgateRemote, to: &str, data: &str) -> Option<Figure> {
        let amount = uint(&self.remote(r, to, data).await)?;
        Some(Figure { amount, as_of: now() })
    }

    /// The current book's MintReader.
    async fn reader(&mut self) -> Option<String> {
        let book = self.s.books.first()?.clone();
        address(&self.rome(&book, SEL_MINT_READER).await).filter(|a| a != ZERO_ADDRESS)
    }

    async fn mint(&mut self, reader: Option<&str>, mint: &str) -> Option<MintFacts> {
        let data = format!("{SEL_READ}{}", mint_bytes32(mint)?.trim_start_matches("0x"));
        let a = self.rome(reader?, &data).await;
        let Answer::Value(v) = a else { return None };
        decode_mint_info(v.as_str()?).map(|m| MintFacts { as_of: now(), ..m })
    }

    /// The Rome PDA of a contract, base58.
    async fn pda(&mut self, contract: &str) -> Option<String> {
        let a = self.rome(HELPER_PROGRAM, &with_address(SEL_PDA, contract)).await;
        let Answer::Value(v) = a else { return None };
        let w = *words(v.as_str()?).first()?;
        Some(bs58::encode(w).into_string())
    }

    /// The token accounts `owner` has under `filter` (a program or a mint); `None` = no answer.
    async fn token_accounts(&mut self, owner: &str, filter: Value) -> Option<Vec<TokenAccount>> {
        let params = json!([owner, filter, { "encoding": "jsonParsed", "commitment": "confirmed" }]);
        let a = rpc(self.client, &self.s.solana_rpc_url.0, "getTokenAccountsByOwner", params).await;
        let accounts = match a {
            Answer::Value(v) => decode_token_accounts(&v),
            _ => None,
        };
        if accounts.is_none() {
            self.failed += 1;
        }
        accounts
    }

    async fn controls(&mut self, r: &SolgateRemote, token: &str, old: EvmControl) -> EvmControl {
        let new = probe_controls(self.client, &r.rpc_url, token, now()).await;
        let keep = |new: Option<Probe>, old: Option<Probe>, failed: &mut usize| {
            if new.is_none() {
                *failed += 1;
            }
            new.or(old)
        };
        EvmControl {
            owner: keep(new.owner, old.owner, &mut self.failed),
            pause: keep(new.pause, old.pause, &mut self.failed),
            blacklist: keep(new.blacklist, old.blacklist, &mut self.failed),
            proxy_admin: keep(new.proxy_admin, old.proxy_admin, &mut self.failed),
        }
    }

    async fn decimals(&mut self, r: &SolgateRemote, token: &str) -> Option<u8> {
        uint(&self.remote(r, token, solgate_bridge::SEL_DECIMALS).await)?.parse().ok()
    }

    /// The home lock, total and controls of an EVM token (the zero address is the home's coin).
    async fn home(&mut self, r: &SolgateRemote, token: &str, old: Option<HomeFacts>) -> HomeFacts {
        let old = old.filter(|h| h.network_id == r.network_id).unwrap_or_default();
        if token == ZERO_ADDRESS {
            let a = rpc(self.client, &r.rpc_url, "eth_getBalance", json!([r.bridge_address, "latest"])).await;
            if a == Answer::Failed {
                self.failed += 1;
            }
            let lock = uint(&a).map(|amount| Figure { amount, as_of: now() });
            return HomeFacts {
                network_id: r.network_id,
                lock: lock.or(old.lock),
                ..HomeFacts::default()
            };
        }
        let balance = with_address(solgate_bridge::SEL_BALANCE_OF, &r.bridge_address);
        let lock = self.figure(r, token, &balance).await;
        let total = self.figure(r, token, solgate_bridge::SEL_TOTAL_SUPPLY).await;
        HomeFacts {
            network_id: r.network_id,
            lock: lock.or(old.lock),
            total: total.or(old.total),
            control: self.controls(r, token, old.control).await,
        }
    }

    /// One other chain's copy of the origin token; `None` when it cannot say what the copy is.
    async fn copy(&mut self, r: &SolgateRemote, net: i64, origin: &str, old: &CopyFacts) -> Option<CopyFacts> {
        let bridge = r.bridge_address.as_str();
        let gas_net = uint(&self.remote(r, bridge, SEL_GAS_TOKEN_NETWORK).await)?;
        let gas = address(&self.remote(r, bridge, SEL_GAS_TOKEN_ADDRESS).await)?;
        if gas_net == net.to_string() && gas == origin {
            return Some(CopyFacts { gas_coin: true, ..CopyFacts::default() });
        }
        // ETH on a chain with another gas coin is that chain's WETH token.
        let data = if net == 0 && origin == ZERO_ADDRESS {
            SEL_WETH_TOKEN.to_string()
        } else {
            with_address(&format!("{SEL_WRAPPED_TOKEN}{net:064x}"), origin)
        };
        let token = address(&self.remote(r, bridge, &data).await)?;
        if token == ZERO_ADDRESS {
            let none = Figure { amount: "0".to_string(), as_of: now() };
            return Some(CopyFacts { supply: Some(none), ..CopyFacts::default() });
        }
        let supply = self.figure(r, &token, solgate_bridge::SEL_TOTAL_SUPPLY).await;
        let kept = (old.address.as_deref() == Some(token.as_str())).then(|| old.supply.clone()).flatten();
        Some(CopyFacts {
            address: Some(token),
            supply: supply.or(kept),
            gas_coin: false,
        })
    }
}

/// A live pair, as [`LIVE_PAIRS_SQL`] returns it.
#[derive(sqlx::FromRow)]
struct Pair {
    token: String,
    born: String,
    mint: Option<String>,
    origin_network: i64,
    origin_address: String,
    adapter: Option<String>,
    decimals: Option<i32>,
    facts: Option<Value>,
}

/// Origin decimals from the adapter's `scale()` (stored by the held read) and the wrapper's own.
async fn scaled_decimals(pool: &PgPool, chain_id: i64, pair: &Pair) -> anyhow::Result<Option<u8>> {
    let row: Option<(Option<String>, Option<i32>)> = sqlx::query_as(
        "SELECT (SELECT scale::text FROM rome_via.solgate_token_forms WHERE chain_id = $1 AND rome_token = $2),
                (SELECT decimals::INT FROM rome_via.token_metadata WHERE chain_id = $1 AND address = $3)",
    )
    .bind(chain_id)
    .bind(&pair.adapter)
    .bind(&pair.token)
    .fetch_optional(pool)
    .await?;
    let Some((Some(scale), Some(wrapper))) = row else {
        return Ok(None);
    };
    // A scale is a power of ten.
    let zeros = scale.strip_prefix('1').filter(|z| z.bytes().all(|b| b == b'0'));
    Ok(zeros.and_then(|z| u8::try_from(i64::from(wrapper) + z.len() as i64).ok()))
}

async fn store(
    pool: &PgPool,
    chain_id: i64,
    kind: &str,
    origin_network: i64,
    origin_address: &str,
    mint: &str,
    facts: &PairFacts,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO rome_via.solgate_pair_detail
             (chain_id, kind, origin_network, origin_address, facts, read_at, mint)
         VALUES ($1, $2, $3, $4, $5, NOW(), $6)
         ON CONFLICT (chain_id, kind, origin_network, origin_address, mint)
         DO UPDATE SET facts = EXCLUDED.facts, read_at = NOW()",
    )
    .bind(chain_id)
    .bind(kind)
    .bind(origin_network)
    .bind(origin_address)
    .bind(serde_json::to_value(facts)?)
    .bind(mint)
    .execute(pool)
    .await?;
    Ok(())
}

fn stored(facts: Option<Value>) -> PairFacts {
    facts.and_then(|v| serde_json::from_value(v).ok()).unwrap_or_default()
}

/// Read every live pair whose stored facts are older than the interval. Returns the pairs stored.
pub async fn refresh_pairs(
    pool: &PgPool,
    chain_id: i64,
    s: &Settings,
    client: &reqwest::Client,
) -> anyhow::Result<usize> {
    let sql = format!(
        "SELECT q.token, q.born, q.mint, q.origin_network, q.origin_address, q.adapter, q.decimals, d.facts
         FROM ({LIVE_PAIRS_SQL}) q
         LEFT JOIN rome_via.solgate_pair_detail d
                ON d.chain_id = $1 AND d.kind = 'open'
               AND d.origin_network = q.origin_network AND d.origin_address = q.origin_address
         WHERE d.read_at IS NULL OR d.read_at <= NOW() - $3::BIGINT * INTERVAL '1 second'"
    );
    let due: Vec<Pair> = sqlx::query_as(&sql)
        .bind(chain_id)
        .bind(s.network_id)
        .bind(s.interval.as_secs() as i64)
        .fetch_all(pool)
        .await?;
    if due.is_empty() {
        return Ok(0);
    }
    let mut run = Run { s, client, failed: 0 };
    let reader = run.reader().await;
    let mut count = 0;
    for p in due {
        let token = p.token.clone();
        // With no time stored a skipped pair is tried again.
        match read_pair(pool, chain_id, &mut run, reader.as_deref(), p).await {
            Ok(()) => count += 1,
            Err(e) => warn!(worker = WORKER, token = %token, error = %e, "pair skipped"),
        }
    }
    if run.failed > 0 {
        warn!(worker = WORKER, failed = run.failed, "reads got no answer; the last values are kept");
    }
    Ok(count)
}

/// Read one live pair and store its facts.
async fn read_pair(
    pool: &PgPool,
    chain_id: i64,
    run: &mut Run<'_>,
    reader: Option<&str>,
    mut p: Pair,
) -> anyhow::Result<()> {
    let s = run.s;
    let old = stored(p.facts.take());
    let evm = p.born == "evm";
    let mut f = PairFacts {
        interval_secs: s.interval.as_secs(),
        ..PairFacts::default()
    };
    f.mint = match &p.mint {
        Some(m) => run.mint(reader, m).await.or(old.mint),
        None => old.mint,
    };
    if evm {
        f.pda = match &p.adapter {
            Some(a) => run.pda(a).await.or(old.pda),
            None => old.pda,
        };
    }
    let home = evm
        .then(|| s.remotes.iter().find(|r| i64::from(r.network_id) == p.origin_network))
        .flatten();
    let native = p.origin_address == ZERO_ADDRESS;
    let mut decimals = None;
    if let Some(r) = home {
        f.home = Some(run.home(r, &p.origin_address, old.home).await);
        if !native {
            decimals = run.decimals(r, &p.origin_address).await;
        }
    }
    let own = p.decimals.and_then(|d| u8::try_from(d).ok());
    f.decimals = if !evm {
        own
    } else if native {
        Some(18)
    } else {
        match decimals {
            Some(d) => Some(d),
            None => scaled_decimals(pool, chain_id, &p).await?.or(old.decimals).or(own),
        }
    };
    for r in &s.remotes {
        let net = i64::from(r.network_id);
        if net == s.network_id || (evm && net == p.origin_network) {
            continue;
        }
        let previous = old.copies.get(&r.network_id).cloned().unwrap_or_default();
        let copy = run.copy(r, p.origin_network, &p.origin_address, &previous).await;
        f.copies.insert(r.network_id, copy.unwrap_or(previous));
    }
    store(pool, chain_id, "open", p.origin_network, &p.origin_address, "", &f).await
}

// ─── The issuer path ─────────────────────────────────────────────────────────

/// The mint a message contract holds, with the name its mint carries.
struct HeldMint {
    mint: String,
    symbol: Option<String>,
    name: Option<String>,
}

/// The mints in the token balances of the Solana txs of `candidate`'s own txs.
async fn mints_of_txs(
    pool: &PgPool,
    chain_id: i64,
    run: &mut Run<'_>,
    candidate: &str,
) -> anyhow::Result<Vec<String>> {
    let sigs: Vec<String> = sqlx::query_scalar(
        "SELECT sol_signature FROM rome_via.evm_tx_sol_tx
         WHERE chain_id = $1 AND evm_tx_hash IN (
             (SELECT value FROM rome_via.solgate_pair_events
               WHERE chain_id = $1 AND kind = 'message' AND subject = $2
               ORDER BY slot_number LIMIT $3)
             UNION
             (SELECT tx_hash FROM rome_via.evm_tx
               WHERE chain_id = $1 AND to_addr = $2 ORDER BY created_at DESC LIMIT $3))
         ORDER BY slot_number, sol_signature LIMIT $4",
    )
    .bind(chain_id)
    .bind(candidate)
    .bind(CANDIDATE_TXS)
    .bind(CANDIDATE_LEGS)
    .fetch_all(pool)
    .await?;
    let mut mints: Vec<String> = Vec::new();
    for sig in sigs {
        let params = json!([sig, { "commitment": "confirmed", "maxSupportedTransactionVersion": 1 }]);
        let a = rpc(run.client, &run.s.solana_rpc_url.0, "getTransaction", params).await;
        let Answer::Value(tx) = a else {
            run.failed += 1;
            continue;
        };
        for side in ["preTokenBalances", "postTokenBalances"] {
            for b in tx["meta"][side].as_array().into_iter().flatten() {
                if let Some(m) = b["mint"].as_str() {
                    if !mints.iter().any(|x| x == m) {
                        mints.push(m.to_string());
                    }
                }
            }
        }
    }
    Ok(mints)
}

/// Whether `pda` is the mint or freeze authority of `mint`; `None` when the mint cannot be read.
async fn holds(run: &mut Run<'_>, reader: &str, mint: &str, pda: &str) -> Option<bool> {
    let m = run.mint(Some(reader), mint).await?;
    Some([m.mint_authority, m.freeze_authority].iter().any(|a| a.as_deref() == Some(pda)))
}

/// What a message contract holds: the mints, and where they are born. No mint = not listed.
struct Holding {
    born: &'static str,
    mints: Vec<HeldMint>,
}

/// A held mint with the name its mint carries.
async fn named_mint(run: &mut Run<'_>, reader: &str, mint: String) -> HeldMint {
    let mut held = HeldMint { mint, symbol: None, name: None };
    if let Some(word) = mint_bytes32(&held.mint) {
        let data = format!("{SEL_INSPECT}{}", word.trim_start_matches("0x"));
        if let Answer::Value(v) = run.rome(reader, &data).await {
            (held.name, held.symbol) = decode_inspect_name(v.as_str().unwrap_or_default());
        }
    }
    held
}

/// The mint whose mint or freeze authority the contract's PDA is: the stored one, else one its
/// `MintSet` names, else one its txs touch. `Ok(None)` = the stored mint could not be read.
async fn authority_mint(
    pool: &PgPool,
    chain_id: i64,
    run: &mut Run<'_>,
    reader: &str,
    candidate: &str,
    pda: &str,
    known: Option<String>,
) -> anyhow::Result<Option<Option<String>>> {
    if let Some(mint) = &known {
        match holds(run, reader, mint, pda).await {
            Some(true) => return Ok(Some(known)),
            Some(false) => {}
            None => return Ok(None),
        }
    }
    // The sample controllers name their mint; any other is looked for in its txs.
    let named: Vec<String> = sqlx::query_scalar(
        "SELECT value FROM rome_via.solgate_pair_events
         WHERE chain_id = $1 AND kind = 'mint_set' AND subject = $2 ORDER BY slot_number DESC",
    )
    .bind(chain_id)
    .bind(candidate)
    .fetch_all(pool)
    .await?;
    for mint in named.into_iter().take(CANDIDATE_MINTS) {
        if holds(run, reader, &mint, pda).await == Some(true) {
            return Ok(Some(Some(mint)));
        }
    }
    for mint in mints_of_txs(pool, chain_id, run, candidate).await?.into_iter().take(CANDIDATE_MINTS) {
        if holds(run, reader, &mint, pda).await == Some(true) {
            return Ok(Some(Some(mint)));
        }
    }
    Ok(Some(None))
}

/// The mints the contract's PDA owns a token account of: those its `MintSet` names (anyone can open
/// an account for a PDA), else all of them. `None` = could not tell.
async fn escrow_holding(
    pool: &PgPool,
    chain_id: i64,
    run: &mut Run<'_>,
    reader: &str,
    candidate: &str,
    pda: &str,
) -> anyhow::Result<Option<Holding>> {
    let mut owned: Vec<String> = Vec::new();
    for program in TOKEN_PROGRAMS {
        let Some(accounts) = run.token_accounts(pda, json!({ "programId": program })).await else {
            return Ok(None);
        };
        for a in accounts {
            if !owned.contains(&a.mint) {
                owned.push(a.mint);
            }
        }
    }
    let mut mints: Vec<String> = sqlx::query_scalar(
        "SELECT value FROM rome_via.solgate_pair_events
         WHERE chain_id = $1 AND kind = 'escrow_set' AND subject = $2 ORDER BY slot_number",
    )
    .bind(chain_id)
    .bind(candidate)
    .fetch_all(pool)
    .await?;
    mints.retain(|m| owned.contains(m));
    if mints.is_empty() {
        mints = owned;
    }
    let mut held = Vec::new();
    for mint in mints.into_iter().take(CANDIDATE_MINTS) {
        let failed = run.failed;
        match run.mint(Some(reader), &mint).await {
            // Its authority is the PDA after all: the first case, missed by a read above.
            Some(m) if [&m.mint_authority, &m.freeze_authority].iter().any(|a| a.as_deref() == Some(pda)) => {
                let mints = vec![named_mint(run, reader, mint).await];
                return Ok(Some(Holding { born: "evm", mints }));
            }
            Some(_) => held.push(named_mint(run, reader, mint).await),
            // A mint the reader cannot read has no page.
            None if run.failed == failed => {}
            None => return Ok(None),
        }
    }
    Ok(Some(Holding { born: "solana", mints: held }))
}

/// What to store for a candidate; `None` = could not tell (its rows stay as they are).
async fn holding(
    pool: &PgPool,
    chain_id: i64,
    run: &mut Run<'_>,
    reader: &str,
    candidate: &str,
    known: Option<String>,
) -> anyhow::Result<Option<Holding>> {
    let code = rpc(run.client, &run.s.proxy_url, "eth_getCode", json!([candidate, "latest"])).await;
    let Answer::Value(code) = code else {
        return Ok(None);
    };
    if code.as_str().is_none_or(|c| c.trim_start_matches("0x").is_empty()) {
        return Ok(Some(Holding { born: "evm", mints: Vec::new() }));
    }
    let Some(pda) = run.pda(candidate).await else {
        return Ok(None);
    };
    match authority_mint(pool, chain_id, run, reader, candidate, &pda, known).await? {
        None => Ok(None),
        Some(Some(mint)) => {
            let mints = vec![named_mint(run, reader, mint).await];
            Ok(Some(Holding { born: "evm", mints }))
        }
        Some(None) => escrow_holding(pool, chain_id, run, reader, candidate, &pda).await,
    }
}

/// The token behind a counterpart contract, where one of the usual getters names it.
async fn counterpart_token(
    run: &mut Run<'_>,
    r: &SolgateRemote,
    counterpart: &str,
    old: Option<CounterpartToken>,
) -> Option<CounterpartToken> {
    let mut found = None;
    for getter in TOKEN_GETTERS {
        match run.remote(r, counterpart, getter).await {
            Answer::Failed => return old,
            a => found = address(&a).filter(|t| t != ZERO_ADDRESS),
        }
        if found.is_some() {
            break;
        }
    }
    let erc20 = found?;
    let old = old.filter(|o| o.address == erc20 && o.network_id == r.network_id).unwrap_or_default();
    let symbol = match run.remote(r, &erc20, solgate_bridge::SEL_SYMBOL).await {
        Answer::Value(v) => v.as_str().and_then(decode_symbol),
        _ => None,
    };
    let decimals = run.decimals(r, &erc20).await;
    let supply = run.figure(r, &erc20, solgate_bridge::SEL_TOTAL_SUPPLY).await;
    let control = run.controls(r, &erc20, old.control).await;
    Some(CounterpartToken {
        network_id: r.network_id,
        address: erc20,
        symbol: symbol.or(old.symbol),
        decimals: decimals.or(old.decimals),
        supply: supply.or(old.supply),
        control,
    })
}

/// Find the issuer-path tokens among the contracts that sent or received a bridge message, and read
/// each listed one's facts, both at most every interval. Returns the listed tokens read.
pub async fn refresh_issuers(
    pool: &PgPool,
    chain_id: i64,
    s: &Settings,
    client: &reqwest::Client,
) -> anyhow::Result<usize> {
    let interval = s.interval.as_secs() as i64;
    let candidates: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT e.subject,
                (SELECT mint FROM rome_via.solgate_issuer_tokens k
                  WHERE k.chain_id = $1 AND k.controller = e.subject AND k.born = 'evm' AND k.mint IS NOT NULL
                  LIMIT 1)
         FROM (SELECT DISTINCT subject FROM rome_via.solgate_pair_events
               WHERE chain_id = $1 AND kind = 'message' AND subject <> $2) e
         WHERE NOT EXISTS (SELECT 1 FROM rome_via.solgate_issuer_tokens t
               WHERE t.chain_id = $1 AND t.controller = e.subject
                 AND t.checked_at > NOW() - $3::BIGINT * INTERVAL '1 second')",
    )
    .bind(chain_id)
    .bind(&s.bridge)
    .bind(interval)
    .fetch_all(pool)
    .await?;

    let mut run = Run { s, client, failed: 0 };
    let mut reader: Option<String> = None;
    if !candidates.is_empty() {
        reader = run.reader().await;
    }
    for (candidate, known) in candidates {
        let Some(reader) = reader.as_deref() else { break };
        if let Err(e) = check_candidate(pool, chain_id, &mut run, reader, &candidate, known).await {
            warn!(worker = WORKER, controller = %candidate, error = %e, "issuer check skipped");
        }
    }

    let due: Vec<IssuerDue> = sqlx::query_as(
        "SELECT t.controller, t.mint, t.born, t.counterpart_network, t.counterpart_address, d.facts,
                (SELECT COUNT(*) FROM rome_via.solgate_issuer_tokens o
                  WHERE o.chain_id = $1 AND o.controller = t.controller AND o.mint IS NOT NULL) AS mints
         FROM rome_via.solgate_issuer_tokens t
         LEFT JOIN rome_via.solgate_pair_detail d
                ON d.chain_id = $1 AND d.kind = 'issuer'
               AND d.origin_network = $2 AND d.origin_address = t.controller
               AND d.mint = CASE WHEN t.born = 'solana' THEN t.mint ELSE '' END
         WHERE t.chain_id = $1 AND t.mint IS NOT NULL
           AND (d.read_at IS NULL OR d.read_at <= NOW() - $3::BIGINT * INTERVAL '1 second')",
    )
    .bind(chain_id)
    .bind(s.network_id)
    .bind(interval)
    .fetch_all(pool)
    .await?;
    if !due.is_empty() && reader.is_none() {
        reader = run.reader().await;
    }
    let mut count = 0;
    for row in due {
        let controller = row.controller.clone();
        match read_issuer(pool, chain_id, &mut run, reader.as_deref(), row).await {
            Ok(()) => count += 1,
            Err(e) => warn!(worker = WORKER, controller = %controller, error = %e, "issuer token skipped"),
        }
    }
    if run.failed > 0 {
        warn!(worker = WORKER, failed = run.failed, "issuer reads got no answer; the last values are kept");
    }
    Ok(count)
}

/// Where a candidate's first message went or came from.
#[derive(sqlx::FromRow)]
struct FirstMessage {
    network_id: i64,
    address: String,
    slot_number: i64,
    tx_hash: String,
    block_ts: Option<i64>,
}

async fn upsert_issuer(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    chain_id: i64,
    candidate: &str,
    born: &str,
    held: Option<&HeldMint>,
    first: &FirstMessage,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO rome_via.solgate_issuer_tokens
             (chain_id, controller, mint, born, symbol, name, counterpart_network, counterpart_address,
              first_slot, first_tx, first_ts, checked_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NOW())
         ON CONFLICT (chain_id, controller, (COALESCE(mint, ''))) DO UPDATE SET
             born = EXCLUDED.born,
             symbol = COALESCE(EXCLUDED.symbol, solgate_issuer_tokens.symbol),
             name = COALESCE(EXCLUDED.name, solgate_issuer_tokens.name),
             checked_at = NOW()",
    )
    .bind(chain_id)
    .bind(candidate)
    .bind(held.map(|h| &h.mint))
    .bind(born)
    .bind(held.and_then(|h| h.symbol.as_ref()))
    .bind(held.and_then(|h| h.name.as_ref()))
    .bind(first.network_id)
    .bind(&first.address)
    .bind(first.slot_number)
    .bind(&first.tx_hash)
    .bind(first.block_ts)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Check one message contract for the mints it holds, and keep the answer with the time of the check.
async fn check_candidate(
    pool: &PgPool,
    chain_id: i64,
    run: &mut Run<'_>,
    reader: &str,
    candidate: &str,
    known: Option<String>,
) -> anyhow::Result<()> {
    let checked = holding(pool, chain_id, run, reader, candidate, known).await?;
    let first: FirstMessage = sqlx::query_as(
        "SELECT network_id, address, slot_number, tx_hash, block_ts
         FROM rome_via.solgate_pair_events
         WHERE chain_id = $1 AND kind = 'message' AND subject = $2
         ORDER BY slot_number, tx_hash LIMIT 1",
    )
    .bind(chain_id)
    .bind(candidate)
    .fetch_one(pool)
    .await?;
    let mut tx = pool.begin().await?;
    match checked {
        // No answer: what is stored stays until the next interval, like any check.
        None => {
            let kept = sqlx::query(
                "UPDATE rome_via.solgate_issuer_tokens SET checked_at = NOW()
                 WHERE chain_id = $1 AND controller = $2",
            )
            .bind(chain_id)
            .bind(candidate)
            .execute(&mut *tx)
            .await?;
            if kept.rows_affected() == 0 {
                upsert_issuer(&mut tx, chain_id, candidate, "evm", None, &first).await?;
            }
        }
        Some(Holding { born, mints }) => {
            // '' is the row of a contract that holds nothing.
            let mut keys: Vec<&str> = mints.iter().map(|h| h.mint.as_str()).collect();
            if keys.is_empty() {
                keys.push("");
            }
            sqlx::query(
                "DELETE FROM rome_via.solgate_issuer_tokens
                 WHERE chain_id = $1 AND controller = $2 AND COALESCE(mint, '') <> ALL($3)",
            )
            .bind(chain_id)
            .bind(candidate)
            .bind(&keys)
            .execute(&mut *tx)
            .await?;
            if mints.is_empty() {
                upsert_issuer(&mut tx, chain_id, candidate, born, None, &first).await?;
            }
            for held in &mints {
                upsert_issuer(&mut tx, chain_id, candidate, born, Some(held), &first).await?;
            }
        }
    }
    tx.commit().await?;
    Ok(())
}

/// A due issuer token.
#[derive(sqlx::FromRow)]
struct IssuerDue {
    controller: String,
    mint: String,
    born: String,
    counterpart_network: i64,
    counterpart_address: String,
    facts: Option<Value>,
    /// How many mints the controller is listed with.
    mints: i64,
}

/// What the controller's PDA holds of `mint`: the escrow its `MintSet` names, else every account of
/// the mint it owns. `None` = no answer.
async fn escrowed(
    pool: &PgPool,
    chain_id: i64,
    run: &mut Run<'_>,
    controller: &str,
    pda: &str,
    mint: &str,
) -> anyhow::Result<Option<Figure>> {
    let Some(accounts) = run.token_accounts(pda, json!({ "mint": mint })).await else {
        return Ok(None);
    };
    let named: Option<String> = sqlx::query_scalar(
        "SELECT escrow FROM rome_via.solgate_pair_events
         WHERE chain_id = $1 AND kind = 'escrow_set' AND subject = $2 AND value = $3",
    )
    .bind(chain_id)
    .bind(controller)
    .bind(mint)
    .fetch_optional(pool)
    .await?
    .flatten();
    let amount = match accounts.iter().find(|a| Some(&a.address) == named.as_ref()) {
        Some(escrow) => Some(escrow.amount),
        None => accounts.iter().try_fold(U256::zero(), |sum, a| sum.checked_add(a.amount)),
    };
    Ok(amount.map(|a| Figure { amount: a.to_string(), as_of: now() }))
}

/// Read one issuer-path token and store its facts.
async fn read_issuer(
    pool: &PgPool,
    chain_id: i64,
    run: &mut Run<'_>,
    reader: Option<&str>,
    due: IssuerDue,
) -> anyhow::Result<()> {
    let (controller, mint) = (due.controller.as_str(), due.mint.as_str());
    let solana = due.born == "solana";
    let old = stored(due.facts);
    let mut f = PairFacts {
        interval_secs: run.s.interval.as_secs(),
        mint: run.mint(reader, mint).await.or(old.mint),
        pda: run.pda(controller).await.or(old.pda),
        copies: BTreeMap::new(),
        ..PairFacts::default()
    };
    if solana {
        if let Some(pda) = &f.pda {
            f.escrow = escrowed(pool, chain_id, run, controller, pda, mint).await?.or(old.escrow);
        }
    }
    // One `TOKEN()` cannot be told apart between the several mints of an escrow holder.
    if !solana || due.mints == 1 {
        let network = due.counterpart_network;
        if let Some(r) = run.s.remotes.iter().find(|r| i64::from(r.network_id) == network) {
            f.counterpart = counterpart_token(run, r, &due.counterpart_address, old.counterpart).await;
        }
    }
    let token_decimals = f.counterpart.as_ref().and_then(|c| c.decimals).filter(|_| !solana);
    f.decimals = token_decimals.or(f.mint.as_ref().map(|m| m.decimals));
    if let Some(symbol) = f.counterpart.as_ref().and_then(|c| c.symbol.as_ref()) {
        sqlx::query(
            "UPDATE rome_via.solgate_issuer_tokens SET symbol = $3
             WHERE chain_id = $1 AND controller = $2 AND symbol IS NULL",
        )
        .bind(chain_id)
        .bind(controller)
        .bind(symbol)
        .execute(pool)
        .await?;
    }
    let key = if solana { mint } else { "" };
    store(pool, chain_id, "issuer", run.s.network_id, controller, key, &f).await
}

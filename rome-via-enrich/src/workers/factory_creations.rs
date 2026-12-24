//! Factory creations (`[features] factory_creations`): the creator and creation tx of a contract
//! a registry factory made. Two cursors: the stored logs (`factory_creations`) and the
//! Create2Deployer's txs, which emit nothing (`factory_creations_create2`).

use crate::config::{is_address, CreationFactory};
use ethers::utils::keccak256;
use rome_via_classify::{derive_status, status::SUCCESS};
use sqlx::PgPool;
use std::collections::HashMap;
use std::time::Duration;
use tracing::{debug, info, warn};

use super::contract_labels::{classify_code, eth_get_code, CodeKind};
use super::rpc_verdict::{db_miss_kind, valve_persist_cursor, HoldState, MissKind};

pub const WORKER_LOGS: &str = "factory_creations";
pub const WORKER_CREATE2: &str = "factory_creations_create2";
const MAX_HOLD: u32 = 30;

/// What a listed address is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    Safe,
    UniswapV2,
    UniswapV3,
    SplFactory,
    Erc20Factory,
    OracleAdapter,
    SolgateAdapter,
    Create2Deployer,
}

impl Kind {
    pub fn parse(s: &str) -> Option<Kind> {
        Some(match s.trim() {
            "safe" => Kind::Safe,
            "uniswap_v2" => Kind::UniswapV2,
            "uniswap_v3" => Kind::UniswapV3,
            "spl_factory" => Kind::SplFactory,
            "erc20_factory" => Kind::Erc20Factory,
            "oracle_adapter" => Kind::OracleAdapter,
            "solgate_adapter" => Kind::SolgateAdapter,
            "create2_deployer" => Kind::Create2Deployer,
            _ => return None,
        })
    }
}

/// Where the new address sits in a log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Src {
    Topic(usize),
    Data(usize),
    /// Safe `ProxyCreation`: topics[1] (1.4.1), else data word 0 (1.3.0).
    SafeProxy,
}

/// The events of a kind (signature, where the new address is). Empty for the Create2Deployer.
fn events(kind: Kind) -> &'static [(&'static str, Src)] {
    match kind {
        Kind::Safe => &[("ProxyCreation(address,address)", Src::SafeProxy)],
        Kind::UniswapV2 => &[("PairCreated(address,address,address,uint256)", Src::Data(0))],
        Kind::UniswapV3 => &[("PoolCreated(address,address,uint24,int24,address)", Src::Data(1))],
        Kind::SplFactory => &[(
            "TokenCreated(address,bytes32,address,string,string,uint64)",
            Src::Topic(3),
        )],
        Kind::Erc20Factory => &[("TokenCreated(address,string)", Src::Topic(1))],
        Kind::OracleAdapter => &[
            ("PythFeedCreated(address,bytes32,string)", Src::Topic(1)),
            ("SwitchboardFeedCreated(address,bytes32,string)", Src::Topic(1)),
            ("CachedPythFeedCreated(address,bytes32,string)", Src::Topic(1)),
            ("CachedFeedCreated(address,address,string)", Src::Topic(1)),
        ],
        Kind::SolgateAdapter => &[
            ("Prepared(address,address)", Src::Topic(1)),
            ("Begun(uint32,address,address,address)", Src::Data(0)),
        ],
        Kind::Create2Deployer => &[],
    }
}

/// `0x` + keccak256 of an event signature.
pub fn topic0(signature: &str) -> String {
    format!("0x{}", ethers::utils::hex::encode(keccak256(signature.as_bytes())))
}

/// A contract the worker found, and the allowlisted address that made it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Created {
    pub address: String,
    pub creator: String,
}

/// The allowlist, indexed for matching. Built once from `[[creation_factories]]`.
#[derive(Debug, Default, Clone)]
pub struct Factories {
    /// Lowercase emitter -> (topic0, address source).
    logs: HashMap<String, Vec<(String, Src)>>,
    /// Lowercase Create2Deployer addresses.
    deployers: Vec<String>,
}

impl Factories {
    /// An unknown kind or a malformed address is ignored with a WARN.
    pub fn from_config(list: &[CreationFactory]) -> Factories {
        let mut f = Factories::default();
        for e in list {
            let addr = e.address.trim().to_lowercase();
            let Some(kind) = Kind::parse(&e.kind) else {
                warn!(kind = %e.kind, address = %e.address, "creation_factories: unknown kind, ignored");
                continue;
            };
            if !is_address(&addr) {
                warn!(address = %e.address, "creation_factories: not an address, ignored");
                continue;
            }
            if kind == Kind::Create2Deployer {
                if !f.deployers.contains(&addr) {
                    f.deployers.push(addr);
                }
                continue;
            }
            let rules = f.logs.entry(addr).or_default();
            for (sig, src) in events(kind) {
                let t = topic0(sig);
                if !rules.iter().any(|(x, _)| *x == t) {
                    rules.push((t, *src));
                }
            }
        }
        f
    }

    pub fn has_logs(&self) -> bool {
        !self.logs.is_empty()
    }

    pub fn deployers(&self) -> &[String] {
        &self.deployers
    }

    /// Every contract a successful tx's logs name. A log counts only when its emitter and its
    /// topic0 are both listed. Log order is not relied on. Pure.
    pub fn extract(&self, tx_result: &serde_json::Value) -> Vec<Created> {
        if derive_status(Some(tx_result)) != SUCCESS {
            return Vec::new();
        }
        let Some(serde_json::Value::Array(logs)) = tx_result.get("logs") else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for log in logs {
            let emitter = log
                .get("address")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_lowercase();
            let Some(rules) = self.logs.get(&emitter) else { continue };
            let Some(topics) = log.get("topics").and_then(|t| t.as_array()) else { continue };
            let Some(t0) = topics.first().and_then(|v| v.as_str()) else { continue };
            let t0 = t0.to_lowercase();
            let Some((_, src)) = rules.iter().find(|(t, _)| *t == t0) else { continue };
            let data = log.get("data").and_then(|v| v.as_str()).unwrap_or("0x");
            let word = |s: &Src| match s {
                Src::Topic(i) => topics.get(*i).and_then(|v| v.as_str()).map(str::to_string),
                Src::Data(i) => data_word(data, *i),
                Src::SafeProxy => {
                    if topics.len() >= 2 {
                        topics[1].as_str().map(str::to_string)
                    } else {
                        data_word(data, 0)
                    }
                }
            };
            if let Some(address) = word(src).and_then(|w| word_to_address(&w)) {
                out.push(Created { address, creator: emitter });
            }
        }
        out
    }
}

/// Word `i` (32 bytes, `0x` hex) of a log's data.
fn data_word(data: &str, i: usize) -> Option<String> {
    let hex = data.strip_prefix("0x").unwrap_or(data);
    hex.get(i * 64..(i + 1) * 64).map(|w| format!("0x{w}"))
}

/// A 32-byte word that holds an address (upper 12 bytes zero), as a lowercase `0x` address.
fn word_to_address(word: &str) -> Option<String> {
    let hex = word.strip_prefix("0x")?;
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) || !hex[..24].bytes().all(|b| b == b'0') {
        return None;
    }
    Some(format!("0x{}", hex[24..].to_lowercase()))
}

/// The address a Create2Deployer call creates: `keccak256(0xff ++ deployer ++ salt ++
/// keccak256(init))[12..]`, with `salt = input[0..32]` and `init = input[32..]`.
pub fn create2_address(deployer: &str, input: &[u8]) -> Option<String> {
    if input.len() <= 32 {
        return None;
    }
    create2_from_parts(deployer, &input[..32], &keccak256(&input[32..]))
}

pub fn create2_from_parts(deployer: &str, salt: &[u8], init_hash: &[u8]) -> Option<String> {
    let d = ethers::utils::hex::decode(deployer.strip_prefix("0x")?).ok()?;
    if d.len() != 20 || salt.len() != 32 || init_hash.len() != 32 {
        return None;
    }
    let mut buf = vec![0xffu8];
    buf.extend_from_slice(&d);
    buf.extend_from_slice(salt);
    buf.extend_from_slice(init_hash);
    Some(format!("0x{}", ethers::utils::hex::encode(&keccak256(&buf)[12..])))
}

/// The calldata of a stored signed tx (`evm_tx.rlp`), decoded as the API does.
fn input_of_rlp(rlp: &[u8]) -> Option<Vec<u8>> {
    ethers::utils::rlp::decode::<ethers::types::Transaction>(rlp)
        .ok()
        .map(|t| t.input.to_vec())
}

/// What a batch row yields: its slot, tx and the contracts found in it (maybe none).
struct Candidate {
    slot: i64,
    tx_hash: String,
    found: Vec<Created>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Logs,
    Create2,
}

impl Source {
    pub fn worker(self) -> &'static str {
        match self {
            Source::Logs => WORKER_LOGS,
            Source::Create2 => WORKER_CREATE2,
        }
    }
}

/// `chain_id` is load-bearing: the database is shared by every chain on the cluster.
const LOGS_SQL: &str = "SELECT r.slot_number, r.tx_hash,
        jsonb_build_object('logs', r.tx_result->'logs', 'exit_reason', r.tx_result->'exit_reason')
 FROM rome_via.evm_tx_result r
 WHERE r.chain_id = $1
   AND r.slot_number > $2
   AND r.tx_result IS NOT NULL
 ORDER BY r.slot_number ASC, r.tx_hash ASC
 LIMIT $3";

/// Top-level txs to a listed deployer with calldata beyond the salt (`ix_evm_tx_to`), with the
/// result's exit reason and the stored signed tx.
const CREATE2_SQL: &str = "SELECT r.slot_number, et.tx_hash, et.to_addr,
        jsonb_build_object('exit_reason', r.tx_result->'exit_reason'), et.rlp
 FROM rome_via.evm_tx et
 JOIN rome_via.evm_tx_result r ON r.chain_id = et.chain_id AND r.tx_hash = et.tx_hash
 WHERE et.chain_id = $1
   AND et.to_addr = ANY($2)
   AND et.input_len > 32
   AND r.slot_number > $3
   AND r.tx_result IS NOT NULL
 ORDER BY r.slot_number ASC, et.tx_hash ASC
 LIMIT $4";

/// Only this statement writes. It never sets `has_code`, `display_label` or `provenance`: the
/// label worker re-resolves a row only while `has_code IS NULL`.
pub const WRITE_SQL: &str = "INSERT INTO rome_via.contract_labels (chain_id, address, creator, creation_tx, updated_at)
 VALUES ($1, $2, $3, $4, NOW())
 ON CONFLICT (chain_id, address) DO UPDATE
   SET creator = EXCLUDED.creator, creation_tx = EXCLUDED.creation_tx, updated_at = NOW()
 WHERE rome_via.contract_labels.creator IS NULL AND rome_via.contract_labels.creation_tx IS NULL";

pub struct Settings {
    pub proxy_url: String,
    pub batch_size: i64,
    pub factories: Factories,
}

/// `(slot, tx_hash, to_addr, {exit_reason}, rlp)` of a [`CREATE2_SQL`] row.
type Create2Row = (i64, String, Option<String>, serde_json::Value, Option<Vec<u8>>);

async fn fetch(
    pool: &PgPool,
    chain_id: i64,
    cursor: i64,
    s: &Settings,
    source: Source,
) -> anyhow::Result<Vec<Candidate>> {
    match source {
        Source::Logs => {
            let rows: Vec<(i64, String, serde_json::Value)> = sqlx::query_as(LOGS_SQL)
                .bind(chain_id)
                .bind(cursor)
                .bind(s.batch_size)
                .fetch_all(pool)
                .await?;
            Ok(rows
                .into_iter()
                .map(|(slot, tx_hash, res)| Candidate { slot, found: s.factories.extract(&res), tx_hash })
                .collect())
        }
        Source::Create2 => {
            let rows: Vec<Create2Row> =
                sqlx::query_as(CREATE2_SQL)
                    .bind(chain_id)
                    .bind(s.factories.deployers())
                    .bind(cursor)
                    .bind(s.batch_size)
                    .fetch_all(pool)
                    .await?;
            Ok(rows
                .into_iter()
                .map(|(slot, tx_hash, to, res, rlp)| {
                    let found = if derive_status(Some(&res)) != SUCCESS {
                        Vec::new()
                    } else {
                        match (to, rlp.as_deref().and_then(input_of_rlp)) {
                            (Some(deployer), Some(input)) => create2_address(&deployer, &input)
                                .map(|address| Created { address, creator: deployer })
                                .into_iter()
                                .collect(),
                            _ => {
                                warn!(%tx_hash, "create2 tx input not stored or not decodable, skipped");
                                Vec::new()
                            }
                        }
                    };
                    Candidate { slot, tx_hash, found }
                })
                .collect())
        }
    }
}

/// How one poll ended.
#[derive(Debug, PartialEq, Eq)]
pub enum Polled {
    Idle,
    /// Rows processed, creations written, and whether a miss held the cursor.
    Batch { rows: usize, written: u64, held: bool },
}

/// One poll: read the batch above the cursor, write what it names, persist the cursor.
pub async fn poll_batch(
    pool: &PgPool,
    client: &reqwest::Client,
    chain_id: i64,
    s: &Settings,
    source: Source,
    hold: &mut HoldState,
) -> anyhow::Result<Polled> {
    let worker = source.worker();
    let cursor: i64 = sqlx::query_scalar(
        "SELECT COALESCE(last_processed, 0) FROM rome_via.enrich_cursors
         WHERE chain_id = $1 AND worker = $2",
    )
    .bind(chain_id)
    .bind(worker)
    .fetch_optional(pool)
    .await?
    .unwrap_or(0);

    let rows = fetch(pool, chain_id, cursor, s, source).await?;
    if rows.is_empty() {
        return Ok(Polled::Idle);
    }
    let slots: Vec<i64> = rows.iter().map(|r| r.slot).collect();
    let plan = super::batch_cursor::plan_batch(&slots, s.batch_size as usize);
    if plan.giant_slot {
        warn!(worker, slot = slots[0], "single slot fills an entire batch; its tail cannot be deferred");
    }

    let mut written = 0u64;
    let mut earliest_miss: Option<(i64, MissKind)> = None;
    for cand in &rows[..plan.process_count] {
        for c in &cand.found {
            let miss = match classify_code(eth_get_code(client, &s.proxy_url, &c.address).await) {
                CodeKind::RpcFailure => Some(MissKind::Transient),
                CodeKind::Eoa => {
                    debug!(address = %c.address, "no code at the created address, skipped");
                    None
                }
                CodeKind::Contract(_) => {
                    match sqlx::query(WRITE_SQL)
                        .bind(chain_id)
                        .bind(&c.address)
                        .bind(&c.creator)
                        .bind(&cand.tx_hash)
                        .execute(pool)
                        .await
                    {
                        Ok(r) => {
                            written += r.rows_affected();
                            None
                        }
                        Err(e) => {
                            warn!(address = %c.address, error = %e, "failed to record the creation");
                            Some(db_miss_kind(&e))
                        }
                    }
                }
            };
            if let (Some(kind), None) = (miss, earliest_miss) {
                earliest_miss = Some((cand.slot, kind));
            }
        }
    }

    let outcome = valve_persist_cursor(plan.new_cursor, earliest_miss, *hold, MAX_HOLD);
    *hold = outcome.hold;
    if outcome.gave_up {
        warn!(worker, "terminal miss unresolved for MAX_HOLD polls; advancing past the stuck slot");
    }
    sqlx::query(
        "INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed, last_processed_at)
         VALUES ($1, $2, $3, NOW())
         ON CONFLICT (chain_id, worker) DO UPDATE
             SET last_processed = EXCLUDED.last_processed, last_processed_at = NOW()",
    )
    .bind(chain_id)
    .bind(worker)
    .bind(outcome.persist)
    .execute(pool)
    .await?;
    if written > 0 {
        info!(worker, written, new_cursor = outcome.persist, "recorded factory creations");
    }
    Ok(Polled::Batch { rows: plan.process_count, written, held: earliest_miss.is_some() })
}

async fn run(
    pool: PgPool,
    chain_id: i64,
    s: std::sync::Arc<Settings>,
    source: Source,
    poll_interval: Duration,
) -> anyhow::Result<()> {
    let client = reqwest::Client::builder().timeout(Duration::from_secs(10)).build()?;
    let mut hold = HoldState::clear();
    loop {
        match poll_batch(&pool, &client, chain_id, &s, source, &mut hold).await? {
            Polled::Idle | Polled::Batch { held: true, .. } => tokio::time::sleep(poll_interval).await,
            Polled::Batch { .. } => {}
        }
    }
}

/// Start the supervised workers. Off, or on with an empty list (an ERROR), nothing is spawned.
pub fn spawn(pool: &PgPool, cfg: &crate::config::ViaEnrichConfig) -> Vec<tokio::task::JoinHandle<()>> {
    if !cfg.features.factory_creations {
        return Vec::new();
    }
    if cfg.creation_factories.is_empty() {
        tracing::error!("[features] factory_creations is on but [[creation_factories]] is empty; not started");
        return Vec::new();
    }
    let factories = Factories::from_config(&cfg.creation_factories);
    let mut sources = Vec::new();
    if factories.has_logs() {
        sources.push(Source::Logs);
    }
    if !factories.deployers().is_empty() {
        sources.push(Source::Create2);
    }
    if sources.is_empty() {
        tracing::error!("[features] factory_creations: no usable [[creation_factories]] entry; not started");
        return Vec::new();
    }
    let chain_id = cfg.chain_id as i64;
    let poll = Duration::from_secs(cfg.poll_interval_seconds);
    let s = std::sync::Arc::new(Settings {
        proxy_url: cfg.proxy_url.clone(),
        batch_size: cfg.batch_size.max(1),
        factories,
    });
    sources
        .into_iter()
        .map(|source| {
            let (pool, s) = (pool.clone(), s.clone());
            crate::supervisor::supervise(source.worker(), move || {
                let (pool, s) = (pool.clone(), s.clone());
                async move { run(pool, chain_id, s, source, poll).await }
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const FIXTURES: &str = include_str!("fixtures_factory_creations.json");
    const CREATE2_INPUT: &str = include_str!("fixtures_create2_hadrian_7371f17f.hex");

    const SAFE_HADRIAN: &str = "0x0acf16b3d89c3d2b3902d55d85a5c6f707fcbfb5";
    const SAFE_RUBICON: &str = "0xc15d6c55842ade240181f279bebecc4abf8f30d8";
    const V2_RETIRED: &str = "0xbfbcc5601a55582093df98ea555265bdc9421ea9";
    const V3: &str = "0xd9e323088561d40267767b52252595ea9cf1d5bd";
    const ERC20_F: &str = "0x19054ee7567b8be49f43a562c25a6d584937a93a";
    const SPL_F: &str = "0x4068aa7482dc15e9f78e22fbe0f884531c83ae6e";
    const ORACLE_F: &str = "0x6a1340dd86c3951b6f13d9001b3951d56a2fe581";
    const ADAPTER_F: &str = "0xcfb58a2050666871c3c279fc4e70c6f7c6cd4ce1";
    const DEPLOYER: &str = "0x074de773b42d9274a2dbbe422d2e226d820bcf3f";

    fn cf(address: &str, kind: &str) -> CreationFactory {
        CreationFactory { address: address.to_string(), kind: kind.to_string() }
    }

    fn all() -> Factories {
        Factories::from_config(&[
            cf(SAFE_HADRIAN, "safe"),
            cf(SAFE_RUBICON, "safe"),
            cf(V2_RETIRED, "uniswap_v2"),
            cf(V3, "uniswap_v3"),
            cf(ERC20_F, "erc20_factory"),
            cf(SPL_F, "spl_factory"),
            cf(ORACLE_F, "oracle_adapter"),
            cf(ADAPTER_F, "solgate_adapter"),
            cf(DEPLOYER, "create2_deployer"),
        ])
    }

    fn fixture(name: &str) -> serde_json::Value {
        let all: serde_json::Value = serde_json::from_str(FIXTURES).unwrap();
        all[name]["tx_result"].clone()
    }

    fn found(name: &str) -> Vec<(String, String)> {
        all().extract(&fixture(name)).into_iter().map(|c| (c.address, c.creator)).collect()
    }

    #[test]
    fn event_hashes_match_the_registry_receipts() {
        for (sig, want) in [
            ("ProxyCreation(address,address)", "0x4f51faf6c4561ff95f067657e43439f0f856d97c04d9ec9070a6199ad418e235"),
            ("PairCreated(address,address,address,uint256)", "0x0d3648bd0f6ba80134a33ba9275ac585d9d315f0ad8355cddefde31afa28d0e9"),
            ("PoolCreated(address,address,uint24,int24,address)", "0x783cca1c0412dd0d695e784568c96da2e9c22ff989357a2e8b1d9b2b4e6b7118"),
            ("TokenCreated(address,bytes32,address,string,string,uint64)", "0xf245fc52db9cb811010723161a1db52c457827a236b7bfa82ef624e82113f0e0"),
            ("TokenCreated(address,string)", "0x7c56d5eff73d004b4d80f35d05a7e9a2429df1bb9544be59c859d049e2f449fb"),
            ("PythFeedCreated(address,bytes32,string)", "0x57d9c64ab3ae85b8442d02e1b04ec5002bbddbf6ee0ca029423b8980e2e21bfe"),
            ("CachedPythFeedCreated(address,bytes32,string)", "0xdc5b12fb03336d493f705c175f6a5e4ada2a13ba53048cb44149f53ba22280ca"),
            ("CachedFeedCreated(address,address,string)", "0x4c7e2bf26ee238e319f269b256a8ea9d27b9e981d749a8e32395f8f861119744"),
            ("Prepared(address,address)", "0x87610a787ecd3958146d598780b3ed01ced23e18ef2fb1305d23f1cead442750"),
            ("Begun(uint32,address,address,address)", "0x9eaaef61427b925690ff2ff53d51b4c50597a9f9c6a9296507c31d239332562c"),
        ] {
            assert_eq!(topic0(sig), want, "{sig}");
        }
        // Not seen live: the topic0 is the keccak of the signature, never a guess.
        assert!(topic0("SwitchboardFeedCreated(address,bytes32,string)").starts_with("0x076e2346"));
    }

    #[test]
    fn safe_1_4_1_reads_topic_1_in_either_log_order() {
        // Rome receipt order (ProxyCreation first) and EVM order (SafeSetup first).
        assert_eq!(
            found("hadrian_safe_141"),
            vec![("0x82e8c49da24576e7927a5fd21a70a17f24695bb4".into(), SAFE_HADRIAN.into())]
        );
        assert_eq!(
            found("rubicon_safe_rome_order"),
            vec![("0xc1cf17c0e91effe28b0d70dba118d5d8a5ae6cf4".into(), SAFE_RUBICON.into())]
        );
        assert_eq!(
            found("rubicon_safe_evm_order"),
            vec![("0x5d54cad482f0497b6154ff99bbbd037408459d7f".into(), SAFE_RUBICON.into())]
        );
    }

    #[test]
    fn safe_1_3_0_reads_data_word_0() {
        let f = Factories::from_config(&[cf(SAFE_HADRIAN, "safe")]);
        let proxy = "00000000000000000000000082e8c49da24576e7927a5fd21a70a17f24695bb4";
        let res = json!({ "exit_reason": {"code": 0}, "logs": [{
            "address": SAFE_HADRIAN,
            "topics": [topic0("ProxyCreation(address,address)")],
            "data": format!("0x{proxy}{}", "0".repeat(64)),
        }]});
        assert_eq!(f.extract(&res)[0].address, "0x82e8c49da24576e7927a5fd21a70a17f24695bb4");
    }

    #[test]
    fn each_kind_decodes_its_live_receipt() {
        assert_eq!(found("hadrian_v2_pair"), vec![("0x66d5b834b3eda1f5b7fa983a01137e7b42df0c7a".into(), V2_RETIRED.into())]);
        let v3 = found("hadrian_v3_pool");
        assert_eq!(v3.len(), 1);
        assert_eq!(v3[0].1, V3);
        // The pool is data word 1, not word 0 (tick spacing).
        assert!(v3[0].0.starts_with("0x3d18b44a"), "{v3:?}");
        // Only the factory's TokenCreated counts, not the token's own Transfer / role logs.
        let e = found("hadrian_erc20_token");
        assert_eq!(e, vec![("0xbb7c2de5d4125f7cab2427f1e5cc6a64f5f3182e".into(), ERC20_F.into())]);
        assert_eq!(found("rubicon_spl_wrapper"), vec![("0xc4e29e0f726a906e93277cbbc37bf27a9848a113".into(), SPL_F.into())]);
        for name in ["rubicon_oracle_cached", "rubicon_oracle_cached_pyth", "rubicon_oracle_pyth"] {
            let got = found(name);
            assert_eq!(got.len(), 1, "{name}");
            assert_eq!(got[0].1, ORACLE_F);
        }
        assert_eq!(found("rubicon_oracle_cached")[0].0, "0x8f4e081f2049fd78df39756a634bc916e22e446e");
        // Prepared: topics[1]; the factory's second log (other topic0) is not a creation.
        assert_eq!(found("rubicon_adapter_prepared"), vec![("0x6955509ba4bfbb743575d24912ecbaa7bcf5410c".into(), ADAPTER_F.into())]);
    }

    #[test]
    fn begun_reads_data_word_0() {
        let f = Factories::from_config(&[cf(ADAPTER_F, "solgate_adapter")]);
        let adapter = "0000000000000000000000006955509ba4bfbb743575d24912ecbaa7bcf5410c";
        let res = json!({ "exit_reason": {"code": 0}, "logs": [{
            "address": ADAPTER_F,
            "topics": [topic0("Begun(uint32,address,address,address)")],
            "data": format!("0x{adapter}{}", "0".repeat(128)),
        }]});
        assert_eq!(f.extract(&res)[0].address, "0x6955509ba4bfbb743575d24912ecbaa7bcf5410c");
    }

    #[test]
    fn a_log_counts_only_from_a_listed_emitter_with_one_of_its_events() {
        let mut res = fixture("hadrian_v2_pair");
        // Same event, an unlisted emitter: a look-alike contract writes nothing.
        res["logs"][0]["address"] = json!("0x6666666666666666666666666666666666666666");
        assert!(all().extract(&res).is_empty());
        // Listed emitter, an event of another kind (V3's PoolCreated from the V2 factory).
        let mut res = fixture("hadrian_v2_pair");
        res["logs"][0]["topics"][0] = json!(topic0("PoolCreated(address,address,uint24,int24,address)"));
        assert!(all().extract(&res).is_empty());
        // Emitter case does not matter.
        let mut res = fixture("hadrian_v2_pair");
        res["logs"][0]["address"] = json!(V2_RETIRED.to_uppercase().replace("0X", "0x"));
        assert_eq!(all().extract(&res).len(), 1);
    }

    #[test]
    fn a_failed_tx_names_nothing() {
        let mut res = fixture("hadrian_v2_pair");
        res["exit_reason"] = json!({ "code": 1, "reason": "Revert(0x)" });
        assert!(all().extract(&res).is_empty());
        let mut res = fixture("hadrian_v2_pair");
        res.as_object_mut().unwrap().remove("exit_reason");
        assert!(all().extract(&res).is_empty());
    }

    #[test]
    fn a_malformed_word_is_skipped() {
        let mut res = fixture("hadrian_safe_141");
        // Upper bytes set: not an address.
        res["logs"][0]["topics"][1] = json!(format!(
            "0xff{}82e8c49da24576e7927a5fd21a70a17f24695bb4",
            "0".repeat(22)
        ));
        assert!(all().extract(&res).is_empty());
        res["logs"][0]["topics"][1] = json!("0x1234");
        assert!(all().extract(&res).is_empty());
    }

    #[test]
    fn config_ignores_an_unknown_kind_and_a_bad_address() {
        let f = Factories::from_config(&[cf(V3, "nonsense"), cf("0x12", "safe"), cf(V3, "uniswap_v3")]);
        assert!(f.has_logs());
        assert_eq!(f.logs.len(), 1);
        assert!(f.deployers().is_empty());
        let none = Factories::from_config(&[cf(V3, "nonsense")]);
        assert!(!none.has_logs() && none.deployers().is_empty());
    }

    #[test]
    fn an_uppercase_address_is_lowercased() {
        let f = Factories::from_config(&[cf(&V3.to_uppercase().replace("0X", "0x"), "uniswap_v3")]);
        assert!(f.logs.contains_key(V3));
    }

    #[test]
    fn create2_matches_eip_1014() {
        let z = [0u8; 32];
        let ih = keccak256([0u8]);
        assert_eq!(
            create2_from_parts("0x0000000000000000000000000000000000000000", &z, &ih).unwrap(),
            "0x4d1a2e2bb4f88f0250f26ffff098b0b30b26bf38"
        );
        assert_eq!(
            create2_from_parts("0xdeadbeef00000000000000000000000000000000", &z, &ih).unwrap(),
            "0xb928f69bb1d91cd65274e3c79d8986362984fda3"
        );
    }

    #[test]
    fn create2_matches_the_live_deploy() {
        // Hadrian tx 0x7371f17f...: the contract it made has code at 0x0c114dfa...
        let input = ethers::utils::hex::decode(CREATE2_INPUT.trim().trim_start_matches("0x")).unwrap();
        assert_eq!(input.len(), 6837);
        assert_eq!(create2_address(DEPLOYER, &input).unwrap(), "0x0c114dfa2d9f5da438e94c7d0b7d09246443b4c1");
        // Rubicon tx 0xb8069c45...: the same deployer, salt and init-code hash read off the call.
        let salt = ethers::utils::hex::decode("ed1dd1e02b4ee711fe948a285651d6ff2f0262571920dcf66fb3db8885d9b74f").unwrap();
        let ih = ethers::utils::hex::decode("8159003b450237260fdc80d0b9ca749c20bd8ff552afcb630907df396c76d1b7").unwrap();
        assert_eq!(create2_from_parts(DEPLOYER, &salt, &ih).unwrap(), "0xef1b8f6d065b61393dfa24e2fdae18f3803ed54d");
    }

    #[test]
    fn create2_needs_more_than_the_salt() {
        assert_eq!(create2_address(DEPLOYER, &[0u8; 32]), None);
        assert_eq!(create2_address(DEPLOYER, &[]), None);
        assert_eq!(create2_address("0x12", &[0u8; 33]), None);
    }

    #[test]
    fn input_is_read_from_the_stored_signed_tx() {
        use ethers::types::{Bytes, Signature, TransactionRequest, U256};
        let mut input = vec![7u8; 32];
        input.extend_from_slice(&[0x60, 0x80, 0x60, 0x40]);
        let tx = TransactionRequest::new()
            .to(DEPLOYER.parse::<ethers::types::Address>().unwrap())
            .data(Bytes::from(input.clone()))
            .nonce(1)
            .gas(100_000)
            .gas_price(1)
            .chain_id(7531u64);
        let sig = Signature { r: U256::from(1), s: U256::from(1), v: 15098 };
        let rlp = tx.rlp_signed(&sig);
        assert_eq!(input_of_rlp(&rlp), Some(input.clone()));
        assert_eq!(
            create2_address(DEPLOYER, &input_of_rlp(&rlp).unwrap()),
            create2_address(DEPLOYER, &input)
        );
        assert_eq!(input_of_rlp(b"not rlp"), None);
    }

    #[test]
    fn the_write_never_overwrites_and_never_touches_the_label_columns() {
        for col in ["has_code", "display_label", "provenance"] {
            assert!(!WRITE_SQL.contains(col), "{col}");
        }
        assert!(WRITE_SQL.contains(
            "WHERE rome_via.contract_labels.creator IS NULL AND rome_via.contract_labels.creation_tx IS NULL"
        ));
    }

    #[test]
    fn the_queries_scope_to_the_chain_and_read_only_what_they_need() {
        assert!(LOGS_SQL.contains("r.chain_id = $1") && LOGS_SQL.contains("r.slot_number > $2"));
        assert!(LOGS_SQL.contains("r.tx_result->'logs'") && LOGS_SQL.contains("r.tx_result->'exit_reason'"));
        assert!(!LOGS_SQL.contains("SELECT r.slot_number, r.tx_hash, r.tx_result"));
        assert!(CREATE2_SQL.contains("et.chain_id = $1") && CREATE2_SQL.contains("et.to_addr = ANY($2)"));
        assert!(CREATE2_SQL.contains("et.input_len > 32") && CREATE2_SQL.contains("r.slot_number > $3"));
    }
    fn cfg(extra: &str) -> crate::config::ViaEnrichConfig {
        let text = format!(
            "chain_id = 1\ndb_url = \"postgres://127.0.0.1:1/db\"\nrome_evm_program_id = \"x\"\n{extra}"
        );
        crate::config::ViaEnrichConfig::parse_toml(&text).unwrap()
    }

    #[tokio::test]
    async fn nothing_is_spawned_when_off_or_when_on_with_an_empty_list() {
        let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy("postgres://127.0.0.1:1/db").unwrap();
        let entry = format!("[[creation_factories]]\naddress = \"{V3}\"\nkind = \"uniswap_v3\"\n");
        // Off, with a list: no worker.
        assert!(spawn(&pool, &cfg(&entry)).is_empty());
        // On, empty list: ERROR and no worker.
        assert!(spawn(&pool, &cfg("[features]\nfactory_creations = true\n")).is_empty());
        // On, only unusable entries: no worker.
        let bad = "[[creation_factories]]\naddress = \"0x12\"\nkind = \"safe\"\n[features]\nfactory_creations = true\n";
        assert!(spawn(&pool, &cfg(bad)).is_empty());
        // On, one log kind and the deployer: two workers.
        let two = format!("{entry}[[creation_factories]]\naddress = \"{DEPLOYER}\"\nkind = \"create2_deployer\"\n[features]\nfactory_creations = true\n");
        let handles = spawn(&pool, &cfg(&two));
        assert_eq!(handles.len(), 2);
        for h in handles {
            h.abort();
        }
    }
}

use std::net::SocketAddr;

/// Configuration for rome-via-api REST server.
///
/// Loaded from a TOML file pointed to by `ROME_VIA_API_CONFIG` env var or `-c` CLI flag.
#[derive(serde::Deserialize, Clone)]
pub struct ViaApiConfig {
    /// Chain ID served (e.g. 121220 for monti_spl devnet).
    #[serde(default = "default_chain_id")]
    pub chain_id: u64,

    /// Connection URL for the rome_via Postgres database (read-only queries).
    pub db_url: rome_via_classify::redact::SecretUrl,

    /// Address to bind the HTTP server.
    #[serde(default = "default_bind_addr")]
    pub bind_addr: SocketAddr,

    /// Max DB connections in the sqlx pool.
    #[serde(default = "default_pool_max_connections")]
    pub pool_max_connections: u32,

    /// Server-side `statement_timeout` in seconds for every connection of the API pool, so a query
    /// whose client is gone (a killed container, a closed browser tab) dies in Postgres instead of
    /// running to the end. Absent: no timeout, exactly as before this setting existed. 1 to 3600.
    #[serde(default)]
    pub api_statement_timeout_secs: Option<u64>,

    /// HMAC secret used to sign cursor tokens.
    /// Rotating this secret invalidates all outstanding pagination cursors (acceptable).
    #[serde(default = "default_cursor_secret")]
    pub cursor_secret: String,

    /// Proxy JSON-RPC URL for live balance / code lookups.
    #[serde(default = "default_proxy_url")]
    pub proxy_url: String,

    /// Optional Redis URL for RPC fallback cache (Phase 4).
    /// If not set, fallback responses are served without caching.
    pub redis_url: Option<rome_via_classify::redact::SecretUrl>,

    /// Map of chain_id → Proxy URL for foreign rollup RPC fallback (Phase 4).
    /// Key is the chain_id as a string; value is the Proxy base URL.
    #[serde(default)]
    pub foreign_proxies: std::collections::HashMap<String, String>,

    /// Addresses of the registry-verified tokens of this chain (taken from
    /// the registry's token list). With `cpi_detail_enabled`, a
    /// Solana mint with several wrapper tokens shows the symbol of the one listed here. Compared
    /// case-insensitively. Empty: the pick falls back to the contract_labels provenance, then
    /// the lowest address.
    #[serde(default)]
    pub verified_tokens: Vec<String>,

    /// Feature switches. Every switch defaults to off; an absent `[features]`
    /// table, or one with keys this build does not know, parses fine.
    #[serde(default)]
    pub features: Features,

    /// Concurrent SSE connections per client IP. The default is today's limit.
    #[serde(default = "default_sse_max_per_ip")]
    pub sse_max_per_ip: usize,

    /// Cap on all SSE connections of the process, applied with `[features] sse_client_ip_from_header`
    /// and `sse_shared_listener` both on.
    #[serde(default = "default_sse_max_total")]
    pub sse_max_total: usize,

    /// Seconds between two runs of the head poller (`eth_gasPrice` plus the block time of the last
    /// minute). Read only when `[features] stats_live_head` is on.
    #[serde(default = "default_head_poll_secs")]
    pub head_poll_secs: u64,

    /// Seconds between two fetches of each app source of `/apps/pools`. Read only when
    /// `[features] app_pools` is on.
    #[serde(default = "default_apps_poll_secs")]
    pub apps_poll_secs: u64,

    /// Freshness in seconds of the chain-wide COUNTs of `/stats/overview` (`address_stats`,
    /// the synthetic-address DISTINCT). 5 is the value from before this setting existed.
    #[serde(default = "default_stats_aggregates_ttl_secs")]
    pub stats_aggregates_ttl_secs: u64,

    /// How many slots the `address_txs` worker of rome-via-enrich may trail the newest block row
    /// before `address_txs_bounded` falls back to the original query. Read only when
    /// `[features] address_txs_bounded` is on.
    #[serde(default = "default_address_txs_max_lag_slots")]
    pub address_txs_max_lag_slots: i64,

    /// The Solgate bridge, as the deployment takes it from the registry (the same table is rendered
    /// into rome-via-enrich, which reads `bridge_address`, `network_id`, `start_block`,
    /// `weth_token`, `relayers`; this service reads the keys of [`SolgateApiConfig`]). Read only
    /// when `[features] solgate_stats` is on, where it is required.
    #[serde(default)]
    pub solgate: Option<SolgateApiConfig>,

    /// The `[apps.*]` tables.
    #[serde(default)]
    pub apps: AppsConfig,
}

/// The `[solgate]` table, as this service reads it.
///
/// ```toml
/// [solgate]
/// bridge_address = "0x5366...61af"   # the bridge whose logs rome-via-enrich stored
/// network_id = 74                    # this chain's AggLayer network id
/// start_block = 518265935            # first block the bridge stats cover
/// name = "Solgate"                   # product name shown on the Bridge tab
/// app_url = "https://..."            # "Open <name>" link
/// networks = [{ id = 0, name = "Ethereum" }]   # names of the connected networks
/// ```
#[derive(serde::Deserialize, Debug, Clone, Default)]
pub struct SolgateApiConfig {
    #[serde(default)]
    pub bridge_address: String,
    #[serde(default)]
    pub network_id: Option<u64>,
    #[serde(default)]
    pub start_block: u64,
    /// Product name shown on the Bridge tab. Defaults to `Solgate`.
    #[serde(default)]
    pub name: Option<String>,
    /// Link of the product ("Open Solgate"). Absent: no link.
    #[serde(default)]
    pub app_url: Option<String>,
    /// Names of the networks the bridge connects (`id` is the AggLayer network id).
    #[serde(default)]
    pub networks: Vec<SolgateNetwork>,
}

#[derive(serde::Deserialize, Debug, Clone)]
pub struct SolgateNetwork {
    pub id: u64,
    pub name: String,
}

/// The `[apps]` tables.
#[derive(serde::Deserialize, Debug, Clone, Default)]
pub struct AppsConfig {
    /// The sources of `/apps/pools`. Absent: no Pools tab.
    #[serde(default)]
    pub pools: Option<PoolsConfig>,
}

/// The `[apps.pools]` table: base URLs of the apps' own public APIs. Each source is optional; a
/// source left out is `null` in the response.
///
/// ```toml
/// [apps.pools]
/// rome_dex_url = "https://dex.example"      # reads /api/analytics and /api/chains (concentrated pools)
/// aave_url     = "https://aave.example"     # reads /api/aave-config (Aave v3)
/// aave_v4_url  = "https://aave.example"     # reads /api/aave-v4-config (Aave v4)
/// ```
#[derive(serde::Deserialize, Debug, Clone, Default)]
pub struct PoolsConfig {
    #[serde(default)]
    pub rome_dex_url: Option<String>,
    #[serde(default)]
    pub aave_url: Option<String>,
    #[serde(default)]
    pub aave_v4_url: Option<String>,
}

/// The `[features]` table of the rome-via-api TOML config.
///
/// The same table is rendered into rome-via-api and rome-via-enrich, so each
/// service reads only its own keys and ignores the rest (no
/// `deny_unknown_fields`). All switches default to false, and false is exactly
/// the behaviour from before the switch existed.
#[derive(serde::Deserialize, Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Features {
    /// When true, a contract that the label worker has confirmed has code
    /// (`contract_labels.has_code = true`) is reported as a contract even when
    /// it has no `address_stats` row yet, or that row says `is_contract = false`.
    #[serde(default)]
    pub address_kind_from_code: bool,

    /// When true, the tx detail response carries `cpiDetail` (the inner-call
    /// tree and token movements of the settling Solana tx) for a tx that has it
    /// stored by rome-via-enrich. Off, the field is absent.
    #[serde(default)]
    pub cpi_detail_enabled: bool,

    /// When true, a tx carries `toAppName` and an address `appName`: the name of the Arena
    /// app that linked the contract with a deployer signature, as stored by rome-via-enrich.
    /// Off, the fields are absent.
    #[serde(default)]
    pub arena_app_names: bool,

    /// When true, an address detail carries `proxyImpl`, the implementation of an EIP-1967
    /// proxy that rome-via-enrich has read. Off, the field is absent.
    #[serde(default)]
    pub proxy_name_resolution: bool,

    /// When true, `GET /blocks/evm` serves the blocks that carry EVM txs with the empty-slot
    /// gaps between them. Off: 404.
    #[serde(default)]
    pub evm_blocks_list: bool,

    /// When true, a head poller reads `eth_gasPrice` and the last minute's block time every
    /// `head_poll_secs`, and `/stats/overview` carries `gasPriceWei`, `gasPriceAt`, `blockTimeMs`.
    /// Off: no poller, the fields are absent.
    #[serde(default)]
    pub stats_live_head: bool,

    /// When true, `GET /stats/activity` serves the 24 h counts, tx/s, peak and sparkline from the
    /// `activity_minute` rollup (kept by rome-via-enrich with `activity_rollup`). Off: 404.
    #[serde(default)]
    pub activity_stats: bool,

    /// When true, `GET /stats/activity` answers 404, like an empty rollup, while the rollup is
    /// more than 300 s behind, instead of serving stale numbers. Behind what: the stamp of the
    /// newest block at or below via-sync's `evm_tx`/`eth_block_txs` watermark (the clock when
    /// unknown), so an idle chain whose tx cursors rest at its last tx is not stale. Off: served as
    /// long as the 24 h window holds a row.
    #[serde(default)]
    pub activity_stale_guard: bool,

    /// When true, an apps poller keeps a snapshot of the `[apps.pools]` sources and
    /// `GET /apps/pools` serves it. Off: no poller, 404.
    #[serde(default)]
    pub app_pools: bool,

    /// When true, `GET /apps/bridge` serves the Solgate stats that rome-via-enrich stored
    /// (`solgate_stats` there). Off: 404.
    #[serde(default)]
    pub solgate_stats: bool,

    /// When true (needs `solgate_stats`), `GET /apps/bridge` adds the Solana fields (`solana`,
    /// `chains[].solana`, `mints`, `recent[].solanaWallet`) once rome-via-enrich's replay marker
    /// exists and its `solgate_bridge` cursor has reached it. Until then, and off, the response is
    /// today's, byte for byte.
    #[serde(default)]
    pub solgate_solana: bool,

    /// When true (needs `solgate_solana`), the pair detail routes
    /// `GET /apps/bridge/pairs/{originNetwork}/{originAddress}` and
    /// `GET /apps/bridge/issuer/{controller}` exist and `GET /apps/bridge` carries
    /// `issuerTokens`, from what rome-via-enrich's `solgate_pair_detail` stored. Off: no route,
    /// no field.
    #[serde(default)]
    pub solgate_pair_detail: bool,

    /// When true, one Postgres listener per process feeds every SSE client. Off: each SSE client
    /// holds its own Postgres connection.
    #[serde(default)]
    pub sse_shared_listener: bool,

    /// When true, an SSE client is counted under the `X-Real-IP` the local reverse proxy sets
    /// (used only when the TCP peer is loopback or private) instead of the proxy's own address,
    /// and all SSE connections of the process are capped together (`sse_max_total`). Takes effect
    /// only with `sse_shared_listener` on; without it each client holds a pool connection, so the
    /// per-peer count stays. Off: counted by TCP peer.
    #[serde(default)]
    pub sse_client_ip_from_header: bool,

    /// When true, the live balance of an address detail is cached 15 s per address in Redis and
    /// read through one shared HTTP client. Off: one proxy call per request.
    #[serde(default)]
    pub address_balance_cache: bool,

    /// When true, an address detail whose live balance could not be read answers `balance: null`
    /// instead of "0" (and the read goes through the shared HTTP client). Off: "0", as before.
    #[serde(default)]
    pub balance_unavailable_null: bool,

    /// When true, `GET /addresses` pages are cached 60 s per (kind, q, cursor, limit) in Redis.
    /// Off: every page runs its query.
    #[serde(default)]
    pub addresses_list_cache: bool,

    /// When true, `GET /addresses/:a/txs` reads a page from `rome_via.address_txs` (one backward
    /// range scan, the cost of the page, not of the address) when rome-via-enrich's forward fill is
    /// within `address_txs_max_lag_slots` of the head, the address has a cover record
    /// (`address_txs_cover`) and the page lies within the range the index holds for it (the newest
    /// `address_txs_newest_per_address` txs before the fill started, and every tx since). Any other
    /// page runs the original query. Same rows, order and cursors. Off: the original query always runs.
    #[serde(default)]
    pub address_txs_bounded: bool,

    /// When true, `GET /addresses` pages by keyset: `nextCursor` is a signed token for the last
    /// row's `(tx_count, address)` and the next page starts after it, so a deep page costs what
    /// the first does. A numeric cursor is still read up to offset 1000, a deeper one is a 400;
    /// a search (`q=`) pages by the same token. Off: offset paging, as before. Pair with rome-via-enrich's `addresses_keyset_index` (an index for the keyset).
    #[serde(default)]
    pub addresses_keyset: bool,

    /// When true, the address tx list (`GET /addresses/{address}/txs`) joins `evm_tx_result` on
    /// `(tx_hash, slot_number, chain_id)`, so a hash with results in N slots gives N rows instead
    /// of N x N. Off: the join is on `(tx_hash, chain_id)`, as before. Turn it on together with
    /// rome-via-enrich's switch of the same name, then rebuild `address_stats` (the
    /// `rebuild_address_stats` example of rome-via-enrich).
    #[serde(default)]
    pub address_txs_join_by_slot: bool,

    /// When true, `GET /contracts` lists the contracts with their verification status
    /// (`verified=all|yes|no`). Reads the `contract_verification` table that rome-via-enrich fills
    /// (its `contract_verification` switch); with that off the table is empty and `yes` is empty. Off: 404.
    #[serde(default)]
    pub contracts_list: bool,

    /// When true, `GET /search` returns the names that contain what was typed (`ILIKE`, served by
    /// the trigram index), closest match first; under three characters only token names are
    /// searched. Off: the similarity query, as before (it cannot use the index).
    #[serde(default)]
    pub search_contains: bool,

    /// When true, `GET /txs/:hash/logs` answers with the tx's event logs decoded (event name and
    /// parameters) from this chain's verified ABIs and the event signatures rome-via-enrich holds
    /// (`event_abi_sync`, `event_decoder` there). At most 100 logs are decoded per response, the
    /// rest stay raw. Off: 404.
    #[serde(default)]
    pub tx_decoded_logs: bool,

    /// When true, `GET /txs/:hash/input` answers with the tx's input decoded (function name and
    /// parameters) from the verified ABI of the contract it calls or the stored method signature.
    /// An input over 16 KiB is not decoded. Off: 404.
    #[serde(default)]
    pub tx_decoded_input: bool,

    /// When true, `GET /txs/:hash/balance-changes` answers with the balance changes of the tx
    /// that stored data gives: sender gas, the top-level value, ERC-20 transfers and SPL
    /// movements. Off: 404.
    #[serde(default)]
    pub tx_balance_changes: bool,

    /// When true, `GET /txs/:hash` carries `nonce` (the sender's nonce, a number) and `txIndex`
    /// (the position in the block, from 0). Off: both absent.
    #[serde(default)]
    pub tx_nonce_position: bool,

    /// When true, `GET /search` with a full 0x tx hash (66 characters) or a full 0x address
    /// (42 characters) answers by an exact lookup on the primary keys (the tx; the address,
    /// contract or token with its label) instead of the name scan. A miss is an empty answer.
    /// Off: the scan, as before.
    #[serde(default)]
    pub search_exact_ids: bool,

    /// When true, `GET /addresses/:a` carries `created`, the block time of the creation tx
    /// (`contract_labels.creation_tx`). Read with rome-via-enrich's switch of the same name.
    /// Off: the field is absent.
    #[serde(default)]
    pub creation_details: bool,

    /// When true, the AtlasBook keeper call `update(bytes4[])` (`0xb316a698`) is an oracle
    /// refresh: tagged `oracle_refresh`, hidden by the `include_oracle=false` filter of `/txs`,
    /// and counted on the oracle side of the throughput split. Read with rome-via-enrich's
    /// switch of the same name. Off: the oracle set is exactly as before.
    #[serde(default)]
    pub atlas_book_oracle: bool,

    /// When true, `GET /addresses/:a` asks the node (`eth_getCode`, one call per address per
    /// cache miss, capped, 3 s timeout, verdict cached in Redis) for an address the database
    /// cannot answer, and reports an address with code as a contract. Covers contracts created
    /// inside another contract's call (EIP-1167 clones), which Via stores no row for. A failed
    /// or skipped read changes nothing. Independent of `address_kind_from_code`. Off: no call.
    #[serde(default)]
    pub address_code_probe: bool,

    /// When true, `GET /addresses/:a` carries `proxy: {kind: "eip1167", implementation}` for an
    /// address whose code is exactly the 45-byte EIP-1167 minimal proxy. Reads the same cached
    /// `eth_getCode` as `address_code_probe`; pair them. Off: the field is absent and no call is made.
    #[serde(default)]
    pub minimal_proxy_detect: bool,
}

impl Features {
    /// The oracle selectors every reader binds (`/txs` `include_oracle`, the throughput split):
    /// today's set, plus the Atlas `update(bytes4[])` selector with `atlas_book_oracle` on.
    pub fn oracle_selectors(&self) -> &'static [&'static str] {
        rome_via_classify::oracle_selectors(self.atlas_book_oracle)
    }
}

/// Hand-written so logging the config never prints credentials: `cursor_secret` is hidden, and
/// `db_url` / `redis_url` show only scheme, host and database (see `SecretUrl`).
impl std::fmt::Debug for ViaApiConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ViaApiConfig")
            .field("chain_id", &self.chain_id)
            .field("db_url", &self.db_url)
            .field("bind_addr", &self.bind_addr)
            .field("pool_max_connections", &self.pool_max_connections)
            .field("cursor_secret", &"<redacted>")
            .field("proxy_url", &self.proxy_url)
            .field("redis_url", &self.redis_url)
            .field("foreign_proxies", &self.foreign_proxies)
            .finish()
    }
}

fn default_chain_id() -> u64 {
    121220
}
fn default_bind_addr() -> SocketAddr {
    "0.0.0.0:8090".parse().unwrap()
}
fn default_pool_max_connections() -> u32 {
    20
}
fn default_cursor_secret() -> String {
    "dev-only-cursor-secret-change-in-prod".to_string()
}

fn default_proxy_url() -> String {
    "http://localhost:9090".to_string()
}
fn default_sse_max_per_ip() -> usize {
    20
}
fn default_sse_max_total() -> usize {
    2000
}
fn default_head_poll_secs() -> u64 {
    15
}
fn default_apps_poll_secs() -> u64 {
    300
}
fn default_stats_aggregates_ttl_secs() -> u64 {
    5
}
fn default_address_txs_max_lag_slots() -> i64 {
    600
}

/// A 0x-prefixed 20-byte hex address.
fn is_address(s: &str) -> bool {
    s.len() == 42 && s.starts_with("0x") && s[2..].bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_http_url(s: &str) -> bool {
    let t = s.trim();
    (t.starts_with("http://") || t.starts_with("https://")) && t.len() > 8
}

/// The statement run on every new pool connection for `api_statement_timeout_secs`; `None` when
/// the setting is absent (no statement is run, the connection is as it was before the setting).
pub fn statement_timeout_sql(secs: Option<u64>) -> Option<String> {
    secs.map(|s| format!("SET statement_timeout = {}", s.saturating_mul(1000)))
}

/// The API pool options: the size, and the per-connection `statement_timeout` when configured.
pub fn pool_options(max_connections: u32, statement_timeout_secs: Option<u64>) -> sqlx::postgres::PgPoolOptions {
    let opts = sqlx::postgres::PgPoolOptions::new().max_connections(max_connections);
    match statement_timeout_sql(statement_timeout_secs) {
        None => opts,
        Some(sql) => opts.after_connect(move |conn, _meta| {
            let sql = sql.clone();
            Box::pin(async move {
                sqlx::query(&sql).execute(conn).await?;
                Ok(())
            })
        }),
    }
}

impl ViaApiConfig {
    /// Parse a TOML config file from disk.
    pub async fn load(path: &std::path::Path) -> anyhow::Result<Self> {
        let bytes = tokio::fs::read(path)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to read config file {:?}: {e}", path))?;
        let text = std::str::from_utf8(&bytes)
            .map_err(|e| anyhow::anyhow!("Config file is not valid UTF-8: {e}"))?;
        Self::parse_toml(text)
    }

    /// Parse TOML text. A parse error never echoes the source excerpt (it may hold a credentialed URL).
    pub fn parse_toml(text: &str) -> anyhow::Result<Self> {
        toml::from_str(text).map_err(|e| {
            anyhow::anyhow!(
                "Failed to parse TOML config: {}",
                rome_via_classify::redact::describe_parse_error(
                    e.message(),
                    text,
                    e.span().map(|s| s.start)
                )
            )
        })
    }

    /// Reject a config whose switches need a table or number that is missing or out of range.
    /// A switch that is off checks nothing.
    pub fn validate(&self) -> anyhow::Result<()> {
        if !(1..=3600).contains(&self.stats_aggregates_ttl_secs) {
            return Err(anyhow::anyhow!("stats_aggregates_ttl_secs must be 1 to 3600"));
        }
        if self.sse_max_per_ip == 0 || self.sse_max_total == 0 {
            return Err(anyhow::anyhow!("sse_max_per_ip and sse_max_total must be at least 1"));
        }
        if self.api_statement_timeout_secs.is_some_and(|s| !(1..=3600).contains(&s)) {
            return Err(anyhow::anyhow!("api_statement_timeout_secs must be 1 to 3600"));
        }
        if self.features.address_txs_bounded && !(1..=1_000_000).contains(&self.address_txs_max_lag_slots) {
            return Err(anyhow::anyhow!("address_txs_max_lag_slots must be 1 to 1000000"));
        }
        if self.features.stats_live_head && !(5..=3600).contains(&self.head_poll_secs) {
            return Err(anyhow::anyhow!("head_poll_secs must be 5 to 3600"));
        }
        if self.features.app_pools {
            if self.apps_poll_secs < 60 {
                return Err(anyhow::anyhow!("apps_poll_secs must be at least 60"));
            }
            let pools = self.apps.pools.as_ref().ok_or_else(|| {
                anyhow::anyhow!("[features] app_pools needs an [apps.pools] table")
            })?;
            let urls = [&pools.rome_dex_url, &pools.aave_url, &pools.aave_v4_url];
            if urls.iter().all(|u| u.is_none()) {
                return Err(anyhow::anyhow!("[apps.pools] needs at least one source url"));
            }
            for u in urls.into_iter().flatten() {
                if !is_http_url(u) {
                    return Err(anyhow::anyhow!("[apps.pools] url is not http(s): {u}"));
                }
            }
        }
        if self.features.solgate_stats {
            let sg = self.solgate.as_ref().ok_or_else(|| {
                anyhow::anyhow!("[features] solgate_stats needs a [solgate] table")
            })?;
            if !is_address(&sg.bridge_address) {
                return Err(anyhow::anyhow!(
                    "[solgate] bridge_address must be a 0x-prefixed 20-byte address"
                ));
            }
            if sg.network_id.is_none_or(|n| n > u32::MAX as u64) {
                return Err(anyhow::anyhow!("[solgate] network_id must be set (a uint32)"));
            }
            if sg.start_block > i64::MAX as u64 {
                return Err(anyhow::anyhow!("[solgate] start_block is out of range"));
            }
            if let Some(u) = sg.app_url.as_deref() {
                if !is_http_url(u) {
                    return Err(anyhow::anyhow!("[solgate] app_url is not http(s): {u}"));
                }
            }
        } else if self.features.solgate_solana {
            return Err(anyhow::anyhow!("[features] solgate_solana needs solgate_stats"));
        }
        if self.features.solgate_pair_detail && !self.features.solgate_solana {
            return Err(anyhow::anyhow!("[features] solgate_pair_detail needs solgate_solana"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = "db_url = \"postgres://x\"\n";

    #[test]
    fn features_default_to_off_when_table_is_absent() {
        let cfg: ViaApiConfig = toml::from_str(BASE).unwrap();
        assert!(!cfg.features.address_kind_from_code);
    }

    #[test]
    fn features_default_to_off_when_table_is_empty() {
        let cfg: ViaApiConfig = toml::from_str(&format!("{BASE}[features]\n")).unwrap();
        assert_eq!(cfg.features, Features::default());
    }

    #[test]
    fn switch_can_be_turned_on() {
        let cfg: ViaApiConfig =
            toml::from_str(&format!("{BASE}[features]\naddress_kind_from_code = true\n")).unwrap();
        assert!(cfg.features.address_kind_from_code);
    }

    #[test]
    fn verified_tokens_default_to_empty_and_parse() {
        let cfg: ViaApiConfig = toml::from_str(BASE).unwrap();
        assert!(cfg.verified_tokens.is_empty());
        let cfg: ViaApiConfig =
            toml::from_str("verified_tokens = [\"0xAbC0\", \"0xdef1\"]\ndb_url = \"postgres://x\"\n")
                .unwrap();
        assert_eq!(cfg.verified_tokens, vec!["0xAbC0", "0xdef1"]);
    }

    #[test]
    fn cpi_detail_switch_defaults_off_and_can_be_turned_on() {
        let cfg: ViaApiConfig = toml::from_str(BASE).unwrap();
        assert!(!cfg.features.cpi_detail_enabled);
        let cfg: ViaApiConfig =
            toml::from_str(&format!("{BASE}[features]\ncpi_detail_enabled = true\n")).unwrap();
        assert!(cfg.features.cpi_detail_enabled);
        assert!(!cfg.features.address_kind_from_code);
    }

    #[test]
    fn naming_switches_default_off_and_turn_on_alone() {
        let cfg: ViaApiConfig = toml::from_str(BASE).unwrap();
        assert!(!cfg.features.arena_app_names && !cfg.features.proxy_name_resolution);
        let cfg: ViaApiConfig =
            toml::from_str(&format!("{BASE}[features]\narena_app_names = true\n")).unwrap();
        assert!(cfg.features.arena_app_names && !cfg.features.proxy_name_resolution);
        let cfg: ViaApiConfig =
            toml::from_str(&format!("{BASE}[features]\nproxy_name_resolution = true\n")).unwrap();
        assert!(cfg.features.proxy_name_resolution && !cfg.features.arena_app_names);
    }

    #[test]
    fn redesign_switches_default_off_and_turn_on_alone() {
        let cfg: ViaApiConfig = toml::from_str(BASE).unwrap();
        assert_eq!(cfg.features, Features::default());
        assert!(!cfg.features.evm_blocks_list && !cfg.features.stats_live_head);
        assert!(!cfg.features.activity_stats && !cfg.features.app_pools && !cfg.features.solgate_stats);
        assert!(!cfg.features.sse_shared_listener);
        assert!(!cfg.features.address_balance_cache && !cfg.features.addresses_list_cache);
        assert!(!cfg.features.sse_client_ip_from_header && !cfg.features.balance_unavailable_null);
        assert!(!cfg.features.activity_stale_guard && !cfg.features.addresses_keyset);
        assert!(!cfg.features.address_txs_join_by_slot && !cfg.features.contracts_list);
        assert!(!cfg.features.search_contains);
        assert!(!cfg.features.tx_decoded_logs && !cfg.features.tx_decoded_input && !cfg.features.tx_balance_changes);
        assert!(!cfg.features.tx_nonce_position && !cfg.features.search_exact_ids);
        assert!(!cfg.features.address_code_probe && !cfg.features.minimal_proxy_detect);
        assert!(!cfg.features.creation_details);
        assert_eq!((cfg.sse_max_per_ip, cfg.sse_max_total), (20, 2000), "today's SSE limit");
        assert_eq!(

            (cfg.head_poll_secs, cfg.apps_poll_secs, cfg.stats_aggregates_ttl_secs),
            (15, 300, 5),
            "the numbers default to today's behaviour"
        );
        assert!(cfg.solgate.is_none() && cfg.apps.pools.is_none());
        cfg.validate().unwrap();
        for key in [
            "evm_blocks_list",
            "stats_live_head",
            "activity_stats",
            "sse_shared_listener",
            "address_balance_cache",
            "addresses_list_cache",
            "sse_client_ip_from_header",
            "balance_unavailable_null",
            "activity_stale_guard",
            "addresses_keyset",
            "address_txs_join_by_slot",
            "contracts_list",
            "search_contains",
            "tx_decoded_logs",
            "tx_decoded_input",
            "tx_balance_changes",
            "tx_nonce_position",
            "search_exact_ids",
            "address_code_probe",
            "minimal_proxy_detect",
            "creation_details",
        ] {
            let on: ViaApiConfig =
                toml::from_str(&format!("{BASE}[features]\n{key} = true\n")).unwrap();
            assert_ne!(on.features, Features::default(), "{key} turns something on");
            on.validate().unwrap_or_else(|e| panic!("{key} needs nothing else: {e}"));
        }
    }

    #[test]
    fn atlas_book_oracle_defaults_off_and_needs_nothing_else() {
        let cfg: ViaApiConfig = toml::from_str(BASE).unwrap();
        assert!(!cfg.features.atlas_book_oracle);
        let on: ViaApiConfig =
            toml::from_str(&format!("{BASE}[features]\natlas_book_oracle = true\n")).unwrap();
        assert!(on.features.atlas_book_oracle);
        assert_ne!(on.features, Features::default());
        on.validate().expect("needs nothing else");
    }

    #[test]
    fn the_oracle_set_bound_by_the_tx_list_and_throughput_follows_the_switch() {
        let off = Features::default();
        assert_eq!(off.oracle_selectors(), rome_via_classify::ORACLE_SELECTORS, "off: today's set");
        assert_eq!(off.oracle_selectors(), ["0xf8ac93e8", "0xae27861b"]);
        let on = Features { atlas_book_oracle: true, ..Features::default() };
        assert!(on.oracle_selectors().contains(&"0xb316a698"), "on: Atlas update(bytes4[])");
        assert!(on.oracle_selectors().contains(&"0xae27861b") && on.oracle_selectors().contains(&"0xf8ac93e8"));
    }

    #[test]
    fn the_code_switches_are_independent_of_each_other_and_of_address_kind_from_code() {
        let cfg: ViaApiConfig =
            toml::from_str(&format!("{BASE}[features]\naddress_code_probe = true\n")).unwrap();
        assert!(cfg.features.address_code_probe && !cfg.features.minimal_proxy_detect);
        assert!(!cfg.features.address_kind_from_code);
        let cfg: ViaApiConfig =
            toml::from_str(&format!("{BASE}[features]\nminimal_proxy_detect = true\n")).unwrap();
        assert!(cfg.features.minimal_proxy_detect && !cfg.features.address_code_probe);
        // The same table is rendered into rome-via-enrich: unknown keys are ignored here.
        let cfg: ViaApiConfig =
            toml::from_str(&format!("{BASE}[features]\nsome_enrich_only_key = true\n")).unwrap();
        assert_eq!(cfg.features, Features::default());
    }

    #[test]
    fn the_sse_limits_must_be_at_least_one() {
        for key in ["sse_max_per_ip", "sse_max_total"] {
            let cfg: ViaApiConfig = toml::from_str(&format!("{key} = 0\n{BASE}")).unwrap();
            assert!(cfg.validate().is_err(), "{key} = 0");
        }
        let cfg: ViaApiConfig = toml::from_str(&format!("sse_max_per_ip = 5\nsse_max_total = 50\n{BASE}")).unwrap();
        cfg.validate().unwrap();
    }

    const POOLS_TABLE: &str = "[apps.pools]\nrome_dex_url = \"https://dex.example\"\naave_url = \"https://aave.example\"\naave_v4_url = \"https://aave.example\"\n";
    const SOLGATE_TABLE: &str = "[solgate]\nbridge_address = \"0x5366000000000000000000000000000000000af1\"\nnetwork_id = 74\nstart_block = 518265935\nname = \"Solgate\"\napp_url = \"https://bridge.example\"\nnetworks = [{ id = 0, name = \"Ethereum\" }]\nweth_token = \"0x0000000000000000000000000000000000000001\"\nrelayers = [\"0x0000000000000000000000000000000000000002\"]\n";

    #[test]
    fn apps_tables_parse_and_the_enrich_only_keys_are_ignored() {
        let cfg: ViaApiConfig = toml::from_str(&format!("{BASE}{SOLGATE_TABLE}{POOLS_TABLE}")).unwrap();
        let pools = cfg.apps.pools.as_ref().unwrap();
        assert_eq!(pools.aave_v4_url.as_deref(), Some("https://aave.example"));
        let sg = cfg.solgate.as_ref().unwrap();
        assert_eq!((sg.network_id, sg.start_block), (Some(74), 518_265_935));
        assert_eq!(sg.networks[0].name, "Ethereum");
        assert_eq!(sg.app_url.as_deref(), Some("https://bridge.example"));
        // Tables alone turn nothing on.
        assert_eq!(cfg.features, Features::default());
        cfg.validate().unwrap();
    }

    #[test]
    fn app_pools_needs_its_table_a_source_and_http_urls() {
        let on = format!("{BASE}[features]\napp_pools = true\n");
        let cfg: ViaApiConfig = toml::from_str(&on).unwrap();
        assert!(cfg.validate().is_err(), "on without [apps.pools] must fail the load");

        let empty = format!("{BASE}[apps.pools]\n[features]\napp_pools = true\n");
        let cfg: ViaApiConfig = toml::from_str(&empty).unwrap();
        assert!(cfg.validate().is_err(), "a table with no source fails");

        let bad = format!("{BASE}[apps.pools]\naave_url = \"ftp://x\"\n[features]\napp_pools = true\n");
        let cfg: ViaApiConfig = toml::from_str(&bad).unwrap();
        assert!(cfg.validate().is_err(), "a url must be http(s)");

        let ok = format!("{BASE}{POOLS_TABLE}[features]\napp_pools = true\n");
        let cfg: ViaApiConfig = toml::from_str(&ok).unwrap();
        cfg.validate().unwrap();

        let fast = format!("apps_poll_secs = 10\n{BASE}{POOLS_TABLE}[features]\napp_pools = true\n");
        let cfg: ViaApiConfig = toml::from_str(&fast).unwrap();
        assert!(cfg.validate().is_err(), "apps_poll_secs must be at least 60");

        // A source left out is fine: each one is optional.
        let one = format!("{BASE}[apps.pools]\naave_url = \"https://aave.example\"\n[features]\napp_pools = true\n");
        let cfg: ViaApiConfig = toml::from_str(&one).unwrap();
        cfg.validate().unwrap();
    }

    #[test]
    fn solgate_solana_defaults_off_and_needs_solgate_stats() {
        let cfg: ViaApiConfig = toml::from_str(BASE).unwrap();
        assert!(!cfg.features.solgate_solana);
        let on = format!("{BASE}{SOLGATE_TABLE}[features]\nsolgate_stats = true\nsolgate_solana = true\n");
        let cfg: ViaApiConfig = toml::from_str(&on).unwrap();
        cfg.validate().unwrap();
        let alone = format!("{BASE}{SOLGATE_TABLE}[features]\nsolgate_solana = true\n");
        let cfg: ViaApiConfig = toml::from_str(&alone).unwrap();
        assert!(cfg.validate().is_err(), "solgate_solana without solgate_stats must fail the load");
    }

    #[test]
    fn solgate_pair_detail_defaults_off_and_needs_solgate_solana() {
        let cfg: ViaApiConfig = toml::from_str(BASE).unwrap();
        assert!(!cfg.features.solgate_pair_detail);
        let on = format!("{BASE}{SOLGATE_TABLE}[features]\nsolgate_stats = true\nsolgate_solana = true\nsolgate_pair_detail = true\n");
        let cfg: ViaApiConfig = toml::from_str(&on).unwrap();
        assert!(cfg.features.solgate_pair_detail);
        cfg.validate().expect("valid");
        let alone = on.replace("solgate_solana = true\n", "");
        let cfg: ViaApiConfig = toml::from_str(&alone).unwrap();
        assert!(cfg.validate().is_err(), "needs solgate_solana");
    }

    #[test]
    fn solgate_stats_needs_a_valid_solgate_table() {
        let no_table = format!("{BASE}[features]\nsolgate_stats = true\n");
        let cfg: ViaApiConfig = toml::from_str(&no_table).unwrap();
        assert!(cfg.validate().is_err());

        let ok = format!("{BASE}{SOLGATE_TABLE}[features]\nsolgate_stats = true\n");
        let cfg: ViaApiConfig = toml::from_str(&ok).unwrap();
        cfg.validate().unwrap();

        let bad_addr = ok.replace("0x5366000000000000000000000000000000000af1", "0x12");
        let cfg: ViaApiConfig = toml::from_str(&bad_addr).unwrap();
        assert!(cfg.validate().is_err());

        let no_network = ok.replace("network_id = 74\n", "");
        let cfg: ViaApiConfig = toml::from_str(&no_network).unwrap();
        assert!(cfg.validate().is_err());

        let bad_url = ok.replace("https://bridge.example", "javascript:alert(1)");
        let cfg: ViaApiConfig = toml::from_str(&bad_url).unwrap();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn the_numbers_are_range_checked_only_where_they_are_used() {
        let cfg: ViaApiConfig = toml::from_str(&format!("head_poll_secs = 1\n{BASE}")).unwrap();
        cfg.validate().unwrap();
        let cfg: ViaApiConfig =
            toml::from_str(&format!("head_poll_secs = 1\n{BASE}[features]\nstats_live_head = true\n")).unwrap();
        assert!(cfg.validate().is_err(), "head_poll_secs below 5 with the poller on");
        let cfg: ViaApiConfig = toml::from_str(&format!("stats_aggregates_ttl_secs = 0\n{BASE}")).unwrap();
        assert!(cfg.validate().is_err());
        let cfg: ViaApiConfig = toml::from_str(&format!("stats_aggregates_ttl_secs = 60\n{BASE}")).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.stats_aggregates_ttl_secs, 60);
    }

    #[test]
    fn address_txs_bounded_defaults_off_turns_on_alone_and_its_lag_is_range_checked() {
        let cfg: ViaApiConfig = toml::from_str(BASE).unwrap();
        assert!(!cfg.features.address_txs_bounded);
        assert_eq!(cfg.address_txs_max_lag_slots, 600);
        let cfg: ViaApiConfig =
            toml::from_str(&format!("{BASE}[features]\naddress_txs_bounded = true\n")).unwrap();
        assert!(cfg.features.address_txs_bounded && !cfg.features.addresses_list_cache);
        cfg.validate().unwrap();
        let cfg: ViaApiConfig =
            toml::from_str(&format!("address_txs_max_lag_slots = 0\n{BASE}")).unwrap();
        cfg.validate().unwrap();
        let cfg: ViaApiConfig = toml::from_str(&format!(
            "address_txs_max_lag_slots = 0\n{BASE}[features]\naddress_txs_bounded = true\n"
        ))
        .unwrap();
        assert!(cfg.validate().is_err(), "a lag of 0 with the switch on");
    }

    #[test]
    fn statement_timeout_is_absent_by_default_and_range_checked() {
        let cfg: ViaApiConfig = toml::from_str(BASE).unwrap();
        assert_eq!(cfg.api_statement_timeout_secs, None);
        cfg.validate().unwrap();
        let cfg: ViaApiConfig = toml::from_str(&format!("api_statement_timeout_secs = 30\n{BASE}")).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.api_statement_timeout_secs, Some(30));
        for bad in [0, 3601] {
            let cfg: ViaApiConfig =
                toml::from_str(&format!("api_statement_timeout_secs = {bad}\n{BASE}")).unwrap();
            assert!(cfg.validate().is_err(), "{bad} is out of range");
        }
    }

    #[test]
    fn statement_timeout_sql_is_none_when_absent_and_milliseconds_when_set() {
        assert_eq!(statement_timeout_sql(None), None);
        assert_eq!(statement_timeout_sql(Some(30)).as_deref(), Some("SET statement_timeout = 30000"));
    }

    #[test]
    fn unknown_keys_in_the_shared_table_are_ignored() {
        // The same table is rendered into rome-via-enrich, which owns
        // `extended_method_seed`; this service must not choke on it.
        let cfg: ViaApiConfig = toml::from_str(&format!(
            "{BASE}[features]\nextended_method_seed = true\nsome_future_switch = true\n"
        ))
        .unwrap();
        assert!(!cfg.features.address_kind_from_code);
    }

    // ── credentials never reach a message or a Debug dump ─────────────────────
    // Credential-shaped values are built at run time, never written as one literal.
    fn secret_url(scheme: &str) -> (String, String) {
        let pass = ["pw", "-", "zq81"].concat();
        ([scheme, "://", "svc_user", ":", &pass, "@", "db.example:5432/rome_via"].concat(), pass)
    }

    #[test]
    fn debug_of_the_config_hides_url_credentials() {
        let (db, pass) = secret_url("postgres");
        let (redis, rpass) = secret_url("redis");
        let cfg = ViaApiConfig::parse_toml(&format!(
            "db_url = \"{db}\"\nredis_url = \"{redis}\"\n"
        ))
        .expect("parses");
        let dump = format!("{cfg:?}");
        assert!(!dump.contains(&pass) && !dump.contains(&rpass), "{dump}");
        assert!(!dump.contains("svc_user"), "{dump}");
        assert!(dump.contains("db.example:5432/rome_via"), "host and db stay visible: {dump}");
        assert_eq!(&*cfg.db_url, db.as_str(), "the real value still reaches the connect call");
    }

    #[test]
    fn a_parse_error_never_echoes_the_credentialed_url() {
        let (db, pass) = secret_url("postgres");
        // chain_id is a number: the URL in it is the offending value of the error.
        let err = ViaApiConfig::parse_toml(&format!("chain_id = \"{db}\"\ndb_url = \"{db}\"\n"))
            .expect_err("wrong type");
        let msg = format!("{err:#}");
        assert!(!msg.contains(&pass) && !msg.contains("svc_user"), "{msg}");
    }
}

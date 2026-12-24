//! Proxy-name worker (`[features] proxy_name_resolution`, off by default).
//!
//! An upgradeable app deploys a proxy and keeps its logic in an implementation, so
//! the proxy shows no name (its `name()` reverts) or the generic name of the proxy
//! contract ("TransparentUpgradeableProxy"). With the switch on, a contract that is
//! an EIP-1967 proxy is named after its implementation, `"<Name> (proxy)"`, where
//! `<Name>` is the implementation's Sourcify-verified name, else its on-chain name.
//!
//! ## Which contracts, and how often
//!
//! Only contracts without a better name: `has_code`, not `registry`, no stored
//! `name()`/`symbol()`, and either no label at all or a `verified`/`proxy` one (for
//! a proxy the verified name is the proxy contract's own). A contract found NOT to be
//! a proxy is stamped once (`proxy_checked_at` set, `proxy_impl` NULL) and never read
//! again: a proxy's slots are set when it is deployed. A proxy (`proxy_impl` set) is
//! re-read at most once per `verified_labels::RECHECK_TTL_SECS` (24 h), so an
//! implementation verified after the first read names the proxy within a day, and
//! an upgrade is followed on the same clock. Candidates are ordered by traffic
//! (`address_stats.tx_count`, busiest first), then never-read before stale, so the
//! contracts people look at are named first. Each read is one `eth_getStorageAt`
//! of the implementation slot, plus (only when that is empty) one of the beacon slot
//! and one `eth_call` of the beacon's `implementation()`; naming adds one Sourcify
//! request and, when it is not verified, a `name()`/`symbol()` call on the
//! implementation. Requests are spaced by `verified_labels::RATE_GAP` and at most
//! `PROXY_BATCH_MAX` contracts are read per poll, so the RPC load is the verified-labels
//! worker's. (The candidate query itself reads every has_code, non-registry row whose
//! stamp is NULL or older than the TTL, stamped non-proxies included, because the
//! partial index cannot see `proxy_impl`; only its result is bounded.)
//!
//! ## Write
//!
//! `provenance = "proxy"` (rank of `verified`, see `label_provenance`), through the
//! rank guard, so a registry label is never touched. The verified-labels worker
//! never selects a `proxy` row, so the two workers cannot flip a label back and forth.
//! `proxy_impl` keeps the implementation address (served by the API) even when the
//! implementation has no name yet.
//!
//! Outage vs. answer, as in `verified_labels`: a transport error, a non-2xx or a
//! Sourcify transient is not stamped, so the contract is a candidate again next poll.

use std::time::Duration;

use sqlx::PgPool;
use tracing::{debug, info, warn};

use super::contract_labels::normalize_label;
use super::label_provenance::{self, PROVENANCE_PROXY};
use super::metadata;
use super::verified_labels::{fetch_verify_outcome, VerifyOutcome, RATE_GAP, RECHECK_TTL_SECS};

/// EIP-1967 implementation slot: `bytes32(uint256(keccak256("eip1967.proxy.implementation")) - 1)`.
pub const SLOT_IMPLEMENTATION: &str =
    "0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc";
/// EIP-1967 beacon slot: `bytes32(uint256(keccak256("eip1967.proxy.beacon")) - 1)`.
pub const SLOT_BEACON: &str = "0xa3f0ad74e5423aebfd80d3ef4346578335a9a72aeaee59ff6cb3582b35133d50";
/// `implementation()` of an `IBeacon`.
const SEL_BEACON_IMPLEMENTATION: &str = "0x5c60da1b";
const SEL_NAME: &str = "0x06fdde03";
const SEL_SYMBOL: &str = "0x95d89b41";

/// Contracts read per poll, whatever `batch_size` is.
pub const PROXY_BATCH_MAX: i64 = 50;

/// Candidates for a proxy read: see the module doc. Never-read contracts, then stale
/// proxies (`proxy_impl` set); a contract stamped as not a proxy (`proxy_impl` NULL) is
/// never selected again. Contracts with traffic (`address_stats.tx_count`) come first,
/// busiest first, then those without a stats row. The traffic is a correlated subquery on
/// `address_stats`'s primary key, so the plan is one key lookup per candidate row by
/// construction, never a join that reads the whole table. The partial index
/// `ix_contract_labels_proxy_candidates` (migration 0238) narrows the candidates; each poll
/// still reads all of them, and what shrinks over time is the result.
pub fn proxy_candidates_sql() -> &'static str {
    r#"
    SELECT cl.address
      FROM rome_via.contract_labels cl
     WHERE cl.chain_id = $1
       AND cl.has_code = true
       AND cl.provenance <> 'registry'
       AND COALESCE(btrim(cl.raw_name), '') = ''
       AND COALESCE(btrim(cl.raw_symbol), '') = ''
       AND (cl.display_label IS NULL OR cl.provenance IN ('verified', 'proxy'))
       AND (cl.proxy_checked_at IS NULL
            OR (cl.proxy_impl IS NOT NULL
                AND cl.proxy_checked_at < NOW() - ($2 * INTERVAL '1 second')))
     ORDER BY COALESCE((SELECT s.tx_count
                          FROM rome_via.address_stats s
                         WHERE s.chain_id = cl.chain_id AND s.address = cl.address), 0) DESC,
              cl.proxy_checked_at ASC NULLS FIRST,
              cl.address ASC
     LIMIT $3
    "#
}

/// The address a 32-byte storage word or `eth_call` return holds: `0x` + 64 hex
/// digits whose upper 12 bytes are zero and whose lower 20 are not. `None` for an
/// empty slot, a word that is not an address, or malformed hex. Lowercase.
pub fn address_from_word(word: &str) -> Option<String> {
    let hex = word.trim().strip_prefix("0x")?;
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let (upper, addr) = hex.split_at(24);
    if upper.bytes().any(|b| b != b'0') || addr.bytes().all(|b| b == b'0') {
        return None;
    }
    Some(format!("0x{}", addr.to_ascii_lowercase()))
}

/// The label of a proxy named after its implementation.
pub fn proxy_label(implementation_name: &str) -> String {
    let name = implementation_name.trim();
    if name.ends_with("(proxy)") {
        name.to_string()
    } else {
        format!("{name} (proxy)")
    }
}

/// What the slots say about one contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProxyRead {
    /// Both slots are empty: not an EIP-1967 proxy.
    NotProxy,
    /// The implementation address (lowercase).
    Proxy(String),
    /// A read failed: nothing is known this pass.
    Transient,
}

async fn rpc(
    client: &reqwest::Client,
    url: &str,
    method: &str,
    params: serde_json::Value,
) -> Option<serde_json::Value> {
    let body = serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let resp = client.post(url).json(&body).send().await.ok()?;
    resp.json().await.ok()
}

/// `eth_getStorageAt`: `Some(word)` on an answer, `None` on a transport failure or an RPC error.
async fn storage_at(client: &reqwest::Client, url: &str, addr: &str, slot: &str) -> Option<String> {
    let v = rpc(client, url, "eth_getStorageAt", serde_json::json!([addr, slot, "latest"])).await?;
    v.get("result")?.as_str().map(String::from)
}

/// Whether a JSON-RPC `error` object is an execution revert (an answer from the contract):
/// code 3, or a message that says so. Any other error (a proxy or node failure) is not.
pub fn is_execution_revert(error: &serde_json::Value) -> bool {
    error.get("code").and_then(|c| c.as_i64()) == Some(3)
        || error
            .get("message")
            .and_then(|m| m.as_str())
            .is_some_and(|m| m.to_ascii_lowercase().contains("revert"))
}

/// An `eth_call` that returns one word: `Some(Some(word))` on a result, `Some(None)` on an
/// execution revert (an answer), `None` on a transport failure or any other RPC error.
async fn call_word(
    client: &reqwest::Client,
    url: &str,
    to: &str,
    data: &str,
) -> Option<Option<String>> {
    let v = rpc(
        client,
        url,
        "eth_call",
        serde_json::json!([{"to": to, "data": data}, "latest"]),
    )
    .await?;
    if let Some(error) = v.get("error") {
        return is_execution_revert(error).then_some(None);
    }
    Some(v.get("result").and_then(|r| r.as_str()).map(String::from))
}

/// Read the implementation of `addr`: the EIP-1967 implementation slot, else the
/// beacon slot and the beacon's `implementation()`.
pub async fn read_proxy(client: &reqwest::Client, proxy_url: &str, addr: &str) -> ProxyRead {
    let Some(word) = storage_at(client, proxy_url, addr, SLOT_IMPLEMENTATION).await else {
        return ProxyRead::Transient;
    };
    if let Some(implementation) = address_from_word(&word) {
        return ProxyRead::Proxy(implementation);
    }
    let Some(word) = storage_at(client, proxy_url, addr, SLOT_BEACON).await else {
        return ProxyRead::Transient;
    };
    let Some(beacon) = address_from_word(&word) else {
        return ProxyRead::NotProxy;
    };
    match call_word(client, proxy_url, &beacon, SEL_BEACON_IMPLEMENTATION).await {
        None => ProxyRead::Transient,
        Some(ret) => match ret.as_deref().and_then(address_from_word) {
            Some(implementation) => ProxyRead::Proxy(implementation),
            // A beacon whose `implementation()` reverts or returns no address names nothing.
            None => ProxyRead::NotProxy,
        },
    }
}

/// What an implementation is called.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImplName {
    Name(String),
    /// Neither verified nor named on-chain (yet).
    Unnamed,
    /// Sourcify could not answer this pass.
    Transient,
}

/// The implementation's verified name, else its on-chain label ([`normalize_label`] of
/// `name()`/`symbol()`).
pub async fn implementation_name(
    client: &reqwest::Client,
    proxy_url: &str,
    verifier_url: Option<&str>,
    chain_id: i64,
    implementation: &str,
) -> ImplName {
    if let Some(verifier_url) = verifier_url {
        match fetch_verify_outcome(client, verifier_url, chain_id, implementation).await {
            VerifyOutcome::Verified(name) => return ImplName::Name(name),
            VerifyOutcome::Transient => return ImplName::Transient,
            VerifyOutcome::NotVerified => {}
        }
    }
    let name = metadata::eth_call_string_public(client, proxy_url, implementation, SEL_NAME)
        .await
        .unwrap_or_default();
    let symbol = metadata::eth_call_string_public(client, proxy_url, implementation, SEL_SYMBOL)
        .await
        .unwrap_or_default();
    match normalize_label(&name, &symbol, "").0 {
        Some(label) => ImplName::Name(label),
        None => ImplName::Unnamed,
    }
}

/// Rank-guarded write of a proxy's label and implementation.
pub async fn upsert_proxy(pool: &PgPool, chain_id: i64, address: &str, label: &str, implementation: &str) {
    let sql = format!(
        r#"
        INSERT INTO rome_via.contract_labels
            (chain_id, address, display_label, has_code, provenance, proxy_impl, proxy_checked_at, updated_at)
        VALUES ($1, $2, $3, true, '{PROVENANCE_PROXY}', $4, NOW(), NOW())
        ON CONFLICT (chain_id, address) DO UPDATE
          SET display_label    = EXCLUDED.display_label,
              has_code         = EXCLUDED.has_code,
              provenance       = EXCLUDED.provenance,
              proxy_impl       = EXCLUDED.proxy_impl,
              proxy_checked_at = EXCLUDED.proxy_checked_at,
              updated_at       = NOW()
        WHERE {}
        "#,
        label_provenance::GUARD_WHERE_CLAUSE
    );
    match sqlx::query(&sql)
        .bind(chain_id)
        .bind(address)
        .bind(label)
        .bind(implementation)
        .execute(pool)
        .await
    {
        Ok(r) if r.rows_affected() > 0 => info!(%address, %label, %implementation, "labeled proxy"),
        // The guard refused (the row became `registry`): only stamp it, so it is not re-read every poll.
        Ok(_) => stamp_proxy_checked(pool, chain_id, address, Some(implementation)).await,
        Err(e) => warn!(%address, error = %e, "failed to store proxy label"),
    }
}

/// Stamp a contract as read, with its implementation (`None` = not a proxy), without
/// touching its label.
pub async fn stamp_proxy_checked(
    pool: &PgPool,
    chain_id: i64,
    address: &str,
    implementation: Option<&str>,
) {
    let res = sqlx::query(
        "UPDATE rome_via.contract_labels
            SET proxy_checked_at = NOW(), proxy_impl = $3, updated_at = NOW()
          WHERE chain_id = $1 AND address = $2",
    )
    .bind(chain_id)
    .bind(address)
    .bind(implementation)
    .execute(pool)
    .await;
    if let Err(e) = res {
        warn!(%address, error = %e, "failed to stamp proxy_checked_at");
    }
}

pub async fn run(
    pool: PgPool,
    chain_id: i64,
    enabled: bool,
    proxy_url: String,
    verifier_url: Option<String>,
    poll_interval: Duration,
    batch_size: i64,
) -> anyhow::Result<()> {
    if !enabled {
        info!(worker = "proxy_names", "[features] proxy_name_resolution is off; worker disabled");
        return Ok(());
    }
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .user_agent("rome-via-enrich/0.1")
        .build()?;
    let batch = batch_size.clamp(1, PROXY_BATCH_MAX);
    info!(worker = "proxy_names", batch, "worker enabled");

    loop {
        let rows: Vec<(String,)> = match sqlx::query_as(proxy_candidates_sql())
            .bind(chain_id)
            .bind(RECHECK_TTL_SECS)
            .bind(batch)
            .fetch_all(&pool)
            .await
        {
            Ok(rows) => rows,
            Err(e) => {
                warn!(chain_id, error = %e, "proxy candidates query failed; skipping this poll");
                Vec::new()
            }
        };
        if rows.is_empty() {
            tokio::time::sleep(poll_interval).await;
            continue;
        }
        for (address,) in rows {
            match read_proxy(&client, &proxy_url, &address).await {
                ProxyRead::Transient => {
                    debug!(%address, "proxy read transient failure; retrying next poll");
                }
                ProxyRead::NotProxy => stamp_proxy_checked(&pool, chain_id, &address, None).await,
                ProxyRead::Proxy(implementation) => {
                    match implementation_name(
                        &client,
                        &proxy_url,
                        verifier_url.as_deref(),
                        chain_id,
                        &implementation,
                    )
                    .await
                    {
                        ImplName::Name(name) => {
                            upsert_proxy(&pool, chain_id, &address, &proxy_label(&name), &implementation)
                                .await
                        }
                        ImplName::Unnamed => {
                            stamp_proxy_checked(&pool, chain_id, &address, Some(&implementation)).await
                        }
                        ImplName::Transient => {
                            debug!(%address, "implementation name transient failure; retrying next poll");
                        }
                    }
                }
            }
            tokio::time::sleep(RATE_GAP).await;
        }
        tokio::time::sleep(poll_interval).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LENDER_IMPL_WORD: &str =
        "0x00000000000000000000000056cc14735053405d202b8f9b2ff321cdd4119e14";

    #[test]
    fn slot_constants_are_the_eip1967_values() {
        // keccak256("eip1967.proxy.implementation") - 1 and keccak256("eip1967.proxy.beacon") - 1.
        use sha3::{Digest, Keccak256};
        for (label, slot) in [
            ("eip1967.proxy.implementation", SLOT_IMPLEMENTATION),
            ("eip1967.proxy.beacon", SLOT_BEACON),
        ] {
            let h = Keccak256::digest(label.as_bytes());
            let mut n = [0u8; 32];
            n.copy_from_slice(&h);
            // subtract 1 (big-endian)
            for i in (0..32).rev() {
                if n[i] == 0 {
                    n[i] = 0xff;
                } else {
                    n[i] -= 1;
                    break;
                }
            }
            let hex: String = n.iter().map(|b| format!("{b:02x}")).collect();
            assert_eq!(slot, format!("0x{hex}"), "{label}");
        }
    }

    #[test]
    fn address_from_word_reads_the_low_20_bytes() {
        assert_eq!(
            address_from_word(LENDER_IMPL_WORD).as_deref(),
            Some("0x56cc14735053405d202b8f9b2ff321cdd4119e14")
        );
        // upper case in, lower case out
        assert_eq!(
            address_from_word("0x000000000000000000000000FA2F8DBF0D9AD99F11B900CB469B7867D9284364")
                .as_deref(),
            Some("0xfa2f8dbf0d9ad99f11b900cb469b7867d9284364")
        );
    }

    #[test]
    fn address_from_word_rejects_empty_dirty_and_malformed_words() {
        assert_eq!(address_from_word(&format!("0x{}", "0".repeat(64))), None);
        // upper bytes set: not an address
        assert_eq!(
            address_from_word("0x01000000000000000000000056cc14735053405d202b8f9b2ff321cdd4119e14"),
            None
        );
        assert_eq!(address_from_word("0x"), None);
        assert_eq!(address_from_word("0x1234"), None);
        assert_eq!(address_from_word(&format!("0x{}", "g".repeat(64))), None);
        assert_eq!(address_from_word(LENDER_IMPL_WORD.trim_start_matches("0x")), None);
    }

    #[test]
    fn proxy_label_marks_the_name_once() {
        assert_eq!(proxy_label("LenderV2"), "LenderV2 (proxy)");
        assert_eq!(proxy_label("  LenderV2 "), "LenderV2 (proxy)");
        assert_eq!(proxy_label("LenderV2 (proxy)"), "LenderV2 (proxy)");
    }

    #[test]
    fn candidates_sql_targets_only_unnamed_non_registry_contracts() {
        let q = proxy_candidates_sql();
        assert!(q.contains("cl.has_code = true"), "{q}");
        assert!(q.contains("cl.provenance <> 'registry'"), "{q}");
        assert!(q.contains("COALESCE(btrim(cl.raw_name), '') = ''"), "{q}");
        assert!(q.contains("COALESCE(btrim(cl.raw_symbol), '') = ''"), "{q}");
        assert!(q.contains("cl.display_label IS NULL OR cl.provenance IN ('verified', 'proxy')"), "{q}");
        assert!(q.contains("cl.proxy_checked_at"), "must key on staleness: {q}");
        assert!(q.contains("LIMIT $3"), "must be bounded: {q}");
    }

    #[test]
    fn candidates_sql_rechecks_only_proxies_and_orders_by_traffic() {
        let q = proxy_candidates_sql();
        // A stamped non-proxy (proxy_impl NULL) can only be selected through the TTL branch,
        // which requires proxy_impl.
        assert!(q.contains("cl.proxy_impl IS NOT NULL"), "the TTL branch must require proxy_impl: {q}");
        let order = q.split("ORDER BY").nth(1).expect("ordered");
        assert!(order.trim_start().starts_with("COALESCE((SELECT s.tx_count"), "traffic first: {q}");
        // A correlated lookup keeps a contract with no stats row, and is a key lookup per row.
        assert!(!q.contains("JOIN"), "traffic must be a per-row key lookup, not a join: {q}");
        assert!(
            q.contains("s.chain_id = cl.chain_id AND s.address = cl.address"),
            "must use address_stats' primary key: {q}"
        );
        assert!(q.contains(", 0) DESC"), "no stats row counts as zero traffic: {q}");
    }

    #[test]
    fn only_an_execution_revert_counts_as_an_answer() {
        use serde_json::json;
        assert!(is_execution_revert(&json!({"code": 3, "message": "x"})));
        assert!(is_execution_revert(&json!({"code": -32000, "message": "Execution Reverted: 0x"})));
        assert!(is_execution_revert(&json!({"message": "VM Exception: revert"})));
        assert!(!is_execution_revert(&json!({"code": -32603, "message": "internal error"})));
        assert!(!is_execution_revert(&json!({"code": -32005, "message": "rate limit exceeded"})));
        assert!(!is_execution_revert(&json!("oops")));
    }
}

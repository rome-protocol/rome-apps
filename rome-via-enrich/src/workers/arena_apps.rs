//! Arena app-name worker (`[features] arena_app_names`, off by default).
//!
//! A builder registers an app in Arena and links a contract by signing with the
//! deployer wallet, so the app name and the contract are tied by the deployer's key.
//! Arena owns that data and publishes it in its public gallery; this worker reads the
//! gallery on a slow cadence and stores the app name beside the contract in
//! `contract_labels.app_name`, for the API to return. Nothing here knows an app.
//!
//! ## What is read
//!
//! `GET {arena_apps_url}?page=N`, pages of 24 apps (`has_more` says if another follows),
//! at most [`MAX_PAGES`] pages and one pass per `arena_apps_poll_secs` (default one
//! hour), the pages spaced by `verified_labels::RATE_GAP`. Today that is two requests an
//! hour. A contract is taken only when
//! * its app's website review is not pending: `link_state` is absent (an app with no
//!   website has nothing to review, and the gallery lists it publicly) or `"cleared"`;
//! * the contract is on this Via's chain: `contracts[].chain` equals `arena_chain_slug`
//!   (the registry slug, e.g. `hadrian`; Arena names a chain by slug, not by id);
//! * the deployer signed: `verified_at` is set (a Solana program is listed without
//!   proof and has no 20-byte address);
//! * the address belongs to one app only (two apps claiming one address name neither).
//!
//! The name is Arena's text, so it is trimmed, stripped of control characters and cut to
//! [`NAME_MAX_CHARS`].
//!
//! ## Write
//!
//! `app_name` only; no label, provenance or rank is touched. Names that Arena no longer
//! lists are cleared, but only after a complete read (every page, at least one app); a
//! failed or partial read changes nothing and is retried after [`RETRY_SECS`].

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use serde_json::Value;
use sqlx::PgPool;
use tracing::{info, warn};

use super::verified_labels::RATE_GAP;

/// Pages read per gallery pass (240 apps at 24 a page).
pub const MAX_PAGES: u32 = 10;
/// Longest app name stored, in characters.
pub const NAME_MAX_CHARS: usize = 48;
/// Wait after a failed pass.
pub const RETRY_SECS: u64 = 300;

/// Whether an app's contracts may be named: the website review is not pending.
pub fn app_visible(link_state: Option<&str>) -> bool {
    matches!(link_state, None | Some("cleared"))
}

/// Arena's app name, made safe to show: trimmed, control characters dropped, whitespace
/// runs collapsed, cut to [`NAME_MAX_CHARS`]. `None` when nothing is left.
pub fn clean_app_name(raw: &str) -> Option<String> {
    let kept: String = raw.chars().filter(|c| !c.is_control() || c.is_whitespace()).collect();
    let name = kept.split_whitespace().collect::<Vec<_>>().join(" ");
    let name: String = name.chars().take(NAME_MAX_CHARS).collect();
    let name = name.trim().to_string();
    if name.is_empty() {
        None
    } else {
        Some(name)
    }
}

/// A `0x` + 40 hex address, lowercased.
fn evm_address(raw: &str) -> Option<String> {
    let hex = raw.strip_prefix("0x")?;
    if hex.len() == 40 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(format!("0x{}", hex.to_ascii_lowercase()))
    } else {
        None
    }
}

/// One gallery page: the `(address, app name)` pairs this Via may name, whether the
/// gallery has another page, and how many apps the page listed. `None` when the body is
/// not a gallery page (no `apps` array).
pub fn parse_page(body: &Value, chain_slug: &str) -> Option<(Vec<(String, String)>, bool, usize)> {
    let apps = body.get("apps")?.as_array()?;
    let has_more = body.get("has_more").and_then(Value::as_bool).unwrap_or(false);
    let mut out = Vec::new();
    for app in apps {
        if !app_visible(app.get("link_state").and_then(Value::as_str)) {
            continue;
        }
        let Some(name) = app.get("name").and_then(Value::as_str).and_then(clean_app_name) else {
            continue;
        };
        let Some(contracts) = app.get("contracts").and_then(Value::as_array) else {
            continue;
        };
        for c in contracts {
            let on_chain = c
                .get("chain")
                .and_then(Value::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case(chain_slug));
            let proven = c.get("verified_at").is_some_and(|v| !v.is_null());
            if !on_chain || !proven {
                continue;
            }
            if let Some(addr) = c.get("address").and_then(Value::as_str).and_then(evm_address) {
                out.push((addr, name.clone()));
            }
        }
    }
    Some((out, has_more, apps.len()))
}

/// What a pass read.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Gallery {
    /// Address -> app name, only for addresses that one app claims.
    pub names: BTreeMap<String, String>,
    /// Every page was read (`has_more` was false on the last) and the gallery was not empty.
    pub complete: bool,
}

/// Fold page results into a [`Gallery`]; an address claimed by two apps is dropped.
pub fn fold_pages(pages: Vec<(Vec<(String, String)>, bool, usize)>) -> Gallery {
    let mut names: BTreeMap<String, String> = BTreeMap::new();
    let mut contested: BTreeSet<String> = BTreeSet::new();
    let mut listed = 0usize;
    let mut complete = true;
    for (pairs, has_more, apps) in pages {
        listed += apps;
        complete = !has_more;
        for (addr, name) in pairs {
            match names.get(&addr) {
                Some(existing) if *existing != name => {
                    contested.insert(addr);
                }
                _ => {
                    names.insert(addr, name);
                }
            }
        }
    }
    for addr in &contested {
        names.remove(addr);
    }
    Gallery { names, complete: complete && listed > 0 }
}

/// Read the gallery, `Err` on any failed page (nothing is returned from a partial read).
pub async fn fetch_gallery(
    client: &reqwest::Client,
    url: &str,
    chain_slug: &str,
) -> Result<Gallery, String> {
    let mut pages = Vec::new();
    for page in 1..=MAX_PAGES {
        let resp = client
            .get(url)
            .query(&[("page", page)])
            .send()
            .await
            .map_err(|e| format!("request failed: {}", e.without_url()))?;
        if !resp.status().is_success() {
            return Err(format!("status {}", resp.status()));
        }
        let body: Value = resp.json().await.map_err(|e| format!("not JSON: {}", e.without_url()))?;
        let parsed = parse_page(&body, chain_slug).ok_or("no `apps` array in the response")?;
        let more = parsed.1;
        pages.push(parsed);
        if !more {
            break;
        }
        tokio::time::sleep(RATE_GAP).await;
    }
    Ok(fold_pages(pages))
}

/// Store the names; with `complete`, clear the names Arena no longer lists.
pub async fn apply(pool: &PgPool, chain_id: i64, gallery: &Gallery) -> Result<(u64, u64), sqlx::Error> {
    let addrs: Vec<String> = gallery.names.keys().cloned().collect();
    let names: Vec<String> = gallery.names.values().cloned().collect();
    let set = sqlx::query(
        "INSERT INTO rome_via.contract_labels (chain_id, address, app_name, updated_at)
         SELECT $1, t.a, t.n, NOW() FROM UNNEST($2::text[], $3::text[]) AS t(a, n)
         ON CONFLICT (chain_id, address) DO UPDATE
           SET app_name = EXCLUDED.app_name, updated_at = NOW()
         WHERE rome_via.contract_labels.app_name IS DISTINCT FROM EXCLUDED.app_name",
    )
    .bind(chain_id)
    .bind(&addrs)
    .bind(&names)
    .execute(pool)
    .await?
    .rows_affected();
    let cleared = if gallery.complete {
        sqlx::query(
            "UPDATE rome_via.contract_labels SET app_name = NULL, updated_at = NOW()
              WHERE chain_id = $1 AND app_name IS NOT NULL AND address <> ALL($2::text[])",
        )
        .bind(chain_id)
        .bind(&addrs)
        .execute(pool)
        .await?
        .rows_affected()
    } else {
        0
    };
    Ok((set, cleared))
}

pub async fn run(
    pool: PgPool,
    chain_id: i64,
    enabled: bool,
    url: Option<String>,
    chain_slug: Option<String>,
    poll: Duration,
) -> anyhow::Result<()> {
    let (true, Some(url), Some(chain_slug)) = (enabled, url, chain_slug) else {
        info!(worker = "arena_apps", "[features] arena_app_names is off (or no URL/slug); worker disabled");
        return Ok(());
    };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .user_agent("Rome Protocol")
        .build()?;
    info!(worker = "arena_apps", %chain_slug, poll_secs = poll.as_secs(), "worker enabled");
    loop {
        let wait = match fetch_gallery(&client, &url, &chain_slug).await {
            Ok(g) => match apply(&pool, chain_id, &g).await {
                Ok((set, cleared)) => {
                    info!(named = g.names.len(), set, cleared, complete = g.complete, "arena app names applied");
                    poll
                }
                Err(e) => {
                    warn!(error = %e, "arena app names: write failed");
                    Duration::from_secs(RETRY_SECS)
                }
            },
            Err(e) => {
                warn!(error = %e, "arena app names: gallery read failed; keeping the stored names");
                Duration::from_secs(RETRY_SECS)
            }
        };
        tokio::time::sleep(wait).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn app(name: &str, state: Option<&str>, contracts: Vec<Value>) -> Value {
        let mut a = json!({"name": name, "contracts": contracts});
        if let Some(s) = state {
            a["link_state"] = json!(s);
        }
        a
    }
    fn contract(chain: &str, addr: &str, proven: bool) -> Value {
        json!({"chain": chain, "address": addr, "deployer": "0x1", "verified_at": if proven { json!("2026-11-12T10:00:00Z") } else { Value::Null }})
    }
    const A: &str = "0x000000000000000000000000000000000000a001";
    const B: &str = "0x000000000000000000000000000000000000a002";

    #[test]
    fn only_cleared_or_website_less_apps_are_visible() {
        assert!(app_visible(None));
        assert!(app_visible(Some("cleared")));
        assert!(!app_visible(Some("under_review")));
        assert!(!app_visible(Some("hidden")));
        assert!(!app_visible(Some("not_checked")));
    }

    #[test]
    fn names_are_cleaned_and_capped() {
        assert_eq!(clean_app_name("  Lender \n"), Some("Lender".into()));
        assert_eq!(clean_app_name("Ro\u{0}me\u{7}  Pay"), Some("Rome Pay".into()));
        assert_eq!(clean_app_name(" \t "), None);
        assert_eq!(clean_app_name(&"x".repeat(100)).unwrap().chars().count(), NAME_MAX_CHARS);
    }

    #[test]
    fn a_page_keeps_proven_contracts_of_this_chain_in_visible_apps() {
        let body = json!({"page": 1, "has_more": false, "apps": [
            app("Lender", Some("cleared"), vec![contract("hadrian", A, true)]),
            app("Pending", Some("under_review"), vec![contract("hadrian", B, true)]),
            app("Other chain", None, vec![contract("solana", "RPTWwELX", true), contract("rubicon", B, true)]),
            app("Unproven", None, vec![contract("hadrian", B, false)]),
            app("Bad address", None, vec![contract("hadrian", "0x12", true)]),
        ]});
        let (pairs, more, listed) = parse_page(&body, "hadrian").unwrap();
        assert_eq!(pairs, vec![(A.to_string(), "Lender".to_string())]);
        assert!(!more);
        assert_eq!(listed, 5);
    }

    #[test]
    fn an_address_is_lowercased() {
        let upper = format!("0x{}", A[2..].to_uppercase());
        let body = json!({"apps": [app("T", None, vec![contract("Hadrian", &upper, true)])]});
        assert_eq!(parse_page(&body, "hadrian").unwrap().0, vec![(A.to_string(), "T".to_string())]);
    }

    #[test]
    fn a_body_without_apps_is_not_a_page() {
        assert!(parse_page(&json!({"error": "nope"}), "hadrian").is_none());
        assert!(parse_page(&json!({"apps": "x"}), "hadrian").is_none());
    }

    #[test]
    fn an_address_two_apps_claim_is_named_by_neither() {
        let g = fold_pages(vec![(
            vec![(A.into(), "One".into()), (B.into(), "Two".into()), (A.into(), "Three".into())],
            false,
            3,
        )]);
        assert_eq!(g.names, BTreeMap::from([(B.to_string(), "Two".to_string())]));
        assert!(g.complete);
    }

    #[test]
    fn a_read_is_complete_only_when_the_last_page_ends_it_and_apps_exist() {
        assert!(!fold_pages(vec![(vec![], true, 24)]).complete, "has_more on the last page read");
        assert!(!fold_pages(vec![(vec![], false, 0)]).complete, "an empty gallery clears nothing");
        assert!(fold_pages(vec![(vec![], true, 24), (vec![], false, 4)]).complete);
    }
}

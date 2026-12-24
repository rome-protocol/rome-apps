//! Names that rome-via-enrich stores beside a contract label and that only show when their
//! switch is on: the Arena app name (`[features] arena_app_names`) and the implementation
//! of a proxy (`[features] proxy_name_resolution`).
//!
//! Each lookup is a separate, best-effort query that does not run at all with its switch
//! off, so the existing queries and every response stay as they were, and an API started
//! before the enrich migration that adds the columns is not affected. A failed lookup
//! leaves the field out.

use std::collections::HashMap;

use sqlx::Row;

use crate::api::models::Tx;
use crate::state::AppState;

/// `address -> app name` for the addresses (lowercase) that have one. Empty with the switch off.
pub async fn app_names(state: &AppState, addrs: &[String]) -> HashMap<String, String> {
    if !state.arena_app_names || addrs.is_empty() {
        return HashMap::new();
    }
    match sqlx::query(
        "SELECT address, app_name FROM rome_via.contract_labels
          WHERE chain_id = $1 AND address = ANY($2) AND app_name IS NOT NULL",
    )
    .bind(state.chain_id)
    .bind(addrs)
    .fetch_all(&state.db)
    .await
    {
        Ok(rows) => rows
            .into_iter()
            .filter_map(|r| Some((r.try_get::<String, _>("address").ok()?, r.try_get::<String, _>("app_name").ok()?)))
            .collect(),
        Err(e) => {
            tracing::warn!(error = %e, "app name lookup failed; field left out");
            HashMap::new()
        }
    }
}

/// Fill `to_app_name` on a page of txs: one query for the distinct `to` addresses.
pub async fn attach_to_app_names(state: &AppState, txs: &mut [Tx]) {
    if !state.arena_app_names {
        return;
    }
    let mut addrs: Vec<String> = txs
        .iter()
        .filter_map(|t| t.to.as_ref().map(|a| a.to_ascii_lowercase()))
        .collect();
    addrs.sort();
    addrs.dedup();
    let names = app_names(state, &addrs).await;
    if names.is_empty() {
        return;
    }
    for t in txs.iter_mut() {
        t.to_app_name = t.to.as_ref().and_then(|a| names.get(&a.to_ascii_lowercase()).cloned());
    }
}

/// `(app_name, proxy_impl)` of one address, each `None` when its switch is off or nothing is stored.
pub async fn address_names(state: &AppState, addr: &str) -> (Option<String>, Option<String>) {
    if !state.arena_app_names && !state.proxy_name_resolution {
        return (None, None);
    }
    let row = sqlx::query(
        "SELECT app_name, proxy_impl FROM rome_via.contract_labels
          WHERE chain_id = $1 AND address = $2",
    )
    .bind(state.chain_id)
    .bind(addr)
    .fetch_optional(&state.db)
    .await;
    match row {
        Ok(Some(r)) => (
            state
                .arena_app_names
                .then(|| r.try_get::<Option<String>, _>("app_name").ok().flatten())
                .flatten(),
            state
                .proxy_name_resolution
                .then(|| r.try_get::<Option<String>, _>("proxy_impl").ok().flatten())
                .flatten(),
        ),
        Ok(None) => (None, None),
        Err(e) => {
            tracing::warn!(error = %e, "address name lookup failed; fields left out");
            (None, None)
        }
    }
}

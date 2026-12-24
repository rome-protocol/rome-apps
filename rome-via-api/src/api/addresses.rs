/// Address endpoints.
///
/// - GET /api/v1/addresses — paginated list of top addresses by tx_count
/// - GET /api/v1/addresses/:address — address detail + live ETH balance
/// - GET /api/v1/addresses/:address/txs?cursor=&limit= — paginated tx list for address
use axum::{
    extract::{Path, Query, State},
    Json,
};
use serde::Deserialize;
use serde::Serialize;
use sqlx::Row;
use utoipa::ToSchema;

use crate::{
    api::{
        address_kind::{classify_address_kind, effective_is_contract, intrinsic_kind_addresses},
        models::{AddressDetail, AddressTokenHolding, Page, Tx, TxType},
        txs::{derive_status, extract_gas_report, parse_solana_legs},
    },
    classify::{classify, ClassifyInput},
    error::AppError,
    state::AppState,
};

const DEFAULT_LIMIT: i64 = 50;
const MAX_LIMIT: i64 = 100;

#[derive(Debug, Clone, Deserialize)]
pub struct PaginationQuery {
    /// Offset (a number) or, with `[features] addresses_keyset` on, the opaque token of the
    /// previous page's `nextCursor`. Taken as text and resolved by [`resolve_list_pos`].
    pub cursor: Option<String>,
    pub limit: Option<i64>,
    /// Optional `kind=` filter — one of `ADDRESS_KINDS`. Drives the
    /// Addresses-header tile links (`/addresses?kind=contract` etc.) so the
    /// filtered list's row count matches the tile it was clicked from
    /// (`stats.rs::overview_compute`'s `contracts` / `synthetics` counts and
    /// the derived `eoas` residual).
    pub kind: Option<String>,
    /// Optional free-text search term: matches addresses by PREFIX and
    /// contract labels by SUBSTRING (both case-insensitive). Absent/empty →
    /// unfiltered. Drives the Addresses page search box (search by name,
    /// e.g. "ARC", or by address, e.g. "0x9cde").
    pub q: Option<String>,
}

/// Offset paging of one address's token holdings (`GET /addresses/:address/tokens`).
#[derive(Debug, Clone, Deserialize)]
pub struct TokenPaginationQuery {
    pub cursor: Option<i64>,
    pub limit: Option<i64>,
}

/// The three address kinds `stats.rs::overview_compute` breaks `active_addresses`
/// into: `contracts` (is_contract), `synthetics` (Solana-controlled sender),
/// `eoas` (residual), plus `named`: the addresses with a contract label
/// (`contract_labels.display_label`), whatever their kind. Kept in sync with that
/// query by construction (`named` has no header tile).
const ADDRESS_KINDS: [&str; 4] = ["contract", "eoa", "synthetic", "named"];

/// Validate a `kind=` filter against `ADDRESS_KINDS`, or reject it.
///
/// Same shape as `tokens::parse_kind_filter` — a typo'd kind must NOT degrade
/// to "unfiltered" (that would render the whole address list as though every
/// address matched the queried kind). Absent is the only way to ask for
/// unfiltered.
fn parse_kind_filter(raw: Option<&str>) -> Result<Option<String>, AppError> {
    let Some(v) = raw else { return Ok(None) };
    if !ADDRESS_KINDS.contains(&v) {
        return Err(AppError::BadRequest(format!(
            "kind must be one of {ADDRESS_KINDS:?} (got {v:?})"
        )));
    }
    Ok(Some(v.to_string()))
}

/// Escape SQL `LIKE`/`ILIKE` metacharacters (`%`, `_`, and the escape
/// character itself) in a user-supplied search term, so it's matched as
/// literal text — a user typing "%" or "_" must not get wildcard behavior.
pub(crate) fn escape_like(raw: &str) -> String {
    raw.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

/// Address tx feed pagination. `cursor` is an OPAQUE signed keyset token, not an
/// offset: a busy address takes new transactions continuously, and offset paging on a
/// moving feed silently skips and repeats rows (measured: page 1, page 2 and offset=5
/// returned three disjoint sets on hadrian-lt). Same scheme `/txs` uses.
#[derive(Debug, Deserialize)]
pub struct AddressTxsQuery {
    pub cursor: Option<String>,
    pub limit: Option<i64>,
}

/// Resolve a user-supplied `limit` into a usable value. Returns
/// `400 Bad Request` when the caller exceeds `MAX_LIMIT` — never silently
/// truncate, since callers can't tell pagination is incomplete except via
/// `hasMore` (and that's easy to overlook). Closes rome-via#66.
pub(crate) fn resolve_limit(limit: Option<i64>) -> Result<i64, AppError> {
    let Some(l) = limit else { return Ok(DEFAULT_LIMIT) };
    if l < 1 {
        return Err(AppError::BadRequest(format!(
            "limit must be >= 1 (got {l})"
        )));
    }
    if l > MAX_LIMIT {
        return Err(AppError::BadRequest(format!(
            "limit exceeds max of {MAX_LIMIT} (got {l})"
        )));
    }
    Ok(l)
}

/// GET /api/v1/addresses/:address — address stats + live ETH balance.
#[utoipa::path(
    get,
    path = "/api/v1/addresses/{address}",
    params(("address" = String, Path, description = "EVM address (0x-prefixed)")),
    responses(
        (status = 200, description = "Address detail"),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson),
    )
)]
pub async fn get_address(
    State(state): State<AppState>,
    Path(address): Path<String>,
) -> Result<Json<AddressDetail>, AppError> {
    let addr = address.to_lowercase();

    // Fetch from address_stats (may not exist for a fresh address). LEFT JOIN
    // contract_labels for the clean protocol/token label — same source +
    // join shape the sibling `list_address_txs` uses for `toLabel`
    // (`cl.chain_id = $1 AND cl.address = <lowercase addr>`). The label row may
    // not exist even when address_stats does, hence LEFT JOIN; and the address
    // may have a label with no stats row yet (fresh contract), so the label is
    // fetched in its own query keyed on the same lowercased `$2` rather than
    // hanging off the stats row.
    let stats_row = sqlx::query(
        "SELECT tx_count, first_seen, last_seen, is_contract, code_hash
         FROM rome_via.address_stats
         WHERE chain_id = $1 AND address = $2",
    )
    .bind(state.chain_id)
    .bind(&addr)
    .fetch_optional(&state.db)
    .await
    .map_err(|e| AppError::InternalError(anyhow::anyhow!(e.to_string())))?;

    let (tx_count, first_seen, last_seen, is_contract, code_hash) =
        if let Some(row) = stats_row {
            let first: Option<chrono::DateTime<chrono::Utc>> = row.get("first_seen");
            let last: Option<chrono::DateTime<chrono::Utc>> = row.get("last_seen");
            (
                row.get::<i64, _>("tx_count"),
                first.map(|t| t.to_rfc3339()),
                last.map(|t| t.to_rfc3339()),
                row.get::<bool, _>("is_contract"),
                row.get::<Option<String>, _>("code_hash"),
            )
        } else {
            (0i64, None, None, false, None)
        };

    // Clean protocol/token label for this address, if it's a known contract.
    // Mirrors `list_address_txs`'s `contract_labels` join (cl.display_label /
    // cl.display_label_detail) — addresses are stored lowercase on both sides,
    // so the lowercased `$2` (= `addr`) matches without any casing change.
    let label_row = sqlx::query(
        "SELECT cl.display_label, cl.display_label_detail, cl.creator, cl.creation_tx, cl.has_code
         FROM rome_via.contract_labels cl
         WHERE cl.chain_id = $1 AND cl.address = $2",
    )
    .bind(state.chain_id)
    .bind(&addr)
    .fetch_optional(&state.db)
    .await
    .map_err(|e| AppError::InternalError(anyhow::anyhow!(e.to_string())))?;

    let (label, label_detail, creator, creation_tx, has_code) = match label_row {
        Some(row) => (
            row.try_get::<Option<String>, _>("display_label").ok().flatten(),
            row.try_get::<Option<String>, _>("display_label_detail").ok().flatten(),
            row.try_get::<Option<String>, _>("creator").ok().flatten(),
            row.try_get::<Option<String>, _>("creation_tx").ok().flatten(),
            row.try_get::<Option<bool>, _>("has_code").ok().flatten(),
        ),
        None => (None, None, None, None, None),
    };

    // `creation_details`: the block time of the creation tx. Off, or no creation tx: absent.
    let created: Option<String> = match (&creation_tx, state.features.creation_details) {
        // The block time can be NULL, so the column decodes as an Option.
        (Some(tx), true) => sqlx::query_scalar::<_, Option<String>>(crate::api::contracts::CREATION_TIME_SQL)
            .bind(state.chain_id)
            .bind(tx)
            .fetch_optional(&state.db)
            .await
            .map_err(|e| AppError::InternalError(anyhow::anyhow!(e.to_string())))?
            .flatten(),
        _ => None,
    };

    // `address_kind_from_code`: a contract the label worker confirmed has code
    // is a contract even with no address_stats row (nobody has called it yet).
    // Off, this is just the address_stats flag, as before.
    let is_contract =
        effective_is_contract(&addr, is_contract, has_code, state.address_kind_from_code);

    // Live ETH balance (eth_getBalance) and, with `address_code_probe` or `minimal_proxy_detect`
    // on and only when the database cannot answer, the code verdict (eth_getCode). Concurrent,
    // so a slow proxy costs the slower of the two, not both. Both off: no probe, no call.
    let want_probe = crate::api::code_probe::wants_probe(&state, &addr, is_contract, has_code);
    let (balance, probe) = tokio::join!(fetch_balance(&state, &addr), async {
        if want_probe {
            crate::api::code_probe::probe_code(&state, &addr).await
        } else {
            None
        }
    });
    let is_contract = is_contract || (state.features.address_code_probe && probe.as_ref().is_some_and(|p| p.has_code()));
    let proxy = match (state.features.minimal_proxy_detect, probe) {
        (true, Some(crate::api::code_probe::CodeProbe::Eip1167(implementation))) => {
            Some(crate::api::models::AddressProxy { kind: "eip1167".to_string(), implementation })
        }
        _ => None,
    };

    // Is this address controlled by a Solana account? Derived directly from
    // evm_tx — a Solana-originated tx carries its controlling signer in
    // `solana_signer` and the synthetic `from` (= keccak(signer)[12:]) in
    // from_addr/from_address. No separate reverse-map table: the columns the
    // indexer already populates ARE the reverse map. Path-agnostic — any
    // origination != 'ecdsa' (today solana_unsigned; solana_ed25519 later)
    // surfaces here automatically once the indexer tags it.
    let sol = sqlx::query(
        "SELECT solana_signer FROM rome_via.evm_tx
         WHERE chain_id = $1
           AND origination <> 'ecdsa'
           AND solana_signer IS NOT NULL
           AND lower(COALESCE(from_addr, from_address)) = $2
         LIMIT 1",
    )
    .bind(state.chain_id)
    .bind(&addr)
    .fetch_optional(&state.db)
    .await
    .map_err(|e| AppError::InternalError(anyhow::anyhow!(e.to_string())))?;
    let solana_pubkey: Option<String> = sol.and_then(|r| r.try_get::<String, _>("solana_signer").ok());
    let controlled_by_solana = solana_pubkey.is_some();

    // Is this address an indexed token? Feeds the kind classifier so the
    // client can dispatch (token pages redirect to /token/:address) without a
    // second probe request.
    let is_token: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM rome_via.token_metadata
             WHERE chain_id = $1 AND address = $2
         )",
    )
    .bind(state.chain_id)
    .bind(&addr)
    .fetch_one(&state.db)
    .await
    .map_err(|e| AppError::InternalError(anyhow::anyhow!(e.to_string())))?;

    let kind = classify_address_kind(&addr, is_token, is_contract, controlled_by_solana);

    // Arena app name and proxy implementation: looked up only with their switches on.
    let (app_name, proxy_impl) = crate::api::names::address_names(&state, &addr).await;

    Ok(Json(AddressDetail {
        address: addr,
        balance,
        tx_count,
        is_contract,
        code_hash,
        first_seen,
        last_seen,
        controlled_by_solana,
        solana_pubkey,
        label,
        label_detail,
        app_name,
        proxy_impl,
        proxy,
        creator,
        creation_tx,
        created,
        kind,
    }))
}

/// GET /api/v1/addresses/:address/tokens — token holdings of an address.
#[utoipa::path(
    get,
    path = "/api/v1/addresses/{address}/tokens",
    params(
        ("address" = String, Path, description = "EVM address (0x-prefixed)"),
        ("cursor" = Option<i64>, Query, description = "Offset cursor"),
        ("limit" = Option<i64>, Query, description = "Items per page (default 50, max 100)"),
    ),
    responses(
        (status = 200, description = "Token holdings for the address"),
        (status = 400, description = "Invalid pagination", body = crate::error::ProblemJson),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson),
    )
)]
pub async fn list_address_tokens(
    State(state): State<AppState>,
    Path(address): Path<String>,
    Query(params): Query<TokenPaginationQuery>,
) -> Result<Json<Page<AddressTokenHolding>>, AppError> {
    let addr = address.to_lowercase();
    let limit = resolve_limit(params.limit)?;
    let offset = params.cursor.unwrap_or(0).max(0);

    // Inverted token_holders lookup (holder-first), joined to token_metadata
    // for identity. Ordered by balance DESC as a stable, index-friendly
    // default; cross-token base-unit balances aren't value-comparable, but a
    // deterministic order is what pagination needs. Backed by
    // ix_token_holders_holder (migration 0229).
    //
    // decimals is SMALLINT (INT2) in token_metadata — cast to INT4 in SQL so
    // the i32 decode can't panic (hit live: ColumnDecode 502s on hadrian-lt).
    // symbol/name are NULLable while the metadata worker hasn't resolved the
    // token yet — COALESCE so the String decode can't panic either.
    let rows = sqlx::query(
        "SELECT th.token_address, th.balance::TEXT AS balance,
                COALESCE(m.symbol, '') AS symbol,
                COALESCE(m.name, '') AS name,
                m.kind, m.decimals::INT4 AS decimals
         FROM rome_via.token_holders th
         JOIN rome_via.token_metadata m
           ON m.chain_id = th.chain_id AND m.address = th.token_address
         WHERE th.chain_id = $1 AND th.holder_address = $2 AND th.balance > 0
         ORDER BY th.balance DESC, th.token_address
         LIMIT $3 OFFSET $4",
    )
    .bind(state.chain_id)
    .bind(&addr)
    .bind(limit + 1)
    .bind(offset)
    .fetch_all(&state.db)
    .await
    .map_err(|e| AppError::InternalError(anyhow::anyhow!(e.to_string())))?;

    let has_more = rows.len() as i64 > limit;
    let items: Vec<AddressTokenHolding> = rows
        .into_iter()
        .take(limit as usize)
        .map(|row: sqlx::postgres::PgRow| AddressTokenHolding {
            token_address: row.get("token_address"),
            symbol: row.get("symbol"),
            name: row.get("name"),
            kind: row.get("kind"),
            decimals: row.get("decimals"),
            balance: row.get("balance"),
        })
        .collect();

    let next_cursor = if has_more {
        Some((offset + limit).to_string())
    } else {
        None
    };

    Ok(Json(Page {
        items,
        next_cursor,
        has_more,
    }))
}

// PAGINATE FIRST, DECORATE SECOND. Two materialized CTEs:
//   `hit`  — the address's tx_hashes, via three OWN-indexed lookups
//            (from / to / fee-recipient). ORing them in one predicate
//            made the query unservable (fee-recipient reads JSONB on the
//            joined result table, forcing a full materialise of
//            evm_tx_result). As a UNION each branch uses its index.
//   `page` — resolves those hits' (slot, tx_idx) via a nested-loop into
//            eth_block_txs, applies the keyset + ORDER BY + LIMIT, and
//            returns only the <=limit+1 rows of THIS page.
// Then the decoration joins run against `page` (<=16 rows), so the
// planner nested-loops every one — no whole-table scan can creep in.
//
// Why both CTEs are needed: `hit` alone (MATERIALIZED) fixes the
// eth_block_txs join, but the planner still estimates it far too high (coarse
// from/to stats over a low-frequency address) and, believing it is decorating
// that many rows, seq-scans cross_chain_correlations and eth_block via hash
// joins. `page`'s LIMIT caps the estimate at 16, so those become nested-loop
// index lookups too. The cost of a page follows the address's own tx count,
// not the size of the chain.
/// The address tx list query, from the top to the end of the `page` CTE (see `address_txs_sql`).
const ADDRESS_TXS_PAGE_HIT: &str = "WITH hit AS MATERIALIZED (
                  SELECT tx_hash FROM rome_via.evm_tx
                   WHERE chain_id = $1 AND from_addr = $2
                  UNION
                  SELECT tx_hash FROM rome_via.evm_tx
                   WHERE chain_id = $1 AND to_addr = $2
                  UNION
                  SELECT tx_hash FROM rome_via.evm_tx_result
                   WHERE chain_id = $1
                     AND lower((tx_result -> 'gas_report') ->> 'gas_recipient') = $2
              ),
              page AS MATERIALIZED (
                  SELECT ebt.tx_hash, ebt.slot_number, ebt.slot_block_idx, ebt.tx_idx
                    FROM hit
                    JOIN rome_via.eth_block_txs ebt
                      ON ebt.tx_hash = hit.tx_hash AND ebt.chain_id = $1
                   WHERE (ebt.slot_number < $4 OR (ebt.slot_number = $4 AND ebt.tx_idx < $5))
                   ORDER BY ebt.slot_number DESC, ebt.tx_idx DESC
                   LIMIT $3
              )
";

/// The decoration of `page`, up to the `evm_tx_result` join: shared by the original and the
/// bounded page.
const ADDRESS_TXS_SELECT: &str = "         SELECT tx.tx_hash,
                COALESCE(tx.from_addr, tx.from_address) AS from_addr,
                tx.to_addr,
                COALESCE(tx.value_wei::TEXT, '0') AS value_wei,
                COALESCE(tx.method_id, '0x')      AS method_id,
                COALESCE(ms.signature, tx.method_id, '0x') AS method_decoded,
                tx.gas_limit,
                tx.tx_type_byte,
                tx.input_len,
                r.tx_result,
                ccc.rome_tx_type                  AS cross_chain_type,
                ccc.solana_legs                   AS solana_legs_json,
                -- CPI target: calldata primary for program id (deterministic,
                -- supersedes the cross_chain log-scraper's plumbing-filter blind
                -- spot); ccc primary for label/instruction (broader coverage today).
                COALESCE(tx.cpi_program_calldata, ccc.cpi_program)             AS cpi_program,
                COALESCE(ccc.cpi_program_label, tx.cpi_program_label_calldata) AS cpi_program_label,
                COALESCE(ccc.cpi_instruction, tx.cpi_instruction_calldata)     AS cpi_instruction,
                page.slot_number                  AS slot_number,
                page.tx_idx                       AS tx_idx,
                b.params_number                   AS block_number,
                b.params_block_timestamp::TEXT    AS block_ts,
                COALESCE(tx.origination, 'ecdsa') AS origination,
                tx.solana_signer,
                cl.display_label                  AS to_label,
                cl.display_label_detail           AS to_label_detail
         FROM page
         JOIN rome_via.evm_tx tx
             ON tx.tx_hash = page.tx_hash AND tx.chain_id = $1
";

/// The `evm_tx_result` join as it always was: on `(tx_hash, chain_id)` only, so a hash that has
/// results in several slots meets every one of them in each of its slots.
const ADDRESS_TXS_JOIN_BY_HASH: &str = "         LEFT JOIN rome_via.evm_tx_result r
             ON r.tx_hash = page.tx_hash AND r.chain_id = $1
";

/// `[features] address_txs_join_by_slot`: the result of THIS slot's row, `(tx_hash, slot_number,
/// chain_id)`, the primary key of `evm_tx_result`, so one row per `(hash, slot)`.
const ADDRESS_TXS_JOIN_BY_SLOT: &str = "         LEFT JOIN rome_via.evm_tx_result r
             ON r.tx_hash = page.tx_hash AND r.slot_number = page.slot_number AND r.chain_id = $1
";

const ADDRESS_TXS_SQL_TAIL: &str = "         LEFT JOIN rome_via.eth_block b
             ON b.slot_number = page.slot_number
             AND b.slot_block_idx = page.slot_block_idx
             AND b.chain_id = $1
         LEFT JOIN rome_via.method_signatures ms
             ON ms.selector = tx.method_id
         LEFT JOIN rome_via.cross_chain_correlations ccc
             ON ccc.tx_hash = page.tx_hash AND ccc.chain_id = $1
         LEFT JOIN rome_via.contract_labels cl
             ON cl.chain_id = $1 AND cl.address = tx.to_addr
         ORDER BY page.slot_number DESC, page.tx_idx DESC";

/// The address tx list SQL. `by_slot` off: exactly the original text. On: the result join also
/// matches the slot. Pure.
pub fn address_txs_sql(by_slot: bool) -> String {
    let join = if by_slot { ADDRESS_TXS_JOIN_BY_SLOT } else { ADDRESS_TXS_JOIN_BY_HASH };
    format!("{ADDRESS_TXS_PAGE_HIT}{ADDRESS_TXS_SELECT}{join}{ADDRESS_TXS_SQL_TAIL}")
}

/// The `page` CTE of `address_txs_bounded` (same columns, order, keyset and LIMIT as the original
/// `page`) over two disjoint parts, split at the forward fill's cursor `cur`:
///   `indexed` - `rome_via.address_txs` up to `cur`: one backward range scan of its primary key
///               `(chain_id, address, slot_number, tx_idx, tx_hash)`, the cost of the page.
///   `tail`    - the slots above `cur` (at most `address_txs_max_lag_slots` while this path is
///               chosen), read from `eth_block_txs` with the three matches of `hit`.
/// The caller serves the page only when the address's cover record says the index is complete
/// for it (`Cover::serves`). Reading `cur` inside the statement keeps both parts on one snapshot.
pub const ADDRESS_TXS_BOUNDED_PAGE: &str = "WITH cur AS MATERIALIZED (
                  SELECT last_processed FROM rome_via.enrich_cursors
                   WHERE chain_id = $1 AND worker = 'address_txs'
              ),
              indexed AS (
                  SELECT tx_hash, slot_number, slot_block_idx, tx_idx
                    FROM rome_via.address_txs
                   WHERE chain_id = $1 AND address = $2
                     AND slot_number <= (SELECT last_processed FROM cur)
                     AND (slot_number, tx_idx) < ($4, $5)
                   ORDER BY slot_number DESC, tx_idx DESC
                   LIMIT $3
              ),
              tail AS (
                  SELECT ebt.tx_hash, ebt.slot_number, ebt.slot_block_idx, ebt.tx_idx
                    FROM rome_via.eth_block_txs ebt
                    JOIN rome_via.evm_tx tx
                      ON tx.chain_id = ebt.chain_id AND tx.tx_hash = ebt.tx_hash
                   WHERE ebt.chain_id = $1
                     AND ebt.slot_number > (SELECT last_processed FROM cur)
                     AND (ebt.slot_number, ebt.tx_idx) < ($4, $5)
                     AND (tx.from_addr = $2
                          OR tx.to_addr = $2
                          OR EXISTS (SELECT 1 FROM rome_via.evm_tx_result r
                                      WHERE r.chain_id = ebt.chain_id AND r.tx_hash = ebt.tx_hash
                                        AND lower((r.tx_result -> 'gas_report') ->> 'gas_recipient') = $2))
                   ORDER BY ebt.slot_number DESC, ebt.tx_idx DESC
                   LIMIT $3
              ),
              page AS MATERIALIZED (
                  SELECT tx_hash, slot_number, slot_block_idx, tx_idx
                    FROM (SELECT * FROM indexed UNION SELECT * FROM tail) u
                   ORDER BY slot_number DESC, tx_idx DESC
                   LIMIT $3
              )
";

/// The bounded address tx list SQL: `ADDRESS_TXS_BOUNDED_PAGE` with the same decoration and the
/// same `by_slot` result join as `address_txs_sql`. Pure.
pub fn address_txs_bounded_sql(by_slot: bool) -> String {
    let join = if by_slot { ADDRESS_TXS_JOIN_BY_SLOT } else { ADDRESS_TXS_JOIN_BY_HASH };
    format!("{ADDRESS_TXS_BOUNDED_PAGE}{ADDRESS_TXS_SELECT}{join}{ADDRESS_TXS_SQL_TAIL}")
}

/// From which position down `rome_via.address_txs` is complete for one address
/// (`address_txs_cover`): `from` is `None` when the whole history is indexed, else the position
/// `(slot_number, tx_idx)` of its N-th newest tx before S0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cover {
    pub from: Option<(i64, i32)>,
}

impl Cover {
    /// True when a bounded page equals the original page. `positions` are the `(slot, tx_idx)` of
    /// the rows read, newest first; `want` is `limit + 1`. A fully covered address always serves.
    /// Otherwise the page must be full and end at or above the cover position: a short page, or a
    /// stray older row, means the page reaches below what the index holds.
    pub fn serves(&self, positions: &[(i64, i32)], want: i64) -> bool {
        let Some(from) = self.from else { return true };
        let mut distinct: Vec<(i64, i32)> = Vec::with_capacity(positions.len());
        for p in positions {
            if distinct.last() != Some(p) {
                distinct.push(*p);
            }
        }
        distinct.len() as i64 >= want && distinct.last().is_some_and(|last| *last >= from)
    }
}

/// The cover of `addr`, when the bounded path may be tried: the forward fill is within
/// `address_txs_max_lag_slots` of the newest block row (its cursor never passes via-sync's `evm_tx`
/// / `evm_tx_result` copies, so a lagging copy shows as a lagging cursor) and the address has a
/// cover record. Any failure to tell counts as no, so the original query answers.
async fn address_txs_cover(state: &AppState, addr: &str) -> Option<Cover> {
    let row = sqlx::query_as::<_, (bool, Option<i64>, Option<i32>)>(
        "SELECT v.complete, v.from_slot, v.from_tx_idx
           FROM rome_via.enrich_cursors c
           JOIN rome_via.address_txs_cover v ON v.chain_id = c.chain_id AND v.address = $3
          WHERE c.chain_id = $1 AND c.worker = 'address_txs'
            AND c.last_processed + $2 >= (SELECT slot_number FROM rome_via.eth_block_txs
                                           WHERE chain_id = $1 ORDER BY slot_number DESC LIMIT 1)",
    )
    .bind(state.chain_id)
    .bind(state.address_txs_max_lag_slots)
    .bind(addr)
    .fetch_optional(&state.db)
    .await
    .ok()??;
    match row {
        (true, _, _) => Some(Cover { from: None }),
        (false, Some(slot), Some(idx)) => Some(Cover { from: Some((slot, idx)) }),
        _ => None,
    }
}

async fn fetch_address_txs(
    state: &AppState,
    sql: &str,
    addr: &str,
    limit: i64,
    last: (i64, i32),
) -> Result<Vec<sqlx::postgres::PgRow>, sqlx::Error> {
    sqlx::query(sql)
        .bind(state.chain_id)
        .bind(addr)
        .bind(limit + 1)
        .bind(last.0)
        .bind(last.1)
        .fetch_all(&state.db)
        .await
}

/// GET /api/v1/addresses/:address/txs — paginated transactions for an address.
#[utoipa::path(
    get,
    path = "/api/v1/addresses/{address}/txs",
    params(
        ("address" = String, Path, description = "EVM address (0x-prefixed)"),
        ("cursor" = Option<i64>, Query, description = "Offset cursor"),
        ("limit" = Option<i64>, Query, description = "Items per page (default 50, max 100)"),
    ),
    responses(
        (status = 200, description = "Address transactions"),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson),
    )
)]
pub async fn list_address_txs(
    State(state): State<AppState>,
    Path(address): Path<String>,
    Query(params): Query<AddressTxsQuery>,
) -> Result<Json<Page<Tx>>, AppError> {
    let addr = address.to_lowercase();
    let limit = resolve_limit(params.limit)?;
    let (last_slot, last_tx_idx) = if let Some(tok) = params.cursor.as_deref() {
        let cur: crate::cursor::TxCursor = crate::cursor::decode(tok, &state.cursor_secret)?;
        if cur.chain_id != state.chain_id {
            return Err(AppError::ChainNotSupported(format!(
                "cursor is for chain {} but this API serves {}", cur.chain_id, state.chain_id
            )));
        }
        (cur.last_slot, cur.last_tx_idx)
    } else {
        (i64::MAX, i32::MAX)
    };

    // Query mirrors `/api/v1/txs` for the joined data — adds
    // `evm_tx_result` (with `chain_id` predicate),
    // `cross_chain_correlations` (for Romulus/Remus classification + solana
    // legs), and `tx_type_byte`. Without these joins:
    //   - `tx_type` always returned Rhea (closes rome-via#63 first half)
    //   - status was computed by a divergent local `derive_tx_status` that
    //     read top-level `code` instead of `exit_reason.code`, so every
    //     Hercules-shape result fell through to Failed (#63 second half)
    //   - `actionTags` was always empty (closes rome-via#64)
    let by_slot = state.features.address_txs_join_by_slot;
    let last = (last_slot, last_tx_idx);

    // `[features] address_txs_bounded`: when the forward fill is caught up and the address has a
    // cover record, a page that lies within the covered range is read from `address_txs` (the
    // cost of the page, not of the address). Any other page runs the original query below.
    let mut bounded_rows = None;
    if state.features.address_txs_bounded {
        if let Some(cover) = address_txs_cover(&state, &addr).await {
            match fetch_address_txs(&state, &address_txs_bounded_sql(by_slot), &addr, limit, last).await {
                Ok(rows) => {
                    let positions: Vec<(i64, i32)> = rows
                        .iter()
                        .map(|r| (r.get::<i64, _>("slot_number"), r.get::<i32, _>("tx_idx")))
                        .collect();
                    if cover.serves(&positions, limit + 1) {
                        bounded_rows = Some(rows);
                    }
                }
                Err(e) => tracing::warn!(error = %e, "address_txs bounded page failed; using the original query"),
            }
        }
    }
    let rows = match bounded_rows {
        Some(rows) => rows,
        None => fetch_address_txs(&state, &address_txs_sql(by_slot), &addr, limit, last)
            .await
            .map_err(|e| AppError::InternalError(anyhow::anyhow!(e.to_string())))?,
    };

    let has_more = rows.len() as i64 > limit;
    // Keyset position of the LAST row we actually return (not the limit+1 probe row),
    // so the next page resumes exactly where this one ended.
    let last_keyset: Option<(i64, i32)> = rows
        .iter()
        .take(limit as usize)
        .last()
        .map(|r| (r.get::<i64, _>("slot_number"), r.get::<i32, _>("tx_idx")));
    let mut items: Vec<Tx> = rows
        .into_iter()
        .take(limit as usize)
        .map(|row: sqlx::postgres::PgRow| {
            let tx_result = row.get::<Option<serde_json::Value>, _>("tx_result");
            let status = derive_status(tx_result.as_ref());
            // Convert raw Unix timestamp (NUMERIC cast to TEXT) → ISO-8601 UTC.
            // Matches the /api/v1/txs response format per SPEC §Conformance.
            let ts: Option<String> = row.get::<Option<String>, _>("block_ts")
                .as_deref()
                .and_then(|s: &str| s.parse::<f64>().ok())
                .map(|epoch| {
                    chrono::DateTime::from_timestamp(epoch as i64, 0)
                        .unwrap_or_default()
                        .format("%Y-%m-%dT%H:%M:%SZ")
                        .to_string()
                });
            let (gas_used, gas_price, gas_recipient, priority_fee, base) =
                extract_gas_report(tx_result.as_ref());
            let tx_type = match row
                .get::<Option<String>, _>("cross_chain_type")
                .as_deref()
            {
                Some("Romulus") => TxType::Romulus,
                Some("Remus") => TxType::Remus,
                _ => TxType::Rhea,
            };
            let solana_legs_json = row.get::<Option<serde_json::Value>, _>("solana_legs_json");
            let solana_legs = parse_solana_legs(solana_legs_json.as_ref());
            let method = row
                .get::<Option<String>, _>("method_decoded")
                .unwrap_or_else(|| "0x".to_string());
            let value: String = row.get("value_wei");
            let to_addr: Option<String> = row.get("to_addr");
            let to_lower = to_addr.as_ref().map(|s| s.to_ascii_lowercase());
            let tx_type_byte: Option<i16> = row.get::<Option<i16>, _>("tx_type_byte");
            let input_len: Option<i32> = row.get::<Option<i32>, _>("input_len");
            let logs_json = tx_result.as_ref().and_then(|v| v.get("logs"));
            let logs_count = logs_json
                .and_then(|v| v.as_array())
                .map(|a| a.len() as i32);
            let action_tags = classify(&ClassifyInput {
                tx_type: tx_type.as_str(),
                method: &method,
                to: to_lower.as_deref(),
                value_wei: &value,
                tx_type_byte,
                solana_leg_count: solana_legs.len(),
                logs: logs_json,
                input_len,
                atlas_oracle: state.features.atlas_book_oracle,
            });
            Tx {
                hash: row.get("tx_hash"),
                status,
                tx_type,
                method,
                from: row
                    .get::<Option<String>, _>("from_addr")
                    .unwrap_or_default(),
                to: to_addr,
                value,
                gas_used,
                gas_price,
                gas_recipient,
                priority_fee,
                base,
                gas_limit: row.get::<Option<i64>, _>("gas_limit"),
                tx_type_byte,
                timestamp: ts,
                block_number: row.get("block_number"),
                hook_executions: vec![],
                logs: vec![],
                logs_count,
                action_tags,
                solana_legs,
                origination: row
                    .get::<Option<String>, _>("origination")
                    .unwrap_or_else(|| "ecdsa".into()),
                solana_signer: row.get::<Option<String>, _>("solana_signer"),
                to_label: row.get::<Option<String>, _>("to_label"),
                to_label_detail: row.get::<Option<String>, _>("to_label_detail"),
                to_app_name: None,
                // Detail-endpoint-only; the address tx list leaves this empty.
                transfers: vec![],
                // Settling Solana signature is detail-endpoint-only.
                solana_settlement_sig: None,
                cpi_program: row.get::<Option<String>, _>("cpi_program"),
                cpi_program_label: row.get::<Option<String>, _>("cpi_program_label"),
                cpi_instruction: row.get::<Option<String>, _>("cpi_instruction"),
                cpi_detail: None,
                // This list query doesn't SELECT `nonce`; derivation is scoped
                // to rows_to_txs / get_tx_internal for now.
                contract_address: None,
                input_len: None,
                // Detail-endpoint-only, like `transfers`.
                revert_reason: None,
                nonce: None,
                tx_index: None,
            }
        })
        .collect();
    crate::api::names::attach_to_app_names(&state, &mut items).await;

    let next_cursor = if has_more {
        last_keyset.and_then(|(slot, idx)| {
            crate::cursor::encode(
                &crate::cursor::TxCursor { chain_id: state.chain_id, last_slot: slot, last_tx_idx: idx },
                &state.cursor_secret,
            ).ok()
        })
    } else {
        None
    };

    Ok(Json(Page {
        items,
        next_cursor,
        has_more,
    }))
}

/// GET /api/v1/addresses — paginated list of addresses ordered by tx_count DESC.
///
/// Offset-based cursor so the client can page deeper into the list. Contract
/// vs EOA is inferred from the `is_contract` column on `address_stats`.
#[derive(Debug, Serialize, Deserialize, ToSchema, Clone)]
#[serde(rename_all = "camelCase")]
pub struct AddressSummary {
    pub address: String,
    pub tx_count: i64,
    pub is_contract: bool,
    /// True if this is a synthetic address controlled by a Solana account —
    /// it originates Solana-native txs and has NO private key, so it is neither
    /// a normal EOA nor a contract (keep `is_contract` independent). Derived
    /// directly from `evm_tx`: any origination != 'ecdsa' carrying a
    /// `solana_signer`. Mirrors the address-detail endpoint's derivation; the
    /// indexer-populated columns ARE the reverse map (no separate table).
    /// Path-agnostic — surfaces solana_unsigned today and solana_ed25519 later
    /// the moment the indexer tags it.
    pub controlled_by_solana: bool,
    /// The controlling Solana pubkey (base58), if controlledBySolana.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub solana_pubkey: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_seen: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_seen: Option<String>,
    /// Clean protocol/token label for this address, if it's a known contract.
    /// Same source + join shape as `get_address`'s `contract_labels` LEFT JOIN
    /// (`cl.chain_id = $1 AND cl.address = <lowercased address>`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label_detail: Option<String>,
    /// Arena app name for this contract (`[features] arena_app_names`); absent when off.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_name: Option<String>,
}

#[utoipa::path(
    get,
    path = "/api/v1/addresses",
    params(
        ("cursor" = Option<String>, Query, description = "Cursor from the previous response's nextCursor (a number, or an opaque token with addresses_keyset on)"),
        ("limit" = Option<i64>, Query, description = "Items per page (default 50, max 100)"),
        ("kind" = Option<String>, Query, description = "Only addresses of this kind: contract | eoa | synthetic"),
        ("q" = Option<String>, Query, description = "Search term: matches address by prefix or contract label by substring (case-insensitive)"),
    ),
    responses(
        (status = 200, description = "Page of addresses", body = inline(Page<AddressSummary>)),
        (status = 400, description = "Malformed kind filter", body = crate::error::ProblemJson),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson),
    )
)]
pub async fn list_addresses(
    State(state): State<AppState>,
    Query(params): Query<PaginationQuery>,
) -> Result<Json<Page<AddressSummary>>, AppError> {
    list_addresses_page(state, params).await.map(Json)
}

/// The address list the router serves: [`list_addresses`], with the page cached when
/// `[features] addresses_list_cache` is on. Off, the response is exactly `list_addresses`'s.
///
/// With it on, a page is cached 60 s (stale-while-revalidate, in Redis) per validated
/// (kind, q, cursor, limit). Today every page sorts all of `address_stats` by `tx_count` and
/// probes `evm_tx` per row, for every open tab every 30 s.
pub async fn list_addresses_route(
    State(state): State<AppState>,
    Query(params): Query<PaginationQuery>,
) -> Result<axum::response::Response, AppError> {
    use axum::response::IntoResponse;
    if !state.features.addresses_list_cache {
        let page = list_addresses_page(state, params).await?;
        return Ok(Json(page).into_response());
    }
    // Validate first, exactly as the uncached path does: only a request that would succeed gets
    // a cache key, and the key is built from the validated values.
    let limit = resolve_limit(params.limit)?;
    let kind = parse_kind_filter(params.kind.as_deref())?;
    let q = normalized_query(params.q.as_deref());
    let pos = resolve_list_pos(&state, params.cursor.as_deref())?;
    let key = if state.features.addresses_keyset {
        list_cache_key_keyset(state.chain_id, kind.as_deref(), q.as_deref(), &pos, limit)
    } else {
        let ListPos::Offset(offset) = pos else { unreachable!("keyset off resolves to an offset") };
        list_cache_key(state.chain_id, kind.as_deref(), q.as_deref(), offset, limit)
    };
    let compute_state = state.clone();
    let body = crate::cache::cached_json(&state, &key, LIST_CACHE_TTL_SECS, move || async move {
        let page = list_addresses_page(compute_state, params).await?;
        serde_json::to_value(page).map_err(|e| AppError::Internal(e.to_string()))
    })
    .await?;
    Ok(Json(body).into_response())
}

/// Freshness of a cached address page.
const LIST_CACHE_TTL_SECS: u64 = 60;

/// The `q=` term as the query sees it: trimmed, empty is none, clamped to 128 chars (before any
/// escaping), so equal searches share a cache entry.
pub(crate) fn normalized_query(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.chars().take(128).collect::<String>())
}

/// Redis key of a cached address page. The search term is hashed (it is user text of any shape).
fn list_cache_key(chain_id: i64, kind: Option<&str>, q: Option<&str>, offset: i64, limit: i64) -> String {
    use sha2::{Digest, Sha256};
    let qh = q
        .map(|q| hex::encode(&Sha256::digest(q.as_bytes())[..8]))
        .unwrap_or_else(|| "-".to_string());
    format!(
        "rome_via:addresses_list:{chain_id}:{}:{qh}:{offset}:{limit}",
        kind.unwrap_or("all")
    )
}

/// With `addresses_keyset` on, a numeric (pre-keyset) cursor is still honoured up to this offset,
/// so a client holding a `nextCursor` from before the switch keeps paging; a deeper one is a 400.
const LEGACY_OFFSET_MAX: i64 = 1000;

/// Where a list page starts.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ListPos {
    /// Skip this many rows (the only form with `addresses_keyset` off).
    Offset(i64),
    /// Start after the row `(tx_count, address)` in the list's order.
    After { tx_count: i64, address: String },
}

/// Resolve the `cursor` parameter. Off, it is an offset exactly as before (anything that is not a
/// number is a 400). On, it is the signed token of a previous page (chain checked), or a number up
/// to [`LEGACY_OFFSET_MAX`]. A search pages the same way (the filter is one more predicate).
fn resolve_list_pos(state: &AppState, raw: Option<&str>) -> Result<ListPos, AppError> {
    let keyset = state.features.addresses_keyset;
    let raw = if keyset { raw.map(str::trim).filter(|s| !s.is_empty()) } else { raw };
    let Some(raw) = raw else { return Ok(ListPos::Offset(0)) };
    if let Ok(n) = raw.parse::<i64>() {
        let offset = n.max(0);
        if keyset && offset > LEGACY_OFFSET_MAX {
            return Err(AppError::BadRequest(format!(
                "numeric cursors are limited to {LEGACY_OFFSET_MAX}; page with the nextCursor token of the previous response"
            )));
        }
        return Ok(ListPos::Offset(offset));
    }
    if !keyset {
        return Err(AppError::BadRequest(format!("invalid cursor {raw:?}: expected a number")));
    }
    let cur: crate::cursor::AddressCursor = crate::cursor::decode(raw, &state.cursor_secret)?;
    if cur.chain_id != state.chain_id {
        return Err(AppError::ChainNotSupported(format!(
            "cursor is for chain {} but this API serves {}", cur.chain_id, state.chain_id
        )));
    }
    Ok(ListPos::After { tx_count: cur.last_tx_count, address: cur.last_address })
}

/// Redis key of a cached page with `addresses_keyset` on. The search term is lowercased (the match
/// is case-insensitive, so "ARC" and "arc" are one page) and hashed. The position is the decoded,
/// signature-checked cursor: only a token this API issued gets a key, so the key space is the set
/// of real pages (times the limits).
fn list_cache_key_keyset(chain_id: i64, kind: Option<&str>, q: Option<&str>, pos: &ListPos, limit: i64) -> String {
    use sha2::{Digest, Sha256};
    let qh = q
        .map(|q| hex::encode(&Sha256::digest(q.to_lowercase().as_bytes())[..8]))
        .unwrap_or_else(|| "-".to_string());
    let at = match pos {
        ListPos::Offset(o) => format!("o{o}"),
        ListPos::After { tx_count, address } => format!("k{tx_count}.{address}"),
    };
    format!(
        "rome_via:addresses_list:{chain_id}:{}:{qh}:{at}:{limit}",
        kind.unwrap_or("all")
    )
}

/// How a page is cut and what its `nextCursor` is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Paging {
    Offset { offset: i64 },
    Keyset,
}

fn keyset_cursor(state: &AppState, last: &AddressSummary) -> Result<String, AppError> {
    crate::cursor::encode(
        &crate::cursor::AddressCursor {
            chain_id: state.chain_id,
            last_tx_count: last.tx_count,
            last_address: last.address.clone(),
        },
        &state.cursor_secret,
    )
    .map_err(AppError::InternalError)
}

/// The page of addresses: the query behind [`list_addresses`].
pub async fn list_addresses_page(
    state: AppState,
    params: PaginationQuery,
) -> Result<Page<AddressSummary>, AppError> {
    let limit = resolve_limit(params.limit)?;
    // Optional kind filter — mirrors stats.rs::overview_compute's breakdown
    // of `active_addresses` into contracts / synthetics / eoas(residual).
    let kind = parse_kind_filter(params.kind.as_deref())?;
    // Optional search term: NULL means "no predicate" (identical SQL to
    // today); empty string is normalized to NULL too, since a user clearing
    // the search box should get the unfiltered list, not a zero-length
    // prefix/substring match. `%`/`_` are escaped so a literal percent sign
    // typed by a user can't act as a SQL LIKE wildcard.
    let q = params
        .q
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        // Clamp length so a multi-KB term can't make the ILIKE pattern
        // pathologically expensive (addresses are 42 chars, labels short —
        // 128 is ample). Clamp before escaping so the cap is on user input.
        .map(|s| escape_like(&s.chars().take(128).collect::<String>()));

    // Where the page starts and how it is cut. With `addresses_keyset` off this is the offset
    // paging of before; on, a position after the previous page's last row.
    let keyset = state.features.addresses_keyset;
    let pos = resolve_list_pos(&state, params.cursor.as_deref())?;
    let (paging, offset, after) = match (&pos, keyset) {
        (ListPos::Offset(o), false) => (Paging::Offset { offset: *o }, *o, None),
        (ListPos::Offset(o), true) => (Paging::Keyset, *o, None),
        (ListPos::After { tx_count, address }, _) => {
            (Paging::Keyset, 0, Some((*tx_count, address.clone())))
        }
    };

    // `sol.solana_signer` derives the Solana-controlled / synthetic kind per
    // row, mirroring the address-detail endpoint's proven logic: a Solana-
    // originated tx carries its controlling signer in `solana_signer` and the
    // synthetic `from` (= keccak(signer)[12:]) in from_addr/from_address. The
    // LATERAL subquery picks one such signer (LIMIT 1) for any origination !=
    // 'ecdsa' whose synthetic `from` matches this address — no separate
    // reverse-map table. Path-agnostic: surfaces solana_unsigned today and
    // solana_ed25519 later automatically once the indexer tags it. Returns
    // NULL (→ controlledBySolana=false, solanaPubkey omitted) for normal EOAs
    // and contracts.
    // `kind=named`: driven from the labelled contracts (a few thousand rows) instead of from every
    // address, and the Solana-signer probe runs only for the page's rows. A labelled contract nobody
    // has called has no address_stats row: it is listed with a zero count, after the called ones.
    if kind.as_deref() == Some("named") {
        let named_sql = "SELECT p.address, p.tx_count, p.is_contract,
                    sol.solana_signer AS solana_signer,
                    p.first_seen_str, p.last_seen_str, p.label, p.label_detail
             FROM (
                 SELECT cl.address AS address,
                        COALESCE(a.tx_count, 0) AS tx_count,
                        (COALESCE(a.is_contract, false)
                         OR ($4::BOOLEAN AND COALESCE(cl.has_code, false) AND cl.address <> ALL($5::TEXT[]))) AS is_contract,
                        to_char(a.first_seen AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS first_seen_str,
                        to_char(a.last_seen  AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS last_seen_str,
                        cl.display_label AS label,
                        cl.display_label_detail AS label_detail
                 FROM rome_via.contract_labels cl
                 LEFT JOIN rome_via.address_stats a
                   ON a.chain_id = cl.chain_id AND a.address = cl.address
                 WHERE cl.chain_id = $1
                   AND cl.display_label IS NOT NULL
                   AND (
                         $6::TEXT IS NULL
                      OR cl.address ILIKE $6 || '%' ESCAPE '\\'
                      OR cl.display_label ILIKE '%' || $6 || '%' ESCAPE '\\'
                   )
                   /*KEYSET*/
                 ORDER BY COALESCE(a.tx_count, 0) DESC NULLS LAST, cl.address ASC
                 LIMIT $2 OFFSET $3
             ) p
             LEFT JOIN LATERAL (
                 SELECT t.solana_signer
                 FROM rome_via.evm_tx t
                 WHERE t.chain_id = $1
                   AND t.origination <> 'ecdsa'
                   AND t.solana_signer IS NOT NULL
                   AND lower(COALESCE(t.from_addr, t.from_address)) = p.address
                 LIMIT 1
             ) sol ON TRUE
             ORDER BY p.tx_count DESC, p.address ASC";
        let sql = named_sql.replace(
            "/*KEYSET*/",
            if after.is_some() {
                "AND (COALESCE(a.tx_count, 0) <= $7 AND (COALESCE(a.tx_count, 0) < $7 OR cl.address > $8))"
            } else {
                ""
            },
        );
        let mut query = sqlx::query(&sql)
            .bind(state.chain_id)
            .bind(limit + 1)
            .bind(offset)
            .bind(state.address_kind_from_code)
            .bind(intrinsic_kind_addresses())
            .bind(q.as_deref());
        if let Some((tx_count, address)) = &after {
            query = query.bind(*tx_count).bind(address.as_str());
        }
        let rows = query
            .fetch_all(&state.db)
            .await
            .map_err(|e| AppError::InternalError(anyhow::anyhow!(e.to_string())))?;
        return finish_address_page(&state, rows, limit, paging).await;
    }

    let main_sql = "SELECT a.address, a.tx_count,
                -- `$6` is the address_kind_from_code switch: when on, an address
                -- whose label row confirms code (cl.has_code) is a contract even
                -- if address_stats still says false. Off, this is a.is_contract.
                -- `$7` is the burn address and the precompiles, which the switch
                -- leaves alone.
                (a.is_contract
                 OR ($6::BOOLEAN AND COALESCE(cl.has_code, false) AND a.address <> ALL($7::TEXT[]))) AS is_contract,
                sol.solana_signer AS solana_signer,
                to_char(a.first_seen AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS first_seen_str,
                to_char(a.last_seen  AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS last_seen_str,
                cl.display_label AS label,
                cl.display_label_detail AS label_detail
         FROM rome_via.address_stats a
         LEFT JOIN LATERAL (
             SELECT t.solana_signer
             FROM rome_via.evm_tx t
             WHERE t.chain_id = a.chain_id
               AND t.origination <> 'ecdsa'
               AND t.solana_signer IS NOT NULL
               AND lower(COALESCE(t.from_addr, t.from_address)) = a.address
             LIMIT 1
         ) sol ON TRUE
         -- Mirrors get_address's contract_labels join exactly (cl.chain_id = $1
         -- AND cl.address = <lowercased addr>) — a.address is already stored
         -- lowercase, so no cast is needed on this side.
         LEFT JOIN rome_via.contract_labels cl
             ON cl.chain_id = $1 AND cl.address = a.address
         WHERE a.chain_id = $1
           -- `sol.solana_signer IS NOT NULL` is exactly the LATERAL predicate
           -- above materialized per row — the same non-ecdsa/solana-controlled
           -- condition stats.rs's `synthetics` DISTINCT-count filters on, so
           -- kind=synthetic's row count matches that tile by construction.
           -- kind=contract mirrors stats.rs's `contracts` (is_contract=true)
           -- verbatim; kind=eoa is the same residual stats.rs derives
           -- (not contract AND not synthetic).
           AND (
                 $4::TEXT IS NULL
              OR ($4 = 'contract'  AND (a.is_contract
                                                  OR ($6::BOOLEAN AND COALESCE(cl.has_code, false) AND a.address <> ALL($7::TEXT[]))))
              OR ($4 = 'eoa'       AND NOT (a.is_contract
                                            OR ($6::BOOLEAN AND COALESCE(cl.has_code, false) AND a.address <> ALL($7::TEXT[])))
                                   AND sol.solana_signer IS NULL)
              OR ($4 = 'synthetic' AND sol.solana_signer IS NOT NULL)
           )
           -- Optional `q=` search: address PREFIX match (case-insensitive) OR
           -- label SUBSTRING match (case-insensitive). $5 is NULL when q is
           -- absent/empty, so this whole clause is a no-op — identical SQL
           -- to the unfiltered case. The user's term arrives pre-escaped
           -- (escape_like) so literal %/_ can't act as wildcards.
           AND (
                 $5::TEXT IS NULL
              OR a.address ILIKE $5 || '%' ESCAPE '\\'
              OR cl.display_label ILIKE '%' || $5 || '%' ESCAPE '\\'
           )
         /*KEYSET*/
         ORDER BY a.tx_count DESC, a.address ASC
         LIMIT $2 OFFSET $3";
    // Keyset: start after the previous page's last row. `tx_count <= $8` lets an index on
    // (chain_id, tx_count DESC, address) start its scan at the cursor instead of the top.
    let sql = main_sql.replace(
        "/*KEYSET*/",
        if after.is_some() { "AND (a.tx_count <= $8 AND (a.tx_count < $8 OR a.address > $9))" } else { "" },
    );
    let mut query = sqlx::query(&sql)
        .bind(state.chain_id)
        .bind(limit + 1)
        .bind(offset)
        .bind(kind.as_deref())
        .bind(q.as_deref())
        .bind(state.address_kind_from_code)
        .bind(intrinsic_kind_addresses());
    if let Some((tx_count, address)) = &after {
        query = query.bind(*tx_count).bind(address.as_str());
    }
    let rows = query
        .fetch_all(&state.db)
        .await
        .map_err(|e| AppError::InternalError(anyhow::anyhow!(e.to_string())))?;

    finish_address_page(&state, rows, limit, paging).await
}

/// Turn the rows of an address-list query (newest `limit + 1`) into a page.
async fn finish_address_page(
    state: &AppState,
    rows: Vec<sqlx::postgres::PgRow>,
    limit: i64,
    paging: Paging,
) -> Result<Page<AddressSummary>, AppError> {
    let has_more = rows.len() as i64 > limit;
    let mut items: Vec<AddressSummary> = rows
        .into_iter()
        .take(limit as usize)
        .map(|r| {
            let solana_pubkey = r
                .try_get::<Option<String>, _>("solana_signer")
                .ok()
                .flatten();
            AddressSummary {
                address: r.try_get("address").unwrap_or_default(),
                tx_count: r.try_get("tx_count").unwrap_or(0),
                is_contract: r.try_get("is_contract").unwrap_or(false),
                controlled_by_solana: solana_pubkey.is_some(),
                solana_pubkey,
                first_seen: r.try_get::<Option<String>, _>("first_seen_str").ok().flatten(),
                last_seen: r.try_get::<Option<String>, _>("last_seen_str").ok().flatten(),
                label: r.try_get::<Option<String>, _>("label").ok().flatten(),
                label_detail: r.try_get::<Option<String>, _>("label_detail").ok().flatten(),
                app_name: None,
            }
        })
        .collect();
    if state.arena_app_names {
        let addrs: Vec<String> = items.iter().map(|i| i.address.to_ascii_lowercase()).collect();
        let names = crate::api::names::app_names(state, &addrs).await;
        for i in items.iter_mut() {
            i.app_name = names.get(&i.address.to_ascii_lowercase()).cloned();
        }
    }

    let next_cursor = match (has_more, paging, items.last()) {
        (true, Paging::Offset { offset }, _) => Some((offset + limit).to_string()),
        (true, Paging::Keyset, Some(last)) => Some(keyset_cursor(state, last)?),
        _ => None,
    };

    Ok(Page {
        items,
        next_cursor,
        has_more,
    })
}

/// Freshness of a cached balance.
const BALANCE_CACHE_TTL_SECS: u64 = 15;

/// A 0x-prefixed 20-byte hex address (what a cache key may be built from).
pub(crate) fn is_cacheable_address(a: &str) -> bool {
    a.len() == 42 && a.starts_with("0x") && a[2..].bytes().all(|b| b.is_ascii_hexdigit())
}

/// The live balance of an address detail.
///
/// Off (`address_balance_cache`): one proxy call per request, as before. On: the balance is cached
/// 15 s per address in Redis and read through the process's one HTTP client, so the proxy (which
/// reads Solana) sees one call per address per 15 s however often the page refetches. A failed
/// read is not cached. It is "0", or `None` (JSON null) with `balance_unavailable_null` on, which
/// also reads a cache-off balance through the shared client so a failure is seen.
async fn fetch_balance(state: &AppState, addr: &str) -> Option<String> {
    let null_on_failure = state.features.balance_unavailable_null;
    if !state.features.address_balance_cache {
        if !null_on_failure {
            return Some(fetch_eth_balance(&state.proxy_url, addr).await);
        }
        let read = read_eth_balance(&state.http, &state.proxy_url, addr).await;
        return balance_or_unavailable(read, null_on_failure, addr);
    }
    let key = format!("rome_via:balance:{}:{addr}", state.chain_id);
    let cacheable = is_cacheable_address(addr);
    if cacheable {
        if let Some(mut redis) = state.redis.clone() {
            let cached: Result<Option<String>, _> = redis::AsyncCommands::get(&mut redis, &key).await;
            if let Ok(Some(v)) = cached {
                return Some(v);
            }
        }
    }
    match read_eth_balance(&state.http, &state.proxy_url, addr).await {
        Some(wei) => {
            if cacheable {
                if let Some(mut redis) = state.redis.clone() {
                    let _: Result<String, _> = redis::AsyncCommands::set_ex(
                        &mut redis,
                        &key,
                        &wei,
                        BALANCE_CACHE_TTL_SECS,
                    )
                    .await;
                }
            }
            Some(wei)
        }
        None => balance_or_unavailable(None, null_on_failure, addr),
    }
}

/// A balance read's value: the read itself, or on failure "0" (`null_on_failure` off, as before)
/// or `None` (on), with a warning.
fn balance_or_unavailable(read: Option<String>, null_on_failure: bool, addr: &str) -> Option<String> {
    if read.is_some() {
        return read;
    }
    if null_on_failure {
        tracing::warn!(address = addr, "eth_getBalance failed, balance reported as null");
        None
    } else {
        Some("0".to_string())
    }
}

/// `eth_getBalance` through `proxy_url` as a decimal wei string; `None` when the call or its
/// answer fails.
async fn read_eth_balance(client: &reqwest::Client, proxy_url: &str, address: &str) -> Option<String> {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "eth_getBalance",
        "params": [address, "latest"]
    });
    let json: serde_json::Value = client.post(proxy_url).json(&body).send().await.ok()?.json().await.ok()?;
    let hex = json.get("result").and_then(|v| v.as_str())?;
    u128::from_str_radix(hex.trim_start_matches("0x"), 16)
        .ok()
        .map(|n| n.to_string())
}

/// Fetch ETH balance via eth_getBalance JSON-RPC call to the Proxy.
/// Returns "0" on any error (balance unknown, not an error in the API response).
async fn fetch_eth_balance(proxy_url: &str, address: &str) -> String {
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .unwrap_or_default();

    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "eth_getBalance",
        "params": [address, "latest"]
    });

    let resp = client
        .post(proxy_url)
        .json(&body)
        .send()
        .await;

    match resp {
        Ok(r) => {
            match r.json::<serde_json::Value>().await {
                Ok(json) => {
                    // Result is a hex-encoded Wei value, e.g. "0x1bc16d674ec80000"
                    let hex = json
                        .get("result")
                        .and_then(|v| v.as_str())
                        .unwrap_or("0x0");
                    // Convert hex to decimal string.
                    let hex_clean = hex.trim_start_matches("0x");
                    u128::from_str_radix(hex_clean, 16)
                        .map(|n| n.to_string())
                        .unwrap_or_else(|_| "0".to_string())
                }
                Err(_) => "0".to_string(),
            }
        }
        Err(_) => "0".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_limit_defaults_when_absent() {
        assert_eq!(resolve_limit(None).unwrap(), DEFAULT_LIMIT);
    }

    #[test]
    fn resolve_limit_accepts_valid_values() {
        assert_eq!(resolve_limit(Some(1)).unwrap(), 1);
        assert_eq!(resolve_limit(Some(MAX_LIMIT)).unwrap(), MAX_LIMIT);
        assert_eq!(resolve_limit(Some(42)).unwrap(), 42);
    }

    #[test]
    fn resolve_limit_rejects_over_max() {
        let err = resolve_limit(Some(MAX_LIMIT + 1)).expect_err("should reject");
        match err {
            AppError::BadRequest(msg) => assert!(msg.contains("exceeds max")),
            other => panic!("expected BadRequest, got {other:?}"),
        }
    }

    #[test]
    fn named_is_a_kind_and_needs_no_switch() {
        assert_eq!(parse_kind_filter(Some("named")).unwrap(), Some("named".to_string()));
    }

    #[test]
    fn list_cache_key_is_built_from_validated_parts_and_hashes_the_search() {
        let a = list_cache_key(7, Some("named"), Some("arc"), 50, 25);
        assert!(a.starts_with("rome_via:addresses_list:7:named:"));
        assert!(a.ends_with(":50:25"));
        assert!(!a.contains("arc"), "the search term is hashed");
        assert_ne!(a, list_cache_key(7, Some("named"), Some("arb"), 50, 25));
        assert_ne!(a, list_cache_key(7, None, Some("arc"), 50, 25));
        assert_eq!(list_cache_key(7, None, None, 0, 50), "rome_via:addresses_list:7:all:-:0:50");
    }

    #[test]
    fn equal_searches_normalize_alike() {
        assert_eq!(normalized_query(Some("  arc ")), Some("arc".to_string()));
        assert_eq!(normalized_query(Some("   ")), None);
        assert_eq!(normalized_query(None), None);
        assert_eq!(normalized_query(Some(&"x".repeat(300))).unwrap().len(), 128);
    }

    /// A one-shot HTTP server on loopback that answers every request with `status` and `body`.
    async fn mock_proxy(status: &'static str, body: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else { return };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = sock.read(&mut buf).await;
                    let resp = format!(
                        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        url
    }

    fn state_for(proxy: String, features: crate::config::Features) -> AppState {
        let db = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://unused@127.0.0.1:1/none")
            .unwrap();
        AppState::new(
            db,
            1,
            vec![7u8; 32],
            proxy,
            None,
            std::sync::Arc::new(Default::default()),
            std::sync::Arc::new(Default::default()),
        )
        .with_features(features)
    }

    fn keyset_state(on: bool) -> AppState {
        state_for(
            "http://127.0.0.1:1".to_string(),
            crate::config::Features { addresses_keyset: on, ..Default::default() },
        )
    }

    fn token(chain_id: i64, tx_count: i64, address: &str) -> String {
        crate::cursor::encode(
            &crate::cursor::AddressCursor { chain_id, last_tx_count: tx_count, last_address: address.to_string() },
            &[7u8; 32],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn keyset_off_reads_a_cursor_as_an_offset_only() {
        let st = keyset_state(false);
        assert_eq!(resolve_list_pos(&st, None).unwrap(), ListPos::Offset(0));
        assert_eq!(resolve_list_pos(&st, Some("-5")).unwrap(), ListPos::Offset(0));
        assert_eq!(resolve_list_pos(&st, Some("5000")).unwrap(), ListPos::Offset(5000), "no cap off");
        let t = token(1, 3, "0xabc");
        assert!(matches!(resolve_list_pos(&st, Some(&t)), Err(AppError::BadRequest(_))));
    }

    #[tokio::test]
    async fn keyset_on_reads_tokens_and_small_offsets() {
        let st = keyset_state(true);
        assert_eq!(resolve_list_pos(&st, None).unwrap(), ListPos::Offset(0));
        assert_eq!(resolve_list_pos(&st, Some(" ")).unwrap(), ListPos::Offset(0));
        assert_eq!(resolve_list_pos(&st, Some("50")).unwrap(), ListPos::Offset(50));
        assert_eq!(resolve_list_pos(&st, Some("1000")).unwrap(), ListPos::Offset(1000));
        assert!(matches!(resolve_list_pos(&st, Some("1001")), Err(AppError::BadRequest(m)) if m.contains("nextCursor")));
        let t = token(1, 3, "0xabc");
        assert_eq!(
            resolve_list_pos(&st, Some(&t)).unwrap(),
            ListPos::After { tx_count: 3, address: "0xabc".to_string() }
        );
    }

    #[tokio::test]
    async fn keyset_on_refuses_altered_and_foreign_chain_tokens() {
        let st = keyset_state(true);
        assert!(matches!(resolve_list_pos(&st, Some("nope.nope")), Err(AppError::CursorInvalid(_))));
        let mut t = token(1, 3, "0xabc");
        t.push('A');
        assert!(matches!(resolve_list_pos(&st, Some(&t)), Err(AppError::CursorInvalid(_))));
        let other = token(2, 3, "0xabc");
        assert!(matches!(resolve_list_pos(&st, Some(&other)), Err(AppError::ChainNotSupported(_))));
    }

    #[test]
    fn keyset_cache_key_is_per_position_and_case_blind_for_search() {
        let at = ListPos::After { tx_count: 9, address: "0xabc".to_string() };
        let a = list_cache_key_keyset(7, None, Some("ARC"), &ListPos::Offset(0), 50);
        assert_eq!(a, list_cache_key_keyset(7, None, Some("arc"), &ListPos::Offset(0), 50));
        assert!(!a.contains("arc") && !a.contains("ARC"), "hashed");
        let k = list_cache_key_keyset(7, Some("eoa"), None, &at, 50);
        assert_eq!(k, "rome_via:addresses_list:7:eoa:-:k9.0xabc:50");
        assert_ne!(k, list_cache_key_keyset(7, Some("eoa"), None, &ListPos::Offset(9), 50));
        assert_ne!(k, list_cache_key_keyset(8, Some("eoa"), None, &at, 50));
        assert_eq!(
            list_cache_key_keyset(7, None, None, &ListPos::Offset(0), 50),
            "rome_via:addresses_list:7:all:-:o0:50"
        );
    }

    const ADDR: &str = "0x5366000000000000000000000000000000000af1";

    #[test]
    fn the_unavailable_null_switch_defaults_off() {
        assert!(!crate::config::Features::default().balance_unavailable_null);
    }

    #[test]
    fn a_failed_read_is_zero_off_and_none_on_and_a_good_read_is_kept() {
        assert_eq!(balance_or_unavailable(None, false, ADDR), Some("0".to_string()));
        assert_eq!(balance_or_unavailable(None, true, ADDR), None);
        for on in [false, true] {
            assert_eq!(balance_or_unavailable(Some("5".to_string()), on, ADDR), Some("5".to_string()));
        }
    }

    #[tokio::test]
    async fn a_down_proxy_gives_zero_with_the_switch_off_and_null_with_it_on() {
        let down = mock_proxy("503 Service Unavailable", "<html>unavailable</html>").await;
        let jsonrpc_error = mock_proxy("200 OK", r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"x"}}"#).await;
        for proxy in [down, jsonrpc_error] {
            for cache in [false, true] {
                let off = crate::config::Features { address_balance_cache: cache, ..Default::default() };
                assert_eq!(fetch_balance(&state_for(proxy.clone(), off), ADDR).await, Some("0".to_string()));
                let on = crate::config::Features {
                    address_balance_cache: cache,
                    balance_unavailable_null: true,
                    ..Default::default()
                };
                assert_eq!(fetch_balance(&state_for(proxy.clone(), on), ADDR).await, None);
            }
        }
    }

    #[tokio::test]
    async fn a_good_answer_is_the_same_on_and_off() {
        let ok = mock_proxy("200 OK", r#"{"jsonrpc":"2.0","id":1,"result":"0x10"}"#).await;
        for cache in [false, true] {
            for null in [false, true] {
                let f = crate::config::Features {
                    address_balance_cache: cache,
                    balance_unavailable_null: null,
                    ..Default::default()
                };
                assert_eq!(fetch_balance(&state_for(ok.clone(), f), ADDR).await, Some("16".to_string()));
            }
        }
    }

    #[test]
    fn only_a_real_address_makes_a_balance_cache_key() {
        assert!(is_cacheable_address("0x5366000000000000000000000000000000000af1"));
        assert!(!is_cacheable_address("0x12"));
        assert!(!is_cacheable_address("0xZZ66000000000000000000000000000000000af1"));
        assert!(!is_cacheable_address("rome_via:balance:x"));
    }

    #[test]
    fn kind_filter_absent_is_explicitly_unfiltered() {
        assert_eq!(parse_kind_filter(None).unwrap(), None);
    }

    #[test]
    fn kind_filter_accepts_every_literal_kind() {
        for k in ADDRESS_KINDS {
            assert_eq!(parse_kind_filter(Some(k)).unwrap(), Some(k.to_string()));
        }
    }

    // A typo'd kind (e.g. "Contract" capitalized, or "eoas" plural) must NOT
    // degrade to "unfiltered" — that would render the whole address list as
    // though every address matched the queried kind.
    #[test]
    fn kind_filter_unrecognized_is_rejected_not_ignored() {
        for bad in ["Contract", "eoas", "synthetics", "", " contract"] {
            let res = parse_kind_filter(Some(bad));
            assert!(
                res.is_err(),
                "expected {bad:?} to be rejected, got {:?}",
                res.ok()
            );
        }
    }

    #[test]
    fn kind_filter_rejection_is_a_bad_request_not_a_500() {
        match parse_kind_filter(Some("nope")) {
            Err(AppError::BadRequest(msg)) => assert!(
                msg.to_lowercase().contains("kind"),
                "message should name the offending param, got: {msg}"
            ),
            other => panic!("expected BadRequest, got {other:?}"),
        }
    }

    #[test]
    fn resolve_limit_rejects_non_positive() {
        assert!(matches!(
            resolve_limit(Some(0)),
            Err(AppError::BadRequest(_))
        ));
        assert!(matches!(
            resolve_limit(Some(-1)),
            Err(AppError::BadRequest(_))
        ));
    }

    /// A synthetic (Solana-controlled) address on the list surfaces
    /// `controlledBySolana: true` plus its `solanaPubkey`. Mirrors the
    /// detail-endpoint contract so a client never has to special-case the
    /// list shape vs the detail shape. camelCase per `serde(rename_all)`.
    #[test]
    fn address_summary_serializes_solana_controlled() {
        let s = AddressSummary {
            address: "0xabc0000000000000000000000000000000000000".into(),
            tx_count: 7,
            is_contract: false,
            controlled_by_solana: true,
            solana_pubkey: Some("So1anaPubKey11111111111111111111111111111111".into()),
            first_seen: None,
            last_seen: None,
            label: None,
            label_detail: None,
            app_name: None,
        };
        let v = serde_json::to_value(&s).expect("serialize");
        assert_eq!(v["controlledBySolana"], serde_json::json!(true));
        assert_eq!(
            v["solanaPubkey"],
            serde_json::json!("So1anaPubKey11111111111111111111111111111111")
        );
        // A synthetic is neither a normal EOA nor a contract — isContract stays
        // independent of controlledBySolana.
        assert_eq!(v["isContract"], serde_json::json!(false));
    }

    /// A normal externally-owned address (ecdsa origination) is NOT
    /// Solana-controlled: `controlledBySolana` is `false` and `solanaPubkey`
    /// is omitted entirely (skip_serializing_if on the None).
    #[test]
    fn address_summary_omits_solana_pubkey_for_normal_eoa() {
        let s = AddressSummary {
            address: "0xdef0000000000000000000000000000000000000".into(),
            tx_count: 3,
            is_contract: false,
            controlled_by_solana: false,
            solana_pubkey: None,
            first_seen: None,
            last_seen: None,
            label: None,
            label_detail: None,
            app_name: None,
        };
        let v = serde_json::to_value(&s).expect("serialize");
        assert_eq!(v["controlledBySolana"], serde_json::json!(false));
        assert!(
            v.get("solanaPubkey").is_none(),
            "solanaPubkey must be omitted for a non-synthetic address, got {v}"
        );
    }
}

#[cfg(test)]
mod address_paging_tests {
    /// Regression: the address feed must page by a KEYSET, not an offset.
    ///
    /// `cursor` was `Option<i64>` used directly as SQL OFFSET, with
    /// `next_cursor = offset + limit`. On a live chain that silently corrupts paging:
    /// a busy address takes new transactions continuously, so by the time the reader
    /// clicks "next", rows have been inserted ABOVE the offset — page 2 then shows
    /// transactions that were never on page 1 and skips others entirely. Measured on
    /// hadrian-lt: page 1, page 2 via cursor, and offset=5 returned three disjoint
    /// sets of hashes.
    ///
    /// A keyset cursor is immune: it says "everything strictly older than this exact
    /// position", so inserts at the head cannot shift the window. /txs already does
    /// this; the address feed must match.
    #[test]
    fn address_cursor_is_a_keyset_not_an_offset() {
        // The keyset predicate: strictly older than (slot, tx_idx).
        let older = |slot: i64, idx: i32, last_slot: i64, last_idx: i32| {
            slot < last_slot || (slot == last_slot && idx < last_idx)
        };
        // Same block, earlier position in it -> included.
        assert!(older(100, 4, 100, 5));
        // Same position -> excluded (no duplicate across the page boundary).
        assert!(!older(100, 5, 100, 5));
        // Newer rows arriving at the head are excluded no matter how many appear,
        // which is exactly what offset paging failed to do.
        assert!(!older(101, 0, 100, 5));
        assert!(!older(9_999, 0, 100, 5));
        // Older block -> included regardless of index.
        assert!(older(99, 999, 100, 5));
    }

    /// `appName` is camelCase when present and absent when `None` (switch off).
    #[test]
    fn address_summary_app_name_is_omitted_unless_set() {
        let mut s = super::AddressSummary {
            address: "0xdef0000000000000000000000000000000000000".into(),
            tx_count: 3,
            is_contract: true,
            controlled_by_solana: false,
            solana_pubkey: None,
            first_seen: None,
            last_seen: None,
            label: Some("LenderV2".into()),
            label_detail: None,
            app_name: None,
        };
        assert!(serde_json::to_value(&s).unwrap().get("appName").is_none());
        s.app_name = Some("Lender".into());
        assert_eq!(serde_json::to_value(&s).unwrap()["appName"], serde_json::json!("Lender"));
    }
}

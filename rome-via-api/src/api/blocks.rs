use axum::{
    extract::{Path, Query, State},
    response::IntoResponse,
    Json,
};
use serde::Deserialize;
use sqlx::Row;

use crate::{
    api::models::{Block, EvmBlock, EvmBlocksPage, Page},
    cursor::{decode, encode, BlockCursor, EvmBlockCursor},
    error::AppError,
    state::AppState,
};

const DEFAULT_LIMIT: i64 = 20;
const MAX_LIMIT: i64 = 100;

/// Query parameters for GET /api/v1/blocks.
#[derive(Debug, Deserialize)]
pub struct BlockListQuery {
    /// Opaque cursor token from a previous response's `nextCursor`.
    pub cursor: Option<String>,
    /// Number of items per page (default 20, max 100).
    pub limit: Option<i64>,
}

/// GET /api/v1/blocks — paginated list of blocks, newest first.
#[utoipa::path(
    get,
    path = "/api/v1/blocks",
    params(
        ("cursor" = Option<String>, Query, description = "Pagination cursor from previous response"),
        ("limit" = Option<i64>, Query, description = "Items per page (default 20, max 100)")
    ),
    responses(
        (status = 200, description = "Paginated block list", body = inline(Page<Block>)),
        (status = 400, description = "Bad request / invalid cursor", body = crate::error::ProblemJson),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson)
    ),
    tag = "blocks"
)]
pub async fn list_blocks(
    State(state): State<AppState>,
    Query(params): Query<BlockListQuery>,
) -> Result<impl IntoResponse, AppError> {
    let limit = params
        .limit
        .unwrap_or(DEFAULT_LIMIT)
        .clamp(1, MAX_LIMIT);
    let chain_id = state.chain_id;

    // Decode cursor to get the last block number seen (exclusive upper bound).
    let last_number: i64 = if let Some(tok) = &params.cursor {
        let cur: BlockCursor = decode(tok, &state.cursor_secret)?;
        if cur.chain_id != chain_id {
            return Err(AppError::ChainNotSupported(format!(
                "cursor is for chain_id {} but serving {}",
                cur.chain_id, chain_id
            )));
        }
        cur.last_number
    } else {
        i64::MAX
    };

    // Fetch limit+1 rows so we can detect whether there is a next page.
    let rows = sqlx::query(
        r#"
        SELECT
            eb.params_number            AS number,
            eb.slot_number              AS slot,
            eb.slot_block_idx           AS slot_block_idx,
            eb.params_blockhash         AS hash,
            eb.params_parent_hash       AS parent_hash,
            eb.block_gas_used::TEXT     AS gas_used,
            eb.gas_recipient            AS gas_recipient,
            eb.params_block_timestamp::TEXT AS timestamp_raw,
            (
                SELECT COUNT(*)::BIGINT
                FROM rome_via.eth_block_txs ebt
                WHERE ebt.slot_number = eb.slot_number
                  AND ebt.slot_block_idx = eb.slot_block_idx
                  AND ebt.chain_id = eb.chain_id
            ) AS tx_count,
            -- Sum of per-tx gas-limit ceilings for txs in this block. Useful as
            -- a denominator for "block utilization of requested ceilings" —
            -- way more meaningful than the chain's static block ceiling.
            (
                SELECT SUM(et.gas_limit)::TEXT
                FROM rome_via.evm_tx et
                JOIN rome_via.eth_block_txs ebt2
                    ON ebt2.tx_hash = et.tx_hash AND ebt2.chain_id = et.chain_id
                WHERE et.chain_id = eb.chain_id
                  AND ebt2.slot_number = eb.slot_number
                  AND ebt2.slot_block_idx = eb.slot_block_idx
            ) AS gas_limit_sum,
            -- Per-block tx-type distribution (Rhea/Remus/Romulus). Returns a
            -- JSONB object so the API can hydrate a single TypeCounts struct
            -- without three extra round-trips.
            (
                SELECT jsonb_build_object(
                    'rhea',    COUNT(*) FILTER (WHERE rome_tx_type = 'Rhea'),
                    'remus',   COUNT(*) FILTER (WHERE rome_tx_type = 'Remus'),
                    'romulus', COUNT(*) FILTER (WHERE rome_tx_type = 'Romulus')
                )
                FROM rome_via.cross_chain_correlations ccc
                WHERE ccc.chain_id = eb.chain_id
                  AND ccc.block_number = eb.params_number
            ) AS type_counts_json
        FROM rome_via.eth_block eb
        WHERE eb.chain_id = $1
          AND eb.params_number < $2
        ORDER BY eb.params_number DESC
        LIMIT $3
        "#,
    )
    .bind(chain_id)
    .bind(last_number)
    .bind(limit + 1)
    .fetch_all(&state.db)
    .await?;

    let has_more = rows.len() as i64 > limit;

    let items: Vec<Block> = rows
        .into_iter()
        .take(limit as usize)
        .map(|r| {
            let timestamp_raw: Option<String> = r.try_get("timestamp_raw").ok().flatten();
            let timestamp = timestamp_raw
                .as_deref()
                .and_then(|s: &str| s.parse::<f64>().ok())
                .map(|epoch| {
                    chrono::DateTime::from_timestamp(epoch as i64, 0)
                        .unwrap_or_default()
                        .format("%Y-%m-%dT%H:%M:%SZ")
                        .to_string()
                });
            Block {
                number: r.try_get::<Option<i64>, _>("number").ok().flatten().unwrap_or(0),
                slot: r.try_get("slot").unwrap_or(0),
                slot_block_idx: r.try_get("slot_block_idx").unwrap_or(0),
                hash: r.try_get("hash").ok().flatten(),
                parent_hash: r.try_get("parent_hash").ok().flatten(),
                tx_count: r.try_get::<Option<i64>, _>("tx_count").ok().flatten().unwrap_or(0),
                gas_used: r.try_get::<Option<String>, _>("gas_used").ok().flatten().unwrap_or_else(|| "0".to_string()),
                gas_limit_sum: r.try_get::<Option<String>, _>("gas_limit_sum").ok().flatten(),
                type_counts: parse_type_counts(r.try_get::<Option<serde_json::Value>, _>("type_counts_json").ok().flatten()),
                gas_recipient: r.try_get::<Option<String>, _>("gas_recipient").ok().flatten(),
                timestamp,
            }
        })
        .collect();

    let next_cursor = if has_more {
        items.last().and_then(|b| {
            let cur = BlockCursor {
                chain_id,
                last_number: b.number,
            };
            encode(&cur, &state.cursor_secret).ok()
        })
    } else {
        None
    };

    Ok(Json(Page {
        has_more,
        next_cursor,
        items,
    }))
}

/// GET /api/v1/blocks/:number — single block by EVM block number.
#[utoipa::path(
    get,
    path = "/api/v1/blocks/{number}",
    params(
        ("number" = i64, Path, description = "EVM block number")
    ),
    responses(
        (status = 200, description = "Block detail", body = Block),
        (status = 404, description = "Block not found", body = crate::error::ProblemJson),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson)
    ),
    tag = "blocks"
)]
pub async fn get_block_by_number(
    State(state): State<AppState>,
    Path(number): Path<i64>,
) -> Result<impl IntoResponse, AppError> {
    let chain_id = state.chain_id;

    let row = sqlx::query(
        r#"
        SELECT
            eb.params_number            AS number,
            eb.slot_number              AS slot,
            eb.slot_block_idx           AS slot_block_idx,
            eb.params_blockhash         AS hash,
            eb.params_parent_hash       AS parent_hash,
            eb.block_gas_used::TEXT     AS gas_used,
            eb.gas_recipient            AS gas_recipient,
            eb.params_block_timestamp::TEXT AS timestamp_raw,
            (
                SELECT COUNT(*)::BIGINT
                FROM rome_via.eth_block_txs ebt
                WHERE ebt.slot_number = eb.slot_number
                  AND ebt.slot_block_idx = eb.slot_block_idx
                  AND ebt.chain_id = eb.chain_id
            ) AS tx_count,
            -- Sum of per-tx gas-limit ceilings for txs in this block. Useful as
            -- a denominator for "block utilization of requested ceilings" —
            -- way more meaningful than the chain's static block ceiling.
            (
                SELECT SUM(et.gas_limit)::TEXT
                FROM rome_via.evm_tx et
                JOIN rome_via.eth_block_txs ebt2
                    ON ebt2.tx_hash = et.tx_hash AND ebt2.chain_id = et.chain_id
                WHERE et.chain_id = eb.chain_id
                  AND ebt2.slot_number = eb.slot_number
                  AND ebt2.slot_block_idx = eb.slot_block_idx
            ) AS gas_limit_sum,
            -- Per-block tx-type distribution (Rhea/Remus/Romulus). Returns a
            -- JSONB object so the API can hydrate a single TypeCounts struct
            -- without three extra round-trips.
            (
                SELECT jsonb_build_object(
                    'rhea',    COUNT(*) FILTER (WHERE rome_tx_type = 'Rhea'),
                    'remus',   COUNT(*) FILTER (WHERE rome_tx_type = 'Remus'),
                    'romulus', COUNT(*) FILTER (WHERE rome_tx_type = 'Romulus')
                )
                FROM rome_via.cross_chain_correlations ccc
                WHERE ccc.chain_id = eb.chain_id
                  AND ccc.block_number = eb.params_number
            ) AS type_counts_json
        FROM rome_via.eth_block eb
        WHERE eb.chain_id = $1
          AND eb.params_number = $2
        LIMIT 1
        "#,
    )
    .bind(chain_id)
    .bind(number)
    .fetch_optional(&state.db)
    .await?;

    let r = row.ok_or_else(|| AppError::NotFound(format!("block {number} not found")))?;

    let timestamp_raw: Option<String> = r.try_get("timestamp_raw").ok().flatten();
    let timestamp = timestamp_raw
        .as_deref()
        .and_then(|s: &str| s.parse::<f64>().ok())
        .map(|epoch| {
            chrono::DateTime::from_timestamp(epoch as i64, 0)
                .unwrap_or_default()
                .format("%Y-%m-%dT%H:%M:%SZ")
                .to_string()
        });

    Ok(Json(Block {
        number: r.try_get::<Option<i64>, _>("number").ok().flatten().unwrap_or(number),
        slot: r.try_get("slot").unwrap_or(0),
        slot_block_idx: r.try_get("slot_block_idx").unwrap_or(0),
        hash: r.try_get("hash").ok().flatten(),
        parent_hash: r.try_get("parent_hash").ok().flatten(),
        tx_count: r.try_get::<Option<i64>, _>("tx_count").ok().flatten().unwrap_or(0),
        gas_used: r.try_get::<Option<String>, _>("gas_used").ok().flatten().unwrap_or_else(|| "0".to_string()),
        gas_limit_sum: r.try_get::<Option<String>, _>("gas_limit_sum").ok().flatten(),
        type_counts: parse_type_counts(r.try_get::<Option<serde_json::Value>, _>("type_counts_json").ok().flatten()),
        gas_recipient: r.try_get::<Option<String>, _>("gas_recipient").ok().flatten(),
        timestamp,
    }))
}

/// Parse the `jsonb_build_object(...)` we emit for `type_counts_json`.
/// Returns None if the JSON is null/missing (block has no cross-chain rows
/// yet — counts unknown). Returns Some(zeros) if all three filters returned 0.
fn parse_type_counts(v: Option<serde_json::Value>) -> Option<crate::api::models::TypeCounts> {
    let v = v?;
    let obj = v.as_object()?;
    let g = |k: &str| obj.get(k).and_then(|x| x.as_i64()).unwrap_or(0);
    Some(crate::api::models::TypeCounts {
        rhea: g("rhea"),
        remus: g("remus"),
        romulus: g("romulus"),
    })
}

// ─────────────────────────────────────────────────────────────────────────────
// GET /api/v1/blocks/evm — blocks that carry EVM txs, with the empty-slot gaps between them
// ─────────────────────────────────────────────────────────────────────────────

const EVM_DEFAULT_LIMIT: i64 = 25;
const EVM_MAX_LIMIT: i64 = 100;
/// Freshness of the first page (the head moves every few hundred ms; 2 s is one refresh per tick).
const EVM_FIRST_PAGE_TTL_SECS: u64 = 2;
/// Freshness of a page below the head: history does not change.
const EVM_CURSOR_PAGE_TTL_SECS: u64 = 60;

/// Query parameters for GET /api/v1/blocks/evm.
#[derive(Debug, Deserialize)]
pub struct EvmBlocksQuery {
    /// Opaque cursor token from a previous response's `nextCursor`.
    pub cursor: Option<String>,
    /// Number of items per page (default 25, max 100).
    pub limit: Option<i64>,
}

/// One block found by the walk, before the gaps are known.
#[derive(Debug, Clone, PartialEq)]
pub struct WalkRow {
    pub slot: i64,
    pub idx: i32,
    /// False while the indexer has not written the block row of this slot yet (txs of the slot
    /// are there already). Such a row is left out of the page but still counts as a walk step.
    pub has_block: bool,
    pub number: i64,
    pub gas_used: String,
    pub ts_raw: Option<String>,
    pub tx_count: i64,
}

/// ISO-8601 UTC time of a block-timestamp column read as text (epoch seconds, maybe fractional).
fn iso_from_epoch_text(raw: Option<&str>) -> Option<String> {
    raw.and_then(|s| s.parse::<f64>().ok()).map(|epoch| {
        chrono::DateTime::from_timestamp(epoch as i64, 0)
            .unwrap_or_default()
            .format("%Y-%m-%dT%H:%M:%SZ")
            .to_string()
    })
}

/// Build the page from the walk's rows (newest first, up to `limit + 1` of them).
///
/// `gapBelow` of a block is the number of slots between it and the next older EVM block, which is
/// why the walk fetches one row more than the page shows: the last item's gap needs it. The extra
/// row also says there is another page. `latest_slot` is the chain head's slot; on the first page
/// `headGap` is the distance from it to the newest EVM block.
pub fn assemble_evm_page(
    rows: Vec<WalkRow>,
    limit: i64,
    latest_slot: Option<i64>,
    first_page: bool,
    chain_id: i64,
    cursor_key: &[u8],
) -> EvmBlocksPage {
    let limit = limit.max(1) as usize;
    // Pagination follows the walk, not the blocks found: a walked row with no block row yet is
    // omitted from the page but never ends it.
    let has_more = rows.len() > limit;
    let items: Vec<EvmBlock> = rows
        .iter()
        .take(limit)
        .enumerate()
        .filter(|(_, r)| r.has_block)
        .map(|(i, r)| EvmBlock {
            number: r.number,
            slot: r.slot,
            tx_count: r.tx_count,
            gas_used: r.gas_used.clone(),
            timestamp: iso_from_epoch_text(r.ts_raw.as_deref()),
            gap_below: rows
                .iter()
                .skip(i + 1)
                .find(|older| older.has_block)
                .map(|older| (r.slot - older.slot - 1).max(0)),
        })
        .collect();
    let head_gap = if first_page {
        match (latest_slot, rows.iter().find(|r| r.has_block)) {
            (Some(latest), Some(first)) => Some((latest - first.slot).max(0)),
            _ => None,
        }
    } else {
        None
    };
    let next_cursor = if has_more {
        rows.get(limit - 1).and_then(|last| {
            encode(
                &EvmBlockCursor {
                    chain_id,
                    last_slot: last.slot,
                    last_idx: last.idx,
                },
                cursor_key,
            )
            .ok()
        })
    } else {
        None
    };
    EvmBlocksPage {
        items,
        head_gap,
        next_cursor,
        has_more,
    }
}

/// Walk the blocks that carry txs, newest first, below `(below_slot, below_idx)`, and build a page.
///
/// A recursive skip-scan over the primary key of `eth_block_txs (chain_id, slot_number,
/// slot_block_idx, tx_hash)`: each step is one index probe for the next older block that has a
/// tx, so a run of empty slots costs nothing, and a page costs at most `limit + 1` probes plus
/// one small primary-key range count per block.
pub async fn evm_blocks_page(
    db: &sqlx::PgPool,
    chain_id: i64,
    cursor_key: &[u8],
    limit: i64,
    below_slot: i64,
    below_idx: i32,
    first_page: bool,
) -> Result<EvmBlocksPage, AppError> {
    let rows = sqlx::query(
        r#"
        WITH RECURSIVE walk(slot, idx, n) AS (
            (SELECT t.slot_number, t.slot_block_idx, 1
               FROM rome_via.eth_block_txs t
              WHERE t.chain_id = $1
                AND (t.slot_number, t.slot_block_idx) < ($2::BIGINT, $3::INTEGER)
              ORDER BY t.slot_number DESC, t.slot_block_idx DESC
              LIMIT 1)
            UNION ALL
            SELECT nx.slot_number, nx.slot_block_idx, w.n + 1
              FROM walk w
              CROSS JOIN LATERAL (
                  SELECT t.slot_number, t.slot_block_idx
                    FROM rome_via.eth_block_txs t
                   WHERE t.chain_id = $1
                     AND (t.slot_number, t.slot_block_idx) < (w.slot, w.idx)
                   ORDER BY t.slot_number DESC, t.slot_block_idx DESC
                   LIMIT 1) nx
             WHERE w.n < $4::INTEGER
        )
        SELECT w.slot                          AS slot,
               w.idx                           AS idx,
               eb.params_number                AS number,
               eb.block_gas_used::TEXT         AS gas_used,
               eb.params_block_timestamp::TEXT AS ts_raw,
               (SELECT COUNT(*)::BIGINT
                  FROM rome_via.eth_block_txs c
                 WHERE c.chain_id = $1
                   AND c.slot_number = w.slot
                   AND c.slot_block_idx = w.idx) AS tx_count
          FROM walk w
          LEFT JOIN rome_via.eth_block eb
            ON eb.chain_id = $1
           AND eb.slot_number = w.slot
           AND eb.slot_block_idx = w.idx
           AND eb.params_number IS NOT NULL
         ORDER BY w.slot DESC, w.idx DESC
        "#,
    )
    .bind(chain_id)
    .bind(below_slot)
    .bind(below_idx)
    .bind((limit + 1) as i32)
    .fetch_all(db)
    .await?;

    let rows: Vec<WalkRow> = rows
        .iter()
        .map(|r| WalkRow {
            slot: r.try_get("slot").unwrap_or(0),
            idx: r.try_get("idx").unwrap_or(0),
            has_block: r.try_get::<Option<i64>, _>("number").ok().flatten().is_some(),
            number: r.try_get::<Option<i64>, _>("number").ok().flatten().unwrap_or(0),
            gas_used: r
                .try_get::<Option<String>, _>("gas_used")
                .ok()
                .flatten()
                .unwrap_or_else(|| "0".to_string()),
            ts_raw: r.try_get::<Option<String>, _>("ts_raw").ok().flatten(),
            tx_count: r.try_get::<Option<i64>, _>("tx_count").ok().flatten().unwrap_or(0),
        })
        .collect();

    let latest_slot = if first_page && !rows.is_empty() {
        sqlx::query_scalar::<_, Option<i64>>(
            "SELECT MAX(slot_number) FROM rome_via.eth_block WHERE chain_id = $1",
        )
        .bind(chain_id)
        .fetch_one(db)
        .await?
    } else {
        None
    };

    Ok(assemble_evm_page(rows, limit, latest_slot, first_page, chain_id, cursor_key))
}

/// GET /api/v1/blocks/evm — blocks that carry EVM txs, newest first, with the number of empty
/// slots between them. 404 while `[features] evm_blocks_list` is off.
#[utoipa::path(
    get,
    path = "/api/v1/blocks/evm",
    params(
        ("cursor" = Option<String>, Query, description = "Pagination cursor from previous response"),
        ("limit" = Option<i64>, Query, description = "Items per page (default 25, max 100)")
    ),
    responses(
        (status = 200, description = "Page of EVM blocks with gapBelow and (first page) headGap"),
        (status = 400, description = "Bad request / invalid cursor", body = crate::error::ProblemJson),
        (status = 404, description = "Switched off", body = crate::error::ProblemJson),
        (status = 500, description = "Internal error", body = crate::error::ProblemJson)
    ),
    tag = "blocks"
)]
pub async fn list_evm_blocks(
    State(state): State<AppState>,
    Query(params): Query<EvmBlocksQuery>,
) -> Result<impl IntoResponse, AppError> {
    if !state.features.evm_blocks_list {
        return Err(AppError::NotFound("evm blocks list is not enabled".to_string()));
    }
    let limit = params.limit.unwrap_or(EVM_DEFAULT_LIMIT).clamp(1, EVM_MAX_LIMIT);
    let chain_id = state.chain_id;

    let (below_slot, below_idx, first_page) = match &params.cursor {
        Some(tok) => {
            let cur: EvmBlockCursor = decode(tok, &state.cursor_secret)?;
            if cur.chain_id != chain_id {
                return Err(AppError::ChainNotSupported(format!(
                    "cursor is for chain_id {} but serving {}",
                    cur.chain_id, chain_id
                )));
            }
            (cur.last_slot, cur.last_idx, false)
        }
        None => (i64::MAX, i32::MAX, true),
    };

    // The key comes from the verified cursor's contents, never from the raw token.
    let (key, ttl) = if first_page {
        (
            format!("rome_via:evm_blocks:{chain_id}:{limit}:first"),
            EVM_FIRST_PAGE_TTL_SECS,
        )
    } else {
        (
            format!("rome_via:evm_blocks:{chain_id}:{limit}:{below_slot}:{below_idx}"),
            EVM_CURSOR_PAGE_TTL_SECS,
        )
    };
    let db = state.db.clone();
    let cursor_key = state.cursor_secret.clone();
    let body = crate::cache::cached_json(&state, &key, ttl, move || async move {
        let page =
            evm_blocks_page(&db, chain_id, &cursor_key, limit, below_slot, below_idx, first_page).await?;
        serde_json::to_value(page).map_err(|e| AppError::Internal(e.to_string()))
    })
    .await?;
    Ok(Json(body))
}

#[cfg(test)]
mod evm_tests {
    use super::*;

    const SECRET: &[u8] = b"test-secret";

    fn row(slot: i64) -> WalkRow {
        WalkRow {
            slot,
            idx: 0,
            has_block: true,
            number: slot / 10,
            gas_used: "21000".to_string(),
            ts_raw: Some("1700000000".to_string()),
            tx_count: 1,
        }
    }

    #[test]
    fn gaps_are_the_slots_between_blocks_and_the_extra_row_closes_the_last_item() {
        // slots 100, 99, 90, 50 with limit 3: the fourth row only closes the third item's gap.
        let page = assemble_evm_page(vec![row(100), row(99), row(90), row(50)], 3, Some(103), true, 7, SECRET);
        assert_eq!(page.items.len(), 3);
        assert_eq!(page.items[0].gap_below, Some(0));
        assert_eq!(page.items[1].gap_below, Some(8));
        assert_eq!(page.items[2].gap_below, Some(39));
        assert_eq!(page.head_gap, Some(3));
        assert!(page.has_more);
        let cur: EvmBlockCursor = decode(page.next_cursor.as_deref().unwrap(), SECRET).unwrap();
        assert_eq!((cur.chain_id, cur.last_slot, cur.last_idx), (7, 90, 0));
    }

    #[test]
    fn the_last_page_has_no_gap_for_its_last_item_and_no_cursor() {
        let page = assemble_evm_page(vec![row(40), row(30)], 5, None, false, 7, SECRET);
        assert_eq!(page.items.len(), 2);
        assert_eq!(page.items[0].gap_below, Some(9));
        assert_eq!(page.items[1].gap_below, None);
        assert!(!page.has_more);
        assert!(page.next_cursor.is_none());
        assert!(page.head_gap.is_none(), "headGap is for the first page only");
    }

    #[test]
    fn a_walked_row_without_a_block_row_is_omitted_but_never_ends_the_page() {
        let mut missing = row(99);
        missing.has_block = false;
        // limit 2: walk rows 100, 99 (no block yet), 90. The page shows 100 only, and a cursor
        // at 99 points past it.
        let page = assemble_evm_page(vec![row(100), missing.clone(), row(90)], 2, None, false, 7, SECRET);
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].slot, 100);
        assert_eq!(page.items[0].gap_below, Some(9), "gap is to the next older block that exists");
        assert!(page.has_more);
        let cur: EvmBlockCursor = decode(page.next_cursor.as_deref().unwrap(), SECRET).unwrap();
        assert_eq!(cur.last_slot, 99);
        // The limit-th walk row is the one without a block: still a cursor.
        let page = assemble_evm_page(vec![row(100), missing, row(90)], 2, None, false, 7, SECRET);
        assert!(page.next_cursor.is_some());
    }

    #[test]
    fn an_empty_walk_is_an_empty_page() {
        let page = assemble_evm_page(vec![], 25, Some(10), true, 7, SECRET);
        assert!(page.items.is_empty() && !page.has_more && page.head_gap.is_none());
    }

    #[test]
    fn two_blocks_of_one_slot_have_gap_zero() {
        let mut a = row(10);
        a.idx = 1;
        let b = row(10);
        let page = assemble_evm_page(vec![a, b], 5, None, false, 7, SECRET);
        assert_eq!(page.items[0].gap_below, Some(0));
    }

    #[test]
    fn timestamp_is_iso_and_gas_is_a_decimal_string() {
        let page = assemble_evm_page(vec![row(10)], 5, None, false, 7, SECRET);
        assert_eq!(page.items[0].timestamp.as_deref(), Some("2023-11-14T22:13:20Z"));
        assert_eq!(page.items[0].gas_used, "21000");
        let v = serde_json::to_value(&page).unwrap();
        assert!(v["items"][0]["gapBelow"].is_null(), "gapBelow is null, not absent, when nothing is older");
        assert!(v.get("headGap").is_none());
    }
}

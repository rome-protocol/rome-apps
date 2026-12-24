// GET /api/v1/blocks/evm against a seeded chain with runs of empty slots: the blocks that carry
// txs come back newest first with the number of empty slots below each, the head gap on the first
// page, and a signed cursor for the next one. Each test has its own database (tests/support).

mod support;

use axum::{
    extract::{Query, State},
    response::IntoResponse,
};
use rome_via_api::api::blocks::{evm_blocks_page, list_evm_blocks, EvmBlocksQuery};
use rome_via_api::config::Features;
use support::{seed_block, seed_txs, state, TestDb};

const CHAIN: i64 = 991001;

/// Blocks exist at every slot from 50 to 103 only where listed; txs sit in 100, 99, 90, 50.
/// Slots 97, 98 and 103 hold a block without txs (oracle-less empty blocks), so the walk must
/// skip them, and 103 is the head.
async fn seed(pool: &sqlx::PgPool) {
    let with_txs = [(100i64, 3i32), (99, 1), (90, 2), (50, 1)];
    for (i, (slot, n)) in with_txs.iter().enumerate() {
        seed_block(pool, CHAIN, *slot, 0, 1000 + i as i64, 1_700_000_000 + *slot, 21_000 * *n as i64).await;
        seed_txs(pool, CHAIN, *slot, 0, *n).await;
    }
    for (i, slot) in [97i64, 98, 103].iter().enumerate() {
        seed_block(pool, CHAIN, *slot, 0, 2000 + i as i64, 1_700_000_000 + *slot, 0).await;
    }
}

async fn json_of(resp: axum::response::Response) -> (u16, serde_json::Value) {
    let status = resp.status().as_u16();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null))
}

#[tokio::test]
async fn the_walk_skips_empty_slots_and_reports_the_gaps() {
    let Some(db) = TestDb::new("evmblocks").await else { return };
    seed(&db.pool).await;

    let page = evm_blocks_page(&db.pool, CHAIN, b"s", 3, i64::MAX, i32::MAX, true)
        .await
        .unwrap();
    let slots: Vec<i64> = page.items.iter().map(|b| b.slot).collect();
    assert_eq!(slots, [100, 99, 90]);
    let gaps: Vec<Option<i64>> = page.items.iter().map(|b| b.gap_below).collect();
    assert_eq!(gaps, [Some(0), Some(8), Some(39)], "gap = slots between this block and the next older one");
    assert_eq!(page.head_gap, Some(3), "slot 103 is the head, the newest EVM block is 100");
    assert!(page.has_more && page.next_cursor.is_some());
    assert_eq!(page.items[0].tx_count, 3);
    assert_eq!(page.items[0].gas_used, "63000");
    assert_eq!(page.items[0].number, 1000);
    assert_eq!(page.items[0].timestamp.as_deref(), Some("2023-11-14T22:15:00Z"));

    // The last page: no cursor, the oldest block has nothing below it.
    let last = evm_blocks_page(&db.pool, CHAIN, b"s", 3, 90, 0, false).await.unwrap();
    assert_eq!(last.items.len(), 1);
    assert_eq!(last.items[0].slot, 50);
    assert_eq!(last.items[0].gap_below, None);
    assert!(!last.has_more && last.next_cursor.is_none());
    assert!(last.head_gap.is_none(), "headGap is for the first page only");
}

#[tokio::test]
async fn the_endpoint_pages_with_its_cursor_and_is_404_while_off() {
    let Some(db) = TestDb::new("evmblocks_h").await else { return };
    seed(&db.pool).await;

    let off = state(db.pool.clone(), CHAIN);
    let resp = list_evm_blocks(State(off), Query(EvmBlocksQuery { cursor: None, limit: None }))
        .await
        .into_response();
    assert_eq!(resp.status().as_u16(), 404, "the switch is off");

    let on = state(db.pool.clone(), CHAIN).with_features(Features {
        evm_blocks_list: true,
        ..Features::default()
    });
    let resp = list_evm_blocks(State(on.clone()), Query(EvmBlocksQuery { cursor: None, limit: Some(2) }))
        .await
        .into_response();
    let (status, v) = json_of(resp).await;
    assert_eq!(status, 200);
    assert_eq!(v["items"].as_array().unwrap().len(), 2);
    assert_eq!(v["items"][0]["slot"], 100);
    assert_eq!(v["items"][1]["gapBelow"], 8);
    assert_eq!(v["headGap"], 3);
    assert_eq!(v["hasMore"], true);
    let cursor = v["nextCursor"].as_str().unwrap().to_string();

    let resp = list_evm_blocks(State(on.clone()), Query(EvmBlocksQuery { cursor: Some(cursor), limit: Some(2) }))
        .await
        .into_response();
    let (status, v) = json_of(resp).await;
    assert_eq!(status, 200);
    let slots: Vec<i64> = v["items"].as_array().unwrap().iter().map(|b| b["slot"].as_i64().unwrap()).collect();
    assert_eq!(slots, [90, 50]);
    assert!(v["items"][1]["gapBelow"].is_null());
    assert!(v.get("headGap").is_none());
    assert_eq!(v["hasMore"], false);
    assert!(v["nextCursor"].is_null());

    // A made-up cursor is a 400, not a scan.
    let resp = list_evm_blocks(
        State(on),
        Query(EvmBlocksQuery { cursor: Some("made-up.cursor".to_string()), limit: None }),
    )
    .await
    .into_response();
    assert_eq!(resp.status().as_u16(), 400);
}

#[tokio::test]
async fn another_chains_blocks_are_not_walked() {
    let Some(db) = TestDb::new("evmblocks_c").await else { return };
    seed(&db.pool).await;
    seed_block(&db.pool, CHAIN + 1, 500, 0, 5000, 1_700_000_500, 1).await;
    seed_txs(&db.pool, CHAIN + 1, 500, 0, 1).await;
    let page = evm_blocks_page(&db.pool, CHAIN, b"s", 10, i64::MAX, i32::MAX, true).await.unwrap();
    assert_eq!(page.items.len(), 4);
    assert!(page.items.iter().all(|b| b.slot <= 100));
}

#[tokio::test]
async fn a_walked_row_without_a_block_row_at_the_head_does_not_stop_pagination() {
    let Some(db) = TestDb::new("evmblocks_m").await else { return };
    seed(&db.pool).await;
    // Slot 105 has txs but the indexer has not written its block row yet.
    seed_txs(&db.pool, CHAIN, 105, 0, 2).await;

    // limit 1: the first walk step is the block-less 105, the second is 100.
    let first = evm_blocks_page(&db.pool, CHAIN, b"s", 1, i64::MAX, i32::MAX, true).await.unwrap();
    assert!(first.items.is_empty(), "the block-less row is omitted");
    assert!(first.has_more && first.next_cursor.is_some(), "but the page is not the last one");

    // Following the cursors through the endpoint reaches every block that exists.
    let on = state(db.pool.clone(), CHAIN).with_features(Features {
        evm_blocks_list: true,
        ..Features::default()
    });
    let mut slots: Vec<i64> = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..12 {
        let resp = list_evm_blocks(State(on.clone()), Query(EvmBlocksQuery { cursor: cursor.clone(), limit: Some(1) }))
            .await
            .into_response();
        let (status, v) = json_of(resp).await;
        assert_eq!(status, 200);
        slots.extend(v["items"].as_array().unwrap().iter().map(|b| b["slot"].as_i64().unwrap()));
        match v["nextCursor"].as_str() {
            Some(c) => cursor = Some(c.to_string()),
            None => break,
        }
    }
    assert_eq!(slots, [100, 99, 90, 50]);
}

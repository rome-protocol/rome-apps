// With every redesign switch off the API answers as it did before them: the new endpoints are 404
// (or an empty app list), the overview carries no live-head fields, and the address list is the
// same bytes through the cached route as through the plain handler. With a switch on, the
// matching behaviour appears alone. Each test has its own database (tests/support).

mod support;

use axum::{
    extract::{Query, State},
    response::IntoResponse,
};
use rome_via_api::api::activity::activity;
use rome_via_api::api::addresses::{list_addresses, list_addresses_route, PaginationQuery};
use rome_via_api::api::apps::{bridge, list_apps, pools};
use rome_via_api::api::stats::overview;
use rome_via_api::config::{Features, PoolsConfig, SolgateApiConfig};
use support::{state, TestDb};

const CHAIN: i64 = 991002;

async fn bytes_of(resp: axum::response::Response) -> (u16, Vec<u8>) {
    let status = resp.status().as_u16();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (status, bytes.to_vec())
}

async fn json_of(resp: axum::response::Response) -> (u16, serde_json::Value) {
    let (status, bytes) = bytes_of(resp).await;
    (status, serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null))
}

fn query(kind: Option<&str>, q: Option<&str>, cursor: Option<i64>, limit: Option<i64>) -> PaginationQuery {
    PaginationQuery {
        cursor: cursor.map(|c| c.to_string()),
        limit,
        kind: kind.map(str::to_string),
        q: q.map(str::to_string),
    }
}

#[tokio::test]
async fn every_new_endpoint_is_off_with_the_switches_off() {
    let Some(db) = TestDb::new("sw_off").await else { return };
    let st = state(db.pool.clone(), CHAIN);

    for resp in [
        activity(State(st.clone())).await.into_response(),
        pools(State(st.clone())).await.into_response(),
        bridge(State(st.clone())).await.into_response(),
    ] {
        assert_eq!(resp.status().as_u16(), 404);
    }
    let (status, v) = json_of(list_apps(State(st.clone())).await.into_response()).await;
    assert_eq!((status, v), (200, serde_json::json!({"apps": []})));

    // Sources configured but the switches off: still nothing.
    let configured = st.clone().with_apps(
        Some(PoolsConfig { rome_dex_url: Some("http://dex".to_string()), ..Default::default() }),
        Some(SolgateApiConfig {
            bridge_address: "0x5366000000000000000000000000000000000af1".to_string(),
            network_id: Some(74),
            ..Default::default()
        }),
    );
    assert_eq!(pools(State(configured.clone())).await.into_response().status().as_u16(), 404);
    assert_eq!(bridge(State(configured.clone())).await.into_response().status().as_u16(), 404);
    let (_, v) = json_of(list_apps(State(configured)).await.into_response()).await;
    assert_eq!(v, serde_json::json!({"apps": []}));
}

#[tokio::test]
async fn overview_carries_gas_and_block_time_only_with_the_switch_on_and_a_fresh_reading() {
    let Some(db) = TestDb::new("sw_head").await else { return };
    let off = state(db.pool.clone(), CHAIN);
    let (status, base) = json_of(overview(State(off.clone())).await.into_response()).await;
    assert_eq!(status, 200);
    for k in ["gasPriceWei", "gasPriceAt", "blockTimeMs"] {
        assert!(base.get(k).is_none(), "{k} must not exist with the switch off");
    }

    // Switch off: a reading in memory is ignored.
    {
        let mut head = off.live_head.write().await;
        head.gas_price_wei = Some("1".to_string());
        head.gas_price_at = Some(chrono::Utc::now().timestamp());
    }
    let (_, v) = json_of(overview(State(off)).await.into_response()).await;
    assert_eq!(v, base, "with the switch off the response is untouched");

    // Switch on, fresh reading: the three fields appear and nothing else changes.
    let on = state(db.pool.clone(), CHAIN).with_features(Features {
        stats_live_head: true,
        ..Features::default()
    });
    {
        let mut head = on.live_head.write().await;
        head.gas_price_wei = Some("69300000000".to_string());
        head.gas_price_at = Some(chrono::Utc::now().timestamp());
        head.block_time_ms = Some(240);
        head.block_time_at = Some(chrono::Utc::now().timestamp());
    }
    let (_, v) = json_of(overview(State(on.clone())).await.into_response()).await;
    assert_eq!(v["gasPriceWei"], "69300000000");
    assert_eq!(v["blockTimeMs"], 240);
    assert!(v["gasPriceAt"].is_string());
    let mut without = v.clone();
    for k in ["gasPriceWei", "gasPriceAt", "blockTimeMs"] {
        without.as_object_mut().unwrap().remove(k);
    }
    assert_eq!(without, base);

    // Switch on, the reading is 121 s old: the gas value is dropped, never shown stale.
    {
        let mut head = on.live_head.write().await;
        head.gas_price_at = Some(chrono::Utc::now().timestamp() - 121);
        head.block_time_at = Some(chrono::Utc::now().timestamp() - 121);
    }
    let (_, v) = json_of(overview(State(on)).await.into_response()).await;
    for k in ["gasPriceWei", "gasPriceAt", "blockTimeMs"] {
        assert!(v.get(k).is_none(), "{k} is older than 120 s and must be left out");
    }
}

async fn seed_addresses(pool: &sqlx::PgPool) {
    // address, tx_count, is_contract, display_label (None: no label row; Some(None): a row with no label)
    let rows: [(&str, i64, bool, Option<Option<&str>>); 5] = [
        ("0x000000000000000000000000000000000000a001", 10, true, Some(Some("Router"))),
        ("0x000000000000000000000000000000000000a002", 30, true, Some(Some("Lender V2"))),
        ("0x000000000000000000000000000000000000a003", 20, false, Some(Some("Treasury"))),
        ("0x000000000000000000000000000000000000a004", 99, true, Some(None)),
        ("0x000000000000000000000000000000000000a005", 5, false, None),
    ];
    for (addr, txs, is_contract, label) in rows {
        sqlx::query(
            "INSERT INTO rome_via.address_stats (chain_id, address, tx_count, is_contract) VALUES ($1,$2,$3,$4)",
        )
        .bind(CHAIN)
        .bind(addr)
        .bind(txs)
        .bind(is_contract)
        .execute(pool)
        .await
        .unwrap();
        if let Some(label) = label {
            sqlx::query(
                "INSERT INTO rome_via.contract_labels (chain_id, address, display_label, raw_name) VALUES ($1,$2,$3,'x')",
            )
            .bind(CHAIN)
            .bind(addr)
            .bind(label)
            .execute(pool)
            .await
            .unwrap();
        }
    }
}

#[tokio::test]
async fn the_address_route_with_the_cache_off_is_the_plain_handlers_bytes() {
    let Some(db) = TestDb::new("sw_addr").await else { return };
    seed_addresses(&db.pool).await;
    let st = state(db.pool.clone(), CHAIN);
    for (kind, q) in [(None, None), (Some("contract"), None), (Some("eoa"), None), (None, Some("tell"))] {
        let plain = list_addresses(State(st.clone()), Query(query(kind, q, None, Some(2))))
            .await
            .unwrap();
        let (s1, b1) = bytes_of(plain.into_response()).await;
        let routed = list_addresses_route(State(st.clone()), Query(query(kind, q, None, Some(2))))
            .await
            .unwrap();
        let (s2, b2) = bytes_of(routed).await;
        assert_eq!((s1, &b1), (s2, &b2), "kind={kind:?} q={q:?}");
    }
}

#[tokio::test]
async fn kind_named_lists_the_labelled_addresses_by_tx_count() {
    let Some(db) = TestDb::new("sw_named").await else { return };
    seed_addresses(&db.pool).await;
    let st = state(db.pool.clone(), CHAIN);

    let page = list_addresses(State(st.clone()), Query(query(Some("named"), None, None, None)))
        .await
        .unwrap()
        .0;
    let got: Vec<(&str, Option<&str>)> = page
        .items
        .iter()
        .map(|a| (a.address.as_str(), a.label.as_deref()))
        .collect();
    assert_eq!(
        got,
        [
            ("0x000000000000000000000000000000000000a002", Some("Lender V2")),
            ("0x000000000000000000000000000000000000a003", Some("Treasury")),
            ("0x000000000000000000000000000000000000a001", Some("Router")),
        ],
        "a label row without a display_label, and an address without a label row, are not named"
    );
    assert!(!page.has_more && page.next_cursor.is_none());
    assert!(page.items[0].is_contract && !page.items[1].is_contract);

    // Paging is the same offset cursor as the other kinds.
    let p1 = list_addresses(State(st.clone()), Query(query(Some("named"), None, None, Some(2))))
        .await
        .unwrap()
        .0;
    assert_eq!(p1.items.len(), 2);
    assert!(p1.has_more);
    assert_eq!(p1.next_cursor.as_deref(), Some("2"));
    let p2 = list_addresses(State(st.clone()), Query(query(Some("named"), None, Some(2), Some(2))))
        .await
        .unwrap()
        .0;
    assert_eq!(p2.items.len(), 1);
    assert_eq!(p2.items[0].label.as_deref(), Some("Router"));

    // The search box still narrows it, by label substring.
    let q = list_addresses(State(st.clone()), Query(query(Some("named"), Some("lender"), None, None)))
        .await
        .unwrap()
        .0;
    assert_eq!(q.items.len(), 1);
    assert_eq!(q.items[0].label.as_deref(), Some("Lender V2"));

    // The other kinds are untouched: all five addresses without a kind.
    let all = list_addresses(State(st), Query(query(None, None, None, None))).await.unwrap().0;
    assert_eq!(all.items.len(), 5);
}

// Migration 0251 (the Solgate books balance): the transfer key gains the slot, the message column,
// solgate_rolled_back and the held as-of columns exist; the up file clears the Solana fields and the
// replay markers only on chains that have a marker; the down file puts the rolled-back sends back,
// drops the message rows, keeps the earliest slot of each key and restores the old key; up, down, up.
//
// Needs a Postgres (see tests/support); skips without one outside CI.

mod support;

use sqlx::PgPool;

const UP: &str = include_str!("../migrations/0251_solgate_balance.up.sql");
const DOWN: &str = include_str!("../migrations/0251_solgate_balance.down.sql");

async fn pk_columns(pool: &PgPool) -> (String, Vec<String>) {
    let name: String = sqlx::query_scalar(
        "SELECT c.conname FROM pg_constraint c
         WHERE c.conrelid = 'rome_via.solgate_transfers'::regclass AND c.contype = 'p'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    let cols: Vec<String> = sqlx::query_scalar(
        "SELECT a.attname FROM pg_index i
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
         WHERE i.indrelid = 'rome_via.solgate_transfers'::regclass AND i.indisprimary
         ORDER BY array_position(i.indkey::int2[], a.attnum)",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    (name, cols)
}

async fn has_column(pool: &PgPool, table: &str, col: &str) -> bool {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'rome_via' AND table_name = $1 AND column_name = $2)",
    )
    .bind(table)
    .bind(col)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn insert_transfer(pool: &PgPool, chain: i64, dir: &str, r: i64, slot: i64, token: Option<&str>) {
    sqlx::query(
        "INSERT INTO rome_via.solgate_transfers
             (chain_id, direction, ref, slot_number, tx_hash, log_index, network_id, origin_network,
              origin_address, rome_token, rome_address, amount, block_ts, solana_wallet)
         VALUES ($1, $2, $3, $4, $5, 0, 1, 74, '0xaa', $6, '0xbb', 10, 1, $7)",
    )
    .bind(chain)
    .bind(dir)
    .bind(r)
    .bind(slot)
    .bind(format!("0x{slot:x}"))
    .bind(token)
    .bind(token.map(|_| "Wallet1111"))
    .execute(pool)
    .await
    .unwrap();
}

async fn refs(pool: &PgPool, chain: i64) -> Vec<(String, i64, bool)> {
    let has_msg = has_column(pool, "solgate_transfers", "message").await;
    let sel = if has_msg { "message" } else { "false" };
    sqlx::query_as(&format!(
        "SELECT ref::text, slot_number, {sel} FROM rome_via.solgate_transfers
         WHERE chain_id = $1 ORDER BY slot_number, ref"
    ))
    .bind(chain)
    .fetch_all(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn the_key_gains_the_slot_and_up_down_up_round_trips() {
    let Some(db) = support::TestDb::new("via_m0251").await else {
        return;
    };
    let pool = &db.pool;
    let want = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();

    let (name, cols) = pk_columns(pool).await;
    assert_eq!(name, "solgate_transfers_pkey");
    assert_eq!(cols, want(&["chain_id", "direction", "ref", "slot_number"]));
    assert!(has_column(pool, "solgate_transfers", "message").await);
    assert!(has_column(pool, "solgate_held", "as_of_slot").await);
    assert!(has_column(pool, "solgate_held", "as_of_block").await);

    // The up file: chain 1 has the replay markers, chain 2 has none.
    insert_transfer(pool, 1, "out", 1, 10, Some("0xcc")).await;
    insert_transfer(pool, 2, "out", 1, 10, Some("0xcc")).await;
    for w in ["solgate_solana", "solgate_solana_lists"] {
        sqlx::query("INSERT INTO rome_via.enrich_cursors (chain_id, worker, last_processed) VALUES (1, $1, 5)")
            .bind(w)
            .execute(pool)
            .await
            .unwrap();
    }
    sqlx::raw_sql(UP).execute(pool).await.expect("0251 up again");
    let fields = |chain: i64| async move {
        sqlx::query_as::<_, (Option<String>, Option<String>)>(
            "SELECT rome_token, solana_wallet FROM rome_via.solgate_transfers WHERE chain_id = $1",
        )
        .bind(chain)
        .fetch_one(pool)
        .await
        .unwrap()
    };
    assert_eq!(fields(1).await, (None, None), "a marker chain replays and refills them");
    assert_eq!(
        fields(2).await,
        (Some("0xcc".into()), Some("Wallet1111".into())),
        "a chain without a marker is left alone"
    );
    let markers: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM rome_via.enrich_cursors WHERE worker IN ('solgate_solana', 'solgate_solana_lists')",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(markers, 0, "the markers are deleted so the switch-on chains replay");

    // The down file, on chain 3: two sends of one count, a message row, a rolled-back send.
    insert_transfer(pool, 3, "out", 58, 20, None).await;
    insert_transfer(pool, 3, "out", 58, 10, None).await;
    sqlx::query("UPDATE rome_via.solgate_transfers SET message = true WHERE chain_id = 3 AND slot_number = 20")
        .execute(pool)
        .await
        .unwrap();
    insert_transfer(pool, 3, "in", 7, 30, None).await;
    sqlx::query("UPDATE rome_via.solgate_transfers SET message = true WHERE chain_id = 3 AND direction = 'in'")
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO rome_via.solgate_rolled_back
             (chain_id, ref, slot_number, tx_hash, log_index, network_id, origin_network, origin_address,
              amount, rolled_back_slot, rolled_back_tx)
         VALUES (3, 57, 5, '0x05', 0, 1, 74, '0xaa', 1, 15, '0x0f')",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::raw_sql(DOWN).execute(pool).await.expect("0251 down");
    assert_eq!(
        refs(pool, 3).await,
        vec![("57".to_string(), 5, false), ("58".to_string(), 10, false)],
        "the rolled-back send is back, the message rows are gone, the earliest slot of a key stays"
    );
    let (name, cols) = pk_columns(pool).await;
    assert_eq!(name, "solgate_transfers_pkey");
    assert_eq!(cols, want(&["chain_id", "direction", "ref"]));
    assert!(!has_column(pool, "solgate_transfers", "message").await);
    assert!(!has_column(pool, "solgate_held", "as_of_slot").await);
    assert!(!has_column(pool, "solgate_held", "as_of_block").await);
    let rb: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.tables
                        WHERE table_schema = 'rome_via' AND table_name = 'solgate_rolled_back')",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(!rb);
    sqlx::raw_sql(DOWN).execute(pool).await.expect("0251 down twice");

    sqlx::raw_sql(UP).execute(pool).await.expect("0251 up");
    let (_, cols) = pk_columns(pool).await;
    assert_eq!(cols, want(&["chain_id", "direction", "ref", "slot_number"]));
    assert!(has_column(pool, "solgate_transfers", "message").await);
}

#[test]
fn the_migration_has_a_down_file() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/migrations");
    for kind in ["up", "down"] {
        let p = format!("{dir}/0251_solgate_balance.{kind}.sql");
        assert!(std::path::Path::new(&p).exists(), "{p} missing");
    }
}

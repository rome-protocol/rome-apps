// Shared fixtures for the redesign database tests (`evm_blocks_db`, `redesign_switches_db`,
// `activity_bridge_db`, `sse_shared_listener_db`, `addresses_named_db`). Each test gets its own throwaway database, so tests run in
// parallel without sharing rows, and the database is dropped when the guard goes out of scope.
//
// The admin URL is `ROME_AUDIT_TEST_PG_ADMIN_URL` (the CI postgres service on :55432, user
// postgres, no password, by default). When no Postgres answers the test skips, except under
// GitHub Actions, where a missing database fails the test instead of hiding it.
#![allow(dead_code)]

use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use std::sync::atomic::{AtomicUsize, Ordering};

pub struct TestDb {
    pub pool: PgPool,
    name: String,
    admin_url: String,
}

fn admin_url() -> String {
    std::env::var("ROME_AUDIT_TEST_PG_ADMIN_URL")
        .unwrap_or_else(|_| "postgres://postgres@localhost:55432/postgres".to_string())
}

impl TestDb {
    /// A fresh database with the sync and enrich migrations applied, or `None` (skip) when no
    /// Postgres is reachable outside CI.
    pub async fn new(prefix: &str) -> Option<TestDb> {
        let admin = admin_url();
        let admin_pool = match PgPoolOptions::new()
            .max_connections(1)
            .connect(&admin)
            .await
        {
            Ok(p) => p,
            Err(e) => {
                if std::env::var("GITHUB_ACTIONS").as_deref() == Ok("true") {
                    panic!("CI postgres service unreachable: {e}");
                }
                eprintln!("SKIP: no Postgres at the admin URL ({e})");
                return None;
            }
        };
        static N: AtomicUsize = AtomicUsize::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = format!(
            "{prefix}_{}_{}_{}",
            std::process::id(),
            nanos,
            N.fetch_add(1, Ordering::SeqCst)
        );
        sqlx::query(&format!("CREATE DATABASE {name}"))
            .execute(&admin_pool)
            .await
            .expect("create database");
        admin_pool.close().await;
        let base = admin
            .rsplit_once('/')
            .map(|(b, _)| b)
            .unwrap_or(&admin)
            .to_string();
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect(&format!("{base}/{name}"))
            .await
            .expect("connect to the fresh database");
        let db = TestDb {
            pool,
            name,
            admin_url: admin,
        };
        db.migrate().await;
        Some(db)
    }

    async fn migrate(&self) {
        let mut sync = sqlx::migrate!("../rome-via-sync/migrations");
        sync.set_ignore_missing(true);
        sync.run(&self.pool)
            .await
            .expect("rome-via-sync migrations");
        let mut enrich = sqlx::migrate!("../rome-via-enrich/migrations");
        enrich.set_ignore_missing(true);
        enrich
            .run(&self.pool)
            .await
            .expect("rome-via-enrich migrations");
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        let (admin, name) = (self.admin_url.clone(), self.name.clone());
        // Drop on a fresh runtime in its own thread: it works whatever runtime the test runs on,
        // and FORCE closes the test's own connections.
        let _ = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                if let Ok(p) = PgPoolOptions::new()
                    .max_connections(1)
                    .connect(&admin)
                    .await
                {
                    let _ = sqlx::query(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
                        .execute(&p)
                        .await;
                }
            });
        })
        .join();
    }
}

/// One block row (`eth_block`) with its gas used.
pub async fn seed_block(
    pool: &PgPool,
    chain: i64,
    slot: i64,
    idx: i32,
    number: i64,
    ts: i64,
    gas: i64,
) {
    sqlx::query(
        "INSERT INTO rome_via.eth_block
             (chain_id, slot_number, slot_block_idx, block_gas_used, params_number, params_block_timestamp)
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(chain)
    .bind(slot)
    .bind(idx)
    .bind(gas)
    .bind(number)
    .bind(ts)
    .execute(pool)
    .await
    .expect("seed block");
}

/// `n` txs in a block (`eth_block_txs` + `evm_tx`), hashes derived from the slot.
pub async fn seed_txs(pool: &PgPool, chain: i64, slot: i64, idx: i32, n: i32) {
    for i in 0..n {
        let hash = format!("0x{chain:016x}{slot:016x}{idx:08x}{i:024x}");
        sqlx::query(
            "INSERT INTO rome_via.eth_block_txs (chain_id, slot_number, slot_block_idx, tx_hash, tx_idx)
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(chain)
        .bind(slot)
        .bind(idx)
        .bind(&hash)
        .bind(i)
        .execute(pool)
        .await
        .expect("seed block tx");
        sqlx::query("INSERT INTO rome_via.evm_tx (chain_id, tx_hash) VALUES ($1, $2)")
            .bind(chain)
            .bind(&hash)
            .execute(pool)
            .await
            .expect("seed evm_tx");
    }
}

/// An `AppState` over the test database with every switch off, as a deployment without the
/// redesign settings builds it.
pub fn state(pool: PgPool, chain: i64) -> rome_via_api::state::AppState {
    use std::collections::HashMap;
    use std::sync::Arc;
    rome_via_api::state::AppState::new(
        pool,
        chain,
        vec![7u8; 32],
        "http://127.0.0.1:1".to_string(),
        None,
        Arc::new(HashMap::new()),
        Arc::new(HashMap::new()),
    )
}

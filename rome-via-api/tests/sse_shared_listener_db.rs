// The shared SSE listener: with `sse_shared_listener` on, one NOTIFY reaches every connected
// client through ONE Postgres LISTEN session; with it off every client holds its own session.
// The clients are real HTTP streams against the real router. Each test has its own database
// (tests/support), so NOTIFYs and sessions of other tests cannot mix in.

mod support;

use rome_via_api::sse::SseHub;
use std::net::SocketAddr;
use std::time::Duration;
use support::{state, TestDb};

const CHAIN: i64 = 991004;
const CLIENTS: usize = 3;

/// Pids of the idle sessions of this database whose last statement is a LISTEN: idle means the
/// LISTEN has finished, so every channel it names is registered.
async fn listen_pids(pool: &sqlx::PgPool) -> Vec<i32> {
    sqlx::query_scalar::<_, i32>(
        "SELECT pid FROM pg_stat_activity
         WHERE datname = current_database() AND query ILIKE 'listen%' AND state = 'idle'
         ORDER BY pid",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn listen_sessions(pool: &sqlx::PgPool) -> i64 {
    listen_pids(pool).await.len() as i64
}

/// Poll until `listen_sessions` equals `want`, for at most 10 s.
async fn wait_for_listen_sessions(pool: &sqlx::PgPool, want: i64) -> i64 {
    let mut n = 0;
    for _ in 0..100 {
        n = listen_sessions(pool).await;
        if n == want {
            return n;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    n
}

async fn serve(state: rome_via_api::state::AppState) -> SocketAddr {
    let app = rome_via_api::api::router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
            .await
            .unwrap();
    });
    addr
}

/// Poll until an idle LISTEN session other than `old` exists, for at most 20 s.
async fn wait_for_new_listen_session(pool: &sqlx::PgPool, old: &[i32]) -> bool {
    for _ in 0..200 {
        if listen_pids(pool).await.iter().any(|p| !old.contains(p)) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// Open `CLIENTS` SSE streams on /stream/home.
async fn open_clients(addr: SocketAddr) -> Vec<reqwest::Response> {
    let mut out = Vec::new();
    for _ in 0..CLIENTS {
        let resp = reqwest::Client::new()
            .get(format!("http://{addr}/api/v1/stream/home"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 200);
        out.push(resp);
    }
    out
}

/// Read a stream until `needle` appears, for at most 10 s.
async fn read_until(mut resp: reqwest::Response, needle: &str) -> bool {
    let mut seen = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), resp.chunk()).await {
            Ok(Ok(Some(chunk))) => {
                seen.push_str(&String::from_utf8_lossy(&chunk));
                if seen.contains(needle) {
                    return true;
                }
            }
            Ok(Ok(None)) | Ok(Err(_)) => return false,
            Err(_) => {}
        }
    }
    false
}

/// Read a stream until every needle has appeared, for at most 10 s.
async fn read_until_all(mut resp: reqwest::Response, needles: &[&str]) -> bool {
    let mut seen = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), resp.chunk()).await {
            Ok(Ok(Some(chunk))) => {
                seen.push_str(&String::from_utf8_lossy(&chunk));
                if needles.iter().all(|n| seen.contains(n)) {
                    return true;
                }
            }
            Ok(Ok(None)) | Ok(Err(_)) => return false,
            Err(_) => {}
        }
    }
    false
}

#[tokio::test]
async fn one_notify_reaches_every_client_through_one_listen_session() {
    let Some(db) = TestDb::new("sse_on").await else { return };
    let hub = SseHub::spawn(db.pool.clone());
    assert_eq!(wait_for_listen_sessions(&db.pool, 1).await, 1, "the hub listens");

    let addr = serve(state(db.pool.clone(), CHAIN).with_sse_hub(hub)).await;
    let clients = open_clients(addr).await;

    sqlx::query("SELECT pg_notify('rome_via_new_tx', 'tx-payload-1')")
        .execute(&db.pool)
        .await
        .unwrap();
    let mut readers = Vec::new();
    for c in clients {
        readers.push(tokio::spawn(read_until(c, "tx-payload-1")));
    }
    for r in readers {
        assert!(r.await.unwrap(), "every client gets the notification");
    }
    assert_eq!(
        listen_sessions(&db.pool).await,
        1,
        "{CLIENTS} clients, still one LISTEN session"
    );
}

#[tokio::test]
async fn the_hub_reconnects_after_its_listen_session_is_terminated() {
    let Some(db) = TestDb::new("sse_re").await else { return };
    let hub = SseHub::spawn(db.pool.clone());
    assert_eq!(wait_for_listen_sessions(&db.pool, 1).await, 1, "the hub listens");
    let addr = serve(state(db.pool.clone(), CHAIN).with_sse_hub(hub)).await;
    let clients = open_clients(addr).await;

    // Kill the hub's LISTEN backend, as a database restart or a connection reaper would.
    let old = listen_pids(&db.pool).await;
    assert_eq!(old.len(), 1);
    sqlx::query("SELECT pg_terminate_backend($1)")
        .bind(old[0])
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(
        wait_for_new_listen_session(&db.pool, &old).await,
        "the hub opens a new LISTEN session on its own"
    );

    // The same clients, still connected, get the next notification of either channel.
    sqlx::query("SELECT pg_notify('rome_via_new_block', 'block-payload-after')")
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("SELECT pg_notify('rome_via_new_tx', 'tx-payload-after')")
        .execute(&db.pool)
        .await
        .unwrap();
    let mut readers = Vec::new();
    for c in clients {
        readers.push(tokio::spawn(async move {
            read_until_all(c, &["block-payload-after", "tx-payload-after"]).await
        }));
    }
    for r in readers {
        assert!(r.await.unwrap(), "every client gets both notifications after the reconnect");
    }
    assert_eq!(listen_sessions(&db.pool).await, 1, "still one LISTEN session");
}

#[tokio::test]
async fn off_every_client_holds_its_own_listen_session() {
    let Some(db) = TestDb::new("sse_off").await else { return };
    let addr = serve(state(db.pool.clone(), CHAIN)).await;
    let clients = open_clients(addr).await;
    assert_eq!(
        wait_for_listen_sessions(&db.pool, CLIENTS as i64).await,
        CLIENTS as i64,
        "without the switch each client is a connection"
    );
    drop(clients);
}

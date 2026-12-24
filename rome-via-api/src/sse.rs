/// SSE (Server-Sent Events) handlers.
///
/// Streams Postgres LISTEN/NOTIFY events to browser clients.
/// Channels:
///   rome_via_new_block — emitted by rome-via-sync after eth_block inserts
///   rome_via_new_tx    — emitted by rome-via-sync after evm_tx inserts
///
/// Endpoints:
///   GET /api/v1/stream/home    — combined block + tx stream (HomeDashboard live badges)
///   GET /api/v1/stream/blocks  — block events only
///   GET /api/v1/stream/txs     — tx events only
///   GET /api/v1/stream/address/:address — tx events (v1: all txs; client-side filtering)
///
/// Per-IP connection limit (`sse_max_per_ip`, default 20, concurrent SSE per IP) enforced via a shared RwLock<HashMap>.
use axum::{
    extract::{ConnectInfo, Path, State},
    http::HeaderMap,
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse,
    },
};
use futures::stream::{self, Stream};
use sqlx::postgres::PgListener;
use std::{
    collections::HashMap,
    convert::Infallible,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::sync::{broadcast, mpsc, RwLock};
use tracing::warn;

use crate::{error::AppError, state::AppState};

/// Per-IP SSE connection counter (`sse_max_per_ip` concurrent SSE connections per IP).
pub type IpConnections = Arc<RwLock<HashMap<IpAddr, usize>>>;

/// The SSE limits: `per_ip` always; `total` only where [`use_header`] holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SseLimits {
    pub per_ip: usize,
    pub total: usize,
}

impl Default for SseLimits {
    fn default() -> Self {
        Self { per_ip: 20, total: 2000 }
    }
}

/// True when SSE clients are keyed by `X-Real-IP` with a total cap: the switch is on and the
/// shared listener is up. Without it every client holds a pool connection, and a total far
/// above the pool would not protect it, so the old per-peer count stays in force.
fn use_header(switch: bool, has_hub: bool) -> bool {
    switch && has_hub
}

/// A peer that is a reverse proxy on this host or network (loopback, private, link-local).
fn is_proxy_peer(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(v4) => v4.is_loopback() || v4.is_private() || v4.is_link_local(),
        IpAddr::V6(v6) => {
            v6.is_loopback() || (v6.segments()[0] & 0xfe00) == 0xfc00 || (v6.segments()[0] & 0xffc0) == 0xfe80
        }
    }
}

/// The IP a connection is counted under. With `from_header` on and the TCP peer a local proxy,
/// the `X-Real-IP` the proxy set (it overwrites any client value); otherwise the peer. The
/// leftmost `X-Forwarded-For` is never used, a client can set it.
fn client_ip(peer: IpAddr, headers: &HeaderMap, from_header: bool) -> IpAddr {
    if !from_header || !is_proxy_peer(peer) {
        return peer;
    }
    headers
        .get("x-real-ip")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<IpAddr>().ok())
        .unwrap_or(peer)
}

/// The one Postgres listener of a process (`[features] sse_shared_listener`).
///
/// Without it every SSE client holds its own Postgres connection (`PgListener`). With it a single
/// task listens on both channels and fans each notification out to every client through a
/// `tokio::sync::broadcast` channel, so the connections SSE holds on the database stay at one,
/// however many tabs are open.
pub struct SseHub {
    tx: broadcast::Sender<(String, String)>,
}

/// Notification channels the hub listens on.
pub const SSE_CHANNELS: [&str; 2] = ["rome_via_new_block", "rome_via_new_tx"];

impl SseHub {
    /// Start the listener task and return the hub. The task reconnects on its own and runs for the
    /// life of the process.
    pub fn spawn(db: sqlx::PgPool) -> Arc<SseHub> {
        let (tx, _rx) = broadcast::channel::<(String, String)>(256);
        let hub = Arc::new(SseHub { tx: tx.clone() });
        tokio::spawn(async move {
            loop {
                let mut listener = match PgListener::connect_with(&db).await {
                    Ok(l) => l,
                    Err(e) => {
                        warn!(error = %e, "shared PgListener connect failed");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        continue;
                    }
                };
                // One statement for both channels: the hub is listening on all of them or on none.
                if let Err(e) = listener.listen_all(SSE_CHANNELS).await {
                    warn!(error = %e, "shared PgListener listen failed");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                loop {
                    match listener.recv().await {
                        Ok(n) => {
                            // No receiver is not an error: nobody is connected right now.
                            let _ = tx.send((n.channel().to_string(), n.payload().to_string()));
                        }
                        Err(e) => {
                            // Start over with a fresh session that listens on every channel again.
                            warn!(error = %e, "shared PgListener recv error, reconnecting");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            break;
                        }
                    }
                }
            }
        });
        hub
    }

    /// A receiver of every notification from now on.
    pub fn subscribe(&self) -> broadcast::Receiver<(String, String)> {
        self.tx.subscribe()
    }
}

/// Check and increment per-IP connection count. Returns Err if at limit.
async fn acquire_connection(
    ip: IpAddr,
    connections: &IpConnections,
    total_cap: Option<usize>,
    per_ip: usize,
) -> Result<(), AppError> {
    let mut map = connections.write().await;
    acquire_in(&mut map, ip, total_cap, per_ip)
}

/// The counting of [`acquire_connection`]; `total_cap` bounds the sum over all IPs when set.
fn acquire_in(
    map: &mut HashMap<IpAddr, usize>,
    ip: IpAddr,
    total_cap: Option<usize>,
    per_ip: usize,
) -> Result<(), AppError> {
    if let Some(cap) = total_cap {
        if map.values().sum::<usize>() >= cap {
            return Err(AppError::BadRequest(format!(
                "Too many SSE connections (max {cap})"
            )));
        }
    }
    let count = map.entry(ip).or_insert(0);
    if *count >= per_ip {
        return Err(AppError::BadRequest(format!(
            "Too many SSE connections from {ip} (max {per_ip})"
        )));
    }
    *count += 1;
    Ok(())
}

/// Decrement per-IP connection count.
async fn release_connection(ip: IpAddr, connections: IpConnections) {
    let mut map = connections.write().await;
    let count = map.entry(ip).or_insert(1);
    if *count > 0 {
        *count -= 1;
    }
    if *count == 0 {
        map.remove(&ip);
    }
}

/// Wraps a `Pin<Box<dyn Stream>>` and decrements the per-IP connection counter when
/// dropped (on client disconnect or server shutdown). Using a boxed inner stream
/// ensures `Pin<&mut Self>` can call `poll_next` on the inner without requiring
/// the inner stream itself to be `Unpin`.
struct SseGuardedStream {
    inner: Pin<Box<dyn Stream<Item = Result<Event, Infallible>> + Send>>,
    ip: IpAddr,
    connections: IpConnections,
}

impl Stream for SseGuardedStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl Drop for SseGuardedStream {
    fn drop(&mut self) {
        let ip = self.ip;
        let connections = self.connections.clone();
        // Spawn a detached task — `release_connection` is async, so we must
        // run it outside the synchronous drop context.
        tokio::spawn(async move {
            release_connection(ip, connections).await;
        });
    }
}

/// Build an SSE stream listening on the given Postgres NOTIFY channels.
async fn sse_for_channels(
    state: AppState,
    ip: IpAddr,
    channels: Vec<String>,
) -> Result<Sse<impl futures::Stream<Item = Result<Event, Infallible>>>, AppError> {
    let connections = state.sse_connections.clone();
    let limits = state.sse_limits;
    let total_cap = use_header(state.features.sse_client_ip_from_header, state.sse_hub.is_some())
        .then_some(limits.total);
    acquire_connection(ip, &connections, total_cap, limits.per_ip).await?;

    let event_stream: Pin<Box<dyn Stream<Item = Result<Event, Infallible>> + Send>> =
        if let Some(hub) = state.sse_hub.clone() {
            // Shared listener: this client only subscribes to the broadcast of the one listener.
            let rx = hub.subscribe();
            Box::pin(stream::unfold((rx, channels), |(mut rx, channels)| async move {
                loop {
                    match rx.recv().await {
                        Ok((channel, payload)) => {
                            if channels.iter().any(|c| *c == channel) {
                                let event = Event::default().event(channel).data(payload);
                                return Some((Ok::<Event, Infallible>(event), (rx, channels)));
                            }
                        }
                        // A slow client missed some events: the next one is what matters.
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => return None,
                    }
                }
            }))
        } else {
            let db = state.db.clone();
            let (tx, rx) = mpsc::channel::<(String, String)>(64);

            // Spawn a background task that listens on Postgres and forwards to the mpsc channel.
            // The guarded stream (below) owns the decrement; this task does NOT call
            // release_connection — dropping the stream handles cleanup.
            tokio::spawn(async move {
                let mut listener = match PgListener::connect_with(&db).await {
                    Ok(l) => l,
                    Err(e) => {
                        warn!(error = %e, "PgListener connect failed");
                        return;
                    }
                };
                for ch in &channels {
                    if let Err(e) = listener.listen(ch).await {
                        warn!(channel = %ch, error = %e, "PgListener listen failed");
                    }
                }

                loop {
                    match listener.recv().await {
                        Ok(notification) => {
                            let ev = (
                                notification.channel().to_string(),
                                notification.payload().to_string(),
                            );
                            // If receiver is gone (stream dropped), stop.
                            if tx.send(ev).await.is_err() {
                                break;
                            }
                        }
                        Err(e) => {
                            warn!(error = %e, "PgListener recv error");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                }
            });

            // Convert mpsc receiver to a Stream of SSE Events.
            // Box + pin it so `SseGuardedStream` doesn't need to carry non-`Unpin` bounds.
            Box::pin(stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|(channel, payload)| {
                    let event = Event::default().event(channel).data(payload);
                    (Ok::<Event, Infallible>(event), rx)
                })
            }))
        };

    // Wrap in the guard so the counter is decremented when the client disconnects.
    let guarded = SseGuardedStream {
        inner: event_stream,
        ip,
        connections,
    };

    Ok(Sse::new(guarded).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("ping"),
    ))
}

/// GET /api/v1/stream/home — combined block + tx stream.
pub async fn stream_home(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, AppError> {
    let ip = client_ip(addr.ip(), &headers, use_header(state.features.sse_client_ip_from_header, state.sse_hub.is_some()));
    sse_for_channels(
        state,
        ip,
        vec!["rome_via_new_block".to_string(), "rome_via_new_tx".to_string()],
    )
    .await
}

/// GET /api/v1/stream/blocks — block events only.
pub async fn stream_blocks(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, AppError> {
    let ip = client_ip(addr.ip(), &headers, use_header(state.features.sse_client_ip_from_header, state.sse_hub.is_some()));
    sse_for_channels(state, ip, vec!["rome_via_new_block".to_string()]).await
}

/// GET /api/v1/stream/txs — all tx events.
pub async fn stream_txs(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, AppError> {
    let ip = client_ip(addr.ip(), &headers, use_header(state.features.sse_client_ip_from_header, state.sse_hub.is_some()));
    sse_for_channels(state, ip, vec!["rome_via_new_tx".to_string()]).await
}

/// GET /api/v1/stream/address/:address — tx events (v1: all txs; client-side filter by address).
pub async fn stream_address(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Path(_address): Path<String>,
) -> Result<impl IntoResponse, AppError> {
    let ip = client_ip(addr.ip(), &headers, use_header(state.features.sse_client_ip_from_header, state.sse_hub.is_some()));
    // v1: all tx events are emitted; UI filters by address client-side.
    // TODO(Phase 4.5): server-side address filtering via DB lookup per event.
    sse_for_channels(state, ip, vec!["rome_via_new_tx".to_string()]).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    fn headers(real: Option<&str>, xff: Option<&str>) -> HeaderMap {
        let mut h = HeaderMap::new();
        if let Some(v) = real {
            h.insert("x-real-ip", HeaderValue::from_str(v).unwrap());
        }
        if let Some(v) = xff {
            h.insert("x-forwarded-for", HeaderValue::from_str(v).unwrap());
        }
        h
    }

    #[test]
    fn off_the_peer_is_always_the_key() {
        let h = headers(Some("203.0.113.7"), None);
        assert_eq!(client_ip(ip("127.0.0.1"), &h, false), ip("127.0.0.1"));
    }

    #[test]
    fn on_a_local_proxy_peer_the_real_ip_header_is_the_key() {
        let h = headers(Some("203.0.113.7"), Some("198.51.100.1, 203.0.113.7"));
        for peer in ["127.0.0.1", "172.18.0.1", "10.0.0.5", "192.168.1.1", "::1", "fd00::1", "::ffff:127.0.0.1"] {
            assert_eq!(client_ip(ip(peer), &h, true), ip("203.0.113.7"), "{peer}");
        }
    }

    #[test]
    fn on_a_public_peer_the_header_is_ignored() {
        let h = headers(Some("203.0.113.7"), None);
        assert_eq!(client_ip(ip("198.51.100.9"), &h, true), ip("198.51.100.9"));
        assert_eq!(client_ip(ip("2001:db8::1"), &h, true), ip("2001:db8::1"));
    }

    #[test]
    fn forwarded_for_is_never_used_and_a_bad_real_ip_falls_back() {
        let only_xff = headers(None, Some("203.0.113.7"));
        assert_eq!(client_ip(ip("127.0.0.1"), &only_xff, true), ip("127.0.0.1"));
        let junk = headers(Some("not-an-ip"), None);
        assert_eq!(client_ip(ip("127.0.0.1"), &junk, true), ip("127.0.0.1"));
    }

    #[test]
    fn the_per_ip_limit_holds_with_or_without_a_total_cap() {
        let per_ip = SseLimits::default().per_ip;
        for cap in [None, Some(SseLimits::default().total)] {
            let mut map = HashMap::new();
            for _ in 0..per_ip {
                acquire_in(&mut map, ip("203.0.113.1"), cap, per_ip).unwrap();
            }
            assert!(acquire_in(&mut map, ip("203.0.113.1"), cap, per_ip).is_err());
            acquire_in(&mut map, ip("203.0.113.2"), cap, per_ip).unwrap();
        }
        let mut map = HashMap::new();
        acquire_in(&mut map, ip("203.0.113.1"), None, 2).unwrap();
        acquire_in(&mut map, ip("203.0.113.1"), None, 2).unwrap();
        assert!(acquire_in(&mut map, ip("203.0.113.1"), None, 2).is_err(), "a smaller setting binds");
    }

    #[test]
    fn the_total_cap_bounds_all_ips_together_and_off_there_is_none() {
        let mut map = HashMap::new();
        acquire_in(&mut map, ip("203.0.113.1"), Some(3), 20).unwrap();
        acquire_in(&mut map, ip("203.0.113.2"), Some(3), 20).unwrap();
        acquire_in(&mut map, ip("203.0.113.3"), Some(3), 20).unwrap();
        assert!(acquire_in(&mut map, ip("203.0.113.4"), Some(3), 20).is_err());
        // Off: as before.
        acquire_in(&mut map, ip("203.0.113.4"), None, 20).unwrap();
    }

    #[test]
    fn the_header_and_total_cap_need_the_switch_and_the_shared_listener() {
        assert!(use_header(true, true));
        assert!(!use_header(true, false), "no hub: the peer key and no total cap, as with the switch off");
        assert!(!use_header(false, true));
        assert!(!use_header(false, false));
        let h = headers(Some("203.0.113.7"), None);
        assert_eq!(client_ip(ip("127.0.0.1"), &h, use_header(true, false)), ip("127.0.0.1"));
    }
}

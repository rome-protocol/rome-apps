//! `shutdown_drain_ms` (default off, 0): on SIGTERM or SIGINT stop accepting connections,
//! let the requests in progress and their sends finish, then exit. With it off nothing here
//! runs.
//!
//! The library server keeps its listening socket open until its last connection has closed,
//! so a new connection would queue and then be reset. [`serve`] runs the same per-connection
//! service from its own accept loop and closes the socket as soon as the drain starts.

use {
    crate::{
        metrics::MetricsMiddleware,
        node_panic::NodePanicMiddleware,
        redact::{RedactMiddleware, Redactor},
    },
    anyhow::Context,
    jsonrpsee::{
        server::{
            middleware::rpc::{RpcServiceBuilder, RpcServiceT},
            serve_with_graceful_shutdown, stop_channel, BatchRequestConfig, Methods, ServerBuilder,
            ServerHandle,
        },
        types::Request,
        MethodResponse,
    },
    std::{
        future::Future,
        net::SocketAddr,
        pin::Pin,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        time::Duration,
    },
    tokio::sync::watch,
    tracing::Instrument,
};

/// What the drain waits for. Cheap to clone; all clones count together.
#[derive(Clone)]
pub struct Drain {
    /// Requests being handled.
    calls: Arc<AtomicUsize>,
    /// Sends running in their own task, whether or not their client is still there.
    sends: Arc<watch::Sender<usize>>,
}

/// Counts one send until it is dropped.
struct SendInProgress(Arc<watch::Sender<usize>>);

impl Drop for SendInProgress {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

impl Drain {
    pub fn new() -> Self {
        Self {
            calls: Arc::new(AtomicUsize::new(0)),
            sends: Arc::new(watch::Sender::new(0)),
        }
    }

    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub fn sends(&self) -> usize {
        *self.sends.borrow()
    }

    /// Run `send` in its own task, so it ends even if the caller is dropped, and count
    /// it from this call until it ends. A panic of `send` goes on in the caller, as when
    /// it runs there. `None` when the task was cancelled.
    pub fn run_send<T: Send + 'static>(
        &self,
        send: impl Future<Output = T> + Send + 'static,
    ) -> impl Future<Output = Option<T>> + Send + 'static {
        self.sends.send_modify(|n| *n += 1);
        let in_progress = SendInProgress(self.sends.clone());
        async move {
            let task = tokio::spawn(
                async move {
                    let _in_progress = in_progress;
                    send.await
                }
                .in_current_span(),
            );
            match task.await {
                Ok(done) => Some(done),
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                Err(_) => None,
            }
        }
    }

    async fn sends_done(&self) {
        // The sender lives in `self`, so the wait cannot end with an error.
        let _ = self.sends.subscribe().wait_for(|n| *n == 0).await;
    }
}

#[derive(Clone)]
struct CountCalls<S> {
    service: S,
    calls: Arc<AtomicUsize>,
}

struct CallInProgress(Arc<AtomicUsize>);

impl Drop for CallInProgress {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl<'a, S> RpcServiceT<'a> for CountCalls<S>
where
    S: RpcServiceT<'a> + Send + Sync + Clone + 'static,
{
    type Future = Pin<Box<dyn Future<Output = MethodResponse> + Send + 'a>>;

    fn call(&self, req: Request<'a>) -> Self::Future {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let in_progress = CallInProgress(self.calls.clone());
        let service = self.service.clone();
        Box::pin(async move {
            let _in_progress = in_progress;
            service.call(req).await
        })
    }
}

/// Start the RPC server with an accept loop that the returned handle can close. The
/// middleware, the connection limit and the batch limit are those of the ordinary server.
pub async fn serve(
    host: SocketAddr,
    max_connections: u32,
    max_batch_size: u32,
    redactor: Option<Redactor>,
    drain: Drain,
    methods: impl Into<Methods>,
) -> anyhow::Result<(ServerHandle, SocketAddr)> {
    let listener = tokio::net::TcpListener::bind(host)
        .await
        .context("Unable to start the RPC server")?;
    let address = listener.local_addr()?;
    let methods: Methods = methods.into();
    let calls = drain.calls.clone();
    let rpc_middleware = RpcServiceBuilder::new()
        .layer_fn(move |service| CountCalls {
            service,
            calls: calls.clone(),
        })
        .layer_fn(|service| MetricsMiddleware { service })
        .layer_fn(move |service| RedactMiddleware {
            service,
            redactor: redactor.clone(),
        })
        .layer_fn(|service| NodePanicMiddleware { service });
    let services = ServerBuilder::default()
        .max_connections(max_connections)
        .set_batch_request_config(BatchRequestConfig::Limit(max_batch_size))
        .set_rpc_middleware(rpc_middleware)
        .to_service_builder();
    let (stop, handle) = stop_channel();

    tokio::spawn(async move {
        loop {
            let socket = tokio::select! {
                accepted = listener.accept() => match accepted {
                    Ok((socket, _)) => socket,
                    Err(e) => {
                        tracing::debug!("RPC accept failed: {e}");
                        continue;
                    }
                },
                _ = stop.clone().shutdown() => break,
            };
            if let Err(e) = socket.set_nodelay(true) {
                tracing::warn!("could not set NODELAY on an RPC connection: {e}");
                continue;
            }
            let service = services.clone().build(methods.clone(), stop.clone());
            let stopped = stop.clone().shutdown();
            tokio::spawn(async move {
                if let Err(e) = serve_with_graceful_shutdown(socket, service, stopped).await {
                    tracing::debug!("RPC connection ended with an error: {e}");
                }
            });
        }
        // Dropping the listener here refuses new connections from now on.
    });

    Ok((handle, address))
}

/// Stop accepting, then wait at most `limit` for the requests and sends in progress.
/// `true` when all of them finished.
pub async fn finish(server: ServerHandle, drain: &Drain, limit: Duration) -> bool {
    crate::metrics::set_draining();
    tracing::info!("shutdown: draining for at most {} ms", limit.as_millis());
    // An error means the server has already stopped.
    let _ = server.stop();
    let done = async {
        // Ends when every connection has closed: idle ones at once, the others after
        // their request is answered.
        server.stopped().await;
        drain.sends_done().await;
    };
    match tokio::time::timeout(limit, done).await {
        Ok(()) => {
            tracing::info!("shutdown: nothing left in progress");
            true
        }
        Err(_) => {
            tracing::warn!(
                "shutdown: time is up with {} request(s) and {} send(s) still in progress",
                drain.calls(),
                drain.sends()
            );
            false
        }
    }
}

/// Install the SIGTERM and SIGINT handlers. The returned future ends on either signal.
pub fn signals() -> std::io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonrpsee::{types::ErrorObjectOwned, RpcModule};
    use std::time::Instant;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };

    /// A server with one method, `slow`, that answers `"done"` after `delay`.
    async fn server(delay: Duration) -> (ServerHandle, SocketAddr, Drain) {
        let drain = Drain::new();
        let mut module = RpcModule::new(delay);
        module
            .register_async_method("slow", |_, delay, _| async move {
                tokio::time::sleep(*delay).await;
                Ok::<_, ErrorObjectOwned>("done")
            })
            .expect("register");
        let (handle, address) = serve(
            "127.0.0.1:0".parse().expect("address"),
            100,
            2,
            None,
            drain.clone(),
            module,
        )
        .await
        .expect("serve");
        (handle, address, drain)
    }

    /// Send one `slow` call on a fresh keep-alive connection and return the connection.
    async fn request(address: SocketAddr) -> TcpStream {
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"slow"}"#;
        let request = format!(
            "POST / HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let mut stream = TcpStream::connect(address).await.expect("connect");
        stream.write_all(request.as_bytes()).await.expect("write");
        stream
    }

    /// Everything the server writes until it closes the connection.
    async fn read_all(mut stream: TcpStream) -> String {
        let mut out = Vec::new();
        let _ = stream.read_to_end(&mut out).await;
        String::from_utf8_lossy(&out).into_owned()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_in_progress_is_answered_and_new_connections_are_refused() {
        let (handle, address, drain) = server(Duration::from_millis(700)).await;
        let slow = request(address).await;
        let idle = TcpStream::connect(address).await.expect("connect");
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(drain.calls(), 1);

        let started = Instant::now();
        let draining = tokio::spawn({
            let drain = drain.clone();
            async move { finish(handle, &drain, Duration::from_secs(20)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            TcpStream::connect(address).await.is_err(),
            "a new connection is refused while draining"
        );
        assert!(read_all(slow).await.contains("\"done\""));
        assert!(draining.await.expect("join"), "everything finished");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "an idle connection does not hold the drain: {:?}",
            started.elapsed()
        );
        drop(idle);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_time_limit_ends_a_stuck_request() {
        let (handle, address, drain) = server(Duration::from_secs(600)).await;
        let _stuck = request(address).await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        let started = Instant::now();
        assert!(!finish(handle, &drain, Duration::from_millis(500)).await);
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(drain.calls(), 1, "the stuck request is what was left");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_over_the_limit_is_refused() {
        let (handle, address, drain) = server(Duration::from_millis(1)).await;
        let call = r#"{"jsonrpc":"2.0","id":1,"method":"slow"}"#;
        let body = format!("[{call},{call},{call}]");
        let request = format!(
            "POST / HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let mut stream = TcpStream::connect(address).await.expect("connect");
        stream.write_all(request.as_bytes()).await.expect("write");
        let reply = read_all(stream).await;
        assert!(!reply.contains("\"done\""), "no call of it ran: {reply}");
        assert!(reply.contains("\"error\""), "{reply}");
        assert!(finish(handle, &drain, Duration::from_secs(5)).await);
    }

    async fn panics() {
        panic!("boom in a send")
    }

    #[tokio::test]
    async fn a_panic_of_a_send_reaches_its_caller() {
        let drain = Drain::new();
        let caller = tokio::spawn(drain.run_send(panics()));
        assert!(caller.await.expect_err("the panic goes on").is_panic());
        assert_eq!(drain.sends(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_send_whose_caller_is_gone_is_waited_for() {
        let (handle, _, drain) = server(Duration::from_millis(1)).await;
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let send = drain.run_send({
            let finished = finished.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(500)).await;
                finished.store(true, Ordering::SeqCst);
            }
        });
        let caller = tokio::spawn(send);
        tokio::time::sleep(Duration::from_millis(50)).await;
        caller.abort();
        let _ = caller.await;
        assert_eq!(drain.sends(), 1, "still counted without its caller");

        assert!(finish(handle, &drain, Duration::from_secs(20)).await);
        assert!(finished.load(Ordering::SeqCst));
        assert_eq!(drain.sends(), 0);
    }
}

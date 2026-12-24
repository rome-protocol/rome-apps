//! Explicit refusal of old blocks for the state reads (**default-off**).
//!
//! Rome keeps no per-block state history, so `eth_getBalance`, `eth_call`,
//! `eth_getCode`, `eth_getTransactionCount` and `eth_getStorageAt` answer with the
//! LATEST state whatever block they are given. With `refuse_historical_state` on, a
//! request for a block older than `historical_state_window_blocks` behind the head is
//! refused with a clear error instead of getting latest state dressed up as old state.
//!
//! Off (the default): nothing here runs, behaviour is byte-identical to before.
//! On: the tags `latest`, `pending`, `safe`, `finalized` and an empty argument cost
//! one string comparison. Only a block number or a block hash reads the head, from a
//! value cached for [`HEAD_CACHE_TTL`], so the hot `latest` path gains no database read.

use {
    crate::error::{ApiError, Result},
    ethers::types::H256,
    jsonrpsee::types::ErrorObjectOwned,
    std::{
        sync::Mutex,
        time::{Duration, Instant},
    },
};

/// JSON-RPC server-error code for the refusal.
pub const HISTORICAL_STATE_REFUSED_CODE: i32 = -32000;

/// How long one head reading is reused.
const HEAD_CACHE_TTL: Duration = Duration::from_secs(1);

/// What the block argument of a state read names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockArg {
    /// `latest`, `pending`, `safe`, `finalized`, or empty: answered as today.
    Current,
    /// A block number (`0x` quantity).
    Number(u64),
    /// A block hash (`0x` + 64 hex digits).
    Hash(H256),
    /// `earliest`.
    Earliest,
    /// Anything else: answered as today (no new failure mode).
    Unparsable,
}

/// Classify the block argument of a state read. Pure; no I/O.
pub fn classify(arg: &str) -> BlockArg {
    match arg {
        "" | "latest" | "pending" | "safe" | "finalized" => return BlockArg::Current,
        "earliest" => return BlockArg::Earliest,
        _ => {}
    }
    let Some(hex) = arg.strip_prefix("0x") else {
        return BlockArg::Unparsable;
    };
    if hex.is_empty() || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return BlockArg::Unparsable;
    }
    if hex.len() == 64 {
        let mut bytes = [0u8; 32];
        return match hex::decode_to_slice(hex, &mut bytes) {
            Ok(()) => BlockArg::Hash(H256(bytes)),
            Err(_) => BlockArg::Unparsable,
        };
    }
    match u64::from_str_radix(hex, 16) {
        Ok(n) => BlockArg::Number(n),
        Err(_) => BlockArg::Unparsable,
    }
}

/// The refusal text for a block number older than the window, or `None` when the
/// number is inside it (at the head, ahead of it, or no further behind than `window`).
pub fn stale_number_message(number: u64, head: u64, window: u64) -> Option<String> {
    if number >= head.saturating_sub(window) {
        return None;
    }
    Some(format!(
        "historical state is not available on Rome: block {number} is {} blocks behind the head (window {window}); use \"latest\"",
        head - number
    ))
}

/// The refusal text for `earliest`, or `None` while the whole chain fits in the window.
pub fn earliest_message(head: u64, window: u64) -> Option<String> {
    if head <= window {
        return None;
    }
    Some(format!(
        "historical state is not available on Rome: block earliest is {head} blocks behind the head (window {window}); use \"latest\""
    ))
}

/// The refusal text for a block hash the storage does not know.
pub fn unknown_hash_message(hash: &H256) -> String {
    format!(
        "historical state is not available on Rome: block not found for hash {hash:#x}; use \"latest\""
    )
}

fn refusal(message: String) -> ApiError {
    ApiError::ResponseFailed(ErrorObjectOwned::owned(
        HISTORICAL_STATE_REFUSED_CODE,
        message,
        None::<String>,
    ))
}

/// The switch's runtime state, held by the proxy only when the switch is on.
#[derive(Debug)]
pub struct HistoricalState {
    window: u64,
    head: Mutex<Option<(Instant, u64)>>,
}

impl HistoricalState {
    pub fn new(window: u64) -> Self {
        Self { window, head: Mutex::new(None) }
    }

    /// The cached head when it is younger than [`HEAD_CACHE_TTL`].
    fn cached_head(&self) -> Option<u64> {
        let guard = self.head.lock().ok()?;
        guard.and_then(|(at, head)| (at.elapsed() < HEAD_CACHE_TTL).then_some(head))
    }

    fn store_head(&self, head: u64) {
        if let Ok(mut guard) = self.head.lock() {
            *guard = Some((Instant::now(), head));
        }
    }

    /// The head, from the cache or one `read`. `None` when the read fails: the
    /// request is then answered as today.
    async fn head<F, Fut>(&self, read: F) -> Option<u64>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Option<u64>>,
    {
        if let Some(head) = self.cached_head() {
            return Some(head);
        }
        let head = read().await?;
        self.store_head(head);
        Some(head)
    }

    /// [`Self::check`] for a proxy that holds the state only when the switch is on:
    /// `None` (switch off) returns at once, reads nothing and never refuses.
    pub async fn check_if_on<H, HF, L, LF>(
        state: Option<&Self>,
        method: &'static str,
        arg: &str,
        read_head: H,
        lookup_hash: L,
    ) -> Result<()>
    where
        H: FnOnce() -> HF,
        HF: std::future::Future<Output = Option<u64>>,
        L: FnOnce(H256) -> LF,
        LF: std::future::Future<Output = std::result::Result<Option<u64>, ()>>,
    {
        match state {
            None => Ok(()),
            Some(state) => state.check(method, arg, read_head, lookup_hash).await,
        }
    }

    /// Decide whether the state read `method` with block argument `arg` is refused.
    /// `read_head` reads the head block number; `lookup_hash` the number of a block
    /// hash (`Ok(None)` = unknown hash). Neither runs for a tag or an unparsable
    /// argument. A failed read lets the request through as today.
    pub async fn check<H, HF, L, LF>(
        &self,
        method: &'static str,
        arg: &str,
        read_head: H,
        lookup_hash: L,
    ) -> Result<()>
    where
        H: FnOnce() -> HF,
        HF: std::future::Future<Output = Option<u64>>,
        L: FnOnce(H256) -> LF,
        LF: std::future::Future<Output = std::result::Result<Option<u64>, ()>>,
    {
        let message = match classify(arg) {
            BlockArg::Current | BlockArg::Unparsable => None,
            BlockArg::Number(n) => match self.head(read_head).await {
                Some(head) => stale_number_message(n, head, self.window),
                None => None,
            },
            BlockArg::Earliest => match self.head(read_head).await {
                Some(head) => earliest_message(head, self.window),
                None => None,
            },
            BlockArg::Hash(hash) => match lookup_hash(hash).await {
                Ok(None) => Some(unknown_hash_message(&hash)),
                Ok(Some(n)) => match self.head(read_head).await {
                    Some(head) => stale_number_message(n, head, self.window),
                    None => None,
                },
                Err(()) => None,
            },
        };
        match message {
            None => Ok(()),
            Some(message) => {
                crate::metrics::count_historical_state_refusal(method);
                tracing::info!(method, block = arg, "historical state refused");
                Err(refusal(message))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const W: u64 = 1000;

    fn hash(byte: u8) -> H256 {
        H256([byte; 32])
    }

    fn hash_str(byte: u8) -> String {
        format!("0x{}", hex::encode([byte; 32]))
    }

    #[test]
    fn tags_and_empty_are_current() {
        for a in ["latest", "pending", "safe", "finalized", ""] {
            assert_eq!(classify(a), BlockArg::Current, "{a:?}");
        }
    }

    #[test]
    fn earliest_numbers_and_hashes_are_told_apart() {
        assert_eq!(classify("earliest"), BlockArg::Earliest);
        assert_eq!(classify("0x0"), BlockArg::Number(0));
        assert_eq!(classify("0x1f4"), BlockArg::Number(500));
        assert_eq!(classify("0xFFFFFFFFFFFFFFFF"), BlockArg::Number(u64::MAX));
        assert_eq!(classify(&hash_str(0xab)), BlockArg::Hash(hash(0xab)));
    }

    #[test]
    fn anything_else_is_unparsable_and_so_answered_as_today() {
        for a in [
            "foo",
            "LATEST",
            "123",
            "0x",
            "0xzz",
            "0x10000000000000000",
            "-1",
            " latest",
            "0x00112233445566778899aabbccddeeff00112233445566778899aabbccddeef",
            "0x00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff00",
        ] {
            assert_eq!(classify(a), BlockArg::Unparsable, "{a:?}");
        }
    }

    #[test]
    fn numbers_inside_the_window_are_not_refused() {
        let head = 5000;
        assert_eq!(stale_number_message(5000, head, W), None); // at head
        assert_eq!(stale_number_message(4999, head, W), None);
        assert_eq!(stale_number_message(4000, head, W), None); // exactly head - window
    }

    #[test]
    fn numbers_ahead_of_head_are_not_refused() {
        assert_eq!(stale_number_message(5001, 5000, W), None);
        assert_eq!(stale_number_message(u64::MAX, 5000, W), None);
    }

    #[test]
    fn numbers_outside_the_window_are_refused_with_the_exact_message() {
        assert_eq!(
            stale_number_message(3999, 5000, W).as_deref(),
            Some("historical state is not available on Rome: block 3999 is 1001 blocks behind the head (window 1000); use \"latest\"")
        );
        assert!(stale_number_message(0, 5000, W).is_some());
    }

    #[test]
    fn a_young_chain_refuses_nothing() {
        // head <= window: every number, including 0, is inside the window
        assert_eq!(stale_number_message(0, 1000, W), None);
        assert_eq!(stale_number_message(0, 10, W), None);
        assert_eq!(stale_number_message(0, 0, W), None);
        // one past the window: block 0 is now too old
        assert!(stale_number_message(0, 1001, W).is_some());
    }

    #[test]
    fn earliest_is_refused_unless_the_chain_fits_the_window() {
        assert_eq!(earliest_message(1000, W), None);
        assert_eq!(earliest_message(5, W), None);
        let m = earliest_message(5000, W).expect("refused");
        assert!(m.starts_with("historical state is not available on Rome: block earliest"), "{m}");
        assert!(m.contains("(window 1000)") && m.ends_with("use \"latest\""), "{m}");
    }

    #[test]
    fn an_unknown_hash_message_says_block_not_found() {
        let m = unknown_hash_message(&hash(0x11));
        assert!(m.starts_with("historical state is not available on Rome: block not found"), "{m}");
        assert!(m.contains(&hash_str(0x11)), "{m}");
    }

    struct Probe {
        head_reads: AtomicUsize,
        hash_reads: AtomicUsize,
    }

    impl Probe {
        fn new() -> Self {
            Self { head_reads: AtomicUsize::new(0), hash_reads: AtomicUsize::new(0) }
        }

        async fn run(
            &self,
            state: &HistoricalState,
            arg: &str,
            head: Option<u64>,
            hash_block: std::result::Result<Option<u64>, ()>,
        ) -> Result<()> {
            state
                .check(
                    "eth_getBalance",
                    arg,
                    || async {
                        self.head_reads.fetch_add(1, Ordering::SeqCst);
                        head
                    },
                    |_| async {
                        self.hash_reads.fetch_add(1, Ordering::SeqCst);
                        hash_block
                    },
                )
                .await
        }
    }

    fn refused_message(r: Result<()>) -> Option<String> {
        match r {
            Ok(()) => None,
            Err(ApiError::ResponseFailed(e)) => {
                assert_eq!(e.code(), -32000);
                Some(e.message().to_string())
            }
            Err(other) => panic!("unexpected error {other:?}"),
        }
    }

    #[tokio::test]
    async fn switch_off_never_refuses_and_never_reads() {
        let head_reads = AtomicUsize::new(0);
        let hash_reads = AtomicUsize::new(0);
        let h = hash_str(0x44);
        for a in ["latest", "earliest", "0x0", "0x1", h.as_str(), "garbage", ""] {
            let r = HistoricalState::check_if_on(
                None,
                "eth_getBalance",
                a,
                || async {
                    head_reads.fetch_add(1, Ordering::SeqCst);
                    Some(5_000_000)
                },
                |_| async {
                    hash_reads.fetch_add(1, Ordering::SeqCst);
                    Ok(None)
                },
            )
            .await;
            assert!(r.is_ok(), "{a:?}");
        }
        assert_eq!(head_reads.load(Ordering::SeqCst), 0);
        assert_eq!(hash_reads.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn tags_empty_and_unparsable_never_read_anything() {
        let state = HistoricalState::new(W);
        let probe = Probe::new();
        for a in ["latest", "pending", "safe", "finalized", "", "garbage", "123"] {
            assert!(probe.run(&state, a, Some(5000), Ok(None)).await.is_ok(), "{a:?}");
        }
        assert_eq!(probe.head_reads.load(Ordering::SeqCst), 0);
        assert_eq!(probe.hash_reads.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn numbers_are_decided_against_the_head() {
        let state = HistoricalState::new(W);
        let probe = Probe::new();
        // inside / at the edge / at head / ahead
        for a in ["0xfa0", "0x1388", "0x1389", "0xffffff"] {
            assert!(probe.run(&state, a, Some(5000), Ok(None)).await.is_ok(), "{a}");
        }
        // 3999 = 0xf9f
        let m = refused_message(probe.run(&state, "0xf9f", Some(5000), Ok(None)).await);
        assert_eq!(
            m.as_deref(),
            Some("historical state is not available on Rome: block 3999 is 1001 blocks behind the head (window 1000); use \"latest\"")
        );
    }

    #[tokio::test]
    async fn the_head_is_read_once_per_second_not_per_request() {
        let state = HistoricalState::new(W);
        let probe = Probe::new();
        for _ in 0..5 {
            let _ = probe.run(&state, "0x1388", Some(5000), Ok(None)).await;
        }
        assert_eq!(probe.head_reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn earliest_follows_the_window() {
        let state = HistoricalState::new(W);
        let probe = Probe::new();
        assert!(probe.run(&state, "earliest", Some(900), Ok(None)).await.is_ok());
        let state = HistoricalState::new(W);
        let m = refused_message(probe.run(&state, "earliest", Some(5000), Ok(None)).await);
        assert!(m.expect("refused").contains("block earliest is 5000 blocks behind"));
    }

    #[tokio::test]
    async fn hashes_recent_old_and_unknown() {
        let probe = Probe::new();
        let h = hash_str(0x22);

        let state = HistoricalState::new(W);
        assert!(probe.run(&state, &h, Some(5000), Ok(Some(4990))).await.is_ok(), "recent");

        let state = HistoricalState::new(W);
        let m = refused_message(probe.run(&state, &h, Some(5000), Ok(Some(100))).await);
        assert!(m.expect("old").contains("block 100 is 4900 blocks behind"));

        let state = HistoricalState::new(W);
        let m = refused_message(probe.run(&state, &h, Some(5000), Ok(None)).await);
        assert!(m.expect("unknown").contains("block not found"));
    }

    #[tokio::test]
    async fn a_failed_read_lets_the_request_through_as_today() {
        let probe = Probe::new();
        let h = hash_str(0x33);
        let state = HistoricalState::new(W);
        assert!(probe.run(&state, "0x1", None, Ok(None)).await.is_ok(), "head read failed");
        assert!(probe.run(&state, "earliest", None, Ok(None)).await.is_ok());
        assert!(probe.run(&state, &h, Some(5000), Err(())).await.is_ok(), "hash read failed");
        assert!(probe.run(&state, &h, None, Ok(Some(1))).await.is_ok(), "head failed after hash");
    }
}

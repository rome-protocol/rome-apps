//! Log and block polling that never loses a range (`strict_filters`, default
//! off) and the concurrent log-query limit (`get_logs_max_concurrent`, default
//! off).
//!
//! With `strict_filters` on:
//!
//! * a filter keeps its `toBlock` (a number, or `finalized` / `safe` resolved on
//!   every poll) and neither the query nor the cursor goes past it;
//! * one poll of a filter runs at a time, and the cursor moves only after the
//!   read succeeded, so a failed read leaves the range for the next poll;
//! * a poll reads at most the span cap and, when the store reports too many
//!   results, reads half the range (the cursor moves only that far); a single
//!   block that is still too large is an explicit error, never a skip.
//!
//! The functions here take the read as a closure, so the rules are tested
//! without a database.

use {
    crate::{
        error::{ApiError, Result, LOGS_LIMIT_EXCEEDED_CODE},
        proxy::{Filter, FilterState, Proxy},
    },
    ethers::types::{Address, Log, H256},
    jsonrpsee::types::ErrorObjectOwned,
    rome_sdk::rome_evm_client::error::RomeEvmError,
    serde_json::Value,
    std::{collections::HashMap, future::Future, sync::Arc, time::Instant},
    tokio::sync::{OwnedSemaphorePermit, RwLock, Semaphore},
};

/// The message of the -32005 answer when every log-query slot is taken.
pub(crate) const TOO_MANY_LOG_QUERIES: &str = "too many concurrent log queries, retry";

/// Substring the storage layer puts in its overflow error (see `crate::error`).
const OVERFLOW_MARKER: &str = "returned more than";

/// The upper bound of a log filter, as the client named it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LogBound {
    /// `latest`, `pending` or absent: follows the head.
    Head,
    /// A block number (or `earliest`, which is 0).
    Number(u64),
    /// `finalized`: resolved on every poll.
    Finalized,
    /// `safe`: resolved on every poll.
    Safe,
}

impl LogBound {
    /// Read a filter's `toBlock` value. Anything unrecognised follows the head,
    /// as `eth_getLogs` does.
    pub(crate) fn from_value(v: Option<&Value>) -> Self {
        match v.and_then(|v| v.as_str()) {
            Some("earliest") => Self::Number(0),
            Some("finalized") => Self::Finalized,
            Some("safe") => Self::Safe,
            Some(s) if s.starts_with("0x") => u64::from_str_radix(s.trim_start_matches("0x"), 16)
                .map(Self::Number)
                .unwrap_or(Self::Head),
            _ => Self::Head,
        }
    }
}

/// The limiter for `get_logs_max_concurrent`: none when it is unset or 0.
pub(crate) fn limiter_from(max: Option<u32>) -> Option<Arc<Semaphore>> {
    max.filter(|n| *n > 0)
        .map(|n| Arc::new(Semaphore::new(n as usize)))
}

/// Take one log-query slot, or answer -32005 at once when none is free.
/// `None` (the setting off) takes nothing.
pub(crate) fn try_log_permit(
    limiter: Option<&Arc<Semaphore>>,
) -> Result<Option<OwnedSemaphorePermit>> {
    match limiter {
        None => Ok(None),
        Some(s) => s.clone().try_acquire_owned().map(Some).map_err(|_| {
            ApiError::ResponseFailed(ErrorObjectOwned::owned(
                LOGS_LIMIT_EXCEEDED_CODE,
                TOO_MANY_LOG_QUERIES,
                None::<String>,
            ))
        }),
    }
}

/// True when `e` is the answer of a full limiter.
pub(crate) fn is_limiter_refusal(e: &ApiError) -> bool {
    matches!(e, ApiError::ResponseFailed(o) if o.message() == TOO_MANY_LOG_QUERIES)
}

/// Run `fut` in its own task that owns `permit`, and wait for it. If the caller
/// is dropped (the client went away) the task, and so the permit, lives until
/// the read has finished, so a slot is free only when its database work is over.
pub(crate) async fn hold_until_done<T, Fut>(permit: OwnedSemaphorePermit, fut: Fut) -> Result<T>
where
    T: Send + 'static,
    Fut: Future<Output = Result<T>> + Send + 'static,
{
    tokio::spawn(async move {
        let _permit = permit;
        fut.await
    })
    .await
    .map_err(|e| ApiError::custom(format!("log query task failed: {e}")))?
}

/// A filter's `toBlock` as a block number, at most `head`. `finalized` / `safe`
/// use the resolved numbers (`None` when `finalized_safe_tags` is off or nothing
/// is finalized yet), and count as the head without one, as in `eth_getLogs`.
pub(crate) fn bound_number(
    bound: LogBound,
    head: u64,
    finalized: Option<u64>,
    safe: Option<u64>,
) -> u64 {
    let n = match bound {
        LogBound::Head => head,
        LogBound::Number(n) => n,
        LogBound::Finalized => finalized.unwrap_or(head),
        LogBound::Safe => safe.unwrap_or(head),
    };
    n.min(head)
}

/// True when the storage layer refused a query for returning too many results.
pub(crate) fn is_logs_overflow(e: &ApiError) -> bool {
    matches!(
        e,
        ApiError::RomeEvmError(RomeEvmError::Custom(msg))
            if msg.contains("get_logs") && msg.contains(OVERFLOW_MARKER)
    )
}

/// Read `from..=to` (`from <= to`), at most `cap` blocks of it, halving the
/// range while the store reports too many results. Returns the logs and the last
/// block they cover, which is where the caller's cursor may move to. A single
/// block that is still too large returns the overflow error.
pub(crate) async fn collect_logs<F, Fut>(
    from: u64,
    to: u64,
    cap: Option<u64>,
    mut fetch: F,
) -> Result<(Vec<Log>, u64)>
where
    F: FnMut(u64, u64) -> Fut,
    Fut: Future<Output = Result<Vec<Log>>>,
{
    let mut end = match cap {
        Some(c) => to.min(from.saturating_add(c.max(1) - 1)),
        None => to,
    };
    loop {
        match fetch(from, end).await {
            Ok(logs) => return Ok((logs, end)),
            Err(e) if end > from && is_logs_overflow(&e) => end = from + (end - from) / 2,
            Err(e) => return Err(e),
        }
    }
}

fn not_found(id: &str) -> ApiError {
    ApiError::custom(format!("filter not found: {id}"))
}

/// Mark the filter as polled and hand back its poll lock. One poll at a time
/// per filter: the caller holds the lock until the cursor is committed.
async fn poll_lock(
    filters: &RwLock<HashMap<u64, Filter>>,
    key: u64,
    id: &str,
) -> Result<Arc<tokio::sync::Mutex<()>>> {
    let mut map = filters.write().await;
    let f = map.get_mut(&key).ok_or_else(|| not_found(id))?;
    f.last_touched = Instant::now();
    Ok(f.poll.clone())
}

/// Move the filter's cursor to `upto`. A filter uninstalled meanwhile is left alone.
async fn commit_cursor(filters: &RwLock<HashMap<u64, Filter>>, key: u64, upto: u64) {
    if let Some(f) = filters.write().await.get_mut(&key) {
        match &mut f.state {
            FilterState::Logs { last_block, .. } | FilterState::NewBlocks { last_block } => {
                *last_block = upto
            }
            FilterState::PendingTransactions => {}
        }
    }
}

/// `eth_getFilterChanges` for a log filter. `read_head` reads the head, and is
/// called only once the poll lock is held, so a poll that waited never works from
/// a stale head. `caps` are the general and the with-address span caps;
/// `resolve_bound` turns the filter's `toBlock` into a block number (at most the
/// head it is given); `fetch` reads a range for the filter's addresses and topics.
pub(crate) async fn poll_log_filter<H, HFut, R, RFut, F, Fut>(
    filters: &RwLock<HashMap<u64, Filter>>,
    key: u64,
    id: &str,
    read_head: H,
    caps: (Option<u64>, Option<u64>),
    resolve_bound: R,
    mut fetch: F,
) -> Result<Vec<Log>>
where
    H: FnOnce() -> HFut,
    HFut: Future<Output = Result<u64>>,
    R: FnOnce(LogBound, u64) -> RFut,
    RFut: Future<Output = Result<u64>>,
    F: FnMut(u64, u64, Vec<Address>, Vec<Option<Vec<H256>>>) -> Fut,
    Fut: Future<Output = Result<Vec<Log>>>,
{
    let serial = poll_lock(filters, key, id).await?;
    let _one_poll_at_a_time = serial.lock().await;

    let (last, bound, addresses, topics) = {
        let map = filters.read().await;
        match map.get(&key) {
            None => return Err(not_found(id)),
            Some(Filter {
                state:
                    FilterState::Logs {
                        last_block,
                        to_bound,
                        addresses,
                        topics,
                        ..
                    },
                ..
            }) => (*last_block, *to_bound, addresses.clone(), topics.clone()),
            Some(_) => return Err(ApiError::custom("not a log filter")),
        }
    };

    let head = read_head().await?;
    let upper = resolve_bound(bound, head).await?.min(head);
    if upper <= last {
        // Nothing new inside the bound. A head that went back below the cursor
        // pulls the cursor back with it, as it does without the setting.
        if head < last {
            commit_cursor(filters, key, head).await;
        }
        return Ok(vec![]);
    }

    let cap = Proxy::effective_get_logs_cap(caps.0, caps.1, !addresses.is_empty());
    let (logs, upto) = collect_logs(last + 1, upper, cap, |f, t| {
        fetch(f, t, addresses.clone(), topics.clone())
    })
    .await?;
    commit_cursor(filters, key, upto).await;
    Ok(logs)
}

/// `eth_getFilterChanges` for a block filter: the hashes of the blocks after the
/// cursor up to the head (`read_head`, called once the poll lock is held). `block_hash` reads one block (`Ok(None)`: no block at that
/// number, a skipped slot). A read error stops at that block: the cursor stays on
/// the last block handled, and the error is returned only when nothing was
/// delivered.
pub(crate) async fn poll_block_filter<H, HFut, F, Fut>(
    filters: &RwLock<HashMap<u64, Filter>>,
    key: u64,
    id: &str,
    read_head: H,
    mut block_hash: F,
) -> Result<Vec<String>>
where
    H: FnOnce() -> HFut,
    HFut: Future<Output = Result<u64>>,
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = Result<Option<H256>>>,
{
    let serial = poll_lock(filters, key, id).await?;
    let _one_poll_at_a_time = serial.lock().await;

    let last = {
        let map = filters.read().await;
        match map.get(&key) {
            None => return Err(not_found(id)),
            Some(Filter {
                state: FilterState::NewBlocks { last_block },
                ..
            }) => *last_block,
            Some(_) => return Err(ApiError::custom("not a block filter")),
        }
    };

    let head = read_head().await?;
    if head <= last {
        commit_cursor(filters, key, head).await;
        return Ok(vec![]);
    }

    let mut hashes = Vec::new();
    let mut done = last;
    let mut failed = None;
    for n in last + 1..=head {
        match block_hash(n).await {
            Ok(Some(h)) => {
                hashes.push(format!("0x{:x}", h));
                done = n;
            }
            Ok(None) => done = n,
            Err(e) => {
                failed = Some(e);
                break;
            }
        }
    }
    commit_cursor(filters, key, done).await;
    match failed {
        Some(e) if hashes.is_empty() => Err(e),
        _ => Ok(hashes),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicU32, AtomicU64, Ordering},
        Mutex,
    };

    fn log_at(block: u64) -> Log {
        Log {
            block_number: Some(block.into()),
            ..Default::default()
        }
    }

    fn overflow() -> ApiError {
        ApiError::RomeEvmError(RomeEvmError::Custom(
            "get_logs query returned more than 5 results — narrow the block range".into(),
        ))
    }

    fn transient() -> ApiError {
        ApiError::custom("database timeout")
    }

    fn registry(state: FilterState) -> RwLock<HashMap<u64, Filter>> {
        let map = HashMap::new();
        let reg = RwLock::new(map);
        let counter = AtomicU64::new(1);
        let now = Instant::now();
        let id = crate::proxy::insert_bounded_filter(
            &mut reg.try_write().unwrap(),
            &counter,
            state,
            now,
            10,
            std::time::Duration::from_secs(300),
        );
        assert_eq!(id, Some(1));
        reg
    }

    fn logs_filter(last_block: u64, to_bound: LogBound) -> FilterState {
        FilterState::Logs {
            from_block: 0,
            to_bound,
            last_block,
            addresses: vec![],
            topics: vec![],
        }
    }

    async fn cursor(reg: &RwLock<HashMap<u64, Filter>>) -> u64 {
        match &reg.read().await.get(&1).unwrap().state {
            FilterState::Logs { last_block, .. } | FilterState::NewBlocks { last_block } => {
                *last_block
            }
            FilterState::PendingTransactions => panic!("no cursor"),
        }
    }

    /// A fetch that returns one log per block of the range and records each call.
    fn echo_fetch(
        calls: &Mutex<Vec<(u64, u64)>>,
    ) -> impl FnMut(
        u64,
        u64,
        Vec<Address>,
        Vec<Option<Vec<H256>>>,
    ) -> std::future::Ready<Result<Vec<Log>>>
           + '_ {
        move |f, t, _, _| {
            calls.lock().unwrap().push((f, t));
            std::future::ready(Ok((f..=t).map(log_at).collect()))
        }
    }

    async fn head_bound(b: LogBound, _head: u64) -> Result<u64> {
        Ok(match b {
            LogBound::Number(n) => n,
            LogBound::Finalized => 100,
            LogBound::Safe => 105,
            LogBound::Head => u64::MAX,
        })
    }

    // ---- toBlock is kept -------------------------------------------------

    #[test]
    fn to_block_values_are_kept() {
        let v = |s: &str| LogBound::from_value(Some(&serde_json::json!(s)));
        assert_eq!(LogBound::from_value(None), LogBound::Head);
        assert_eq!(v("latest"), LogBound::Head);
        assert_eq!(v("pending"), LogBound::Head);
        assert_eq!(v("earliest"), LogBound::Number(0));
        assert_eq!(v("0x64"), LogBound::Number(100));
        assert_eq!(v("0xzz"), LogBound::Head);
        assert_eq!(v("finalized"), LogBound::Finalized);
        assert_eq!(v("safe"), LogBound::Safe);
    }

    /// Scenario: latest=110, finalized=100, a filter whose toBlock is
    /// `finalized`. Changes stop at 100 and the cursor stops there too; a later
    /// poll, with the finalized block at 104, reads only 101..=104.
    #[tokio::test]
    async fn changes_and_cursor_never_pass_the_bound() {
        let reg = registry(logs_filter(95, LogBound::Finalized));
        let calls = Mutex::new(vec![]);
        let out = poll_log_filter(
            &reg,
            1,
            "0x1",
            at(110),
            (None, None),
            head_bound,
            echo_fetch(&calls),
        )
        .await
        .unwrap();
        assert_eq!(out.len(), 5);
        assert_eq!(*calls.lock().unwrap(), vec![(96, 100)]);
        assert_eq!(cursor(&reg).await, 100);

        // Nothing past the bound: no read, cursor unchanged.
        let calls = Mutex::new(vec![]);
        let out = poll_log_filter(
            &reg,
            1,
            "0x1",
            at(112),
            (None, None),
            head_bound,
            echo_fetch(&calls),
        )
        .await
        .unwrap();
        assert!(out.is_empty());
        assert!(calls.lock().unwrap().is_empty());
        assert_eq!(cursor(&reg).await, 100);

        // The finalized block moves; the next poll continues from the cursor.
        let calls = Mutex::new(vec![]);
        poll_log_filter(
            &reg,
            1,
            "0x1",
            at(112),
            (None, None),
            |_, _| async { Ok::<u64, ApiError>(104) },
            echo_fetch(&calls),
        )
        .await
        .unwrap();
        assert_eq!(*calls.lock().unwrap(), vec![(101, 104)]);
        assert_eq!(cursor(&reg).await, 104);
    }

    /// A bound above the head is held to the head.
    #[tokio::test]
    async fn the_bound_is_held_to_the_head() {
        let reg = registry(logs_filter(95, LogBound::Number(500)));
        let calls = Mutex::new(vec![]);
        poll_log_filter(
            &reg,
            1,
            "0x1",
            at(110),
            (None, None),
            head_bound,
            echo_fetch(&calls),
        )
        .await
        .unwrap();
        assert_eq!(*calls.lock().unwrap(), vec![(96, 110)]);
        assert_eq!(cursor(&reg).await, 110);
    }

    // ---- the cursor moves only after a good read ---------------------------

    /// Scenario: cursor=100, head=110, the 101..=110 read fails once. The
    /// retry at head=111 reads 101..=111, not only 111.
    #[tokio::test]
    async fn a_failed_read_keeps_the_range_for_the_retry() {
        let reg = registry(logs_filter(100, LogBound::Head));
        let r = poll_log_filter(
            &reg,
            1,
            "0x1",
            at(110),
            (None, None),
            head_bound,
            |_, _, _, _| std::future::ready(Err::<Vec<Log>, _>(transient())),
        )
        .await;
        assert!(r.is_err());
        assert_eq!(
            cursor(&reg).await,
            100,
            "a failed read must not move the cursor"
        );

        let calls = Mutex::new(vec![]);
        let out = poll_log_filter(
            &reg,
            1,
            "0x1",
            at(111),
            (None, None),
            head_bound,
            echo_fetch(&calls),
        )
        .await
        .unwrap();
        assert_eq!(*calls.lock().unwrap(), vec![(101, 111)]);
        assert_eq!(out.len(), 11);
        assert_eq!(cursor(&reg).await, 111);
    }

    /// A failed bound lookup also leaves the cursor alone.
    #[tokio::test]
    async fn a_failed_bound_lookup_keeps_the_cursor() {
        let reg = registry(logs_filter(100, LogBound::Finalized));
        let r = poll_log_filter(
            &reg,
            1,
            "0x1",
            at(110),
            (None, None),
            |_, _| async { Err::<u64, _>(transient()) },
            echo_fetch(&Mutex::new(vec![])),
        )
        .await;
        assert!(r.is_err());
        assert_eq!(cursor(&reg).await, 100);
    }

    // ---- span cap and overflow ------------------------------------------

    /// A poll after a long gap reads at most the cap and the cursor moves only
    /// that far; the next poll continues. Nothing is skipped.
    #[tokio::test]
    async fn a_long_gap_is_read_in_capped_steps() {
        let reg = registry(logs_filter(0, LogBound::Head));
        let calls = Mutex::new(vec![]);
        for _ in 0..3 {
            poll_log_filter(
                &reg,
                1,
                "0x1",
                at(25),
                (Some(10), None),
                head_bound,
                echo_fetch(&calls),
            )
            .await
            .unwrap();
        }
        assert_eq!(*calls.lock().unwrap(), vec![(1, 10), (11, 20), (21, 25)]);
        assert_eq!(cursor(&reg).await, 25);
    }

    /// The with-address cap applies to a filter that names an address.
    #[tokio::test]
    async fn the_address_cap_applies_to_a_filter_with_an_address() {
        let state = FilterState::Logs {
            from_block: 0,
            to_bound: LogBound::Head,
            last_block: 0,
            addresses: vec![Address::zero()],
            topics: vec![],
        };
        let reg = registry(state);
        let calls = Mutex::new(vec![]);
        poll_log_filter(
            &reg,
            1,
            "0x1",
            at(100),
            (Some(10), Some(50)),
            head_bound,
            echo_fetch(&calls),
        )
        .await
        .unwrap();
        assert_eq!(*calls.lock().unwrap(), vec![(1, 50)]);
    }

    /// Overflow halves the range; the cursor moves only over what was read.
    #[tokio::test]
    async fn overflow_reads_half_and_the_cursor_follows() {
        let reg = registry(logs_filter(0, LogBound::Head));
        let calls = Mutex::new(vec![]);
        let fetch = |f: u64, t: u64, _: Vec<Address>, _: Vec<Option<Vec<H256>>>| {
            calls.lock().unwrap().push((f, t));
            std::future::ready(if t - f + 1 > 4 {
                Err(overflow())
            } else {
                Ok((f..=t).map(log_at).collect())
            })
        };
        let out = poll_log_filter(&reg, 1, "0x1", at(16), (None, None), head_bound, fetch)
            .await
            .unwrap();
        // 1..=16 -> 1..=8 -> 1..=4
        assert_eq!(*calls.lock().unwrap(), vec![(1, 16), (1, 8), (1, 4)]);
        assert_eq!(out.len(), 4);
        assert_eq!(cursor(&reg).await, 4, "the rest stays for the next poll");
    }

    /// One block that overflows on its own is an explicit error and the cursor
    /// stays put.
    #[tokio::test]
    async fn a_single_block_overflow_is_an_error_not_a_skip() {
        let reg = registry(logs_filter(7, LogBound::Head));
        let r = poll_log_filter(
            &reg,
            1,
            "0x1",
            at(9),
            (None, None),
            head_bound,
            |_, _, _, _| std::future::ready(Err::<Vec<Log>, _>(overflow())),
        )
        .await;
        assert!(r.is_err());
        assert!(is_logs_overflow(&r.unwrap_err()));
        assert_eq!(cursor(&reg).await, 7);
    }

    /// A non-overflow error is returned at once, with no halving.
    #[tokio::test]
    async fn collect_logs_does_not_halve_on_other_errors() {
        let n = AtomicU32::new(0);
        let r = collect_logs(1, 100, None, |_, _| {
            n.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Err::<Vec<Log>, _>(transient()))
        })
        .await;
        assert!(r.is_err());
        assert_eq!(n.load(Ordering::SeqCst), 1);
    }

    /// A head that went back below the cursor pulls the cursor back (as it does
    /// without the setting).
    #[tokio::test]
    async fn a_head_below_the_cursor_pulls_it_back() {
        let reg = registry(logs_filter(120, LogBound::Head));
        let out = poll_log_filter(
            &reg,
            1,
            "0x1",
            at(118),
            (None, None),
            head_bound,
            echo_fetch(&Mutex::new(vec![])),
        )
        .await
        .unwrap();
        assert!(out.is_empty());
        assert_eq!(cursor(&reg).await, 118);
    }

    #[tokio::test]
    async fn an_unknown_or_wrong_kind_of_filter_is_an_error() {
        let reg = registry(logs_filter(0, LogBound::Head));
        let r = poll_log_filter(
            &reg,
            9,
            "0x9",
            at(10),
            (None, None),
            head_bound,
            echo_fetch(&Mutex::new(vec![])),
        )
        .await;
        assert!(r.unwrap_err().to_string().contains("filter not found: 0x9"));
        let r = poll_block_filter(&reg, 1, "0x1", at(10), |_| {
            std::future::ready(Ok::<Option<H256>, ApiError>(None))
        })
        .await;
        assert!(r.is_err());
    }

    // ---- block filters -------------------------------------------------------

    /// A head source that answers `n`.
    fn at(n: u64) -> impl FnOnce() -> std::future::Ready<Result<u64>> {
        move || std::future::ready(Ok(n))
    }

    fn block_filter(last_block: u64) -> FilterState {
        FilterState::NewBlocks { last_block }
    }

    /// A read error on block 103 returns the hashes before it, leaves the cursor
    /// on 102, and the next poll reads 103 onward. Block 101 is a skipped slot
    /// (no block) and is passed over.
    #[tokio::test]
    async fn block_filter_stops_at_a_read_error_and_resumes() {
        let reg = registry(block_filter(100));
        let fail_103 = AtomicU32::new(1);
        let fetch = |n: u64| {
            std::future::ready(if n == 101 {
                Ok(None)
            } else if n == 103 && fail_103.swap(0, Ordering::SeqCst) == 1 {
                Err(transient())
            } else {
                Ok(Some(H256::from_low_u64_be(n)))
            })
        };
        let first = poll_block_filter(&reg, 1, "0x1", at(104), fetch)
            .await
            .unwrap();
        assert_eq!(first.len(), 1, "only block 102 before the failure");
        assert!(first[0].ends_with("66"), "{first:?}");
        assert_eq!(cursor(&reg).await, 102);

        let second = poll_block_filter(&reg, 1, "0x1", at(104), fetch)
            .await
            .unwrap();
        assert_eq!(second.len(), 2, "blocks 103 and 104");
        assert_eq!(cursor(&reg).await, 104);
    }

    /// A read error with nothing delivered is an error; the cursor stays.
    #[tokio::test]
    async fn block_filter_error_with_nothing_delivered_keeps_the_cursor() {
        let reg = registry(block_filter(100));
        let r = poll_block_filter(&reg, 1, "0x1", at(105), |_| {
            std::future::ready(Err::<Option<H256>, _>(transient()))
        })
        .await;
        assert!(r.is_err());
        assert_eq!(cursor(&reg).await, 100);
    }

    #[tokio::test]
    async fn block_filter_with_no_new_block_reads_nothing() {
        let reg = registry(block_filter(100));
        let reads = AtomicU32::new(0);
        let out = poll_block_filter(&reg, 1, "0x1", at(100), |_| {
            reads.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok::<Option<H256>, ApiError>(None))
        })
        .await
        .unwrap();
        assert!(out.is_empty());
        assert_eq!(reads.load(Ordering::SeqCst), 0);
    }

    // ---- one poll at a time ----------------------------------------------------

    /// Two polls of one filter at once do not both read the same range: the
    /// second waits for the first and then starts after its cursor.
    #[tokio::test]
    async fn polls_of_one_filter_run_one_at_a_time() {
        let reg = Arc::new(registry(logs_filter(0, LogBound::Head)));
        let calls = Arc::new(Mutex::new(Vec::<(u64, u64)>::new()));
        let mut handles = vec![];
        for _ in 0..2 {
            let (reg, calls) = (reg.clone(), calls.clone());
            handles.push(tokio::spawn(async move {
                poll_log_filter(
                    &reg,
                    1,
                    "0x1",
                    at(10),
                    (None, None),
                    head_bound,
                    |f, t, _, _| {
                        let calls = calls.clone();
                        async move {
                            calls.lock().unwrap().push((f, t));
                            tokio::task::yield_now().await;
                            Ok::<Vec<Log>, ApiError>((f..=t).map(log_at).collect())
                        }
                    },
                )
                .await
                .unwrap()
                .len()
            }));
        }
        let mut total = 0;
        for h in handles {
            total += h.await.unwrap();
        }
        assert_eq!(total, 10, "every block delivered exactly once");
        assert_eq!(*calls.lock().unwrap(), vec![(1, 10)]);
    }

    /// The case: head 110, finalized 100, toBlock `finalized` gives 100;
    /// with the tags off (no resolved number) it is the head; a number above the
    /// head is held to the head.
    #[test]
    fn bound_number_stops_at_the_resolved_tag() {
        assert_eq!(bound_number(LogBound::Finalized, 110, Some(100), None), 100);
        assert_eq!(bound_number(LogBound::Finalized, 110, None, None), 110);
        assert_eq!(bound_number(LogBound::Safe, 110, Some(100), Some(105)), 105);
        assert_eq!(bound_number(LogBound::Number(500), 110, None, None), 110);
        assert_eq!(bound_number(LogBound::Number(40), 110, None, None), 40);
        assert_eq!(bound_number(LogBound::Head, 110, Some(100), Some(105)), 110);
        // A finalized number above the head never lifts the bound.
        assert_eq!(bound_number(LogBound::Finalized, 110, Some(120), None), 110);
    }

    // ---- a poll that waited does not work from a stale head -------------------

    /// Poll A reads head 112 and holds the lock inside its read. Poll B queues
    /// behind it while the head source still says 110. When A is released the
    /// source says 112; B reads the head only then and does not pull the cursor
    /// back to 110: blocks 101..=112 are delivered once.
    #[tokio::test]
    async fn a_waiting_poll_reads_the_head_after_the_lock() {
        let reg = Arc::new(registry(logs_filter(100, LogBound::Head)));
        let head = Arc::new(AtomicU64::new(112));
        let gate = Arc::new(tokio::sync::Notify::new());
        let calls = Arc::new(Mutex::new(Vec::<(u64, u64)>::new()));
        let poll = |reg: Arc<RwLock<HashMap<u64, Filter>>>| {
            let (head, gate, calls) = (head.clone(), gate.clone(), calls.clone());
            tokio::spawn(async move {
                poll_log_filter(
                    &reg,
                    1,
                    "0x1",
                    move || std::future::ready(Ok::<u64, ApiError>(head.load(Ordering::SeqCst))),
                    (None, None),
                    head_bound,
                    |f, t, _, _| {
                        let (gate, calls) = (gate.clone(), calls.clone());
                        async move {
                            calls.lock().unwrap().push((f, t));
                            gate.notified().await;
                            Ok::<Vec<Log>, ApiError>((f..=t).map(log_at).collect())
                        }
                    },
                )
                .await
                .unwrap()
                .len()
            })
        };
        let a = poll(reg.clone());
        while calls.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        head.store(110, Ordering::SeqCst);
        let b = poll(reg.clone());
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        head.store(112, Ordering::SeqCst);
        gate.notify_one();
        assert_eq!(a.await.unwrap() + b.await.unwrap(), 12);
        assert_eq!(*calls.lock().unwrap(), vec![(101, 112)]);
        assert_eq!(cursor(&reg).await, 112, "the cursor never went back");
    }

    /// The same for a block filter: the second poll reads the head under the lock.
    #[tokio::test]
    async fn a_waiting_block_poll_reads_the_head_after_the_lock() {
        let reg = Arc::new(registry(block_filter(100)));
        let head = Arc::new(AtomicU64::new(102));
        let gate = Arc::new(tokio::sync::Notify::new());
        let reads = Arc::new(Mutex::new(Vec::<u64>::new()));
        let poll = |reg: Arc<RwLock<HashMap<u64, Filter>>>| {
            let (head, gate, reads) = (head.clone(), gate.clone(), reads.clone());
            tokio::spawn(async move {
                poll_block_filter(
                    &reg,
                    1,
                    "0x1",
                    move || std::future::ready(Ok::<u64, ApiError>(head.load(Ordering::SeqCst))),
                    |n| {
                        let (gate, reads) = (gate.clone(), reads.clone());
                        async move {
                            reads.lock().unwrap().push(n);
                            if n == 101 {
                                gate.notified().await;
                            }
                            Ok::<Option<H256>, ApiError>(Some(H256::from_low_u64_be(n)))
                        }
                    },
                )
                .await
                .unwrap()
                .len()
            })
        };
        let a = poll(reg.clone());
        while reads.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        head.store(101, Ordering::SeqCst);
        let b = poll(reg.clone());
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        head.store(102, Ordering::SeqCst);
        gate.notify_one();
        assert_eq!(a.await.unwrap() + b.await.unwrap(), 2);
        assert_eq!(*reads.lock().unwrap(), vec![101, 102]);
        assert_eq!(cursor(&reg).await, 102);
    }

    // ---- the slot is held until the database work is done ------------------------

    /// The caller is dropped while the read is still running: the slot stays taken
    /// until the read ends, then frees.
    #[tokio::test]
    async fn the_slot_outlives_a_dropped_request() {
        let s = Arc::new(Semaphore::new(1));
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let permit = try_log_permit(Some(&s)).unwrap().unwrap();
        let caller = tokio::spawn(hold_until_done(permit, async move {
            let _ = rx.await;
            Ok::<u32, ApiError>(7)
        }));
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        caller.abort();
        let _ = caller.await;
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        assert!(
            try_log_permit(Some(&s)).is_err(),
            "the read is still running, so the slot is still taken"
        );
        tx.send(()).unwrap();
        let freed =
            tokio::time::timeout(std::time::Duration::from_secs(5), s.clone().acquire_owned())
                .await;
        assert!(freed.is_ok(), "the slot frees once the read has ended");
    }

    /// A finished read returns its value and frees the slot.
    #[tokio::test]
    async fn hold_until_done_returns_the_result_and_frees_the_slot() {
        let s = Arc::new(Semaphore::new(1));
        let permit = try_log_permit(Some(&s)).unwrap().unwrap();
        let v = hold_until_done(permit, async { Ok::<u32, ApiError>(7) })
            .await
            .unwrap();
        assert_eq!(v, 7);
        let permit = try_log_permit(Some(&s)).unwrap().unwrap();
        let e = hold_until_done(permit, async { Err::<u32, _>(transient()) })
            .await
            .unwrap_err();
        assert!(e.to_string().contains("database timeout"));
        assert!(try_log_permit(Some(&s)).unwrap().is_some());
    }

    #[test]
    fn the_limiter_refusal_is_recognised() {
        let s = Arc::new(Semaphore::new(0));
        let e = try_log_permit(Some(&s)).unwrap_err();
        assert!(is_limiter_refusal(&e));
        assert!(!is_limiter_refusal(&transient()));
        assert!(!is_limiter_refusal(&overflow()));
    }

    // ---- concurrent log queries -----------------------------------------------

    #[test]
    fn limiter_is_off_when_unset_or_zero() {
        assert!(limiter_from(None).is_none());
        assert!(limiter_from(Some(0)).is_none());
        assert_eq!(limiter_from(Some(4)).unwrap().available_permits(), 4);
    }

    #[test]
    fn limiter_off_takes_nothing() {
        assert!(try_log_permit(None).unwrap().is_none());
    }

    /// With 2 slots, a third query is refused at once with -32005 and the stated
    /// text; a slot freed by a finished query is usable again.
    #[test]
    fn limiter_refuses_at_once_when_full_and_frees_on_drop() {
        let s = Arc::new(Semaphore::new(2));
        let a = try_log_permit(Some(&s)).unwrap();
        let b = try_log_permit(Some(&s)).unwrap();
        assert!(a.is_some() && b.is_some());
        let err = try_log_permit(Some(&s)).unwrap_err();
        let obj: ErrorObjectOwned = err.into();
        assert_eq!(obj.code(), LOGS_LIMIT_EXCEEDED_CODE);
        assert_eq!(obj.message(), "too many concurrent log queries, retry");
        drop(a);
        assert!(try_log_permit(Some(&s)).unwrap().is_some());
    }
}

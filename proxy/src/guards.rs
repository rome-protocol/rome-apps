//! Failed-on-chain guards (both **default-off**).
//!
//! Two small in-memory guards act on submissions that failed on-chain:
//!
//! 1. `refuse_failed_payload_resubmit` — remember the hash of a payload whose
//!    execution failed on-chain for a TTL and refuse the same payload before
//!    any Solana transaction is built.
//! 2. `sender_failure_cooldown` — count on-chain failures per sender in a
//!    sliding window; at N failures within W refuse that sender for a cooldown.
//!
//! With the payload switch on, a payload is also refused while an identical
//! one is still being processed (an in-flight set), so identical submissions
//! that arrive together are not all sent before the first failure is recorded.
//! The cooldown counts failures that have landed; enable it together with the
//! payload switch.
//!
//! The send runs in a spawned task ([`FailureGuards::guarded_send`]) when a
//! guard is on, so a client that closes the connection mid-request cannot stop
//! the failure from being recorded or release the in-flight mark early.
//!
//! Only failures proven on-chain are recorded (see [`is_onchain_failure`]).
//! Emulation failures are never recorded. Both stores are bounded; with both
//! switches off nothing is decoded, locked or recorded, so behaviour is exactly
//! as before.

use {
    crate::error::ApiError,
    ethers::{
        types::{transaction::eip2718::TypedTransaction, Bytes, H256},
        utils::keccak256,
    },
    jsonrpsee::types::ErrorObjectOwned,
    rome_sdk::rome_evm_client::error::RomeEvmError,
    solana_sdk::pubkey::Pubkey,
    std::{
        collections::{HashMap, HashSet, VecDeque},
        future::Future,
        sync::{Arc, Mutex, PoisonError},
        time::{Duration, Instant},
    },
    tracing::Instrument,
};

/// JSON-RPC code for a refusal ("transaction rejected", EIP-1474).
pub const GUARD_REFUSAL_CODE: i32 = -32003;

/// Longest sender cooldown honoured (30 days); larger config values are clamped.
const MAX_COOLDOWN: Duration = Duration::from_secs(30 * 24 * 3600);

/// Upper bound on distinct senders tracked by the cooldown guard.
pub const MAX_TRACKED_SENDERS: usize = 100_000;

#[derive(Clone, Debug)]
pub struct FailureGuardConfig {
    pub refuse_failed_payload_resubmit: bool,
    pub failed_payload_ttl: Duration,
    pub failed_payload_max_entries: usize,
    pub sender_failure_cooldown: bool,
    pub sender_failure_threshold: u32,
    pub sender_failure_window: Duration,
    pub sender_cooldown: Duration,
    pub sender_max_tracked: usize,
}

impl Default for FailureGuardConfig {
    /// Both switches off; tunables at their documented defaults.
    fn default() -> Self {
        Self {
            refuse_failed_payload_resubmit: false,
            failed_payload_ttl: Duration::from_secs(24 * 3600),
            failed_payload_max_entries: 100_000,
            sender_failure_cooldown: false,
            sender_failure_threshold: 3,
            sender_failure_window: Duration::from_secs(600),
            sender_cooldown: Duration::from_secs(600),
            sender_max_tracked: MAX_TRACKED_SENDERS,
        }
    }
}

/// Why a submission was refused.
#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    FailedPayload,
    /// An identical payload is being processed right now.
    InFlight,
    SenderCooldown { retry_after: Duration },
}

impl Refusal {
    /// Metric label.
    pub fn reason(&self) -> &'static str {
        match self {
            Refusal::FailedPayload => "failed_payload_resubmit",
            Refusal::InFlight => "payload_in_flight",
            Refusal::SenderCooldown { .. } => "sender_cooldown",
        }
    }

    pub fn into_api_error(self) -> ApiError {
        let message = match self {
            Refusal::FailedPayload => "this exact payload already failed on-chain; \
                sign a new transaction (change a field, for example the fee)."
                .to_string(),
            Refusal::InFlight => {
                "the same payload is already being processed; wait for it to finish".to_string()
            }
            Refusal::SenderCooldown { retry_after } => format!(
                "too many of this sender's transactions failed on-chain recently; \
                 submissions are paused, retry in about {}s",
                retry_after.as_secs().max(1)
            ),
        };
        ApiError::ResponseFailed(ErrorObjectOwned::owned(
            GUARD_REFUSAL_CODE,
            message,
            None::<String>,
        ))
    }
}

#[derive(Default)]
struct SenderState {
    failures: VecDeque<Instant>,
    cooldown_until: Option<Instant>,
}

impl SenderState {
    fn last_activity(&self) -> Option<Instant> {
        self.failures.back().copied().max(self.cooldown_until)
    }

    /// Still carries information at `now` (a recent failure or an active cooldown).
    fn is_live(&self, now: Instant, window: Duration) -> bool {
        self.cooldown_until.is_some_and(|u| u > now)
            || self
                .failures
                .back()
                .is_some_and(|t| now.saturating_duration_since(*t) < window)
    }
}

#[derive(Default)]
struct Inner {
    /// Payload key -> time recorded. `payload_order` holds the same keys oldest first.
    payloads: HashMap<H256, Instant>,
    payload_order: VecDeque<(H256, Instant)>,
    senders: HashMap<String, SenderState>,
    /// Payload keys admitted and not yet finished (payload switch only).
    in_flight: HashSet<H256>,
}

impl Inner {
    fn prune_payloads(&mut self, now: Instant, ttl: Duration) {
        while let Some((key, at)) = self.payload_order.front().copied() {
            if now.saturating_duration_since(at) < ttl {
                break;
            }
            self.payload_order.pop_front();
            self.payloads.remove(&key);
        }
    }
}

/// Marks a payload as in flight; releases it on drop, after the SDK call (and
/// after any failure was recorded), including when the client disconnects.
pub struct InFlight {
    inner: Arc<Mutex<Inner>>,
    key: H256,
}

impl Drop for InFlight {
    fn drop(&mut self) {
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        g.in_flight.remove(&self.key);
    }
}

/// What one submission is identified by.
#[derive(Clone, Debug)]
pub struct GuardTarget {
    /// Identifies the payload (bound to the signer: `keccak(sighash || sender)` on
    /// the EVM lane, `keccak(envelope || pubkey)` on the Solana lanes).
    pub key: H256,
    /// The EVM transaction hash (hash of the raw bytes), for logs.
    pub tx_hash: H256,
    /// EVM sender address, or `sol:<pubkey>` on the Solana lanes.
    pub sender: String,
}

#[derive(Clone)]
pub struct FailureGuards {
    cfg: Arc<FailureGuardConfig>,
    inner: Arc<Mutex<Inner>>,
}

impl Default for FailureGuards {
    fn default() -> Self {
        Self::new(FailureGuardConfig::default())
    }
}

impl FailureGuards {
    pub fn new(cfg: FailureGuardConfig) -> Self {
        Self { cfg: Arc::new(cfg), inner: Arc::new(Mutex::new(Inner::default())) }
    }

    /// True when at least one switch is on. Off means every method is a no-op.
    pub fn enabled(&self) -> bool {
        self.cfg.refuse_failed_payload_resubmit || self.cfg.sender_failure_cooldown
    }

    /// Refuse before anything is built or sent, if the target is blocked;
    /// otherwise admit it. The returned handle (payload switch on) keeps the
    /// payload marked in flight until it is dropped.
    pub fn check(&self, target: &GuardTarget) -> Result<Option<InFlight>, Refusal> {
        self.check_at(Instant::now(), target)
    }

    /// [`Self::check`] as an RPC result: counts and logs the refusal.
    pub fn refuse_if_blocked(
        &self,
        target: &GuardTarget,
    ) -> crate::error::Result<Option<InFlight>> {
        match self.check(target) {
            Ok(admitted) => Ok(admitted),
            Err(refusal) => {
                crate::metrics::count_guard_refusal(refusal.reason());
                tracing::warn!(
                    tx_hash = ?target.tx_hash,
                    sender = %target.sender,
                    reason = refusal.reason(),
                    "submission refused by failed-on-chain guard"
                );
                Err(refusal.into_api_error())
            }
        }
    }

    /// Record `result` iff it is an on-chain failure (see [`is_onchain_failure`]);
    /// returns whether it was recorded. Logs one line per recorded failure.
    pub fn record_if_onchain_failure<T>(
        &self,
        route: &'static str,
        target: &GuardTarget,
        result: &crate::error::Result<T>,
    ) -> bool {
        let Err(err) = result else { return false };
        if !self.enabled() || !is_onchain_failure(err) {
            return false;
        }
        self.record_at(Instant::now(), target, !is_not_the_senders_fault(err));
        crate::metrics::count_onchain_failure_recorded(route);
        tracing::warn!(
            tx_hash = ?target.tx_hash,
            sender = %target.sender,
            route,
            "on-chain failure recorded"
        );
        true
    }

    /// Run `send` to completion in its own task, then record an on-chain failure.
    /// The caller awaits the task, but if the caller is dropped (client closed the
    /// connection) the task still finishes: the failure is recorded and `in_flight`
    /// is released only once the outcome is known. Use only when a guard is on;
    /// with both switches off call the SDK directly, as before.
    pub async fn guarded_send<T, F>(
        &self,
        route: &'static str,
        target: GuardTarget,
        in_flight: Option<InFlight>,
        send: F,
    ) -> crate::error::Result<T>
    where
        F: Future<Output = crate::error::Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        let guards = self.clone();
        // Keep the caller's tracing span on the spawned work, so the SDK's send
        // spans and the guard's warn line stay under the request span.
        let task = tokio::spawn(
            async move {
                let _in_flight = in_flight;
                let result = send.await;
                guards.record_if_onchain_failure(route, &target, &result);
                result
            }
            .in_current_span(),
        );
        match task.await {
            Ok(result) => result,
            Err(e) => Err(ApiError::custom(format!("send task failed: {e}"))),
        }
    }

    pub(crate) fn check_at(
        &self,
        now: Instant,
        target: &GuardTarget,
    ) -> Result<Option<InFlight>, Refusal> {
        if !self.enabled() {
            return Ok(None);
        }
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if self.cfg.refuse_failed_payload_resubmit {
            g.prune_payloads(now, self.cfg.failed_payload_ttl);
            if g.payloads.contains_key(&target.key) {
                return Err(Refusal::FailedPayload);
            }
        }
        if self.cfg.sender_failure_cooldown {
            if let Some(until) = g.senders.get(&target.sender).and_then(|s| s.cooldown_until) {
                if until > now {
                    return Err(Refusal::SenderCooldown { retry_after: until - now });
                }
            }
        }
        if self.cfg.refuse_failed_payload_resubmit {
            if !g.in_flight.insert(target.key) {
                return Err(Refusal::InFlight);
            }
            return Ok(Some(InFlight { inner: Arc::clone(&self.inner), key: target.key }));
        }
        Ok(None)
    }

    #[cfg(test)]
    pub(crate) fn record_failure_at(&self, now: Instant, target: &GuardTarget) {
        self.record_at(now, target, true)
    }

    /// `count_for_sender` false still remembers the payload but does not count
    /// the failure toward the sender's cooldown (failures Rome itself can cause).
    pub(crate) fn record_at(&self, now: Instant, target: &GuardTarget, count_for_sender: bool) {
        if !self.enabled() {
            return;
        }
        let cfg = &*self.cfg;
        let mut g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);

        if cfg.refuse_failed_payload_resubmit && cfg.failed_payload_max_entries > 0 {
            g.prune_payloads(now, cfg.failed_payload_ttl);
            if !g.payloads.contains_key(&target.key) {
                g.payloads.insert(target.key, now);
                g.payload_order.push_back((target.key, now));
            }
            while g.payload_order.len() > cfg.failed_payload_max_entries {
                if let Some((key, _)) = g.payload_order.pop_front() {
                    g.payloads.remove(&key);
                }
            }
        }

        if cfg.sender_failure_cooldown && count_for_sender {
            if !g.senders.contains_key(&target.sender) && g.senders.len() >= cfg.sender_max_tracked
            {
                let window = cfg.sender_failure_window;
                g.senders.retain(|_, s| s.is_live(now, window));
                if g.senders.len() >= cfg.sender_max_tracked.max(1) {
                    // Still full of live senders: drop the least recently active.
                    let oldest = g
                        .senders
                        .iter()
                        .min_by_key(|(_, s)| s.last_activity())
                        .map(|(k, _)| k.clone());
                    if let Some(k) = oldest {
                        g.senders.remove(&k);
                    }
                }
            }
            let st = g.senders.entry(target.sender.clone()).or_default();
            while let Some(t) = st.failures.front() {
                if now.saturating_duration_since(*t) >= cfg.sender_failure_window {
                    st.failures.pop_front();
                } else {
                    break;
                }
            }
            st.failures.push_back(now);
            if st.failures.len() >= cfg.sender_failure_threshold.max(1) as usize {
                // Clamp so an absurd config value cannot overflow `Instant`.
                st.cooldown_until = Some(now + cfg.sender_cooldown.min(MAX_COOLDOWN));
                st.failures.clear();
            }
        }
    }

    #[cfg(test)]
    fn sizes(&self) -> (usize, usize, usize) {
        let g = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        (g.payloads.len(), g.payload_order.len(), g.senders.len())
    }

    #[cfg(test)]
    fn in_flight_len(&self) -> usize {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner).in_flight.len()
    }
}

/// True only for a failure proven ON-CHAIN: the tx landed and failed.
/// Emulation errors (`EmulationRevert`, `EmulationError`,
/// compose failures) are other variants or other `Custom` text and never match.
///
/// The SDK builds `ClientErrorKind::Custom("confirm <sig>: <tx error>")`; its
/// Display is `Custom: confirm <sig>: ...`, and the iterative path prepends
/// `Failed to send iterative tx: `. Both prefixes are optional here. A confirm timeout, a dropped waiter, a status-poll
/// error and "status unknown" do not prove the tx failed and are excluded.
pub fn is_onchain_failure(err: &ApiError) -> bool {
    match err {
        ApiError::RomeEvmError(RomeEvmError::Custom(msg)) => onchain_failure_message(msg),
        _ => false,
    }
}

fn onchain_failure_message(msg: &str) -> bool {
    let inner = msg.strip_prefix("Failed to send iterative tx: ").unwrap_or(msg);
    let inner = inner.strip_prefix("Custom: ").unwrap_or(inner);
    inner.starts_with("confirm ")
        && !inner.contains("confirm timeout for")
        && !inner.contains("confirm waiter dropped")
        && !inner.contains("get_signature_statuses")
}

/// A landed failure that the sender did not cause: out of compute budget (Rome's
/// own sizing can cause it) or the proxy payer's own shortfall (top-level
/// `InsufficientFundsForRent` on the fee payer / `InsufficientFundsForFee`). Still remembered per
/// payload, but not counted toward the sender's cooldown.
fn is_not_the_senders_fault(err: &ApiError) -> bool {
    let ApiError::RomeEvmError(RomeEvmError::Custom(m)) = err else { return false };
    m.contains("ProgramFailedToComplete")
        || m.contains("ComputationalBudgetExceeded")
        || is_payer_shortfall(m)
}

/// The landed tx's top-level error is the payer lacking funds for rent or fee.
/// Matches the tx error right after `confirm <sig>: `, so an instruction-level
/// error (`InstructionError(.., ..)`) that merely mentions funds does not match.
/// The rent case is limited to account index 0: the proxy payer is always the
/// fee payer at index 0.
///
/// The text depends on the confirm backend in rome-sdk `confirm.rs`: the poll
/// backend prints `{:?}` of `TransactionError` (bare), the ws backend
/// prints `{:?}` of `UiTransactionError`, which wraps it as
/// `UiTransactionError(..)`. Both shapes are accepted.
fn is_payer_shortfall(msg: &str) -> bool {
    let inner = msg.strip_prefix("Failed to send iterative tx: ").unwrap_or(msg);
    let inner = inner.strip_prefix("Custom: ").unwrap_or(inner);
    let Some(rest) = inner.strip_prefix("confirm ") else { return false };
    let Some((_sig, tx_err)) = rest.split_once(": ") else { return false };
    let tx_err = tx_err.strip_prefix("UiTransactionError(").unwrap_or(tx_err);
    tx_err.starts_with("InsufficientFundsForRent { account_index: 0 }")
        || tx_err.starts_with("InsufficientFundsForFee")
}

/// Target for `eth_sendRawTransaction`. `None` when the payload does not
/// decode or recover (the normal path then produces its usual error).
pub fn evm_target(rlp: &Bytes) -> Option<GuardTarget> {
    let raw: &[u8] = rlp.as_ref();
    let r = rlp::Rlp::new(raw);
    let (typed, sig) = TypedTransaction::decode_signed(&r).ok()?;
    // `decode_signed` has already recovered the signer into `from`.
    let sender = match typed.from() {
        Some(a) => *a,
        None => sig.recover(typed.sighash()).ok()?,
    };
    // Keyed on what was signed, not on the raw bytes, so the identity does not
    // depend on the program's signature and RLP parsing rules.
    let mut keyed = typed.sighash().as_bytes().to_vec();
    keyed.extend_from_slice(sender.as_bytes());
    Some(GuardTarget {
        key: H256::from(keccak256(&keyed)),
        tx_hash: H256::from(keccak256(raw)),
        sender: format!("{sender:#x}"),
    })
}

/// Target for the Solana lanes. `typed_rlp` is the `0x02`-prefixed envelope the
/// SDK hashes. The key also binds the signing pubkey: the same body signed by a
/// different key is a different sender and a different transaction.
pub fn solana_target(typed_rlp: &[u8], pubkey: &Pubkey) -> GuardTarget {
    let mut keyed = typed_rlp.to_vec();
    keyed.extend_from_slice(pubkey.as_ref());
    GuardTarget {
        key: H256::from(keccak256(&keyed)),
        tx_hash: H256::from(keccak256(typed_rlp)),
        sender: format!("sol:{pubkey}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_client::client_error::{ClientError, ClientErrorKind};
    use solana_sdk::{instruction::InstructionError, transaction::TransactionError};
    use ethers::{
        signers::{LocalWallet, Signer},
        types::{transaction::eip2718::TypedTransaction, TransactionRequest},
    };

    fn on(payload: bool, sender: bool) -> FailureGuards {
        FailureGuards::new(FailureGuardConfig {
            refuse_failed_payload_resubmit: payload,
            sender_failure_cooldown: sender,
            ..Default::default()
        })
    }

    fn t(n: u8, sender: &str) -> GuardTarget {
        GuardTarget {
            key: H256::repeat_byte(n),
            tx_hash: H256::repeat_byte(n),
            sender: sender.to_string(),
        }
    }

    /// `check_at` with the in-flight handle dropped at once (check-and-release).
    fn ck(g: &FailureGuards, now: Instant, target: &GuardTarget) -> Result<(), Refusal> {
        g.check_at(now, target).map(|_| ())
    }

    fn s(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn switches_off_is_inert() {
        let g = FailureGuards::default();
        assert!(!g.enabled());
        let base = Instant::now();
        for i in 0..10 {
            g.record_failure_at(base + s(i), &t(1, "a"));
        }
        assert_eq!(ck(&g, base + s(11), &t(1, "a")), Ok(()));
        assert_eq!(g.sizes(), (0, 0, 0), "nothing may be stored when off");
    }

    #[test]
    fn payload_guard_refuses_a_recorded_payload_only() {
        let g = on(true, false);
        let base = Instant::now();
        assert_eq!(ck(&g, base, &t(1, "a")), Ok(()), "never recorded: allowed");
        g.record_failure_at(base, &t(1, "a"));
        assert_eq!(ck(&g, base + s(5), &t(1, "a")), Err(Refusal::FailedPayload));
        assert_eq!(ck(&g, base + s(5), &t(2, "a")), Ok(()), "a fresh payload is allowed");
    }

    #[test]
    fn payload_guard_forgets_after_ttl() {
        let g = on(true, false);
        let base = Instant::now();
        g.record_failure_at(base, &t(1, "a"));
        let ttl = FailureGuardConfig::default().failed_payload_ttl;
        assert_eq!(
            ck(&g, base + ttl - s(1), &t(1, "a")),
            Err(Refusal::FailedPayload)
        );
        assert_eq!(ck(&g, base + ttl, &t(1, "a")), Ok(()));
        assert_eq!(g.sizes().0, 0, "an expired entry is dropped");
    }

    #[test]
    fn payload_guard_is_capped_and_evicts_oldest() {
        let g = FailureGuards::new(FailureGuardConfig {
            refuse_failed_payload_resubmit: true,
            failed_payload_max_entries: 3,
            ..Default::default()
        });
        let base = Instant::now();
        for n in 1..=5u8 {
            g.record_failure_at(base + s(n as u64), &t(n, "a"));
        }
        assert_eq!(g.sizes().0, 3);
        assert_eq!(g.sizes().1, 3);
        let now = base + s(10);
        assert_eq!(ck(&g, now, &t(1, "a")), Ok(()), "oldest evicted");
        assert_eq!(ck(&g, now, &t(2, "a")), Ok(()), "oldest evicted");
        assert_eq!(ck(&g, now, &t(5, "a")), Err(Refusal::FailedPayload));
    }

    #[test]
    fn recording_the_same_payload_twice_keeps_one_entry() {
        let g = on(true, false);
        let base = Instant::now();
        g.record_failure_at(base, &t(1, "a"));
        g.record_failure_at(base + s(1), &t(1, "a"));
        assert_eq!(g.sizes().0, 1);
        assert_eq!(g.sizes().1, 1);
    }

    #[test]
    fn cooldown_trips_at_threshold_within_window() {
        let g = on(false, true);
        let base = Instant::now();
        g.record_failure_at(base, &t(1, "a"));
        g.record_failure_at(base + s(60), &t(2, "a"));
        assert_eq!(ck(&g, base + s(61), &t(3, "a")), Ok(()), "2 of 3: still allowed");
        g.record_failure_at(base + s(120), &t(3, "a"));
        // Cooldown is 600s from the third failure.
        match ck(&g, base + s(121), &t(4, "a")) {
            Err(Refusal::SenderCooldown { retry_after }) => assert_eq!(retry_after, s(599)),
            other => panic!("expected cooldown, got {other:?}"),
        }
        assert_eq!(ck(&g, base + s(121), &t(4, "b")), Ok(()), "other senders unaffected");
        assert_eq!(ck(&g, base + s(720), &t(4, "a")), Ok(()), "cooldown ends");
    }

    #[test]
    fn failures_outside_the_window_do_not_count() {
        let g = on(false, true);
        let base = Instant::now();
        g.record_failure_at(base, &t(1, "a"));
        g.record_failure_at(base + s(300), &t(2, "a"));
        // The first failure is 700s old (window 600s) when the third lands.
        g.record_failure_at(base + s(700), &t(3, "a"));
        assert_eq!(ck(&g, base + s(701), &t(4, "a")), Ok(()));
    }

    #[test]
    fn cooldown_state_is_bounded() {
        let g = FailureGuards::new(FailureGuardConfig {
            sender_failure_cooldown: true,
            sender_max_tracked: 4,
            ..Default::default()
        });
        let base = Instant::now();
        for i in 0..20u64 {
            g.record_failure_at(base + s(i), &t(1, &format!("s{i}")));
        }
        assert!(g.sizes().2 <= 4, "tracked senders must never exceed the cap");
        // Idle senders are swept once their window has passed.
        g.record_failure_at(base + s(5_000), &t(1, "late"));
        assert_eq!(g.sizes().2, 1);
    }

    #[test]
    fn payload_guard_alone_does_not_track_senders_and_vice_versa() {
        let p = on(true, false);
        p.record_failure_at(Instant::now(), &t(1, "a"));
        assert_eq!(p.sizes(), (1, 1, 0));
        let c = on(false, true);
        c.record_failure_at(Instant::now(), &t(1, "a"));
        assert_eq!(c.sizes(), (0, 0, 1));
    }

    /// The error text exactly as the SDK produces it: a `ClientError` built from
    /// `ClientErrorKind::Custom`, then `anyhow` + `to_string()` into
    /// `RomeEvmError::Custom` (single send), or `Failed to send iterative tx: {}`.
    fn client_err(text: String) -> ClientError {
        ClientError::from(ClientErrorKind::Custom(text))
    }

    fn single_send(text: String) -> ApiError {
        let msg = anyhow::Error::from(client_err(text)).to_string();
        ApiError::RomeEvmError(RomeEvmError::Custom(msg))
    }

    fn iterative_send(text: String) -> ApiError {
        let msg = format!("Failed to send iterative tx: {}", client_err(text));
        ApiError::RomeEvmError(RomeEvmError::Custom(msg))
    }

    fn landed_failure() -> String {
        format!(
            "confirm 5xyz: {:?}",
            TransactionError::InstructionError(0, InstructionError::Custom(1))
        )
    }

    #[test]
    fn real_sdk_error_shapes_are_classified_as_onchain() {
        let single = single_send(landed_failure());
        let iterative = iterative_send(landed_failure());
        // Pin the shapes the classifier depends on: a change in the SDK or in
        // Solana's error text must break this test, not silently disable the guard.
        for e in [&single, &iterative] {
            let ApiError::RomeEvmError(RomeEvmError::Custom(m)) = e else { unreachable!() };
            assert!(m.contains("Custom: confirm 5xyz: "), "unexpected shape: {m}");
        }
        assert!(is_onchain_failure(&single));
        assert!(is_onchain_failure(&iterative));
    }

    #[test]
    fn real_sdk_non_proof_shapes_are_not_onchain() {
        let timeout = "confirm 5xyz: confirm timeout for 5xyz".to_string();
        let dropped = "confirm 5xyz: confirm waiter dropped for 5xyz".to_string();
        for text in [timeout, dropped] {
            assert!(!is_onchain_failure(&single_send(text.clone())), "{text}");
            assert!(!is_onchain_failure(&iterative_send(text.clone())), "{text}");
        }
        assert!(!is_onchain_failure(&iterative_send(
            "tx execution is not completed or tx status unknown".to_string()
        )));
        assert!(!is_onchain_failure(&single_send("get_signature_statuses failed".to_string())));
    }

    #[test]
    fn emulation_and_other_errors_are_never_onchain() {
        let custom = |m: &str| ApiError::RomeEvmError(RomeEvmError::Custom(m.to_string()));
        assert!(!is_onchain_failure(&ApiError::RomeEvmError(RomeEvmError::EmulationRevert(
            "reverted".into(),
            "0x".into()
        ))));
        assert!(!is_onchain_failure(&ApiError::RomeEvmError(RomeEvmError::EmulationError(
            "bad".into()
        ))));
        assert!(!is_onchain_failure(&custom(
            "external atomic plan requires iterative composition"
        )));
        assert!(!is_onchain_failure(&custom("Failed to advance tx: Boom")));
        assert!(!is_onchain_failure(&ApiError::custom("confirm 5xyz: x")));
    }

    #[test]
    fn only_onchain_failures_are_recorded_from_results() {
        let g = on(true, true);
        let tgt = t(1, "a");
        let onchain: crate::error::Result<()> = Err(single_send(landed_failure()));
        let emulation: crate::error::Result<()> = Err(ApiError::RomeEvmError(
            RomeEvmError::EmulationRevert("reverted".into(), "0x".into()),
        ));
        let ok: crate::error::Result<()> = Ok(());

        assert!(!g.record_if_onchain_failure("test", &tgt, &emulation));
        assert!(!g.record_if_onchain_failure("test", &tgt, &ok));
        assert_eq!(g.sizes(), (0, 0, 0), "emulation failures and successes leave no trace");
        assert!(g.refuse_if_blocked(&tgt).is_ok());

        assert!(g.record_if_onchain_failure("test", &tgt, &onchain));
        let refused = g.refuse_if_blocked(&tgt).err().expect("same payload refused");
        let obj: ErrorObjectOwned = refused.into();
        assert_eq!(obj.code(), GUARD_REFUSAL_CODE);
        assert!(g.refuse_if_blocked(&t(2, "b")).is_ok(), "an unrelated payload and sender pass");
    }

    #[test]
    fn switch_off_records_nothing_from_results() {
        let g = FailureGuards::default();
        let onchain: crate::error::Result<()> = Err(single_send(landed_failure()));
        assert!(!g.record_if_onchain_failure("test", &t(1, "a"), &onchain));
        assert!(g.refuse_if_blocked(&t(1, "a")).is_ok());
        assert_eq!(g.sizes(), (0, 0, 0));
    }

    #[test]
    fn same_payload_in_flight_is_refused_until_released() {
        let g = on(true, false);
        let base = Instant::now();
        let first = g.check_at(base, &t(1, "a")).expect("admitted").expect("tracked");
        assert!(matches!(g.check_at(base, &t(1, "a")), Err(Refusal::InFlight)));
        assert!(g.check_at(base, &t(2, "a")).is_ok(), "a different payload is not blocked");
        drop(first);
        assert_eq!(ck(&g, base, &t(1, "a")), Ok(()), "released with no failure: allowed");
        assert_eq!(g.in_flight_len(), 0, "check-and-release leaves nothing behind");
    }

    #[test]
    fn released_after_onchain_failure_is_refused_as_failed() {
        let g = on(true, false);
        let base = Instant::now();
        let admitted = g.check_at(base, &t(1, "a")).expect("admitted");
        g.record_failure_at(base, &t(1, "a"));
        drop(admitted);
        assert_eq!(ck(&g, base + s(1), &t(1, "a")), Err(Refusal::FailedPayload));
    }

    #[test]
    fn released_after_success_is_allowed_again() {
        let g = on(true, false);
        let base = Instant::now();
        let admitted = g.check_at(base, &t(1, "a")).expect("admitted");
        // Success: nothing recorded.
        drop(admitted);
        assert!(g.check_at(base + s(1), &t(1, "a")).is_ok());
    }

    #[test]
    fn refusal_does_not_leave_a_payload_in_flight() {
        let g = on(true, true);
        let base = Instant::now();
        for i in 0..3 {
            g.record_failure_at(base + s(i), &t(10 + i as u8, "a"));
        }
        assert!(matches!(ck(&g, base + s(5), &t(1, "a")), Err(Refusal::SenderCooldown { .. })));
        assert_eq!(g.in_flight_len(), 0, "a refused submission must not be marked in flight");
    }

    #[test]
    fn in_flight_is_not_tracked_when_the_payload_switch_is_off() {
        let g = on(false, true);
        let base = Instant::now();
        assert!(g.check_at(base, &t(1, "a")).expect("ok").is_none());
        assert!(g.check_at(base, &t(1, "a")).expect("ok").is_none(), "no in-flight refusal");
        assert_eq!(g.in_flight_len(), 0);
    }

    #[test]
    fn in_flight_refusal_is_a_clear_json_rpc_error() {
        let e: ErrorObjectOwned = Refusal::InFlight.into_api_error().into();
        assert_eq!(e.code(), GUARD_REFUSAL_CODE);
        assert!(e.message().contains("already being processed"));
        assert_eq!(Refusal::InFlight.reason(), "payload_in_flight");
    }

    #[test]
    fn refusal_is_a_clear_json_rpc_error() {
        let e: ErrorObjectOwned = Refusal::FailedPayload.into_api_error().into();
        assert_eq!(e.code(), GUARD_REFUSAL_CODE);
        assert!(e.message().contains("already failed on-chain"));
        assert!(e.message().contains("sign a new transaction"));
        let e: ErrorObjectOwned =
            Refusal::SenderCooldown { retry_after: s(42) }.into_api_error().into();
        assert!(e.message().contains("42s"));
    }

    #[test]
    fn evm_target_recovers_sender_and_hash() {
        let wallet = LocalWallet::from_bytes(&[7u8; 32]).unwrap().with_chain_id(1001u64);
        let tx: TypedTransaction = TransactionRequest::new()
            .to(ethers::types::Address::repeat_byte(9))
            .value(1)
            .nonce(0)
            .gas(21_000)
            .gas_price(1)
            .chain_id(1001)
            .into();
        let sig = wallet.sign_transaction_sync(&tx).unwrap();
        let raw = tx.rlp_signed(&sig);
        let target = evm_target(&Bytes::from(raw.to_vec())).expect("decodes");
        assert_eq!(target.sender, format!("{:#x}", wallet.address()));
        assert_eq!(target.tx_hash, H256::from(keccak256(&raw)));
        let mut keyed = tx.sighash().as_bytes().to_vec();
        keyed.extend_from_slice(wallet.address().as_bytes());
        assert_eq!(target.key, H256::from(keccak256(&keyed)));
        assert!(evm_target(&Bytes::from(vec![1u8, 2, 3])).is_none(), "garbage: no target");
    }

    #[test]
    fn evm_target_handles_eip1559() {
        let wallet = LocalWallet::from_bytes(&[7u8; 32]).unwrap().with_chain_id(1001u64);
        let tx: TypedTransaction = ethers::types::Eip1559TransactionRequest::new()
            .to(ethers::types::Address::repeat_byte(9))
            .value(1)
            .nonce(3)
            .gas(21_000)
            .max_fee_per_gas(10)
            .max_priority_fee_per_gas(1)
            .chain_id(1001)
            .into();
        let sig = wallet.sign_transaction_sync(&tx).unwrap();
        let raw = tx.rlp_signed(&sig);
        assert_eq!(raw[0], 0x02, "typed envelope");
        let target = evm_target(&Bytes::from(raw.to_vec())).expect("decodes");
        assert_eq!(target.sender, format!("{:#x}", wallet.address()));
        assert_eq!(target.tx_hash, H256::from(keccak256(&raw)));
        assert_ne!(target.key, target.tx_hash, "key is over sighash and sender");
    }

    #[test]
    fn rpc_send_errors_that_are_not_custom_are_not_onchain() {
        // A send rejected by the RPC node (not a landed failure) must not be recorded.
        let kinds = [
            ClientErrorKind::TransactionError(TransactionError::BlockhashNotFound),
            ClientErrorKind::Custom("Transaction simulation failed: x".to_string()),
        ];
        for kind in kinds {
            let msg = anyhow::Error::from(ClientError::from(kind)).to_string();
            assert!(!is_onchain_failure(&ApiError::RomeEvmError(RomeEvmError::Custom(msg.clone()))), "{msg}");
        }
    }

    #[test]
    fn cu_exhaustion_is_remembered_but_not_counted_for_the_sender() {
        let g = on(true, true);
        let cu: crate::error::Result<()> = Err(single_send(format!(
            "confirm 5xyz: {:?}",
            TransactionError::InstructionError(0, InstructionError::ProgramFailedToComplete)
        )));
        for n in 1..=5u8 {
            assert!(g.record_if_onchain_failure("test", &t(n, "a"), &cu));
        }
        assert_eq!(g.sizes(), (5, 5, 0), "payloads kept, sender never counted");
        assert!(g.refuse_if_blocked(&t(9, "a")).is_ok(), "no cooldown from CU failures");
    }

    #[test]
    fn payer_shortfall_is_remembered_but_not_counted_for_the_sender() {
        let g = on(true, true);
        let rent = single_send(format!(
            "confirm 5xyz: {:?}",
            TransactionError::InsufficientFundsForRent { account_index: 0 }
        ));
        let fee = iterative_send(format!(
            "confirm 5xyz: {:?}",
            TransactionError::InsufficientFundsForFee
        ));
        // Pin the shapes the matcher depends on.
        let ApiError::RomeEvmError(RomeEvmError::Custom(m)) = &rent else { unreachable!() };
        assert!(m.contains("confirm 5xyz: InsufficientFundsForRent"), "unexpected shape: {m}");
        // The ws confirm backend (rome-sdk `confirm.rs`) wraps the error in
        // `UiTransactionError(..)`; build it the same way for the single and
        // iterative forms.
        let ws_rent = single_send(format!(
            "confirm 5xyz: UiTransactionError({:?})",
            TransactionError::InsufficientFundsForRent { account_index: 0 }
        ));
        let ws_fee = iterative_send(format!(
            "confirm 5xyz: UiTransactionError({:?})",
            TransactionError::InsufficientFundsForFee
        ));
        let ApiError::RomeEvmError(RomeEvmError::Custom(m)) = &ws_rent else { unreachable!() };
        assert!(m.contains("UiTransactionError(InsufficientFundsForRent"), "unexpected shape: {m}");
        for (n, e) in [(1u8, rent), (2, fee), (7, ws_rent), (8, ws_fee)] {
            assert!(is_onchain_failure(&e));
            let r: crate::error::Result<()> = Err(e);
            assert!(g.record_if_onchain_failure("test", &t(n, "a"), &r));
        }
        for n in 3..=6u8 {
            let r: crate::error::Result<()> = Err(single_send(format!(
                "confirm 5xyz: {:?}",
                TransactionError::InsufficientFundsForFee
            )));
            assert!(g.record_if_onchain_failure("test", &t(n, "a"), &r));
        }
        assert_eq!(g.sizes(), (8, 8, 0), "payloads kept, sender never counted");
        assert!(g.refuse_if_blocked(&t(9, "a")).is_ok(), "no cooldown from payer shortfall");
    }

    #[test]
    fn a_rent_failure_on_another_account_still_counts_for_the_sender() {
        // The payer is the fee payer at index 0; a rent-state failure on any other
        // account is not the payer's shortfall. Checked in both confirm shapes.
        let g = on(false, true);
        for (n, wrap) in [(1u8, false), (2, true), (3, false), (4, true)] {
            let e = format!("{:?}", TransactionError::InsufficientFundsForRent { account_index: 1 });
            let e = if wrap { format!("UiTransactionError({e})") } else { e };
            let r: crate::error::Result<()> = Err(single_send(format!("confirm 5xyz: {e}")));
            assert!(g.record_if_onchain_failure("test", &t(n, "a"), &r));
        }
        assert!(matches!(
            g.refuse_if_blocked(&t(9, "a")).err().map(|e| ErrorObjectOwned::from(e).code()),
            Some(GUARD_REFUSAL_CODE)
        ));
    }

    #[test]
    fn an_instruction_level_funds_error_still_counts_for_the_sender() {
        // Only the top-level payer shortfall is excluded; a program's own
        // InsufficientFunds instruction error is the sender's.
        let g = on(false, true);
        for n in 1..=3u8 {
            let r: crate::error::Result<()> = Err(single_send(format!(
                "confirm 5xyz: {:?}",
                TransactionError::InstructionError(0, InstructionError::InsufficientFunds)
            )));
            assert!(g.record_if_onchain_failure("test", &t(n, "a"), &r));
        }
        assert!(matches!(
            g.refuse_if_blocked(&t(9, "a")).err().map(|e| ErrorObjectOwned::from(e).code()),
            Some(GUARD_REFUSAL_CODE)
        ));
    }

    #[test]
    fn a_ws_shaped_instruction_level_funds_error_still_counts_for_the_sender() {
        let g = on(false, true);
        for n in 1..=3u8 {
            let r: crate::error::Result<()> = Err(single_send(format!(
                "confirm 5xyz: UiTransactionError({:?})",
                TransactionError::InstructionError(0, InstructionError::InsufficientFunds)
            )));
            assert!(g.record_if_onchain_failure("test", &t(n, "a"), &r));
        }
        assert!(matches!(
            g.refuse_if_blocked(&t(9, "a")).err().map(|e| ErrorObjectOwned::from(e).code()),
            Some(GUARD_REFUSAL_CODE)
        ));
    }

    #[test]
    fn absurd_cooldown_does_not_panic() {
        let g = FailureGuards::new(FailureGuardConfig {
            sender_failure_cooldown: true,
            sender_failure_threshold: 1,
            sender_cooldown: Duration::MAX,
            ..Default::default()
        });
        let base = Instant::now();
        g.record_failure_at(base, &t(1, "a"));
        assert!(matches!(ck(&g, base + s(1), &t(2, "a")), Err(Refusal::SenderCooldown { .. })));
    }

    fn failing_send(ms: u64) -> impl Future<Output = crate::error::Result<()>> + Send + 'static {
        async move {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            Err(single_send(landed_failure()))
        }
    }

    // Paused time: sleeps auto-advance deterministically, so no wall-clock margins.
    #[tokio::test(start_paused = true)]
    async fn guarded_send_records_the_failure_when_the_caller_is_dropped() {
        let g = on(true, true);
        let tgt = t(1, "a");
        let admitted = g.check(&tgt).expect("admitted");
        let outer = {
            let g = g.clone();
            let tgt = tgt.clone();
            tokio::spawn(async move { g.guarded_send("test", tgt, admitted, failing_send(150)).await })
        };
        tokio::time::sleep(Duration::from_millis(30)).await;
        // The client disconnects mid-send: the handler future is dropped.
        outer.abort();
        let _ = outer.await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(g.in_flight_len(), 1, "still in flight until the outcome is known");
        assert!(matches!(g.check(&tgt), Err(Refusal::InFlight)));
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(g.in_flight_len(), 0, "released after the outcome");
        assert!(matches!(g.check(&tgt), Err(Refusal::FailedPayload)), "failure recorded");
    }

    #[tokio::test]
    async fn guarded_send_returns_the_result_and_records_only_onchain_failures() {
        let g = on(true, false);
        let a = t(1, "a");
        let r = g.guarded_send("test", a.clone(), g.check(&a).unwrap(), failing_send(1)).await;
        assert!(r.is_err());
        assert!(matches!(g.check(&a), Err(Refusal::FailedPayload)));

        let b = t(2, "a");
        let r = g
            .guarded_send("test", b.clone(), g.check(&b).unwrap(), async {
                Err::<(), _>(ApiError::RomeEvmError(RomeEvmError::EmulationError("x".into())))
            })
            .await;
        assert!(r.is_err());
        assert!(g.check(&b).is_ok(), "an emulation failure is not recorded");

        let c = t(3, "a");
        let r = g.guarded_send("test", c.clone(), g.check(&c).unwrap(), async { Ok(7u8) }).await;
        assert_eq!(r.unwrap(), 7);
        assert!(g.check(&c).is_ok());
    }

    #[test]
    fn solana_target_binds_the_signing_key() {
        let k1 = Pubkey::new_from_array([1; 32]);
        let k2 = Pubkey::new_from_array([2; 32]);
        let body = [2u8, 0xc0];
        let a = solana_target(&body, &k1);
        assert_eq!(a.key, solana_target(&body, &k1).key, "stable for the same inputs");
        assert_ne!(a.key, solana_target(&body, &k2).key, "same body, other signer: other key");
        assert_eq!(a.tx_hash, solana_target(&body, &k2).tx_hash);
        assert!(a.sender.starts_with("sol:"));
    }
}

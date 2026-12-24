//! Shared slot-batch cursor planning for the enrich workers (E-C1).
//!
//! Every polling worker fetches `WHERE slot_number > cursor ORDER BY slot_number
//! LIMIT n` and used to advance the persisted cursor to the batch's max slot.
//! When the `LIMIT` cut a slot mid-way (guaranteed during catch-up, when every
//! batch is full), the next `slot > cursor` query permanently SKIPPED that
//! boundary slot's remaining rows — silently losing balances / TokenCreated /
//! gate / hook / creator rows.
//!
//! [`plan_batch`] fixes this uniformly WITHOUT a schema change: when a batch is
//! full it defers the top (possibly-cut) slot — process only the slots strictly
//! below it (which are fully present, since rows arrive slot-ordered), and set
//! the cursor to the last fully-included slot so the deferred slot is re-fetched
//! whole next batch. A partial batch means the worker is caught up, so every
//! slot (including the top) is complete and all rows are processed. The one
//! residual case — a single slot that fills an entire batch (≥ `batch_size`
//! rows) — cannot occur on one-block-per-slot Rome chains at any realistic
//! throughput; it is processed and flagged (`giant_slot`) so the caller logs it
//! loudly rather than silently cutting the tail.

/// The decision for one fetched batch: how many leading rows to process now and
/// what cursor to persist. See [`plan_batch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BatchPlan {
    /// Process `rows[0..process_count]`; the rest (the deferred top slot) are
    /// re-fetched next batch.
    pub process_count: usize,
    /// The value to persist as `enrich_cursors.last_processed`.
    pub new_cursor: i64,
    /// True iff the whole batch is a single slot ≥ `batch_size` (impossible on
    /// one-block-per-slot chains). Caller should `warn!` — the tail beyond the
    /// batch is not deferrable, so it would be cut. Never true in practice.
    pub giant_slot: bool,
}

/// Plan one fetched batch. `slots` = the slot number of each row, ascending
/// (the workers' `ORDER BY slot_number` guarantees this). `batch_size` = the
/// fetch LIMIT. Callers MUST guard against an empty batch before calling (all
/// 7 do: `if rows.is_empty() { continue }`). For non-empty input `process_count`
/// is always ≥ 1. See the module docs for the defer-the-top-slot rationale.
pub(crate) fn plan_batch(slots: &[i64], batch_size: usize) -> BatchPlan {
    let n = slots.len();
    if n == 0 {
        // Unreachable (callers guard empty); defensive, never persisted.
        return BatchPlan { process_count: 0, new_cursor: 0, giant_slot: false };
    }
    let top = slots[n - 1]; // ascending ⇒ max slot
    if n < batch_size {
        // Partial batch ⇒ caught up; every slot (incl. top) is complete.
        return BatchPlan { process_count: n, new_cursor: top, giant_slot: false };
    }
    // Full batch: the top slot may have been cut by LIMIT — defer it.
    if slots[0] == top {
        // Entire batch is one slot ≥ batch_size — cannot occur on Rome.
        return BatchPlan { process_count: n, new_cursor: top, giant_slot: true };
    }
    let cut = slots.partition_point(|&s| s < top); // rows with slot < top (≥ 1 here)
    BatchPlan { process_count: cut, new_cursor: slots[cut - 1], giant_slot: false }
}

/// `[features] batch_trace_cursor`: a stored cursor is only trusted up to the slot `via-sync` has
/// copied `evm_tx_sol_tx` to. Unknown sync progress (`None`) trusts nothing (0), which is the
/// walk from the lowest slot the worker did before the switch existed.
pub fn cap_to_synced(cursor: i64, synced: Option<i64>) -> i64 {
    cursor.min(synced.unwrap_or(0)).max(0)
}

/// `[features] batch_trace_cursor`: the slot the candidate query starts above. The stored cursor
/// capped to the synced slot ([`cap_to_synced`]), moved up to just below the RPC node's first
/// available block (`rpc_first`): a leg below it cannot be fetched from this RPC, so asking for
/// it only costs null `getTransaction` calls on every poll. Never above the synced slot, so a
/// leg sync has not written yet is never skipped. `None` (floor unknown, or the call failed) is
/// the capped cursor, as before.
pub fn start_above(stored: i64, synced: Option<i64>, rpc_first: Option<i64>) -> i64 {
    let capped = cap_to_synced(stored, synced);
    match rpc_first {
        Some(f) => capped.max(f - 1).min(synced.unwrap_or(0)),
        None => capped,
    }
}

/// `[features] batch_trace_cursor`: the cursor to store after a poll of the batch_trace worker.
///
/// `slots` are the slots of the fetched legs (ascending), `synced` the sync progress read BEFORE
/// the fetch, `earliest_miss_slot` the lowest slot of a leg this poll could not resolve.
///
/// - Fewer legs than `batch_size` (or none): every untraced leg up to the synced slot was in
///   the batch, so the cursor can go to the synced slot.
/// - A full batch: the top slot may have been cut by `LIMIT`, so the cursor stops before it
///   ([`plan_batch`]) and never passes the synced slot.
/// - A full batch that is one slot (`giant_slot`): the cursor stops below that slot, so its
///   untraced legs beyond the batch are asked for again.
/// - An unresolved leg keeps the cursor below its slot, so it is asked for again.
pub fn trace_cursor_after(
    slots: &[i64],
    batch_size: usize,
    synced: Option<i64>,
    earliest_miss_slot: Option<i64>,
) -> i64 {
    let synced_to = synced.unwrap_or(0);
    let base = if slots.len() < batch_size {
        synced_to
    } else {
        let plan = plan_batch(slots, batch_size);
        // A giant slot is not fully in the batch: hold below it so the anti-join serves the rest.
        let cursor = if plan.giant_slot { plan.new_cursor - 1 } else { plan.new_cursor };
        cursor.min(synced_to)
    };
    match earliest_miss_slot {
        Some(slot) => base.min(slot - 1),
        None => base,
    }
}

#[cfg(test)]
mod tests {
    use super::{cap_to_synced, plan_batch, start_above, trace_cursor_after, BatchPlan};

    #[test]
    fn stored_cursor_is_trusted_only_up_to_the_synced_slot() {
        assert_eq!(cap_to_synced(500, Some(900)), 500);
        assert_eq!(cap_to_synced(500, Some(300)), 300, "sync behind the cursor: walk from sync");
        assert_eq!(cap_to_synced(500, None), 0, "sync progress unknown: no cursor");
        assert_eq!(cap_to_synced(-5, Some(10)), 0);
    }

    #[test]
    fn start_above_without_a_floor_is_the_capped_cursor() {
        assert_eq!(start_above(500, Some(900), None), 500);
        assert_eq!(start_above(500, Some(300), None), 300);
        assert_eq!(start_above(500, None, None), 0);
    }

    #[test]
    fn start_above_jumps_to_just_below_a_floor_above_the_cursor() {
        assert_eq!(start_above(500, Some(900), Some(700)), 699);
        // A floor at or below the cursor changes nothing.
        assert_eq!(start_above(500, Some(900), Some(400)), 500);
        assert_eq!(start_above(500, Some(900), Some(501)), 500);
    }

    #[test]
    fn start_above_never_passes_the_synced_slot() {
        assert_eq!(start_above(500, Some(900), Some(5_000)), 900, "floor above synced: synced");
        assert_eq!(start_above(500, None, Some(700)), 0, "no sync progress: 0");
    }

    #[test]
    fn trace_cursor_goes_to_synced_when_nothing_is_left_above_it() {
        assert_eq!(trace_cursor_after(&[], 8, Some(900), None), 900);
        assert_eq!(trace_cursor_after(&[10, 11, 12], 8, Some(900), None), 900);
    }

    #[test]
    fn trace_cursor_defers_the_top_slot_of_a_full_batch_and_never_passes_synced() {
        // Full batch of 5: slot 11 may have been cut, so the cursor stops at 10.
        assert_eq!(trace_cursor_after(&[10, 10, 11, 11, 11], 5, Some(900), None), 10);
        // The batch reaches past the synced slot (sync is mid-write): stop at synced.
        assert_eq!(trace_cursor_after(&[10, 20, 30], 3, Some(15), None), 15);
        assert_eq!(trace_cursor_after(&[10, 20, 30], 3, Some(900), None), 20);
    }

    #[test]
    fn trace_cursor_holds_below_a_giant_slot_so_its_tail_is_fetched_again() {
        assert_eq!(trace_cursor_after(&[7, 7, 7], 3, Some(900), None), 6);
        assert_eq!(trace_cursor_after(&[7, 7, 7], 3, Some(5), None), 5, "still never passes synced");
        // A miss in it keeps the cursor at or below the same point.
        assert_eq!(trace_cursor_after(&[7, 7, 7], 3, Some(900), Some(7)), 6);
    }

    #[test]
    fn trace_cursor_stays_below_an_unresolved_leg() {
        assert_eq!(trace_cursor_after(&[10, 11, 12], 8, Some(900), Some(11)), 10);
        assert_eq!(trace_cursor_after(&[10, 10, 11, 11, 11], 5, Some(900), Some(10)), 9);
        // A miss above the plan cursor changes nothing.
        assert_eq!(trace_cursor_after(&[10, 10, 11, 11, 11], 5, Some(900), Some(12)), 10);
    }

    #[test]
    fn trace_cursor_without_sync_progress_never_moves() {
        assert_eq!(trace_cursor_after(&[10, 11], 8, None, None), 0);
        assert_eq!(trace_cursor_after(&[10, 10, 11], 3, None, None), 0);
    }

    /// Partial batch (len < batch_size) ⇒ caught up: process everything, cursor
    /// = last (highest) slot.
    #[test]
    fn partial_batch_processes_all() {
        let slots = [10i64, 10, 11, 12];
        assert_eq!(
            plan_batch(&slots, 8),
            BatchPlan { process_count: 4, new_cursor: 12, giant_slot: false }
        );
    }

    /// Full batch whose top slot is (possibly) cut mid-way ⇒ defer the whole top
    /// slot: process only the rows below it, cursor = last fully-included slot,
    /// so `slot > cursor` re-fetches the top slot whole next batch. THIS is the
    /// E-C1 bug case — the old code processed all 5 and set cursor=11, skipping
    /// slot 11's tail forever.
    #[test]
    fn full_batch_defers_cut_top_slot() {
        let slots = [10i64, 10, 11, 11, 11];
        assert_eq!(
            plan_batch(&slots, 5),
            BatchPlan { process_count: 2, new_cursor: 10, giant_slot: false }
        );
    }

    /// Full batch, top slot has a single row: still deferred conservatively
    /// (re-fetched + processed next batch — no loss, no double-process).
    #[test]
    fn full_batch_defers_even_single_row_top() {
        let slots = [10i64, 11, 12];
        assert_eq!(
            plan_batch(&slots, 3),
            BatchPlan { process_count: 2, new_cursor: 11, giant_slot: false }
        );
    }

    /// Full batch that is entirely ONE slot (≥ batch_size) ⇒ giant slot: process
    /// all, advance past it, flag for a loud log. Cannot happen on Rome.
    #[test]
    fn full_batch_single_giant_slot_flagged() {
        let slots = [7i64, 7, 7];
        assert_eq!(
            plan_batch(&slots, 3),
            BatchPlan { process_count: 3, new_cursor: 7, giant_slot: true }
        );
    }
}

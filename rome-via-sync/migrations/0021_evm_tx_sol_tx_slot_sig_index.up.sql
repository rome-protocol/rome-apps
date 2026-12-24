-- no-transaction
-- A plain (non-unique) index on (chain_id, slot_number, sol_signature), built before 0022 drops
-- the unique index of the same columns. The unique index served the reads by slot range
-- (hook_executions, batch_trace, the mirror's own cursor); dropping it alone would leave them
-- scanning the table. CONCURRENTLY: no lock that blocks reads or writes; it cannot run in a
-- transaction, hence the directive above and the single statement of this file.
CREATE INDEX CONCURRENTLY IF NOT EXISTS evm_tx_sol_tx_slot_sig_idx
    ON rome_via.evm_tx_sol_tx (chain_id, slot_number, sol_signature);

-- Hercules can store several EVM txs per Solana signature when its
-- `one_leg_per_evm_tx` setting is on, and this mirror copies them. The unique index of 0008,
-- the equivalent of Hercules' UNIQUE (slot_number, sol_signature), would refuse every row after
-- the first of a signature. The primary key (chain_id, evm_tx_hash, sol_signature) stays and is
-- the upsert's conflict target. Replaced by the plain index of 0021.
DROP INDEX IF EXISTS rome_via.rome_via_evm_tx_sol_tx_slot_sig;

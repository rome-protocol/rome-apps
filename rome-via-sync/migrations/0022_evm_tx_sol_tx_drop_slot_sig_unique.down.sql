-- Fails if two rows share (chain_id, slot_number, sol_signature): delete the extra rows first.
CREATE UNIQUE INDEX IF NOT EXISTS rome_via_evm_tx_sol_tx_slot_sig
    ON rome_via.evm_tx_sol_tx (chain_id, slot_number, sol_signature);

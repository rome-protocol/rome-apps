-- 0251_solgate_balance.down.sql
-- The rolled-back sends return to solgate_transfers, the message rows go, and the key goes back to
-- (chain_id, direction, ref) keeping the earliest slot of each (today's first-insert-wins). Safe to
-- run twice: the first block does nothing once the table and the column are gone.
DO $$
BEGIN
    IF to_regclass('rome_via.solgate_rolled_back') IS NOT NULL THEN
        INSERT INTO rome_via.solgate_transfers
            (chain_id, direction, ref, slot_number, tx_hash, log_index, network_id, origin_network,
             origin_address, rome_token, rome_address, amount, block_ts, solana_wallet, message)
        SELECT chain_id, 'out', ref, slot_number, tx_hash, log_index, network_id, origin_network,
               origin_address, rome_token, rome_address, amount, block_ts, solana_wallet, message
        FROM rome_via.solgate_rolled_back
        ON CONFLICT DO NOTHING;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns
               WHERE table_schema = 'rome_via' AND table_name = 'solgate_transfers'
                 AND column_name = 'message') THEN
        DELETE FROM rome_via.solgate_transfers WHERE message;
    END IF;
END $$;

DELETE FROM rome_via.solgate_transfers a USING rome_via.solgate_transfers b
 WHERE a.chain_id = b.chain_id AND a.direction = b.direction AND a.ref = b.ref
   AND a.slot_number > b.slot_number;

ALTER TABLE rome_via.solgate_transfers
    DROP CONSTRAINT IF EXISTS solgate_transfers_pkey,
    ADD CONSTRAINT solgate_transfers_pkey PRIMARY KEY (chain_id, direction, ref);

ALTER TABLE rome_via.solgate_transfers DROP COLUMN IF EXISTS message;
ALTER TABLE rome_via.solgate_held DROP COLUMN IF EXISTS as_of_slot, DROP COLUMN IF EXISTS as_of_block;
DROP TABLE IF EXISTS rome_via.solgate_rolled_back;

DELETE FROM rome_via.enrich_cursors WHERE worker IN ('solgate_solana', 'solgate_solana_lists');

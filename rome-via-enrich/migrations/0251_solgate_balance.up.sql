-- Solgate: the books balance per asset. Written by the solgate_bridge worker; the new behaviour runs
-- only while [features] solgate_solana is on. With it off the only change is the transfer key.
--
-- solgate_transfers key: (chain_id, direction, ref) becomes (chain_id, direction, ref, slot_number).
-- An operator BackwardLET rolls the bridge's deposit tree back and the next send reuses the deposit
-- count, so two different sends can carry one `ref`; the slot tells them apart. A log stored twice in
-- one slot (a claim and its Rome system-tx copy) is still one row.
--
-- solgate_transfers.message: the row is a bridge message that carried ETH (a claimMessage with a
-- value, or a message leaf with a value), stored as an ETH transfer of origin (0, zero address).
--
-- solgate_rolled_back: sends a BackwardLET removed from the bridge's tree (deposit count in
-- [new, prev) logged before the rollback). They leave solgate_transfers, so no count, list or amount
-- shows them; the balance still counts them as outflows (their tokens stay burned or locked).
--   rolled_back_slot, rolled_back_tx   the BackwardLET that removed the send
--
-- solgate_held.as_of_slot, as_of_block: the tail cursor's slot and the block every form of the run
-- was read at, so the API compares held with the transfers up to that slot and no later one.
--
-- The replay: the two marker rows are deleted, so prepare_solana replays the tail on every chain
-- where the switch is on (the key, the message rows and the rolled-back moves are all built by the
-- replay). rome_token and solana_wallet of the stored rows are cleared on those chains: the old
-- conflict rule copied a later send's token and wallet onto the earlier one that shared its count,
-- and a COALESCE fill would keep them; the replay fills both again. Chains with the switch off have
-- no marker, so nothing replays and their rows stay as they are.
ALTER TABLE rome_via.solgate_transfers
    DROP CONSTRAINT solgate_transfers_pkey,
    ADD CONSTRAINT solgate_transfers_pkey PRIMARY KEY (chain_id, direction, ref, slot_number);

ALTER TABLE rome_via.solgate_transfers ADD COLUMN IF NOT EXISTS message BOOLEAN NOT NULL DEFAULT false;

CREATE TABLE IF NOT EXISTS rome_via.solgate_rolled_back (
    chain_id         BIGINT      NOT NULL,
    ref              NUMERIC     NOT NULL,
    slot_number      BIGINT      NOT NULL,
    tx_hash          VARCHAR(66) NOT NULL,
    log_index        INTEGER     NOT NULL,
    network_id       BIGINT      NOT NULL,
    origin_network   BIGINT      NOT NULL,
    origin_address   VARCHAR(42) NOT NULL,
    rome_token       VARCHAR(42),
    rome_address     VARCHAR(42),
    amount           NUMERIC     NOT NULL,
    block_ts         BIGINT,
    solana_wallet    VARCHAR(64),
    message          BOOLEAN     NOT NULL DEFAULT false,
    rolled_back_slot BIGINT      NOT NULL,
    rolled_back_tx   VARCHAR(66) NOT NULL,
    PRIMARY KEY (chain_id, ref, slot_number)
);

ALTER TABLE rome_via.solgate_held
    ADD COLUMN IF NOT EXISTS as_of_slot BIGINT,
    ADD COLUMN IF NOT EXISTS as_of_block BIGINT;

UPDATE rome_via.solgate_transfers st SET (rome_token, solana_wallet) = (NULL, NULL)
 WHERE EXISTS (SELECT 1 FROM rome_via.enrich_cursors c
                WHERE c.chain_id = st.chain_id AND c.worker = 'solgate_solana');

DELETE FROM rome_via.enrich_cursors WHERE worker IN ('solgate_solana', 'solgate_solana_lists');

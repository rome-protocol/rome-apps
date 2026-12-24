-- Solgate: the Solana side of the bridge and the Solana mint <-> ERC-20 pairs. Written by the
-- solgate_bridge worker only while [features] solgate_solana is on (it needs solgate_stats); with the
-- switch off the new column stays NULL, the new table stays empty and nothing reads them.
--
-- solgate_transfers.solana_wallet: the base58 pubkey of the Solana wallet when the transfer's Rome
-- side is one (the tx's solana_signer, or a claim recipient that has signed on Rome); NULL otherwise.
--
-- solgate_mints: one row per asset the factory or the Asset Book added, keyed by the emitter so each
-- book's records stay apart.
--   token           the ERC-20 on Rome (SetUp.wrapper or MintRecorded.wrapper)
--   born            'evm' (made by the SPL Adapter Factory) | 'solana' (recorded by the Asset Book)
--   mint            the Solana mint, base58 (NULL until known for an EVM-born row)
--   origin_network, origin_address, adapter   EVM-born only
--   added_*         the event that added it: name, emitter, slot, tx, unix block time
--   live, live_read_at   the last read of the current book: can the asset move today (NULL: not read)
--
-- The solgate_bridge cursor is not touched here: the replay is tied to the switch (an enrich_cursors
-- row with worker = 'solgate_solana' marks it, and a companion row 'solgate_solana_lists' holds the
-- fingerprint of the factory and book lists it was written for, so a changed list replays too; the
-- worker clears both when it starts with the switch off, and the down file clears them too, so the
-- next switch-on replays).
ALTER TABLE rome_via.solgate_transfers ADD COLUMN IF NOT EXISTS solana_wallet VARCHAR(64);

CREATE TABLE IF NOT EXISTS rome_via.solgate_mints (
    chain_id        BIGINT      NOT NULL,
    added_by        VARCHAR(42) NOT NULL,
    token           VARCHAR(42) NOT NULL,
    born            TEXT        NOT NULL CHECK (born IN ('evm', 'solana')),
    mint            TEXT,
    origin_network  BIGINT,
    origin_address  VARCHAR(42),
    adapter         VARCHAR(42),
    added_event     TEXT        NOT NULL,
    added_slot      BIGINT      NOT NULL,
    added_tx        VARCHAR(66) NOT NULL,
    added_ts        BIGINT,
    live            BOOLEAN,
    live_read_at    TIMESTAMPTZ,
    PRIMARY KEY (chain_id, added_by, token)
);

CREATE INDEX IF NOT EXISTS ix_solgate_mints_slot
    ON rome_via.solgate_mints (chain_id, added_slot DESC);

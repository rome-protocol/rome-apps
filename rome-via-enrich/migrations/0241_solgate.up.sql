-- Solgate bridge stats, from the bridge's own logs. Written by the solgate_bridge worker, only while
-- [features] solgate_stats is on and a [solgate] bridge is configured; with the switch off the tables
-- stay empty and nothing reads them.
--
-- solgate_transfers: one row per bridge transfer.
--   direction       'out' (BridgeEvent, leafType 0) or 'in' (ClaimEvent)
--   ref             out: the bridge's depositCount. in: the claim's globalIndex. Unique per direction,
--                   so the PK also absorbs a log that is stored twice.
--   network_id      the other side: destinationNetwork for out, the source network for in
--                   (decoded from globalIndex)
--   origin_network, origin_address  the token's origin, as the event carries it
--   rome_token      the token on this chain, when it is known (NULL: not mapped)
--   rome_address    the Rome-side user. out = the tx sender, NULL when the sender is a configured
--                   relayer (a relayer is never counted as the user); in = the claim recipient
--   amount          raw integer amount
--   block_ts        unix seconds of the block
--
-- solgate_tokens holds the Rome token for each origin token (NewWrappedToken, SetSovereignTokenAddress, the
-- Rome-origin tokens and the configured WETH as they first appear in a transfer).
--   kind            'rome' | 'wrapped' | 'sovereign'
--
-- solgate_held: what the bridge holds per Rome token, read through the proxy every
-- solgate_held_poll_secs.
--   held_kind       'held' (balanceOf bridge) | 'wrapped_supply' (totalSupply)
--
-- The tables are new and empty, so the index is a plain CREATE INDEX: it cannot block a reader or a
-- writer (the CONCURRENTLY pattern of 0239 is for indexes on tables that already hold rows).
CREATE TABLE IF NOT EXISTS rome_via.solgate_transfers (
    chain_id        BIGINT      NOT NULL,
    direction       TEXT        NOT NULL CHECK (direction IN ('out', 'in')),
    ref             NUMERIC     NOT NULL,
    slot_number     BIGINT      NOT NULL,
    tx_hash         VARCHAR(66) NOT NULL,
    log_index       INTEGER     NOT NULL,
    network_id      BIGINT      NOT NULL,
    origin_network  BIGINT      NOT NULL,
    origin_address  VARCHAR(42) NOT NULL,
    rome_token      VARCHAR(42),
    rome_address    VARCHAR(42),
    amount          NUMERIC     NOT NULL,
    block_ts        BIGINT,
    PRIMARY KEY (chain_id, direction, ref)
);

CREATE INDEX IF NOT EXISTS ix_solgate_transfers_slot
    ON rome_via.solgate_transfers (chain_id, slot_number DESC);

CREATE TABLE IF NOT EXISTS rome_via.solgate_tokens (
    chain_id        BIGINT      NOT NULL,
    origin_network  BIGINT      NOT NULL,
    origin_address  VARCHAR(42) NOT NULL,
    rome_token      VARCHAR(42) NOT NULL,
    kind            TEXT        NOT NULL,
    not_mintable    BOOLEAN     NOT NULL DEFAULT false,
    PRIMARY KEY (chain_id, origin_network, origin_address)
);

CREATE TABLE IF NOT EXISTS rome_via.solgate_held (
    chain_id        BIGINT      NOT NULL,
    rome_token      VARCHAR(42) NOT NULL,
    held_raw        NUMERIC     NOT NULL,
    held_kind       TEXT        NOT NULL,
    read_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chain_id, rome_token)
);

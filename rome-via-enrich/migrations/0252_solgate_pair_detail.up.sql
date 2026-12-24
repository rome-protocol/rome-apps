-- Solgate pair detail. Written by the solgate_pair_detail worker only while
-- [features] solgate_pair_detail is on; with the switch off the tables stay empty and nothing reads
-- them.
--
-- solgate_pair_detail: the figures and controls of one token page, each figure with its own time.
--   kind 'open': origin_network, origin_address are the pair's origin key.
--   kind 'issuer': origin_network is this chain's network id, origin_address the controller.
-- `mint` names the row's mint only for a Solana-issuer token (one controller can hold several).
CREATE TABLE IF NOT EXISTS rome_via.solgate_pair_detail (
    chain_id        BIGINT      NOT NULL,
    kind            TEXT        NOT NULL CHECK (kind IN ('open', 'issuer')),
    origin_network  BIGINT      NOT NULL,
    origin_address  VARCHAR(42) NOT NULL,
    mint            TEXT        NOT NULL DEFAULT '',
    facts           JSONB       NOT NULL,
    read_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chain_id, kind, origin_network, origin_address, mint)
);

-- The contracts that send or receive bridge messages. `mint` is set for the issuer-path ones, whose
-- contract holds the mint's authority (born 'evm') or a token account of it, an escrow ('solana').
-- One row per contract and mint; `checked_at` is the last check.
CREATE TABLE IF NOT EXISTS rome_via.solgate_issuer_tokens (
    chain_id             BIGINT      NOT NULL,
    controller           VARCHAR(42) NOT NULL,
    mint                 TEXT,
    born                 TEXT        NOT NULL DEFAULT 'evm' CHECK (born IN ('evm', 'solana')),
    symbol               TEXT,
    name                 TEXT,
    counterpart_network  BIGINT      NOT NULL,
    counterpart_address  VARCHAR(42) NOT NULL,
    first_slot           BIGINT      NOT NULL,
    first_tx             VARCHAR(66) NOT NULL,
    first_ts             BIGINT,
    checked_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_rv_solgate_issuer_tokens
    ON rome_via.solgate_issuer_tokens (chain_id, controller, (COALESCE(mint, '')));

-- What the worker's log tail keeps, first occurrence of each.
--   'message'  subject = the Rome contract, network_id/address = the other end, value = the tx
--   'begun'    subject = the factory, network_id/address = the origin token, value = the caller
--   'mint_set' subject = the emitter, value = the mint
--   'escrow_set' subject = the emitter, value = the mint, escrow = its token account
CREATE TABLE IF NOT EXISTS rome_via.solgate_pair_events (
    chain_id     BIGINT      NOT NULL,
    kind         TEXT        NOT NULL CHECK (kind IN ('message', 'begun', 'mint_set', 'escrow_set')),
    subject      VARCHAR(42) NOT NULL,
    network_id   BIGINT      NOT NULL,
    address      VARCHAR(42) NOT NULL,
    value        TEXT        NOT NULL,
    escrow       TEXT,
    slot_number  BIGINT      NOT NULL,
    tx_hash      VARCHAR(66) NOT NULL,
    block_ts     BIGINT,
    PRIMARY KEY (chain_id, kind, subject, network_id, address, value)
);

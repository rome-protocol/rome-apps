-- 0247_address_txs.up.sql
--
-- GET /addresses/:a/txs used to collect EVERY tx hash of the address (from, to, fee recipient) and
-- sort them by block position before the LIMIT, so a page cost the address's tx count (a 3.47M-tx
-- router took ~45 s a page). The position (slot_number, tx_idx) lives in eth_block_txs and evm_tx
-- has no slot column, so no index on the existing tables can serve the order. These two tables
-- hold it next to the address, bounded:
--
--   address_txs        one row per (address, tx): every tx from the start slot S0 on (all three
--                      roles of the feed query), plus, per address, its newest N txs before S0
--   address_txs_cover  per address, from which position down address_txs is complete
--
-- Written ONLY by the address_txs workers of rome-via-enrich, and only while
-- `[features] address_txs_index` is on; read ONLY by the API while `[features]
-- address_txs_bounded` is on. With both off the tables stay empty and nothing touches them. Both
-- are created empty (no backfill, no index build in the boot path).
--
--   address         from_addr, to_addr or the fee recipient (gas_report.gas_recipient, lowercased)
--                   of the tx; one row per address and tx even when an address holds two roles
--   slot_block_idx  the block of the slot the tx sits in (the feed joins the block by it)
--
--   complete        true: the whole history of the address is in address_txs (it had at most N txs
--                   before S0); from_slot/from_tx_idx are NULL
--                   false: complete from (from_slot, from_tx_idx), the position of its N-th newest
--                   tx before S0, upward; older txs are not in the table
--   An address without a row here is not filled yet: its pages use the original query.
CREATE TABLE IF NOT EXISTS rome_via.address_txs (
    chain_id       BIGINT      NOT NULL,
    address        VARCHAR(42) NOT NULL,
    slot_number    BIGINT      NOT NULL,
    tx_idx         INTEGER     NOT NULL,
    tx_hash        VARCHAR(66) NOT NULL,
    slot_block_idx INTEGER     NOT NULL,
    PRIMARY KEY (chain_id, address, slot_number, tx_idx, tx_hash)
);

CREATE TABLE IF NOT EXISTS rome_via.address_txs_cover (
    chain_id     BIGINT      NOT NULL,
    address      VARCHAR(42) NOT NULL,
    complete     BOOLEAN     NOT NULL,
    from_slot    BIGINT,
    from_tx_idx  INTEGER,
    filled_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chain_id, address),
    CHECK (complete = (from_slot IS NULL AND from_tx_idx IS NULL))
);

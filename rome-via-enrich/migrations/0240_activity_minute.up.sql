-- Per-minute activity rollup: one row per (chain, UTC minute) with the tx and block counts of the
-- blocks stamped in that minute. Backs the activity stats (24 h counts, tx/s now, peak, 30-bar
-- sparkline) as a PK range read of at most 1,440 rows, instead of a windowed JOIN over eth_block,
-- eth_block_txs and evm_tx on every request.
--
-- Maintained by the throughput_record worker, only while [features] activity_rollup is on: it adds
-- the minute buckets of the blocks it folds in the same transaction as its cursor advance, and
-- rebuilds the last 24 h from eth_block when the table has not kept up (never filled, or the switch
-- was off for a while). With the switch off the table stays empty and nothing reads it.
--
--   txs        every tx of the blocks in the minute (oracle keeper included)
--   app_txs    the same without the oracle selectors
--   evm_blocks blocks that carry at least one tx
--   blocks     every block row (empty slots are not rows)
--
-- minute_ts is the unix time of the start of the minute (block timestamp rounded down to 60 s).
CREATE TABLE IF NOT EXISTS rome_via.activity_minute (
    chain_id   BIGINT NOT NULL,
    minute_ts  BIGINT NOT NULL,
    txs        BIGINT NOT NULL DEFAULT 0,
    app_txs    BIGINT NOT NULL DEFAULT 0,
    evm_blocks BIGINT NOT NULL DEFAULT 0,
    blocks     BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (chain_id, minute_ts)
);

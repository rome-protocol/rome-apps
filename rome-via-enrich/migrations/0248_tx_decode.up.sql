-- Event and input decoding for the tx page (rome-via-enrich `event_abi_sync` and `event_decoder`,
-- rome-via-api `tx_decoded_logs` and `tx_decoded_input`). With the switches off the new column and
-- tables stay empty and nothing reads them.
--
--   contract_verification.abi_items          the verified ABI's events and functions as standard
--                                            JSON ABI items (functions without outputs), each with
--                                            the extra keys `topic0` / `selector` and `signature`
--   contract_verification.abi_items_match_id the match_id the items were read at (like
--                                            detail_match_id); differs while they are missing or stale
--   event_signatures                         topic0 -> signature per chain. `source` is `abi` (this
--                                            chain's verified ABIs; `abi_item` holds the ABI item when
--                                            every verified ABI agrees on the indexed layout),
--                                            `4byte` or `openchain`. A raw placeholder
--                                            (`signature = topic0`, source `4byte`) is a lookup that
--                                            found nothing; it is asked again after 30 days.
--   event_topic_queue                        topic0s of transaction pages that were opened and had
--                                            no event signature; the `event_decoder` worker takes them
--
-- The ALTER adds a column with a constant default (no table rewrite); the tables are new. The lock
-- timeout keeps the boot from waiting on a lock.
SET LOCAL lock_timeout = '5s';

ALTER TABLE rome_via.contract_verification
    ADD COLUMN IF NOT EXISTS abi_items          JSONB  NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS abi_items_match_id BIGINT;

CREATE TABLE IF NOT EXISTS rome_via.event_signatures (
    chain_id  BIGINT      NOT NULL,
    topic0    TEXT        NOT NULL,
    signature TEXT        NOT NULL,
    source    TEXT        NOT NULL,
    abi_item  JSONB,
    added_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chain_id, topic0)
);

CREATE TABLE IF NOT EXISTS rome_via.event_topic_queue (
    chain_id  BIGINT      NOT NULL,
    topic0    TEXT        NOT NULL,
    queued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chain_id, topic0)
);

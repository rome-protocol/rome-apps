-- Selector-wide function names for the tx page input (rome-via-enrich `event_abi_sync` fills it,
-- rome-via-api `tx_decoded_input` reads one row by primary key). One row per selector of the
-- chain's verified functions, kept only when every verified ABI that has the selector agrees on the
-- signature; `abi_item` is the most common naming of its parameters. Empty while the switch is off.
SET LOCAL lock_timeout = '5s';

-- `event_signatures.abi_layouts`: when the verified ABIs of an event differ by layout (ERC-20 and
-- ERC-721 `Transfer`), one item per layout; NULL otherwise. `abi_item` stays as it was.
ALTER TABLE rome_via.event_signatures ADD COLUMN IF NOT EXISTS abi_layouts JSONB;

CREATE TABLE IF NOT EXISTS rome_via.function_signatures (
    chain_id  BIGINT      NOT NULL,
    selector  TEXT        NOT NULL,
    signature TEXT        NOT NULL,
    abi_item  JSONB       NOT NULL,
    added_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chain_id, selector)
);

-- Function items stored before this change have nameless tuple components: have them read again.
-- Without `event_abi_sync` the pass never looks at `abi_items_match_id`, so this does nothing then.
UPDATE rome_via.contract_verification SET abi_items_match_id = NULL WHERE abi_items <> '[]'::jsonb;

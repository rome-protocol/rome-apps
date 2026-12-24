-- Solgate: every Rome form of an origin token, and the current token's own facts.
--
-- A re-point (SetSovereignTokenAddress, SetSovereignWETHAddress, NewWrappedToken) gives an origin
-- token a new Rome form; the old forms keep their supply. solgate_tokens keeps the current form per
-- origin; solgate_token_forms keeps every form the bridge ever mapped.
--   removed_slot  set by RemoveLegacySovereignTokenAddress; a removed form is no longer read
--   adapter       NULL until probed; true when scale() answers (a Solgate SplAdapter), false when the
--                 form is a plain token read by totalSupply()
--   scale         the adapter's scale(), cached
-- solgate_tokens gets the set_slot of the event that set the current form (latest block wins in any
-- replay order) and the current token's symbol, decimals and wrapper() (the Rome ERC-20 of an adapter).
--
-- Only these small tables change. The solgate_bridge cursor is cleared once, so the tail re-reads from
-- the start block and rebuilds the forms; every write there is an upsert.
ALTER TABLE rome_via.solgate_tokens ADD COLUMN IF NOT EXISTS set_slot BIGINT;
ALTER TABLE rome_via.solgate_tokens ADD COLUMN IF NOT EXISTS symbol TEXT;
ALTER TABLE rome_via.solgate_tokens ADD COLUMN IF NOT EXISTS decimals INTEGER;
ALTER TABLE rome_via.solgate_tokens ADD COLUMN IF NOT EXISTS wrapper VARCHAR(42);

CREATE TABLE IF NOT EXISTS rome_via.solgate_token_forms (
    chain_id        BIGINT      NOT NULL,
    rome_token      VARCHAR(42) NOT NULL,
    origin_network  BIGINT      NOT NULL,
    origin_address  VARCHAR(42) NOT NULL,
    kind            TEXT        NOT NULL,
    not_mintable    BOOLEAN     NOT NULL DEFAULT false,
    first_slot      BIGINT      NOT NULL,
    removed_slot    BIGINT,
    adapter         BOOLEAN,
    scale           NUMERIC,
    PRIMARY KEY (chain_id, rome_token)
);

CREATE INDEX IF NOT EXISTS ix_solgate_token_forms_origin
    ON rome_via.solgate_token_forms (chain_id, origin_network, origin_address);

DELETE FROM rome_via.enrich_cursors WHERE worker = 'solgate_bridge';

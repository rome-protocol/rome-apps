-- 0237_cpi_detail.up.sql
-- CPI detail (what happened inside a Rome tx's Solana CPI): the inner-call tree and
-- the token movements of the settling Solana tx, built by the cross_chain worker
-- from the getTransaction response it already fetches. One nullable JSONB column,
-- written only when the `cpi_detail_enabled` feature switch is on, and only for
-- txs that have a CPI target; NULL everywhere else (no backfill).
-- 0235 is a retired number with a tombstone row in the shared DB, 0236 is taken.
ALTER TABLE rome_via.cross_chain_correlations
    ADD COLUMN IF NOT EXISTS cpi_detail JSONB;

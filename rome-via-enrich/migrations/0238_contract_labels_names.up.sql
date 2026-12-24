-- 0238_contract_labels_names.up.sql
-- Naming for contracts a registry or an explorer cannot name by itself. Three nullable
-- columns, each written only when its feature switch is on, NULL everywhere else (no backfill):
--   app_name          the name of the Arena app that linked this contract with a deployer
--                     signature (worker arena_apps, [features] arena_app_names).
--   proxy_impl        the implementation address an EIP-1967 proxy points at
--                     (worker proxy_names, [features] proxy_name_resolution).
--   proxy_checked_at  when the proxy worker last read this contract; it re-reads after the
--                     same wait as verified_labels (24 h).
-- 0235 is a retired number with a tombstone row in the shared DB, 0236 and 0237 are taken.
ALTER TABLE rome_via.contract_labels ADD COLUMN IF NOT EXISTS app_name TEXT;
ALTER TABLE rome_via.contract_labels ADD COLUMN IF NOT EXISTS proxy_impl VARCHAR(42);
ALTER TABLE rome_via.contract_labels ADD COLUMN IF NOT EXISTS proxy_checked_at TIMESTAMPTZ;

-- Backs the proxy worker's candidate poll, ordered by staleness (never-read rows first).
CREATE INDEX IF NOT EXISTS ix_contract_labels_proxy_candidates
    ON rome_via.contract_labels (chain_id, proxy_checked_at)
    WHERE has_code = true AND provenance <> 'registry';

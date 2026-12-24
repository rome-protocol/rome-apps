DROP INDEX IF EXISTS rome_via.ix_contract_labels_proxy_candidates;
ALTER TABLE rome_via.contract_labels DROP COLUMN IF EXISTS proxy_checked_at;
ALTER TABLE rome_via.contract_labels DROP COLUMN IF EXISTS proxy_impl;
ALTER TABLE rome_via.contract_labels DROP COLUMN IF EXISTS app_name;

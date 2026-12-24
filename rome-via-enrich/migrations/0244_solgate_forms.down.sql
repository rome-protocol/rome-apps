-- 0244_solgate_forms.down.sql
DROP INDEX IF EXISTS rome_via.ix_solgate_token_forms_origin;
DROP TABLE IF EXISTS rome_via.solgate_token_forms;
ALTER TABLE rome_via.solgate_tokens DROP COLUMN IF EXISTS wrapper;
ALTER TABLE rome_via.solgate_tokens DROP COLUMN IF EXISTS decimals;
ALTER TABLE rome_via.solgate_tokens DROP COLUMN IF EXISTS symbol;
ALTER TABLE rome_via.solgate_tokens DROP COLUMN IF EXISTS set_slot;
DELETE FROM rome_via.enrich_cursors WHERE worker = 'solgate_bridge';

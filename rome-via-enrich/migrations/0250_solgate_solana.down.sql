-- 0250_solgate_solana.down.sql
DROP INDEX IF EXISTS rome_via.ix_solgate_mints_slot;
DROP TABLE IF EXISTS rome_via.solgate_mints;
ALTER TABLE rome_via.solgate_transfers DROP COLUMN IF EXISTS solana_wallet;
DELETE FROM rome_via.enrich_cursors WHERE worker IN ('solgate_solana', 'solgate_solana_lists');

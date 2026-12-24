-- 0241_solgate.down.sql
DROP TABLE IF EXISTS rome_via.solgate_held;
DROP TABLE IF EXISTS rome_via.solgate_tokens;
DROP INDEX IF EXISTS rome_via.ix_solgate_transfers_slot;
DROP TABLE IF EXISTS rome_via.solgate_transfers;
DELETE FROM rome_via.enrich_cursors WHERE worker = 'solgate_bridge';

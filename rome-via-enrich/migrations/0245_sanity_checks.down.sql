-- 0245_sanity_checks.down.sql
DROP TABLE IF EXISTS rome_via.sanity_checks;
DELETE FROM rome_via.enrich_cursors WHERE worker = 'sanity_hash_multi_slot';

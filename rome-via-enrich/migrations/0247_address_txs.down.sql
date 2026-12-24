-- 0247_address_txs.down.sql
DROP TABLE IF EXISTS rome_via.address_txs_cover;
DROP TABLE IF EXISTS rome_via.address_txs;
DELETE FROM rome_via.enrich_cursors WHERE worker IN ('address_txs', 'address_txs_start');

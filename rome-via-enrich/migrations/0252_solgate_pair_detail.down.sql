DROP TABLE IF EXISTS rome_via.solgate_pair_events;
DROP TABLE IF EXISTS rome_via.solgate_issuer_tokens;
DROP TABLE IF EXISTS rome_via.solgate_pair_detail;
DELETE FROM rome_via.enrich_cursors WHERE worker IN ('solgate_pair_detail', 'solgate_pair_detail_lists');

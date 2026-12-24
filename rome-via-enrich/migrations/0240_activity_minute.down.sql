-- 0240_activity_minute.down.sql
DROP TABLE IF EXISTS rome_via.activity_minute;
DELETE FROM rome_via.enrich_cursors WHERE worker = 'activity_minute';

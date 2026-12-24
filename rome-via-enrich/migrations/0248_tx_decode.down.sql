DROP TABLE IF EXISTS rome_via.event_topic_queue;
DROP TABLE IF EXISTS rome_via.event_signatures;
ALTER TABLE rome_via.contract_verification
    DROP COLUMN IF EXISTS abi_items_match_id,
    DROP COLUMN IF EXISTS abi_items;

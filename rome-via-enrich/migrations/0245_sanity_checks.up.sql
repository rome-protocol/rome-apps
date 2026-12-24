-- Result of the sanity worker's checks, one row per (chain, check). Written by the `sanity` worker of
-- rome-via-enrich only while [features] sanity_checks is on, read by rome-via-api GET /api/v1/stats/sanity.
-- With the switch off the table stays empty and nothing reads it.
--
--   check_name   hash_multi_slot | signer_vs_from | nonce_drift | hercules_counts
--   severity     critical | warning
--   status       ok | pending (first breach, waiting for its confirmation) | violation | error | skipped
--   violations   confirmed violations now (hash_multi_slot and signer_vs_from keep theirs until cleared)
--   streak       runs in a row the check breached (nonce_drift, hercules_counts) / suspects waiting (signer_vs_from)
--   last_run     last run that produced a verdict; an `error` run leaves it alone, so a failing check goes stale
--   sample_json  what the API shows: the violating items, capped
--   state_json   the worker's own memory between runs (suspects, pending window, stored violations)
--
-- The table is new: no DDL touches a hot table, and the lock timeout keeps the boot from waiting on a lock.
SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS rome_via.sanity_checks (
    chain_id    BIGINT      NOT NULL,
    check_name  TEXT        NOT NULL,
    severity    TEXT        NOT NULL,
    status      TEXT        NOT NULL,
    last_run    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_ok     TIMESTAMPTZ,
    violations  INTEGER     NOT NULL DEFAULT 0,
    streak      INTEGER     NOT NULL DEFAULT 0,
    message     TEXT,
    sample_json JSONB       NOT NULL DEFAULT '{}'::jsonb,
    state_json  JSONB       NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (chain_id, check_name)
);

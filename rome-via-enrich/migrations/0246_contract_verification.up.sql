-- The chain's verified contracts, copied from its own Sourcify by the `contract_verification` worker
-- of rome-via-enrich, only while [features] contract_verification is on. With the switch off the
-- table stays empty and nothing reads it.
--
--   address          lowercase (Sourcify returns checksummed)
--   match_kind       exact_match | match (the list's `match`; never null here, unverified rows are not stored)
--   creation_match   Sourcify's creationMatch (null on Rome)
--   runtime_match    Sourcify's runtimeMatch
--   match_id         Sourcify's matchId (global across chains, gaps are normal)
--   name             compilation name, null until the detail pass has read it
--   compiler         compilation.compiler (solc)
--   compiler_version compilation.compilerVersion as Sourcify gives it, e.g. 0.8.20+commit.a1b79de6
--   functions        the verified ABI's functions: [{"selector":"0x...","signature":"name(type,..)"}]
--   detail_match_id  the match_id the name/compiler/functions were read at; differs from match_id
--                    while the detail is missing or stale
--   updated_at       last time the row changed
--
-- The table is new: no DDL touches a hot table, and the lock timeout keeps the boot from waiting on a lock.
SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS rome_via.contract_verification (
    chain_id         BIGINT      NOT NULL,
    address          TEXT        NOT NULL,
    match_kind       TEXT        NOT NULL,
    creation_match   TEXT,
    runtime_match    TEXT,
    match_id         BIGINT      NOT NULL,
    verified_at      TIMESTAMPTZ,
    name             TEXT,
    compiler         TEXT,
    compiler_version TEXT,
    functions        JSONB       NOT NULL DEFAULT '[]'::jsonb,
    detail_match_id  BIGINT,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chain_id, address)
);

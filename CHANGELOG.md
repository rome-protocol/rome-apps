# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## [Unreleased]

### Changed
- **run-a-chain kit**: `solana.confirm.mode` is `poll`, no longer `ws`. A node's `logsSubscribe`
  can also report transactions that were only simulated (reported on Agave 4.5), so a
  notification does not prove that a send landed. No new image. A running chain: set `mode: poll`
  in `templates/proxy-config.yml`, then
  [change a setting](docs/run-a-chain/10-running-it.md#change-a-setting).

## [0.9.1]

Built with `rome-sdk` v0.9.1, `mollusk` v0.9.0 and `rome-evm` at `5ae501d`. The new proxy
settings are off unless set.

### Added
- **proxy**: four settings. `logs_by_block_hash`: `eth_getLogs` by block hash.
  `ethereum_storage.fill_block_fields`: `logsBloom` and non-empty roots on blocks and receipts,
  computed on read. `shutdown_drain_ms`: on SIGTERM or SIGINT finish the requests and sends in
  progress, then exit `0`. `transport_errors_as_internal`: a Solana node that gives no answer is
  `-32603` with no `data`. See `proxy/docs/PROXY.md` §9.8.
- **run-a-chain kit**: the four settings are on, and the proxy has a stop time of 45 seconds
  (`stop_grace_period`). Both need the v0.9.1 image. `smoke.sh --read-only` checks `eth_getLogs`
  by block hash, the full run also reads its own event by block hash, and `preflight.sh`
  compares the gas mint decimals in the rendered Hercules config with the mint. **Upgrading from
  v0.9.0:** the guide in your clone does not have these steps yet. Before you start, read page 10,
  [Upgrades](docs/run-a-chain/10-running-it.md#upgrades), of this release.

## [0.9.0]

Proxy, Hercules and the Rome Via services brought level with the current Rome deployments.
Built with `rome-sdk` v0.9.0, `mollusk` v0.9.0 and `rome-evm` at `5ae501d`. Every new setting is
off or unset by default.

### Added
- **proxy**: query limits for logs (`get_logs_max_block_range_with_address`,
  `get_logs_max_concurrent`) and `strict_filters`; `finalized_safe_tags`;
  `send_waits_for_receipt_ms`; error and panic-payload redaction (`redact_upstream_errors`,
  `redact_keeps_revert_data`, `redact_panic_payloads`).
- **proxy**: failed-on-chain guards (`refuse_failed_payload_resubmit`,
  `sender_failure_cooldown`) and `refuse_historical_state`.
- **proxy**: `opts.preInstructions` for `rome_emulateCallAccounts` and
  `rome_composeExternalDepositV1`, with limit profiles (`emulate_pre_instructions`).
- **proxy**: gas-price sources `atlas_book`, `rome_dex_pool` and `fixed`, with `fallback` chains;
  Solana RPC failover; `solana.single_account_reads_via_multiple`; `measure_unlimited_log`;
  batching `account_read_retries` and a packer lane that survives a panic.
- **proxy**: sender-bound EVM tx ids for Solana-wallet transactions
  (`solana_v1_sender_bound_id`); the compose methods return `evmTxHash`.
- **hercules**: the indexer settings of `rome-sdk` v0.9.0 (per-instruction results, CPI'd Rome
  calls, log checks, one signature row per EVM transaction, finalization and head-slot options).
- **rome-via**: Solgate bridge statistics, token-pair and issuer pages; verified contracts,
  decoded logs and input, balance changes; activity stats, EVM block list, apps tabs; contract,
  address and search list options; data-correctness checks; background index builds. Each
  feature has its own switch ([`docs/VIA_SETTINGS.md`](docs/VIA_SETTINGS.md)).
- **rome-via-sync**: migrations `0021` and `0022`, needed before Hercules
  `one_leg_per_evm_tx`; with it, turn on `scope_shared_sol_tx` in `rome-via-enrich`.
- A guide to running your own Rome chain ([`docs/run-a-chain`](docs/run-a-chain/README.md)) and
  its Docker Compose starter kit ([`examples/run-a-chain`](examples/run-a-chain/README.md)):
  config templates, a preflight check (with `--mint` to check a gas mint before registration)
  and a smoke test.
- **CI**: a workflow that runs clippy, the testnet and mainnet builds and the tests (with
  PostgreSQL and Redis) against the sibling revisions named in `docker/sibling-refs.conf`.
- **Container image**: built from the public sources and published for each release tag as
  `ghcr.io/rome-protocol/rome-apps:<version>-testnet` and `<version>-mainnet`, with build
  provenance; the Solana CLI in it comes from Anza's release, checked against its SHA-256.
  `cli/docker-compose.yml` has no default image any more: set `ROME_APPS_IMAGE`.
- Issue templates for bug reports and feature requests.
- `VERSION` files for the proxy, hercules and cli services.
- `SECURITY.md` and `CONTRIBUTING.md`.

### Removed
- **op-geth deployment mode**: the hybrid op-geth / Engine API deployment and the Rhea
  mempool relay service are retired. Single-state mode, with the Proxy as the JSON-RPC
  endpoint, is the only supported deployment.

### Changed
- **rome-via-enrich**: the throughput-record worker no longer runs a periodic full recompute (the hourly Backstop); it updates incrementally from its cursor and rebuilds in full only when no cursor or record exists (delete the cursor row to force one). The `throughput_record_recompute_secs` setting is removed; a TOML that still sets it keeps loading.
- **rome-via-enrich**: the throughput-record Seed rebuild pages 50,000 blocks at a time instead of loading every block in one query (15.6 GB on Hadrian, over the 9.6 GB container cap, so the record was never rebuilt); the result is the same record, written once at the end, and every page (incremental and rebuild) now ends on a complete block number.
- **rome-via-enrich**: the throughput-record worker resumes from its saved cursor on restart instead of rescanning every block of the chain (which reached 15.6 GB on Hadrian and crash-looped under the container cap), and each incremental poll reads at most 50,000 blocks so a stale cursor catches up a page at a time.
- **rome-via-api**: the action-tag classifier headlines the gas-wrapper precompile
  legs — `HelperProgram.deposit_from_ata(uint256)` tags `unwrap` and
  `Withdraw.withdraw_to_ata/withdraw_to_pda(uint256)` tag `wrap` (each ahead of the
  generic `helper_call` / `withdraw_precompile` tag), so direct wrap/unwrap calls no
  longer render as a bare "Helper"/"Withdraw" chip with an em-dash amount. These legs
  emit no logs and no value, so the resolved sub-method is the only classification
  signal. The Rome Via frontend mirrors the same mapping.
- **proxy**: rebuilt against rome-sdk `main` to pick up the iterative-transaction fixes:
  unified holder transmit-skip (fixes a double transmit on the iterative path), iterative
  grow-loop opcode tuning (`OPCODE_START`/`OPCODE_INCREMENT` = 1500), `EXTRA_HEAP`
  1024→3072, and a level-gated grow-loop trace.
- **hercules**: rebuilt against rome-sdk `main` to pick up per-leg Solana ordinal
  persistence and execution-order reconstruction (`get_sol_legs_for_evm_tx`, migration
  `2026-06-20_sol_tx_ordinal`).
- **rome-via**: sqlx Postgres connections now negotiate TLS. The workspace `sqlx`
  dependency enables `tls-rustls`, so rome-via-{api,sync,enrich} (and cardo-service) honor
  `sslmode=` on their connection URLs instead of connecting in plaintext. The libpq-based
  clients (proxy and hercules via diesel) already negotiated TLS.

### Fixed
- **hercules**: provider URLs no longer leak in logs. The `MultiplexedSolanaClient`
  polling task printed the full configured URL on every state transition, exposing
  query-string API keys used by some Solana RPC providers. Both `client.url()` and the
  URL embedded in `reqwest::Error`'s Display are now redacted at every log site.
- **hercules**: the indexer no longer crashes with `No providers for slot N` when the
  Solana RPC client's first `getFirstAvailableBlock` probe loses the race to the rollup
  indexer's first block fetch (typical when networking is not ready in the first second
  after a container starts). `MultiplexedSolanaClient::get_providers` now waits up to 30 s
  for the polling task to populate `first_available_slot`, and `StandaloneIndexer` starts
  the block loader before the rollup indexer. Initial-probe failures are now logged
  explicitly.

# Rome Via settings and feature switches

Generated from the doc comments of the configuration structs (`config.rs` of each service); the
code is the reference. Every switch under `[features]` is off by default, and off means the
service behaves as it did before the switch existed. The same `[features]` table can be given to
`rome-via-api`, `rome-via-enrich` and `rome-via-sync`: each reads only its own keys.

The basic keys (database URLs, listen addresses, intervals) are in the
[README](../README.md#configuration).

## rome-via-api

### Top level

| Key | What it does |
|---|---|
| `chain_id` | Chain ID served (e.g. 121220 for monti_spl devnet). |
| `db_url` | Connection URL for the rome_via Postgres database (read-only queries). |
| `bind_addr` | Address to bind the HTTP server. |
| `pool_max_connections` | Max DB connections in the sqlx pool. |
| `api_statement_timeout_secs` | Server-side `statement_timeout` in seconds for every connection of the API pool, so a query whose client is gone (a killed container, a closed browser tab) dies in Postgres instead of running to the end. Absent: no timeout, exactly as before this setting existed. 1 to 3600. |
| `cursor_secret` | HMAC secret used to sign cursor tokens. Rotating this secret invalidates all outstanding pagination cursors (acceptable). |
| `proxy_url` | Proxy JSON-RPC URL for live balance / code lookups. |
| `redis_url` | Optional Redis URL for RPC fallback cache (Phase 4). If not set, fallback responses are served without caching. |
| `foreign_proxies` | Map of chain_id → Proxy URL for foreign rollup RPC fallback (Phase 4). Key is the chain_id as a string; value is the Proxy base URL. |
| `verified_tokens` | Addresses of the registry-verified tokens of this chain (taken from the registry's token list). With `cpi_detail_enabled`, a Solana mint with several wrapper tokens shows the symbol of the one listed here. Compared case-insensitively. Empty: the pick falls back to the contract_labels provenance, then the lowest address. |
| `features` | Feature switches. Every switch defaults to off; an absent `[features]` table, or one with keys this build does not know, parses fine. |
| `sse_max_per_ip` | Concurrent SSE connections per client IP. The default is today's limit. |
| `sse_max_total` | Cap on all SSE connections of the process, applied with `[features] sse_client_ip_from_header` and `sse_shared_listener` both on. |
| `head_poll_secs` | Seconds between two runs of the head poller (`eth_gasPrice` plus the block time of the last minute). Read only when `[features] stats_live_head` is on. |
| `apps_poll_secs` | Seconds between two fetches of each app source of `/apps/pools`. Read only when `[features] app_pools` is on. |
| `stats_aggregates_ttl_secs` | Freshness in seconds of the chain-wide COUNTs of `/stats/overview` (`address_stats`, the synthetic-address DISTINCT). 5 is the value from before this setting existed. |
| `address_txs_max_lag_slots` | How many slots the `address_txs` worker of rome-via-enrich may trail the newest block row before `address_txs_bounded` falls back to the original query. Read only when `[features] address_txs_bounded` is on. |
| `solgate` | The Solgate bridge, as the deployment takes it from the registry (the same table is rendered into rome-via-enrich, which reads `bridge_address`, `network_id`, `start_block`, `weth_token`, `relayers`; this service reads the keys of `SolgateApiConfig`). Read only when `[features] solgate_stats` is on, where it is required. |
| `apps` | The `[apps.*]` tables. |

### `[features]`

| Key | What it does |
|---|---|
| `address_kind_from_code` | When true, a contract that the label worker has confirmed has code (`contract_labels.has_code = true`) is reported as a contract even when it has no `address_stats` row yet, or that row says `is_contract = false`. |
| `cpi_detail_enabled` | When true, the tx detail response carries `cpiDetail` (the inner-call tree and token movements of the settling Solana tx) for a tx that has it stored by rome-via-enrich. Off, the field is absent. |
| `arena_app_names` | When true, a tx carries `toAppName` and an address `appName`: the name of the Arena app that linked the contract with a deployer signature, as stored by rome-via-enrich. Off, the fields are absent. |
| `proxy_name_resolution` | When true, an address detail carries `proxyImpl`, the implementation of an EIP-1967 proxy that rome-via-enrich has read. Off, the field is absent. |
| `evm_blocks_list` | When true, `GET /blocks/evm` serves the blocks that carry EVM txs with the empty-slot gaps between them. Off: 404. |
| `stats_live_head` | When true, a head poller reads `eth_gasPrice` and the last minute's block time every `head_poll_secs`, and `/stats/overview` carries `gasPriceWei`, `gasPriceAt`, `blockTimeMs`. Off: no poller, the fields are absent. |
| `activity_stats` | When true, `GET /stats/activity` serves the 24 h counts, tx/s, peak and sparkline from the `activity_minute` rollup (kept by rome-via-enrich with `activity_rollup`). Off: 404. |
| `activity_stale_guard` | When true, `GET /stats/activity` answers 404, like an empty rollup, while the rollup is more than 300 s behind, instead of serving stale numbers. Behind what: the stamp of the newest block at or below via-sync's `evm_tx`/`eth_block_txs` watermark (the clock when unknown), so an idle chain whose tx cursors rest at its last tx is not stale. Off: served as long as the 24 h window holds a row. |
| `app_pools` | When true, an apps poller keeps a snapshot of the `[apps.pools]` sources and `GET /apps/pools` serves it. Off: no poller, 404. |
| `solgate_stats` | When true, `GET /apps/bridge` serves the Solgate stats that rome-via-enrich stored (`solgate_stats` there). Off: 404. |
| `solgate_solana` | When true (needs `solgate_stats`), `GET /apps/bridge` adds the Solana fields (`solana`, `chains[].solana`, `mints`, `recent[].solanaWallet`) once rome-via-enrich's replay marker exists and its `solgate_bridge` cursor has reached it. Until then, and off, the response is today's, byte for byte. |
| `solgate_pair_detail` | When true (needs `solgate_solana`), the pair detail routes `GET /apps/bridge/pairs/{originNetwork}/{originAddress}` and `GET /apps/bridge/issuer/{controller}` exist and `GET /apps/bridge` carries `issuerTokens`, from what rome-via-enrich's `solgate_pair_detail` stored. Off: no route, no field. |
| `sse_shared_listener` | When true, one Postgres listener per process feeds every SSE client. Off: each SSE client holds its own Postgres connection. |
| `sse_client_ip_from_header` | When true, an SSE client is counted under the `X-Real-IP` the local reverse proxy sets (used only when the TCP peer is loopback or private) instead of the proxy's own address, and all SSE connections of the process are capped together (`sse_max_total`). Takes effect only with `sse_shared_listener` on; without it each client holds a pool connection, so the per-peer count stays. Off: counted by TCP peer. |
| `address_balance_cache` | When true, the live balance of an address detail is cached 15 s per address in Redis and read through one shared HTTP client. Off: one proxy call per request. |
| `balance_unavailable_null` | When true, an address detail whose live balance could not be read answers `balance: null` instead of "0" (and the read goes through the shared HTTP client). Off: "0", as before. |
| `addresses_list_cache` | When true, `GET /addresses` pages are cached 60 s per (kind, q, cursor, limit) in Redis. Off: every page runs its query. |
| `address_txs_bounded` | When true, `GET /addresses/:a/txs` reads a page from `rome_via.address_txs` (one backward range scan, the cost of the page, not of the address) when rome-via-enrich's forward fill is within `address_txs_max_lag_slots` of the head, the address has a cover record (`address_txs_cover`) and the page lies within the range the index holds for it (the newest `address_txs_newest_per_address` txs before the fill started, and every tx since). Any other page runs the original query. Same rows, order and cursors. Off: the original query always runs. |
| `addresses_keyset` | When true, `GET /addresses` pages by keyset: `nextCursor` is a signed token for the last row's `(tx_count, address)` and the next page starts after it, so a deep page costs what the first does. A numeric cursor is still read up to offset 1000, a deeper one is a 400; a search (`q=`) pages by the same token. Off: offset paging, as before. Pair with rome-via-enrich's `addresses_keyset_index` (an index for the keyset). |
| `address_txs_join_by_slot` | When true, the address tx list (`GET /addresses/{address}/txs`) joins `evm_tx_result` on `(tx_hash, slot_number, chain_id)`, so a hash with results in N slots gives N rows instead of N x N. Off: the join is on `(tx_hash, chain_id)`, as before. Turn it on together with rome-via-enrich's switch of the same name, then rebuild `address_stats` (the `rebuild_address_stats` example of rome-via-enrich). |
| `contracts_list` | When true, `GET /contracts` lists the contracts with their verification status (`verified=all\|yes\|no`). Reads the `contract_verification` table that rome-via-enrich fills (its `contract_verification` switch); with that off the table is empty and `yes` is empty. Off: 404. |
| `search_contains` | When true, `GET /search` returns the names that contain what was typed (`ILIKE`, served by the trigram index), closest match first; under three characters only token names are searched. Off: the similarity query, as before (it cannot use the index). |
| `tx_decoded_logs` | When true, `GET /txs/:hash/logs` answers with the tx's event logs decoded (event name and parameters) from this chain's verified ABIs and the event signatures rome-via-enrich holds (`event_abi_sync`, `event_decoder` there). At most 100 logs are decoded per response, the rest stay raw. Off: 404. |
| `tx_decoded_input` | When true, `GET /txs/:hash/input` answers with the tx's input decoded (function name and parameters) from the verified ABI of the contract it calls or the stored method signature. An input over 16 KiB is not decoded. Off: 404. |
| `tx_balance_changes` | When true, `GET /txs/:hash/balance-changes` answers with the balance changes of the tx that stored data gives: sender gas, the top-level value, ERC-20 transfers and SPL movements. Off: 404. |
| `tx_nonce_position` | When true, `GET /txs/:hash` carries `nonce` (the sender's nonce, a number) and `txIndex` (the position in the block, from 0). Off: both absent. |
| `search_exact_ids` | When true, `GET /search` with a full 0x tx hash (66 characters) or a full 0x address (42 characters) answers by an exact lookup on the primary keys (the tx; the address, contract or token with its label) instead of the name scan. A miss is an empty answer. Off: the scan, as before. |
| `creation_details` | When true, `GET /addresses/:a` carries `created`, the block time of the creation tx (`contract_labels.creation_tx`). Read with rome-via-enrich's switch of the same name. Off: the field is absent. |
| `atlas_book_oracle` | When true, the AtlasBook keeper call `update(bytes4[])` (`0xb316a698`) is an oracle refresh: tagged `oracle_refresh`, hidden by the `include_oracle=false` filter of `/txs`, and counted on the oracle side of the throughput split. Read with rome-via-enrich's switch of the same name. Off: the oracle set is exactly as before. |
| `address_code_probe` | When true, `GET /addresses/:a` asks the node (`eth_getCode`, one call per address per cache miss, capped, 3 s timeout, verdict cached in Redis) for an address the database cannot answer, and reports an address with code as a contract. Covers contracts created inside another contract's call (EIP-1167 clones), which Via stores no row for. A failed or skipped read changes nothing. Independent of `address_kind_from_code`. Off: no call. |
| `minimal_proxy_detect` | When true, `GET /addresses/:a` carries `proxy: {kind: "eip1167", implementation}` for an address whose code is exactly the 45-byte EIP-1167 minimal proxy. Reads the same cached `eth_getCode` as `address_code_probe`; pair them. Off: the field is absent and no call is made. |

### `[solgate]`

| Key | What it does |
|---|---|
| `bridge_address` | The bridge whose logs rome-via-enrich stored. |
| `network_id` | This chain's AggLayer network id. |
| `start_block` | First block the bridge stats cover. |
| `name` | Product name shown on the Bridge tab. Defaults to `Solgate`. |
| `app_url` | Link of the product ("Open Solgate"). Absent: no link. |
| `networks` | Names of the networks the bridge connects (`id` is the AggLayer network id). |

### `[apps.pools]`

| Key | What it does |
|---|---|
| `rome_dex_url` | Base URL of a Rome DEX app (`/api/analytics`, `/api/chains`). |
| `aave_url` | Base URL of an Aave v3 app (`/api/aave-config`). |
| `aave_v4_url` | Base URL of an Aave v4 app (`/api/aave-v4-config`). |

## rome-via-enrich

### Top level

| Key | What it does |
|---|---|
| `chain_id` | Chain ID being indexed. REQUIRED — sourced from `registry/chains/<id>-<slug>/chain.json#chainId`. |
| `db_url` | Connection URL for the rome_via Postgres database (read + write derived tables). |
| `poll_interval_seconds` | How often each worker polls for new data (seconds). |
| `batch_size` | Max rows to process per worker poll loop. |
| `health_addr` | Address to bind the health server. |
| `abi_seed_dir` | Optional directory of *.json ABI files to seed method_signatures on startup. |
| `fourbyte_enabled` | Whether to query 4byte.directory for unknown method selectors. |
| `proxy_url` | Proxy JSON-RPC URL for eth_call (name/symbol/decimals, eth_getCode). Defaults to local dev stack. |
| `solana_rpc_url` | Solana JSON-RPC URL for fetching sol_tx logs (hook execution parsing, cross-chain classification). |
| `meta_hook_program_id` | Meta-Hook Router program ID. Defaults to the localnet sentinel `MetaHk1111111111111111111111111111111111111` — chains without a deployed Meta-Hook Router (which is most of them today) match this sentinel in the deployment config, so the default is correct for the no-router case. Chains with a real router override per `registry`. |
| `rome_evm_program_id` | Rome EVM program ID. REQUIRED — sourced from `registry/chains/<id>-<slug>/chain.json#romeEvmProgramId`. Used by the `cross_chain` worker to distinguish Rhea (the Solana tx only invokes rome-evm itself + infra programs; every `Program X invoke [N]` log line names a program in the infra set) from Romulus (at least one `Program X invoke [N]` line names a non-infra program — SPL Token, custom Solana programs, etc.). "Invoke" here = a real Solana CPI visible in the log stream, NOT a precompile read shortcut on `CpiProgram` (those dispatch as `CrossStateEthCall` and produce no invoke line — see the file-level note above). A wrong value misclassifies every rome-evm tx as cross-chain. |
| `extra_infra_programs` | Additional program IDs to treat as rome infrastructure (alongside the defaults: ComputeBudget, System, BPF loaders, native loader, Sysvar, rome-evm, meta-hook router). Any program NOT in the combined set flips classification to Romulus when it appears in a `Program X invoke [N]` log line of the Solana tx. Tune per cluster — e.g., add SPL Token here if rome-evm performs a real CPI into it during internal deposit bookkeeping (a syscall, not a `CrossStateEthCall` read) and you do not want that to count as cross-chain. |
| `contract_labels` | Registry-backed contract labels: per-chain `address → label` map projected from `rome-protocol/registry` into the deployment config. The `contract_labels` worker consults this FIRST — before any on-chain `name()`/`symbol()` read — so protocol infra that reverts those selectors (UniswapV2Router02, AavePool, Multicall3, factories, the faucet, all of V3/V4) still gets a clean label. Empty by default (chains not yet re-rolled with the tier fall back to the pure on-chain heuristic). |
| `program_labels` | Registry-backed Solana program NAMES: `program_id → label` projected from `rome-protocol/registry`'s `solana/programs/<cluster>.json` (minus the universal plumbing programs). The `cross_chain` worker uses this only to NAME a captured depth ≥ 2 CPI target — it does NOT gate capture (an uncurated target is still indexed; the frontend truncates its id). Empty by default → captured CPIs show a truncated id until names are projected. |
| `cpi_plumbing_programs` | Universal Solana programs that are never a meaningful CPI *target* — the token/system/memo plumbing a DeFi CPI routes through (splToken, splToken2022, associatedToken, systemProgram, memo). Projected from the registry. The `cross_chain` worker skips these when picking the depth ≥ 2 CPI target, so a cached wrapper's inner SPL transfer isn't surfaced as a CPI. Empty default → only DEFAULT_INFRA runtime programs are skipped (SPL Token would NOT be, so projecting these suppresses per-transfer noise). |
| `throughput_record_poll_secs` | How often the throughput_record worker checks for new blocks (seconds). Defaults to 30. |
| `cross_vm_seams_poll_secs` | cross_vm_seams worker poll interval (default 10s). |
| `solana_cluster` | Solana cluster name the chain settles on (e.g. "devnet", "testnet"), surfaced verbatim as the `solChain` field on `cross_chain` worker Romulus correlation rows. Defaults to "devnet" (preserves current behavior); set per `registry/chains/<id>-<slug>/chain.json` for chains on other Solana clusters. |
| `verifier_url` | Base URL of this chain's Sourcify instance (e.g. `https://verify.example.com`), used by the `verified_labels` worker to check `GET /v2/contract/{chainId}/{address}` and promote a verified contract's compilation name into `contract_labels` (provenance `"verified"`). `None` (the default) — no `verifier_url` key in the deployment TOML — **disables the worker** entirely: it logs once and returns, matching how other optional features degrade (e.g. `meta_hook_program_id`'s no-router sentinel). Zero behavior change for chains not yet re-rolled with this key. |
| `source_db_url` | Read-only connection URL of the Hercules database of this chain (the same read-only URL rome-via-sync reads). Used only when `[features] cross_chain_tx_from_hercules` is on, where it is required; with the switch off it is never opened. |
| `hercules_max_slots_per_query` | Cap on distinct Solana slots read from Hercules in one poll. The `cross_chain` worker cuts its batch so it never needs more. |
| `hercules_statement_timeout_ms` | `statement_timeout` of the Hercules session, in milliseconds. |
| `arena_apps_url` | Public Arena gallery, e.g. `https://arena.example.com/backend/v1/arena/apps`. Read only when `[features] arena_app_names` is on, where it is required. |
| `arena_chain_slug` | The chain's registry slug as Arena names it in a linked contract (`hadrian`). Required with `[features] arena_app_names`. |
| `arena_apps_poll_secs` | How often the Arena gallery is read, in seconds (default one hour). |
| `address_txs_batch_rows` | About how many txs one `address_txs` forward-fill pass reads (a slot is never split). Read only when `[features] address_txs_index` is on. |
| `address_txs_overlap_slots` | How many slots below its cursor each `address_txs` pass reaches back, to pick up a tx whose `evm_tx` or result row landed after its block row. Read only with `address_txs_index`. |
| `address_txs_pause_ms` | Milliseconds the `address_txs` fill sleeps between two passes while it is behind the head. Read only with `address_txs_index`. |
| `address_txs_newest_per_address` | N: how many of its newest txs before the fill's start slot each address keeps in `address_txs` (older ones are served by the original query). Read only with `address_txs_index`. |
| `address_txs_history_group_rows` | About how many txs (by `address_stats.tx_count`) one history statement reads. Read only with `address_txs_index`. |
| `address_txs_history_pause_ms` | Milliseconds the history fill sleeps between two statements. Read only with `address_txs_index`. |
| `address_txs_history_resweep_secs` | Seconds the history fill waits between two full passes over `address_stats` (each pass covers the addresses that appeared since the last). Read only with `address_txs_index`. |
| `address_txs_history_statement_timeout_secs` | `statement_timeout` of the history fill's connection, in seconds. Read only with `address_txs_index`. |
| `address_stats_full_sweep_secs` | Seconds between two chain-wide `is_contract` sweeps of the `address_stats` worker. Read only when `[features] address_stats_bounded_sweep` is on; the sweeps in between look only at the addresses of the batch just processed. |
| `contract_labels_walk_secs` | Seconds between two full recipient walks of the `contract_labels` worker. Read only when `[features] contract_labels_keyset` is on; in between, the worker labels the recipients of new txs only. The walk re-offers the recipients whose resolution failed. |
| `search_indexer_idle_secs` | Seconds the `search_indexer` leaves the token / address / label passes alone after a full wrap that changed no row. Read only when `[features] search_indexer_quiet` is on; the tx pass keeps its normal poll. |
| `search_block_cleanup_batch` | Rows one batch of the `search_no_block_rows` cleanup deletes, and the pause between two batches in milliseconds. Read only when that switch is on. |
| `search_block_cleanup_pause_ms` | Pause between two batches of the block-row cleanup, in milliseconds (with `search_block_cleanup_batch`). |
| `contract_labels_backfill_idle_secs` | Seconds the `contract_labels` worker skips its `has_code IS NULL` backfill after a run that found nothing. Read only when `[features] contract_labels_backfill_idle` is on. |
| `solgate_held_poll_secs` | Seconds between two reads of what the bridge holds per token (`solgate_bridge`, one `eth_call` per mapped token). Read only when `[features] solgate_stats` is on. |
| `solgate_held_window_blocks` | Blocks behind the proxy's head the Solgate held read may be made at: the proxy refuses an `eth_call` at an older block (window 1000 on Rome). With `solgate_solana` on, the read is at the tail's block, or, when that is out of this window, at the latest indexed block if the proxy shows no bridge log in between; a block further behind than this is not read (the last stored values stay). |
| `pair_detail_interval_secs` | Seconds between two reads of one pair's figures and controls (`solgate_pair_detail`; at least 60). Read only when that switch is on. |
| `solgate` | The Solgate bridge. Read only when `[features] solgate_stats` is on, where it is required. |
| `sanity_interval_secs` | `sanity` worker (read only when `[features] sanity_checks` is on; see `workers/sanity.rs`). Seconds between two passes of the four checks (at least 60). |
| `sanity_statement_timeout_ms` | `statement_timeout` of every sanity query, in milliseconds. |
| `sanity_hash_allowlist` | `hash_multi_slot`: tx hashes (0x + 64 hex) already known to sit in several slots, which do not raise the check (per chain). |
| `sanity_hash_max_slots_per_run` | `hash_multi_slot`: slots read per step (up to 4 steps per run while catching up). |
| `sanity_hash_initial_lookback_slots` | `hash_multi_slot`: how far below the sync tip the first run starts. |
| `sanity_signer_sample` | `signer_vs_from`: Solana-origin txs judged per run. |
| `sanity_signer_window_slots` | `signer_vs_from`: the window of slots below the tip the sample comes from. |
| `sanity_signer_sigs_per_tx` | `signer_vs_from`: Solana signatures read per tx (a collided hash has one per wallet). |
| `sanity_nonce_sample` | `nonce_drift`: recent senders compared per run. |
| `sanity_nonce_window_slots` | `nonce_drift`: the window of slots below the tip the senders come from. |
| `sanity_nonce_max_sent` | `nonce_drift`: a sender with more txs in Via than this is skipped (the count is capped). |
| `sanity_hercules_back_slots` | `hercules_counts`: the window ends this many slots below the Via sync tip. |
| `sanity_hercules_window_slots` | `hercules_counts`: slots in the window (default 1000: `[tip-2000, tip-1000]`). |
| `creation_factories` | Factories whose creations the `factory_creations` worker reads. Used only with `[features] factory_creations` on, where an empty list starts nothing. |
| `features` | Feature switches. Every switch defaults to off; an absent `[features]` table, or one with keys this build does not know, parses fine. |

### `[features]`

| Key | What it does |
|---|---|
| `extended_method_seed` | When true, the method decoder also seeds `EXTENDED_SIGNATURES`: selectors of contracts newer than the original table (DEX router, bridge, price book and token contracts). |
| `cpi_detail_enabled` | When true, the `cross_chain` worker also writes, for each tx with a CPI target, the inner-call tree and the token movements of the settling Solana tx into `cross_chain_correlations.cpi_detail`, from the `getTransaction` response it already fetches (no extra RPC call). Off writes nothing new. |
| `cross_chain_tx_from_hercules` | When true, the `cross_chain` worker reads each Solana tx from the stored block in the Hercules database (`source_db_url`) and uses the RPC only for what is not there. The read is scoped to put no load on the indexer (see `workers/hercules_source.rs`), and a miss that no source can ever fill no longer holds the cursor. Off: every tx comes from the RPC and no Hercules connection is built. |
| `cross_chain_skip_legless` | When true, the `cross_chain` worker no longer holds its cursor for a tx that has no `evm_tx_sol_tx` row once `via-sync` has copied that tx's slot (`sync_cursors.last_synced_slot` for `evm_tx_sol_tx` is at or above it). Such a tx is permanently leg-less (Hercules keeps one leg per Solana tx, so a second EVM tx of the same Solana tx has none): it is counted, no verdict is written, and the cursor moves past it. A leg-less tx above that sync cursor is still deferred as sync lag. Off: every leg-less tx is deferred, as before. |
| `scope_shared_sol_tx` | When true, and a Solana tx carries `evm_tx_sol_tx` rows of several EVM txs (Hercules `one_leg_per_evm_tx`), the `cross_chain` worker (CPI target, label, instruction, CPI detail) and the `hook_executions` worker read only the log lines of the row's own instruction, chosen by its `instr_idx`; token movements are dropped for such a tx, and lines that do not line up write nothing. A tx no other EVM tx shares is read as before. Off: the whole Solana tx is read for every row, as before. |
| `proxy_name_resolution` | When true, the `proxy_names` worker names an EIP-1967 proxy that has no better name after its implementation (`"<Name> (proxy)"`: the implementation's Sourcify-verified name, else its on-chain name) and stores the implementation address. Off: the worker does nothing and no column is written. |
| `arena_app_names` | When true, the `arena_apps` worker reads the public Arena gallery (`arena_apps_url`, once per `arena_apps_poll_secs`) and stores the app name of each deployer-proven contract linked on this chain (`arena_chain_slug`). Off: the worker does nothing and no Arena request is made. |
| `token_symbol_over_generic` | When true, a token (a contract with an on-chain `symbol()`) keeps its own label over its verified contract name, which moves to the label detail. Off: the verified name wins, as before. |
| `batch_trace_cursor` | When true, the `batch_trace` worker keeps a slot cursor (`enrich_cursors`, worker `batch_trace`, never above the slot `via-sync` has copied `evm_tx_sol_tx` to) and looks for untraced txs only above it, instead of walking every `evm_tx_sol_tx` row from slot 0 on each poll. The cursor stays below the first tx that could not be traced yet. It also starts each poll above the Solana RPC's first available block, because older txs cannot be fetched from it. Off: the whole table is walked on each poll, as before. |
| `contract_labels_keyset` | When true, the `contract_labels` worker labels the recipients of new txs through a slot cursor (`enrich_cursors`, worker `contract_labels`), and walks the distinct recipients of `evm_tx` in address order, resuming where its last poll stopped, only while a pass is in progress and once per `contract_labels_walk_secs` (the finish time is stored, worker `contract_labels_walk`), instead of starting from the lowest address on each poll. Off: every poll starts from the lowest address, as before. |
| `address_stats_bounded_sweep` | When true, the `address_stats` worker runs its `is_contract` sweep over the addresses of the batch it just processed, and over every address at most once per `address_stats_full_sweep_secs`, instead of over every address after each batch. Off: every address after each batch, as before. |
| `wrapper_kind_no_guess` | When true, the `metadata` worker no longer stores `SPL` for a wrapper whose mint owner it could not read (RPC failure, mint not yet visible): the kind stays NULL and is retried every 300 s. At worker start it also re-reads the owner program of every stored `SPL` / `Token-2022` wrapper once and corrects a kind that disagrees. Off: an unreadable owner is stored as `SPL`, as before. |
| `activity_rollup` | When true, the `throughput_record` worker also keeps `activity_minute`: it adds the minute buckets of the blocks it folds in the same transaction as its cursor advance, and rebuilds the last 24 h from `eth_block` when the table is behind. Off: the table is not touched and the worker does exactly what it did before. |
| `throughput_sync_cap` | When true, the `throughput_record` worker reads blocks only up to the slot via-sync has copied for `evm_tx` and `eth_block_txs`, and skips a poll while there is none, so a block that reached `eth_block` before its txs is not folded as empty. Off: uncapped, as before. |
| `solgate_stats` | When true, the `solgate_bridge` worker runs: it reads the stored logs of the `[solgate]` bridge (only logs the bridge itself emitted) into `solgate_transfers` and `solgate_tokens`, and reads what the bridge holds per token into `solgate_held`. Off: no task is spawned. |
| `solgate_solana` | When true (needs `solgate_stats` and `[solgate]` `factories` and `asset_books`), the `solgate_bridge` worker also reads the SPL Adapter Factory and Asset Book logs into `solgate_mints`, stores the Solana wallet of each transfer (`solgate_transfers.solana_wallet`), asks the current book in the held poll which assets can move, and replays its tail once when it starts with the switch on and no marker (`enrich_cursors` worker `solgate_solana`). Started with the switch off, the worker clears the marker, so the next switch-on replays. Off: the worker writes what it wrote before. |
| `solgate_pair_detail` | When true (needs `solgate_solana`), the `solgate_pair_detail` worker reads each live pair's figures and controls on Rome and on the `[[solgate.remotes]]` chains, and finds the issuer-path tokens. Off: no task is spawned. |
| `creations_index_repair` | When true, a background task (after boot, never in a migration) checks `rome_via.ix_rv_evm_tx_creations` and, when it is missing or INVALID (a cut-off concurrent build), builds it with `DROP INDEX CONCURRENTLY` / `CREATE INDEX CONCURRENTLY`: single-flight, non-fatal, no lock that blocks `evm_tx` reads or writes (`workers/creations_index.rs`). Off: no task and no index is built; the `contract_creation` worker uses `ix_evm_tx_to`. |
| `address_txs_index` | When true, the `address_txs` worker runs and fills `rome_via.address_txs` (one row per address and tx, in feed order) in the background, in two parts. The forward fill takes every tx from `S0` (the head of its first pass) on. The history fill takes, per address, the newest `address_txs_newest_per_address` txs before `S0` and writes the `address_txs_cover` records that say from where each address is complete. The API's `address_txs_bounded` reads it. Off: no task is spawned and the table stays empty. |
| `addresses_keyset_index` | When true, a background task (after boot, never in a migration) builds `rome_via.ix_rv_address_stats_keyset` on `address_stats (chain_id, tx_count DESC, address)` with `CREATE INDEX CONCURRENTLY`, dropping and rebuilding an INVALID leftover first: single-flight, non-fatal, no lock that blocks `address_stats` reads or writes (`workers/addresses_keyset_index.rs`). Serves rome-via-api's `addresses_keyset`. Off: no task and no index is built. |
| `address_txs_join_by_slot` | When true, the `address_stats` worker matches `evm_tx_result` on `(tx_hash, slot_number, chain_id)`, so each `(hash, slot)` row of `eth_block_txs` is counted once instead of once per result the hash has in any slot. Off: the join is on `tx_hash` only, as before. Turn it on together with rome-via-api's switch of the same name, then rebuild `address_stats` (the `rebuild_address_stats` example). |
| `sanity_checks` | When true, the `sanity` worker runs four data-correctness checks (one tx hash in several slots, Solana signer against the indexed `from`, sent count against the on-chain nonce, Hercules against Via row counts), each on new rows, a recent window or a capped sample, and stores the result in `rome_via.sanity_checks`. Off: nothing runs, no query is made. |
| `method_openchain_fallback` | When true (and `fourbyte_enabled`), a selector 4byte.directory has no answer for is asked of openchain once per batch, and its name is kept only if exactly one keccak-valid candidate is marked verified there (`workers/method_decoder.rs`). Anything else stays the raw placeholder. Off: 4byte alone, as before. |
| `contract_verification` | When true (and `verifier_url` is set), the `contract_verification` worker copies the chain's verified-contract list from its own Sourcify into `rome_via.contract_verification` (`workers/contract_verification.rs`). Off: nothing runs and no request is made. |
| `method_abi_lookup` | When true (and `contract_verification` is on), each verification pass names a raw selector from the chain's verified ABIs: only a selector already seen on this chain, only over a raw placeholder, and only when the ABIs agree on one signature (`source = 'abi'`). Off: nothing is read or written. |
| `method_abi_override` | When true (and `method_abi_lookup` and `contract_verification` are on), a resolved name from `4byte`/`openchain` is replaced by this chain's own verified ABI name, for a selector seen on this chain whose verified ABIs agree on one signature (`source = 'abi'`). `seed` and `manual` rows are never touched. Off: nothing is read or written. |
| `search_no_block_rows` | When true, the `search_indexer` writes no new `Block #N` row (block numbers and hashes are resolved by the UI header), and a background task deletes the existing block rows in small batches (`search_block_cleanup_batch`, `search_block_cleanup_pause_ms`). Off: a row per block, as before. |
| `search_indexer_quiet` | When true, the `search_indexer` writes only the rows whose label or weight changed, a page in one statement, and after a full wrap of the token / address / label passes that changed nothing it leaves those passes alone for `search_indexer_idle_secs`. Off: one upsert per row on every poll, as before. |
| `transfers_list_index` | When true, a background task (after boot, never in a migration) builds `rome_via.ix_rv_token_transfers_list` on `token_transfers (chain_id, token_address, block_number DESC, log_index DESC)` with `CREATE INDEX CONCURRENTLY` (`workers/background_index.rs`). Serves the token transfer list. Off: no task, no index. |
| `cross_chain_list_index` | When true, a background task builds `rome_via.ix_rv_cross_chain_list` on `cross_chain_correlations (chain_id, block_number DESC)` the same way. Serves the unfiltered `/cross-chain` list. Off: no task, no index. |
| `contract_labels_backfill_idle` | When true, the `contract_labels` worker, after a `has_code IS NULL` backfill that found no row, skips that backfill for `contract_labels_backfill_idle_secs`. Off: it runs on every poll, as before. |
| `event_abi_sync` | When true (and `contract_verification` is on), the verification pass also stores each verified ABI's events and functions (`contract_verification.abi_items`, read from the same detail response, no extra request) and fills `event_signatures` from them, one row per topic0 (`source = 'abi'`). Off: nothing is stored and the pass is as before. |
| `event_decoder` | When true, the `event_decoder` worker looks up the topic0s that have no signature: those of transactions that arrive after it starts (never a scan of stored logs) and those rome-via-api queued from opened transaction pages. 4byte.directory first, openchain for a clean 4byte miss, at most 2 requests a second; an openchain name is kept only when exactly one keccak-valid candidate is marked verified. Off: no worker, no request. |
| `cpi_detail_every_cpi` | When true, the `cross_chain` worker also stores `cpi_detail` for a tx whose only Solana calls are plumbing (SPL Token, ATA, System), not just for one with a non-plumbing CPI target. Same caps (64 calls, 32 movements); forward-only; needs `cpi_detail_enabled`. Off: a tx without a labelled CPI target stores nothing, as before. On: each such tx also gets a `cross_chain_correlations` row (Rhea, no legs, no target), so `GET /cross-chain` lists it and blocks' `typeCounts.rhea` counts it. |
| `factory_creations` | When true, the `factory_creations` worker records the creator and creation tx of a contract a listed factory made (`[[creation_factories]]`), from the stored logs and the Create2Deployer's txs. Off: no task is spawned. |
| `creation_details` | When true, `contract_creation` records a direct deploy only when its receipt status is `0x1` (a failed deploy is skipped). Off: any receipt with a `contractAddress`, as before. rome-via-api reads the same key to return `created` on an address detail. |
| `atlas_book_oracle` | When true, the AtlasBook keeper call `update(bytes4[])` (`0xb316a698`) counts as an oracle refresh: `cross_vm_seams.is_oracle`, the app-vs-oracle throughput split, the activity rollup, `maintenance backfill-oracle-flag` and the method seed all include it. rome-via-api reads the same key. Off: the keeper selectors are exactly as before. |

### `[solgate]`

| Key | What it does |
|---|---|
| `bridge_address` | The bridge contract. Only logs emitted by this address are read. |
| `network_id` | This chain's network id in the AggLayer (`originNetwork` of a Rome-origin token). |
| `start_block` | First EVM block number to read logs from. |
| `weth_token` | The initial Rome token for ETH (a transfer whose origin token is the zero address); the bridge's `SetSovereignWETHAddress` events replace it. |
| `relayers` | Addresses that submit outbound bridge txs for users (Solgate's relay). A relayer is never counted as the user: a transfer sent by one of them is stored with no user. |
| `factories` | Solgate SPL Adapter Factories (the registry's `splAdapterFactory` and `legacySplAdapterFactories`): the emitters whose `SetUp` logs are read. Read only while `[features] solgate_solana` is on, where the list must not be empty. |
| `asset_books` | Solgate Asset Books (the registry's `assetBook`): the emitters whose `EvmBornMint` and `MintRecorded` logs are read. The first entry is the current book, the only one asked whether an asset can move. Read only while `[features] solgate_solana` is on. |
| `remotes` | `[[solgate.remotes]]`, the chains `solgate_pair_detail` reads; parsed by `SolgateConfig::parsed_remotes`, so with that switch off nothing in it is looked at. |

### `[[solgate.remotes]]`

| Key | What it does |
|---|---|
| `network_id` | The chain's AggLayer network id. |
| `name` | Name of the chain. |
| `rpc_url` | Keyed, so never logged and never part of an error. |
| `bridge_address` | The AggLayer bridge on that chain. |

### `[[creation_factories]]`

| Key | What it does |
|---|---|
| `address` | The factory contract. |
| `kind` | `safe`, `uniswap_v2`, `uniswap_v3`, `spl_factory`, `erc20_factory`, `oracle_adapter`, `solgate_adapter` or `create2_deployer`; an unknown kind is ignored with a warning. |

## rome-via-sync

### `[features]`

| Key | What it does |
|---|---|
| `badge_oracle_set` | When true, the "N new transactions" badge (SSE `rome_via_new_tx`: `txCount` and the announced hash) leaves out every oracle selector (`is_oracle_method_with(.., true)`: legacy `refresh()`, PriceBook `refreshAll`, Atlas `update`). Off: only `0xf8ac93e8` is left out. |

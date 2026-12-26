# 8. Proxy

The full annotated config is [`templates/proxy-config.yml`](../../examples/run-a-chain/templates/proxy-config.yml). The proxy reads it from the path in `PROXY_CONFIG` or `-c`. It does not expand environment variables. The kit renders the file with `envsubst`.

Start:

```bash
docker compose up -d proxy
docker compose logs proxy
```

Expected in the log: `v1 sender: SIMD-0385 gate active`, then the values of the switches, then `Starting the RPC server at 0.0.0.0:9090`.

Check:

```bash
export RPC=http://127.0.0.1:9090       # your RPC_BIND and RPC_PORT
export METRICS=http://127.0.0.1:9091   # your METRICS_PORT
curl -s "$METRICS/healthz" -o /dev/null -w '%{http_code}\n'
cast chain-id --rpc-url "$RPC"
curl -s "$RPC" -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"rome_isCompatible"}'
```

Expected: `200`, your chain id, and `"result":true`. `rome_isCompatible` is a coarse check: it compares only the major and minor version numbers, which can stay the same across releases. [Page 5](05-registration.md#confirm-it-on-chain) shows how to check the program build.

The proxy reads its config once, at start. After you change a setting, follow [Change a setting](10-running-it.md#change-a-setting).

The proxy serves plain HTTP and WebSocket. Put a reverse proxy with TLS and rate limits in front of port 9090. Do not publish 9091.

The limits in the kit, such as the log query limits and the fee cap, are examples. Set them for your traffic.

## Differences from Ethereum

The proxy speaks Ethereum JSON-RPC. These are the differences a client is most likely to meet today.

**Block numbers have gaps.** With the kit's [parse mode](07-database-and-hercules.md#parse-mode), block numbers are Solana slots. A skipped slot has no block: `eth_getBlockByNumber` returns `null` for its number, and the next block's parent is the last block before the gap. To walk back through the chain, follow `parentHash`, not the number.

**Some block fields are not real.** With the kit's settings:

- `logsBloom` is filled, in blocks and in receipts.
- `transactionsRoot` and `receiptsRoot` of a block with transactions are a fixed non-empty marker (`0x00..01`), not real tries. A client must not verify them.
- `stateRoot` is always zero.

go-ethereum's `BlockByNumber` and `BlockByHash` read such blocks, except a block with a deposit (see Deposits below). This needs the kit's settings (`ethereum_storage.fill_block_fields`): without it the blooms are zero, the two roots are those of an empty list, and go-ethereum refuses a block with a transaction.

**Deposits.** A deposit is transaction type `0x7e`. `eth_getBlockByNumber` and `eth_getBlockByHash` show it as type `0x0`; use the receipt to tell a deposit from a transfer. go-ethereum does not know type `0x7e`: its `TransactionByHash` returns an error for a deposit, and its `BlockByNumber` and `BlockByHash` return an error for a block with a deposit. Read such a block with raw JSON-RPC: `eth_getBlockByNumber` or `eth_getBlockByHash`.

**Legacy transactions have no `type` field** in `eth_getTransactionByHash` and in blocks with full transactions. Their receipts say `0x0`.

**`gasPrice` can be `null`.** `eth_getTransactionByHash` and blocks with full transactions answer `"gasPrice": null` for a mined type-2 transaction and for a deposit. For the price a transaction paid, read `effectiveGasPrice` in its receipt.

## Core settings

| Setting | What it does | Default | Recommended |
|---|---|---|---|
| `program_id` | The rome-evm program. | required | from Rome |
| `chain_id` | Your chain. | required | yours |
| `proxy_host` | JSON-RPC listen address. | required | `0.0.0.0:9090` in a container |
| `metrics_host` | `/metrics` and `/healthz`. | off | `0.0.0.0:9091`, not published |
| `payers[].payer_keypair` | Keypair file of a payer. | required | see [page 6](06-keys-and-funding.md) |
| `payers[].fee_recipients` | EVM addresses that receive gas. One lane each. | (this or `number_holders`) | use this |
| `gas_price_mul` | Multiplies the gas price. | required | `1.0` |
| `price_manager` | Price source ([page 4](04-gas-token.md)). Required for a chain with a gas token. | none | your source, `fixed` fallback |
| `track_gas` | Gas consumption tracking. | `false` | leave off |
| `read_pool_enabled` | Runs reads on their own low-priority threads. | `true` | leave on |
| `max_connections` | Inbound connection cap. | unset: half the open-file limit, at least 100 | leave unset, set `ulimit -n 65536` |
| `batching` | Packs several EVM transactions into one Solana transaction. | off | leave off |
| `jito_bundler` | Sends through Jito bundles. | off | leave off |

## `solana`

| Setting | What it does | Default | Kit |
|---|---|---|---|
| `rpc_url` | Your node. | `http://localhost:8899` | your node |
| `commitment` | Read and confirm level. | `confirmed` | `confirmed` |
| `confirm.mode` | How a sent transaction is confirmed. `poll` asks the node for its status. `ws` and `hybrid` read the node's log feed: see the note below. | `poll` | `poll` |
| `confirm.ws_url` | WebSocket endpoint, for `ws` and `hybrid`. | none | your node's |
| `confirm.poll_interval_ms` | Poll period. | `200` | default |
| `confirm.timeout_ms` | Longest wait for one confirmation. | `30000` | default |
| `confirm.poll_on_ws_drop` | With `ws`: also polls while the WebSocket is down. | `false` | `true` |
| `failover.enabled` | Uses the fallback nodes while `rpc_url` fails. | `false` | `true` |
| `failover.urls` | Fallback nodes. Not equal to `rpc_url`. | empty | your second provider |
| `single_account_reads_via_multiple` | Keeps a node error from looking like a missing account. | `false` | `true` |

**Keep `confirm.mode: poll`.** A node's log feed (`logsSubscribe`) can also report a transaction that was only simulated, and that notification looks the same as a real one (reported on Agave 4.5: [agave#17692](https://github.com/anza-xyz/agave/issues/17692)). With `ws` or `hybrid`, a send can then be reported as confirmed, or as failed, before the chain has decided. If your chain runs with `ws` or `hybrid`, set `mode: poll` in `templates/proxy-config.yml` and [apply it](10-running-it.md#change-a-setting).

## `ethereum_storage`

| Setting | What it does | Default | Kit |
|---|---|---|---|
| `type` | `pg_storage` or `in_memory`. | required | `pg_storage` |
| `connection.database_url` | PostgreSQL URL. | required | yours |
| `connection.max_connections` | Pool size. | `32` | `16` |
| `connection.statement_timeout_sec` | Longest one query may run. `0` disables. | `60` | `30` |
| `pg_reads_off_workers` | Database reads on the blocking thread pool. | `false` | `true` |
| `get_logs_index_bounds` | Faster `eth_getLogs`. **Only** with `parse_mode: single_state_slot_aligned`. | `false` | `true` |
| `get_logs_max_logs` | Most logs one query returns. More is an error. | no limit | `10000` |
| `get_logs_max_response_bytes` | Most log bytes one query returns. | no limit | `5000000` |
| `receipt_log_index_fix` | A receipt's `logIndex` equals the one `eth_getLogs` returns. | `false` | `true` |
| `solana_v1_old_id_lookup` | Also finds a Solana-wallet transaction by its signing hash. | `false` | `true` |
| `fill_block_fields` | Fills `logsBloom`, and gives a block with transactions roots that are not those of an empty list ([above](#differences-from-ethereum)). Computed on read. | `false` | `true` |

## Sending

| Setting | What it does | Default | Kit |
|---|---|---|---|
| `priority_fee.enabled` | Bids a Solana priority fee. **On even when the block is absent.** | `true` | `true` |
| `priority_fee.cu_price_percentile` | Percentile of recent fees to bid. | `90` | default |
| `priority_fee.max_microlamports` | Cap on the bid per compute unit. `0` = no cap. | `0` | `100000`. A cap limits what a busy cluster can add to the cost of a transaction. |
| `priority_fee.min_microlamports` | Bid when there is no recent data. | `1` | `1` |
| `priority_fee.poll_interval_ms` | How often the price is read. | `1000` | `1000` |
| `priority_fee.per_account` | Prices each transaction from the accounts it writes. | `false` | `true` |
| `priority_fee.account_cache_ms` | Reuse time of that price. | `2000` | `2000` |
| `priority_fee.account_timeout_ms` | Longest wait for that price. | `250` | `250` |
| `send_waits_for_receipt_ms` | After a send, waits this long for the receipt to be readable. | `0` | `2000` |
| `iterative_consolidate_high_heap` | Uses fewer Solana transactions for some large calls. | `false` | `true` |
| `measure_unlimited_log` | Lets estimates handle events larger than the default log limit. Turn on only when your nodes keep the full log and Hercules has `reject_truncated_logs` on. | `false` | `true` |
| `solana_v1_sender_bound_id` | Returns the wallet-bound id for Solana-wallet transactions. | `false` | `true` |
| `solana_v1_sender_bound_id_slot` | The same slot as in Hercules. | unset | registration slot |
| `emulate_pre_instructions` | Lets a request include Solana instructions that run first. Needs `read_pool_enabled`. | `false` | `true` |

### Transactions that fail on chain

| Setting | What it does | Default | Kit |
|---|---|---|---|
| `refuse_failed_payload_resubmit` | Refuses a signed transaction that already failed on chain (`-32003`). | `false` | `true` |
| `failed_payload_ttl_secs` | How long it is refused. | `86400` | default |
| `failed_payload_max_entries` | How many are remembered. | `100000` | default |
| `sender_failure_cooldown` | Pauses a sender after repeated on-chain failures. | `false` | `false` |
| `sender_failure_threshold` | Failures that start the pause. | `3` | default |
| `sender_failure_window_secs` | Window they are counted in. | `600` | default |
| `sender_cooldown_secs` | Length of the pause. | `600` | default |

## Stops and node errors

| Setting | What it does | Default | Kit |
|---|---|---|---|
| `shutdown_drain_ms` | On a stop, finishes the requests and sends in progress for at most this many milliseconds, then exits ([page 10](10-running-it.md#stop-or-restart-the-proxy)). The container stop time must be longer. `0` = off. | `0` | `35000` |
| `transport_errors_as_internal` | Answers `-32603`, with no `data`, when the Solana node gives no answer. | `false` | `true` |

With the kit's settings a Solana node that gives no answer is `-32603`. A send that timed out may have landed, so look up its receipt before you send it again.

## Reads

| Setting | What it does | Default | Kit |
|---|---|---|---|
| `get_logs_max_block_range` | Widest block range for `eth_getLogs` without an address. Wider is `-32005`. | no limit | `10000` |
| `get_logs_max_block_range_with_address` | Range for queries that name an address. Above 50000 needs `get_logs_index_bounds`. | the line above | `100000` |
| `get_logs_max_concurrent` | Log queries at once. | no limit | `8` |
| `logs_by_block_hash` | `eth_getLogs` takes a `blockHash` and answers with the logs of that block. Off, it ignores `blockHash` and reads from `fromBlock` to `toBlock`, which are `latest` when not given. | `false` | `true` |
| `strict_filters` | Filters and subscriptions never skip a range. | `false` | `true` |
| `finalized_safe_tags` | Serves the `safe` and `finalized` block tags. | `false` | `true` |
| `refuse_historical_state` | Rome keeps no per-block state: state reads answer with the latest state. On: a read of an old block is refused instead. | `false` | `true` |
| `historical_state_window_blocks` | How far behind the head a state read may name. | `1000` | default |
| `redact_upstream_errors` | Hides URLs and keys from error messages. | `false` | `true` |
| `redact_keeps_revert_data` | Keeps revert data when redacting. | `false` | `true` |
| `redact_panic_payloads` | Keeps URLs and keys out of crash output. | `false` | `true` |

A misspelled top-level key is ignored without an error. Compare your file with the template, and read the switch values the proxy logs at start.

Next: [First transactions](09-first-transactions.md).

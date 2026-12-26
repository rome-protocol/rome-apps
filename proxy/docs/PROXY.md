# Proxy — architecture, configuration & tuning

The operational reference for the Rome proxy (`rome-apps/proxy`): the JSON-RPC endpoint
that fronts a Rome chain. This document explains how the proxy behaves under load (the
read/write paths, the write-lane pool, the mempool batcher, the confirmation backend) and
how to size and tune it.

Source references are given as `file:line`; line numbers drift, so confirm against the
current tree.

> For the multi-DoTx envelope on the SDK side see `rome-sdk` `rome-evm-client::tx::batch`.
> Sender version (SIMD-0385 `v1`/`legacy`) is boot-gate-selected — not a proxy config knob;
> see `tx_v1_gate_active` in `proxy/src/config.rs`.

---

## 1. What the proxy does

Users point standard Ethereum tooling (`ethers`, `viem`, Hardhat, Foundry) at the proxy (`:9090`) and
it speaks plain `eth_*` JSON-RPC. Internally it serves two kinds of work that **must not
contend**:

- **Reads** (`eth_call`, `eth_estimateGas`, `rome_emulateCallAccounts`, `eth_getLogs`, …) —
  synchronous SVM emulation against Solana account state, or Postgres reads for logs/blocks.
- **Writes** (`eth_sendRawTransaction`) — lease a payer, emulate to resolve the Solana account
  list, submit to Solana, and **wait for confirmation** before returning the tx hash.

**Invariant:** a hash returned from `eth_sendRawTransaction` means the tx is already
Solana-confirmed, never "accepted but pending". No code path may return a hash before
confirmation.

---

## 2. Request paths and isolation

| | Read path | Write path |
|---|---|---|
| Methods | `eth_call`, `eth_estimateGas`, `rome_emulate*`, logs/blocks | `eth_sendRawTransaction` |
| Work | SVM emulation / Postgres | emulate → submit → confirm |
| Resource pool | `resource_factory_fake` — **non-draining**, leases nothing | `resource_factory` — **the write lanes** (drains) |
| Connection | fresh RPC client per call | shared submit client (`solana.rpc_url`(+`rpc_urls`)) |
| Optional pool | `read_pool_enabled` (default **on**) → dedicated low-priority thread pool | async runtime workers |

Isolation guarantees (`proxy/README.md` "How the read and write lanes work"):

- Read and write resource pools are **distinct mutexes** — a read can never exhaust or poison
  the write lanes.
- With `read_pool_enabled: true` (the default), read emulation runs on a dedicated pool niced
  low, so a read burst can't starve submit/confirm. Writes get CPU right-of-way via `nice`
  (effective on Linux under CPU **shares**, not a hard quota).
- **Fresh client per read** (`proxy/src/config.rs`): `get_account_storage()` builds a new
  `RpcClient` per account fetch. This is deliberate — a prior change cached one client and the
  RPC dropped it on idle, so the next emulation reused a dead socket and hung. Submit/confirm
  was never on that cached client.

---

## 3. Write lanes (the payer pool)

The write pool is the `ResourceFactory` (`rome-sdk` `rome-evm-client/src/resources.rs:116`):

```
ResourceFactory(Arc<Mutex<Vec<ResourceItem>>>)
```

It is built from the `payers` config (`resources.rs:119` `from_payers`). For a payer with a
`fee_recipients` list, `ResourceItem::from_payer` (`resources.rs:89-99`) produces **one
`ResourceItem` per fee_recipient**, all sharing that payer's keypair. So:

> **lanes = number of payers × fee_recipients per payer**

Example: 16 payers × 32 fee_recipients = **512 lanes**, drawing Solana fees from **16
keypairs**. (`number_holders` is the alternative `ResourceType` — N holder lanes, no
fee_recipient.) A payer entry must set **exactly one** of `fee_recipients` / `number_holders`
(`resources.rs:49-55`).

**`get()` busy-yields when the pool is empty** (`resources.rs:136-156`):

```rust
pub async fn get(&self) -> ProgramResult<Resource> {
    loop {
        { let mut lock = self.0.lock()?;
          if !lock.is_empty() { /* take one at random, drain it, return */ } }
        tracing::debug!("no available resourced, yielding");
        tokio::task::yield_now().await;   // ← spin while exhausted
    }
}
```

A leased lane is returned to the pool when its `Resource` drops. **One lane is held for the
full duration of a write** — emulate → submit → confirm — see `client_state_advance.rs:139`
(`send_transaction`) and `:191` (`send_pack`). This is the load-bearing fact for tuning §6.

---

## 4. Mempool batching (multi-DoTx packing)

Default-off. Configured by the top-level `batching` block (`config.rs:73-74`); absent ⇒
`None` ⇒ the per-tx path only. When present, concurrent `eth_sendRawTransaction` calls that
are already blocked awaiting confirmation are **coalesced** into one Solana tx (a `DoTxBatch`
carrying up to `max_pack_size` EVM txs). It never returns a hash early — it only changes
*how* concurrently-waiting txs reach Solana (`batcher.rs:9-12`).

### 4.1 Knobs (`batching.rs`)

| Key | Default | Cap | Meaning |
|---|---|---|---|
| `max_pack_size` | **4** (`batching.rs:39`) | — | max EVM txs per Solana pack |
| `max_pack_bytes` | **1232** (`:42`) | 1232 | composed Solana-tx size cap; clamped to protocol 1232 |
| `max_pack_cu` | **1_400_000** (`:45`) | 1.4M | compute units per pack; clamped to protocol 1.4M |
| `pack_concurrency` (**PC**) | **1** (`:48`) | — | number of packer threads draining the intake queue |
| `pack_fill_timeout_ms` | **0** (`:51`) | — | backlogged pack's wait-to-gather window; 0 = submit on drain |
| `intake_capacity` | **1024** (`:54`) | — | bounded intake queue; full ⇒ **backpressures** (never drops) |
| `account_read_retries` | **0** (off) | 3 (clamped in the SDK) | extra attempts for a pack-path account read (the reads that build a pack) that fails with HTTP 502, 503 or 504, or a connection reset or refused; any other error is not retried. Passed to the SDK as `PackLimits.account_read_retries` |

`to_pack_limits()` (`batching.rs:66-73`) clamps `max_bytes`/`max_cu` to `PackLimits::solana()`
so an operator misconfig can't exceed the protocol caps; `max_count` passes through.

### 4.2 How the coalescer works (`batcher.rs`)

- `Batcher::new(...)` spawns **`pack_concurrency` packer threads** over one shared
  `Arc<Mutex<receiver>>` intake queue (`batcher.rs:82-97`).
- Each thread loops: lock the receiver → `collect_group` → **unlock** → `submit_group`
  (the slow Solana submit+confirm runs without the lock, so PC packs confirm in parallel)
  (`batcher.rs:152-171`).
- `collect_group` (`batcher.rs:117-144`) is **backlog-driven**: block for the first job,
  instant-drain whatever is already queued (up to `max_pack_size`), and **only** wait the
  fill window if the instant-drain already found **≥ 2** jobs (`group.len() >= 2`,
  `batcher.rs:134`). A lone tx never waits → idle traffic pays no added latency.
- `submit_group` → `RealBatchBackend` → `RomeEVMClient::send_pack` (`batcher.rs:45-52`),
  which **leases one lane** for the pack (`client_state_advance.rs:191`).

- **A panic in `submit_group` never kills a lane.** Each group's submit runs in its own task
  (`submit_group_guarded`); if it panics (for example an emulation RPC 503 behind a handler
  `expect`), every caller in that group gets `batch submit outcome unknown (internal error);
  check the receipt or resend the same signed tx`, one `ERROR` line is logged with a fixed text and
  the group size (never the panic payload), and the lane
  carries on. The message says "unknown" because some txs in the group may
  already be on chain; a client that re-signs at a fresh nonce could send twice. The pool stays
  at `pack_concurrency`.
- Metrics: `rome_proxy_batcher_packers_live` (gauge, should equal `pack_concurrency`),
  `rome_proxy_batcher_packer_panics_total` (caught panics) and
  `rome_proxy_batcher_dropped_requests_total` (requests answered `batcher dropped the request`).
  Alert on a live gauge below `pack_concurrency`, or on a rising panic counter.

**Consequence:** packs only form under genuine intake backlog. If the packer threads drain the
queue faster than requests arrive, every group is size 1 and there is no packing — regardless
of `max_pack_size`.

### 4.3 The PC ↔ lanes coupling (the thing to get right)

`PC` (drain threads) and `lanes` (the payer pool) are **distinct knobs**, but they meet at
`get()`: each active packer thread leases one lane for its whole pack. So when **more than
`lanes` packer threads are concurrently submitting**, the excess threads find the pool empty
and busy-spin in `get()` (`resources.rs:153`) → a futex / `__pv_queued_spin_lock` storm that
burns CPU instead of doing useful emulation.

> **Blocking threads follow `pack_concurrency`.** Pack builds run
> on tokio's blocking pool. The proxy sets the runtime's `max_blocking_threads` to
> `max(512, pack_concurrency + 256)` when batching is on (512, tokio's default, otherwise), so
> packs cannot take every blocking thread; the remaining 256 or more serve pg reads, the
> in-process emulator (`eth_call` / `eth_estimateGas`) and DNS. Startup logs one `INFO` line with
> the chosen cap. Every other runtime setting is tokio's default.

> **Sizing rule: keep `pack_concurrency` ≤ lanes.** To run more packer threads, grow lanes by
> adding fee_recipients (e.g. 16 payers × 48 = 768) — **not** more payers. fee_recipients cost
> nothing on Solana (the payer pays the fee) and the gas they accumulate funnels back to driver
> funding. Adding payers only matters if you need more *SOL-paying* capacity, which is rarely
> the binding constraint.

Running more packer threads than lanes therefore lowers throughput rather than raising it:
the surplus threads spin in the pool lock instead of emulating.

---

## 5. Confirmation backend (`solana.confirm`)

`eth_sendRawTransaction` blocks until the tx confirms. Backend selected by `solana.confirm.mode`
(`confirm.rs`):

| Field | Default | Meaning |
|---|---|---|
| `mode` | `poll` (`confirm.rs:103`) | `poll` \| `ws` \| `hybrid` |
| `poll_interval_ms` | 200 | poll cadence |
| `timeout_ms` | 30000 | per-confirm deadline |
| `ws_url` / `ws_urls` | — / `[]` | ws endpoint(s); non-empty `ws_urls` wins (`confirm.rs:146`) |
| `ws_connections` | 1 | concurrent ws conns per endpoint |
| `on_ws_fail` | `poll` | ws mode: fall back to batched poll while ws is down, or `error` |
| `race` / `route.{single,parallel,iterative,default}` | `false` / `None` | hybrid tuning |

**`ws` mode** uses a single shared `logsSubscribe` stream — steady-state it issues **zero**
poll RPCs and falls back to batched poll only if the stream drops (`on_ws_fail: poll`).

**Use `poll`.** A node's `logsSubscribe` can also report transactions that were only simulated
(reported on Agave 4.5: [agave#17692](https://github.com/anza-xyz/agave/issues/17692)), so in `ws` and
`hybrid` mode a notification does not prove that a send landed. `poll` reads
`getSignatureStatuses`, in batches of up to 256 pending sends.

**Confirmed-commitment floor.** With `commitment: confirmed`, confirmation lands about two
slots after submission, so a single `eth_sendRawTransaction` round-trip is roughly
emulation (a few hundred ms) plus two slot times, on the order of one second on a typical
cluster. This floor is a *chain* property: it cannot be lowered without a weaker commitment
(which would break the hash-means-confirmed invariant) or faster slots. Latency above the
floor under load is queue wait (§6).

---

## 6. Sizing & tuning

**Throughput is the product of two rates:** `EVM TPS ≈ Solana-tx rate × pack factor`. With a
**blocking** driver (each client waits for its receipt before sending the next), these trade
off and the total is bounded by the closed loop:

> `EVM TPS ≈ concurrent clients ÷ round-trip latency`

What this means in practice:

- **`PC > lanes` is the cliff** — it doesn't add throughput, it adds spin. Keep `PC ≤ lanes`.
- **More packing ≠ more TPS under a blocking driver.** Lowering `PC` deepens the backlog so
  packs fill, but fewer concurrent confirms lower TPS and raise p50 latency (each pack also
  emulates its members in sequence before submit). Packing reduces
  the *Solana-tx count* (great for validator load / cost), but to raise *TPS* you must raise
  the Solana-tx rate — i.e. more concurrent clients and/or more nodes (`solana.rpc_urls`), not
  a `PC` tweak.
- The healthy regime is **`PC = lanes`** (max concurrent confirms with zero spin) on enough
  Solana nodes to carry the Solana-tx rate.

**Multi-node submission:** list extra nodes in `solana.rpc_urls` (`config.rs:124-129`) —
the tower round-robins submission across them, lifting the Solana-tx ceiling.

---

## 7. Measuring the pack factor (do this on-chain)

The pack factor is **how many EVM txs ride in one Solana tx**. Measure it from chain, not from
derived tables or logs:

```bash
# 1. pick busy slots in the run window
psql ... -c "SELECT slot_number, COUNT(*) FROM evm_tx_sol_tx
             WHERE slot_number > <start> GROUP BY slot_number ORDER BY 2 DESC LIMIT 5;"
# 2. for sigs in those slots, count rome-evm (DoTx) instructions per Solana tx
getTransaction <sig> {encoding: jsonParsed, maxSupportedTransactionVersion: 0}
  → count message.instructions where programId == <rome-evm program id>
# pack factor = mean(DoTx instructions per Solana tx)
```

**Two metrics that will mislead you:**

- **`evm_tx_sol_tx` shows 1:1 even when packing happens.** The indexer maps only the *first*
  DoTx of a multi-DoTx Solana tx, so the DB structurally cannot show pack > 1. Do not infer "no packing" from `maxpack = 1` in the DB.
- **`accepted_EVM / grep -c "Sending tx"` overstates.** The proxy log line under-counts real
  submits, inflating the ratio relative to the on-chain value.

The on-chain DoTx-per-tx count is the only reliable measure.

---

## 8. Tuning checklist

- **Lanes** = payers × fee_recipients. Check the live pool with `rome_getResources`.
- **Keep `pack_concurrency` ≤ lanes.** Grow lanes by adding fee_recipients, not payers.
- **Expect a latency floor** of roughly emulation plus two slots (§5); anything above it
  under load is queueing.
- **Raise throughput** with more concurrent clients and more Solana submission nodes
  (`solana.rpc_urls`), not by lowering `pack_concurrency`.
- **Measure the pack factor on-chain** (§7), not from the database or logs.
- **Funding:** Solana fees come from the payer keypairs (associated-token-account creation
  is the main SOL consumer); gas collected by the fee_recipients is separate.
- Re-measure after every image upgrade; behavior depends on the SDK and cluster.

---

## 9. Full configuration reference

One config file (YAML/JSON) via `-c <path>` or `PROXY_CONFIG`. Telemetry is configured
separately by env vars (see `proxy/README.md`).

### Top-level `ProxyConfig` (`proxy/src/config.rs`)

| Key | Type | Default | Purpose |
|---|---|---|---|
| `solana` | object | — | Solana connectivity + confirm (below) |
| `program_id` | base58 | — | rome-evm program id |
| `chain_id` | u64 | — | Rome chain id |
| `payers` | list | — | **write lanes** — see §3 |
| `proxy_host` | socket | — | JSON-RPC bind (`:9090`) |
| `ethereum_storage` | object | — | indexer storage (`pg_storage` / `in_memory`); `pg_storage` also takes `pg_reads_off_workers`, `get_logs_index_bounds` and `connection.statement_timeout_sec` — §9.1 |
| `gas_price_mul` | f64 | — | gas-price multiplier |
| `track_gas` | bool | `false` | gas-consumption tracking |
| `price_manager` | object | none | gas-price source: `atlas_book`, `rome_dex_pool`, `meteora_damm_v1_pool`, `meteora_damm_v2_pool`, `fixed` or `hermes_api`, with an optional `fallback` — [`GAS_PRICE_POOLS.md`](GAS_PRICE_POOLS.md) |
| `priority_fee` | object | absent ⇒ **on** with defaults (quiet-cluster bid `min_microlamports`; `enabled: false` to opt out) | Solana priority-fee (cu_price) bid — see below |
| `max_connections` | u32 | **derived** | inbound jsonrpsee cap; omit ⇒ half the `RLIMIT_NOFILE` soft limit, floored at 100 |
| `max_batch_size` | u32 | `1000` | max calls per JSON-RPC batch; over-limit batches are rejected whole. Use a lower value (e.g. `100`) on public endpoints |
| `read_pool_enabled` | bool | **`true`** (`read_pool_on()` → `unwrap_or(true)`) | dedicated read-emulation pool; set `false` to run inline |
| `metrics_host` | socket | none | Prometheus `/metrics` sidecar |
| `jito_bundler` | object | none (off) | Jito bundle plumbing (default-off) |
| `batching` | object | none (off) | mempool batching — §4 |
| `get_logs_max_block_range`, `get_logs_max_block_range_with_address`, `get_logs_max_concurrent`, `strict_filters` | — | off or unset | log query limits and filter behaviour — §9.1, §9.2 |
| `send_waits_for_receipt_ms`, `finalized_safe_tags`, `redact_upstream_errors`, `redact_keeps_revert_data`, `redact_panic_payloads`, `measure_unlimited_log`, `iterative_consolidate_high_heap`, `emulate_pre_instructions`, `pre_instruction_limits`, `pre_instruction_profiles`, `refuse_historical_state`, `historical_state_window_blocks`, `solana_v1_sender_bound_id`, `solana_v1_sender_bound_id_slot` | — | off or unset | §9.1 |
| `refuse_failed_payload_resubmit` | bool | **`false`** (off) | a payload that failed **on-chain** is remembered and the same payload is refused (`-32003`) before any Solana tx is sent; emulation failures are never recorded |
| `failed_payload_ttl_secs` | u64 | `86400` | how long a failed payload stays refused |
| `failed_payload_max_entries` | usize | `100000` | cap on remembered payloads (oldest evicted first) |
| `sender_failure_cooldown` | bool | **`false`** (off) | after N on-chain failures from one sender within W, refuse that sender (`-32003`) for a cooldown, before anything is sent |
| `sender_failure_threshold` | u32 | `3` | N: failures that trip the cooldown |
| `sender_failure_window_secs` | u64 | `600` | W: sliding window the failures are counted in |
| `sender_cooldown_secs` | u64 | `600` | how long a tripped sender is refused |

The two guards (`refuse_failed_payload_resubmit`, `sender_failure_cooldown`) are in memory and per
proxy process (lost on restart). They cover `eth_sendRawTransaction`,
`rome_sendUnsignedTransaction` and `rome_relayUnsignedV1`. With
`refuse_failed_payload_resubmit` on, a payload that is still being processed is also refused
(`-32003`, reason `payload_in_flight`). When a guard is on, the send runs in its own task, so a
client that closes the connection mid-request does not stop the failure from being recorded.
A landed failure that is out of compute budget, or that is the proxy payer's own shortfall, is
remembered per payload but not counted toward the sender cooldown. The cooldown counts failures
that have landed; enable it together with the payload switch.

Metrics: `rome_proxy_guard_refusals_total{reason}` (reason is `failed_payload_resubmit`,
`payload_in_flight` or `sender_cooldown`) and `rome_proxy_onchain_failures_recorded_total{route}`.

### 9.1 Settings behind switches

Every setting in this table except `statement_timeout_sec` is off or unset by default, and with
it absent the proxy behaves as it did before the setting existed. Switch one setting on at a
time and check real sends and reads after each. The settings implemented in the SDK (storage,
indexer and Solana client keys) are described in full in
[`rome-sdk/docs/PROXY_STORAGE_AND_PRICE_SETTINGS.md`](https://github.com/rome-protocol/rome-sdk/blob/main/docs/PROXY_STORAGE_AND_PRICE_SETTINGS.md).

| Key | Where in the YAML | Default | What it does |
|---|---|---|---|
| `get_logs_max_block_range` | top level | unset (no cap) | Span cap, in blocks, for `eth_getLogs` and `eth_getFilterLogs`. A wider query fails with `-32005`. |
| `get_logs_max_block_range_with_address` | top level | unset | Span cap for those queries when they name at least one address; it replaces `get_logs_max_block_range` for them. A value above 50,000 needs `get_logs_index_bounds` (§9.2). |
| `get_logs_max_concurrent` | top level | unset | Most `eth_getLogs` / `eth_getFilterLogs` queries that run at once; one more is refused with `-32005`, `too many concurrent log queries, retry`. With `strict_filters` on, filter polls and log subscriptions share the limit. A slot frees when the database read ends, even if the client dropped the request. Size it below the database pool (`max_connections`). |
| `strict_filters` | top level | `false` | A filter keeps its `toBlock`, `eth_getFilterChanges` and subscriptions move their cursor only after a successful read, one poll of a filter runs at a time, a poll reads at most the span cap and halves its range on a too-many-results error. |
| `send_waits_for_receipt_ms` | top level | `0` | A successful `eth_sendRawTransaction` re-reads the receipt every 50 ms for up to this many milliseconds before it returns the hash. The hash is returned either way; a read error or timeout never fails the send. Suggested: `2000`. |
| `finalized_safe_tags` | top level | `false` | `eth_getLogs` and `eth_newFilter` resolve `finalized` and `safe` through the SDK, and the SDK serves both tags in its block methods. Off: the two log methods treat them as `latest`, and the block methods refuse them. |
| `redact_upstream_errors` | top level | `false` | An error whose message or data holds `://`, a configured upstream host or a configured upstream secret is replaced whole: fixed message, code kept, `data` dropped. The original goes to the proxy log, redacted. |
| `redact_keeps_revert_data` | top level | `false` | With the key above: the database name of a `postgres://` URL does not count as a secret, and a revert (code 3) keeps its `data` when the data itself is clean. |
| `redact_panic_payloads` | top level | `false` | Replaces Rust's default panic hook: one line per panic to stderr with a fixed text and the location, nothing from the payload. Panics are contained as before. |
| `measure_unlimited_log` | top level | `false` | CU and heap are measured with no limit on the Solana program log, so an event line above the 10 KB log limit does not break the estimate. Turn it on only when the RPC nodes record the full log and Hercules has `reject_truncated_logs` on. |
| `iterative_consolidate_high_heap` | top level | `false` | The iterative planner also consolidates legs whose heap peak is above the headroom line. |
| `ethereum_storage.pg_reads_off_workers` | `pg_storage` | `false` | Runs Postgres reads on the blocking pool instead of a tokio worker. |
| `ethereum_storage.get_logs_index_bounds` | `pg_storage` | `false` | Faster `eth_getLogs` over wide ranges (§9.3). |
| `ethereum_storage.pg_read_max_in_flight` | `pg_storage` | unset (no limit) | Most Postgres reads in flight at once. A read past the limit fails at once with `too many database reads in flight (limit N), retry shortly` instead of queueing. `0` is also no limit. |
| `ethereum_storage.pg_read_max_wait_ms` | `pg_storage` | unset | With the key above and `pg_reads_off_workers` on: a read that has waited longer than this, in milliseconds, for a worker and a connection is abandoned without running. Unset or `0`: only the pool's connection timeout bounds the wait. |
| `ethereum_storage.get_logs_max_logs` | `pg_storage` | unset (no limit) | Most matching logs one `eth_getLogs` returns; more is an error, never a shortened answer (§9.2). `0` is also no limit. |
| `ethereum_storage.get_logs_max_response_bytes` | `pg_storage` | unset (no limit) | The same for an estimate, in bytes, of the JSON size of the matching logs (§9.2). `0` is also no limit. |
| `ethereum_storage.receipt_log_index_fix` | `pg_storage` | `false` | A receipt's `logIndex` equals the one `eth_getLogs` returns. Changes reads only. |
| `ethereum_storage.connection.statement_timeout_sec` | `pg_storage` | `60` | Server-side limit, in seconds, on one query of the proxy's Postgres pool. `0` disables it. |
| `solana.single_account_reads_via_multiple` | `solana` | `false` | Reads one emulation account with `getMultipleAccounts`, so a node error stays a transport error and the read retry can tell it from a missing account. |
| `solana.failover`, `solana.confirm.poll_on_ws_drop` | `solana` | off | Solana RPC failover (§9.4). |
| `emulate_pre_instructions`, `pre_instruction_limits`, `pre_instruction_profiles` | top level | off | `opts.preInstructions` (§9.5). |
| `refuse_historical_state`, `historical_state_window_blocks` | top level | `false`, `1000` | Refuse state reads at old blocks (§9.6). |
| `solana_v1_sender_bound_id`, `solana_v1_sender_bound_id_slot`, `ethereum_storage.solana_v1_old_id_lookup` | top level / `pg_storage` | off | Sender-bound ids of Solana-wallet transactions (§9.7). |
| `logs_by_block_hash`, `ethereum_storage.fill_block_fields`, `shutdown_drain_ms`, `transport_errors_as_internal` | top level / `pg_storage` | `false`, `false`, `0`, `false` | Logs by block hash, block fields, drain on stop, node errors as `-32603` (§9.8). |

Hercules settings that go with these (`storage.pg_reads_off_workers`, `index_head_slot`,
`finalize_after_recheck` and the block parser switches) are in
[`hercules/README.md`](../../hercules/README.md).

### 9.2 `eth_getLogs` limits

| Limit | Set by | What the caller sees |
|---|---|---|
| Block span, query names no address | `get_logs_max_block_range` | `-32005`, `eth_getLogs block range too wide: …` |
| Block span, query names an address | `get_logs_max_block_range_with_address`, else the key above | the same |
| Result rows | fixed at 50,000 transaction rows (not a setting) | `-32005`, `get_logs query returned more than 50000 results — narrow the block range or filters`. Never a silent cut. |
| Matching logs | `ethereum_storage.get_logs_max_logs` (unset: no limit) | `-32005`, `get_logs query returned more than N logs — narrow the block range or filters`. Never a silent cut. |
| Size of the matching logs | `ethereum_storage.get_logs_max_response_bytes` (unset: no limit) | `-32005`, `get_logs query returned more than N bytes of logs — narrow the block range or filters`. Never a silent cut. |
| Query time | `ethereum_storage.connection.statement_timeout_sec` | the query is cancelled and the call returns an error |
| Response size | 10 MB (the JSON-RPC server's default) | `-32008`, `Response is too big` |

The span caps are checked before the logs query runs. With `get_logs_index_bounds` off, the
query reads every block of the window to find its slot bounds, so an address cap far above
50,000 blocks is practical only with it on. `statement_timeout_sec` bounds every query.

```yaml
get_logs_max_block_range: 10000
get_logs_max_block_range_with_address: 100000
ethereum_storage:
  type: "pg_storage"
  pg_reads_off_workers: true
  get_logs_index_bounds: true
  connection:
    database_url: "<database url>"
    max_connections: 16
    statement_timeout_sec: 30
```

### 9.3 Turning `get_logs_index_bounds` on

- It is exact only where Hercules runs `parse_mode: single_state_slot_aligned` (the block number
  is the Solana slot). Keep it off on `single_state` chains.
  `get_logs_index_bounds_guard: true` makes the proxy check this at start and refuse to start
  if a block number differs from its slot.
- Apply the SDK migrations `2026-11-04-000000` and `2026-11-04-000001` first (the
  `apply_migrations` entry point of the image does). The proxy does not wait for them: with the
  setting on and the first one missing, every `eth_getLogs` fails.
- To roll back, set it to `false` and restart the proxy.

### 9.4 RPC failover

`solana.failover` keeps `rpc_url` as the primary and uses the `urls` listed only while it fails;
see section 1.13 of the SDK settings document for the rules and the metrics.

```yaml
solana:
  rpc_url: "<primary node>"
  failover:
    enabled: true
    urls: ["<fallback node>"]   # ordered, never the primary; may carry a key
  confirm:
    mode: poll                  # with ws (see §5 first): also ws_url: "<primary ws>" and poll_on_ws_drop: true
```

The start-up log states whether failover is on and prints hosts only. With
`redact_upstream_errors` on, fallback URLs are redacted from errors like the primary. The price
source and the priority-fee poll read the primary only.

### `priority_fee` — Solana priority fee (cu_price)

> The fee model (units, how `cu_price` relates to EVM tips, estimate versus actual
> charge) is documented in
> [`rome-sdk/docs/PRIORITY_FEE.md`](https://github.com/rome-protocol/rome-sdk/blob/main/docs/PRIORITY_FEE.md).
> This section is the configuration reference.

Default **on**. With no `priority_fee` block the proxy polls
`getRecentPrioritizationFees` and bids the p90 value of the recent fee window as
`cu_price`. When every sample in the window is zero (a quiet cluster) the bid is
`min_microlamports`; it rises under real contention. Set **`enabled: false`** to turn the feature
off entirely (no bid, no charge). The real-CU gas estimate is independent of this block.

| Key | Type | Default | Purpose |
|---|---|---|---|
| `enabled` | bool | `true` | Master switch. `false` disables the priority-fee bid entirely. |
| `cu_price_percentile` | u8 | `90` | Percentile of the recent cluster fee window used as the bid. |
| `max_microlamports` | u64 | `0` | Cap on the bid in µlamports per CU. `0` means uncapped; a value above 0 clamps the polled `cu_price`. |
| `min_microlamports` | u64 | `1` | Bid when the recent-fee window is empty or all zero, or the first poll fails. With `per_account`, also the floor of the per-account bid. |
| `poll_interval_ms` | u64 | `1000` | Poll cadence for the recent-fee window (about one slot). |
| `per_account` | bool | `false` | Price each transaction from the accounts it writes; an error, a timeout or an empty reply uses the cluster price. |
| `account_cache_ms` | u64 | `2000` | How long one per-account price is reused. |
| `account_timeout_ms` | u64 | `250` | Longest wait for the per-account lookup before the cluster price is used. |

Example with a cap that bounds operator exposure:

```yaml
priority_fee:
  enabled: true
  cu_price_percentile: 90
  max_microlamports: 1000
  min_microlamports: 1000
  poll_interval_ms: 1000
```

At startup the proxy logs the effective settings
(`priority-fee: enabled (bid p90, cap … µlam/CU [0=uncapped], min floor … µlam/CU, …ms poll)` and
`priority-fee: per_account …, account_cache_ms …, account_timeout_ms …`).
`eth_maxPriorityFeePerGas` and `eth_feeHistory` reflect the live bid and return `0` when
`cu_price` is 0 or the feature is disabled.

### `solana` + `solana.confirm` — §5. `payers[]` (`PayerConfig`, `resources.rs:24-29`):
`payer_keypair` (path), and exactly one of `fee_recipients` (list) **or** `number_holders` (u64).

---

### 9.5 `opts.preInstructions` (`emulate_pre_instructions`)

Account discovery that sees the Solana instructions which run before the call in the same
transaction (for example `CreateIdempotent` for an ATA, then `ActivateAta`, then the
`DoTxUnsigned`). Both methods take an optional last param `opts`:

```json
{ "preInstructions": [
    { "programId": "<base58>",
      "keys": [ { "pubkey": "<base58>", "isSigner": false, "isWritable": true } ],
      "data": "<base64>" }
  ],
  "profile": "<name>" }
```

- `rome_emulateCallAccounts(call, payer, opts?)`: the call is emulated over the state after the
  instructions. The answer is the same account list as without `opts`; only the call's accounts
  are returned, never the instructions' own accounts.
- `rome_composeExternalDepositV1(solanaPubkey, amount, opts?)`: the deposit is emulated over the
  state after the instructions and the returned v1 transaction carries them, in order, before the
  Deposit. Its compute limit is the deposit's estimate plus the instructions' measured use.
- The shape is the `@solana/web3.js` `TransactionInstruction`: base58 `programId` and `pubkey`,
  base64 `data`. `isSigner` and `isWritable` default to `false`; `keys` and `data` may be
  omitted.

| Rule | Value |
|---|---|
| Instructions per request | at most `max_instructions` (default 8, ComputeBudget ones included) |
| Accounts / data per instruction | at most `max_accounts_per_instruction` (default 16) / 4096 bytes |
| Distinct data accounts per request | at most `max_distinct_accounts` (default 16) |
| Account size | an account over `max_account_bytes` (default 16 KiB), or all of them over `max_total_bytes` (default 64 KiB), is refused; so is an instruction that leaves an account over `max_account_bytes` |
| Programs allowed | System, SPL Token, Token-2022, Associated Token Account and the profile's `added_programs`; the Rome program only for `ActivateAta`. ComputeBudget instructions are accepted and skipped. Anything else is refused before any account is read |
| Compute | `max_cu` (default 1.4M) in total across the instructions |
| Revert | if the call reverts after the instructions, the answer is the code-3 revert error, never an account list |

The settings may be at or below these fixed ceilings: 8 instructions, 32 accounts per
instruction, 32 distinct accounts, 64 KiB per account, 256 KiB in total, 1.4M CU; a profile may
add at most 4 programs (each at most 2 MiB of code). The proxy does not start with a value above
them, or with an unknown key.

**Profiles.** A request is held to one profile (the programs it may use and its limits):
`opts.profile` when given (`default` or a name from `pre_instruction_profiles`; any other name is
`-32602`), else the profile whose `contracts` hold the call's `to`, else the built-in default
(`pre_instruction_limits`). Anyone can name any profile, so every profile must be safe for every
caller. A profile with no `limits` takes `pre_instruction_limits`; a profile that sets only some
keys gets the SDK default for each key it leaves out. Example: `proxy-config.example.yml`.

The pre-instruction work runs on the read pool, so `emulate_pre_instructions: true` with
`read_pool_enabled: false` stops the proxy at start-up. A bad input, a refused program or
account, a size or CU bound and a failed instruction are `-32602` (the message names the limit
and the setting); a revert is code `3`; a failed account read is `-32000` (`-32603` with
`transport_errors_as_internal`, when the node gave no answer: §9.8). With the switch off a request
that carries `preInstructions` gets `-32602`; a request without them is unchanged.

### 9.6 Refusing old blocks (`refuse_historical_state`)

Rome keeps no per-block state, so `eth_getBalance`, `eth_call`, `eth_getCode`,
`eth_getTransactionCount` and `eth_getStorageAt` answer with the latest state whatever block
they are given. With the switch on:

- `latest`, `pending`, `safe`, `finalized` and an empty argument are answered as before.
- A block number more than `historical_state_window_blocks` behind the head is refused with
  `-32000`, before any emulation. So are `earliest` (unless the head is within the window), a
  block hash older than the window and an unknown block hash.
- An argument that does not parse, or a failed head read, is answered as before.

The counter `rome_proxy_historical_state_refusals_total{method}` counts refusals.

### 9.7 Sender-bound id of Solana-wallet transactions

With these settings on, the EVM tx id of a Solana-wallet send or compose is bound to the wallet:
`keccak256("RomeSolanaV1TxId" || signing_hash || wallet pubkey)`, where
`signing_hash = keccak256(0x02 || body)` is what the wallet signs. With them off the id is the
signing hash. `rome_composeUnsignedIterativeV1` and `rome_composeUnsignedAtomicV1` always return
the id as `evmTxHash`.

| Setting | Where | Does |
|---|---|---|
| `rollup_indexer.block_parser.solana_v1_sender_bound_id_slot` | Hercules | From this slot on, a Solana-wallet transaction is stored under the bound id. The same value on every indexer of a chain. |
| `ethereum_storage.solana_v1_old_id_lookup` | proxy, `pg_storage` | A lookup that finds nothing by its id also tries it as a signing hash, and answers when it maps to exactly one transaction. |
| `solana_v1_sender_bound_id`, `solana_v1_sender_bound_id_slot` | proxy, top level | Sends and composes return the bound id once the latest indexed slot reaches the slot. The slot must equal the indexer's. |

Order to turn it on:

1. Apply the SDK migration `2026-11-18-000000`.
2. `solana_v1_old_id_lookup: true` in every proxy, before the slot.
3. The same slot, still ahead of the chain, on every indexer.
4. `solana_v1_sender_bound_id` and `solana_v1_sender_bound_id_slot` in the proxies.

To go back: turn `solana_v1_sender_bound_id` off first, then unset the slot on the indexers.

---

### 9.8 Block-hash logs, block fields, shutdown drain and node errors (all off by default)

| Key | Where | Default | On |
|---|---|---|---|
| `logs_by_block_hash` | top level | `false` | `eth_getLogs` with `blockHash` answers with the logs of exactly that block, with the address and topic filters. `blockHash` with `fromBlock` or `toBlock`, or a value that is not a `0x` 32-byte hex hash, is `-32602`. A hash that names no block is `-32000 unknown block`, never an empty list. A `null` `blockHash` counts as absent. Filters and subscriptions are not changed. Off: `blockHash` is ignored and the latest block answers. |
| `fill_block_fields` | `ethereum_storage` (`pg_storage` only) | `false` | A receipt's `logsBloom` is the bloom of its logs. A block with transactions has the bloom of all their logs (one more query), and `transactionsRoot` and `receiptsRoot` `0x00..01`: markers, not tries, so that clients such as go-ethereum's `ethclient` accept the block (they compare a root only with the empty-list root); `ethclient` still returns an error for a block with a deposit, which is shown as type `0x0` with `gasPrice: null`. A block without transactions is unchanged. Applies to blocks by number and by hash, receipts, block receipts and `newHeads`. Computed on read: nothing stored changes, no reindex. |
| `shutdown_drain_ms` | top level | `0` (off) | On SIGTERM or SIGINT the proxy closes its listening socket, lets the requests in progress and their sends finish, and exits `0` when they are done or when this many milliseconds have passed, logging how many were left. Idle connections are closed at once. While it is set, each send runs in its own task, so it ends even if its client disconnects. `/healthz` on `metrics_host` answers `503` during the drain. **The container stop time must be longer than this value** (for example `stop_grace_period`), or the process is killed first. Set `ethereum_storage.pg_reads_off_workers: true` with it: without that, a slow database read can hold the exit past the limit. Off, as before: nothing handles SIGTERM, so it ends the process at once, except as process 1 of a container, which ignores it and is killed when the stop time ends; ctrl-c ends it with an error. |
| `transport_errors_as_internal` | top level | `false` | A connect error, timeout, io error, HTTP 5xx or HTTP 429 from the Solana node reaches the client as `-32603`, `Solana node request failed`, with no `data`. This includes a revert that a precompile made of a failed account read, and a handler that panicked on one (the connection is answered, not closed). The cause is logged at `warn`, except for a handler that panicked on the request's own task (`eth_estimateGas`, for one): then only the panic line is logged, without the cause when `redact_panic_payloads` is on. Reverts, emulation errors, Solana program errors and JSON-RPC error answers of the node (for example preflight `-32002`, unhealthy `-32005`) are unchanged. Nothing is retried. A send that times out may still have landed, so check the transaction's receipt before treating it as failed; when the confirmation of an `eth_sendRawTransaction` times out, the answer stays `-32000` and names the Solana signature. `rome_isCompatible` can still answer `-32000`. Off: as before. |

The effective values are logged at start-up (`logs_by_block_hash=... shutdown_drain_ms=... transport_errors_as_internal=...`
and `ethereum_storage.fill_block_fields=...`).

## 10. References

| Topic | Source |
|---|---|
| ProxyConfig struct + init wiring | `proxy/src/config.rs:28-99`, `:115-` |
| Batching config + clamping | `proxy/src/batching.rs` |
| Coalescer (collect_group, packer_loop) | `proxy/src/batcher.rs` |
| Confirm backend | `proxy/src/api/.../confirm.rs` |
| Write lanes / payer pool | `rome-sdk` `rome-evm-client/src/resources.rs:116-156` |
| Lane lease per write | `rome-sdk` `rome-evm-client/src/client_state_advance.rs:139,191` |
| Config field quickstart | [`../README.md`](../README.md) |
| Annotated example config | [`../proxy-config.example.yml`](../proxy-config.example.yml) |

**Verify before assuming:** config defaults drift — reconfirm against `config.rs` /
`batching.rs` at HEAD, and re-measure on the current image before relying on numbers.

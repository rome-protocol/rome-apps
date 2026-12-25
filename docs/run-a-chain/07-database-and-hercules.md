# 7. Database and Hercules

## Database

PostgreSQL holds the indexed chain: Solana blocks, EVM blocks, receipts and logs. Hercules writes it. The proxy reads it.

The image carries the schema migrations. Run them before Hercules and the proxy, and again on every upgrade. The starter kit's `migrate` service does this.

```bash
docker compose up -d postgres
docker compose run --rm migrate
```

Expected: a listing of `./migrations`, then one `Running migration ...` line for each new migration. A second run prints no `Running migration` line.

Check:

```bash
docker compose exec -T postgres psql -U rome -d rome -tAc 'select count(*) from __diesel_schema_migrations'
```

Expected: at least `30`.

With your own PostgreSQL server, set `DATABASE_URL` for `migrate` and `database_url` in both config files. Use TLS if the database is on another host.

## Start slot

`start_slot` is where Hercules begins when the database is empty. Set it to the **registration slot** from `get-rollups`.

After that, Hercules continues from the last slot in the database. Changing `start_slot` later does nothing until you empty the database.

## Parse mode

`rollup_indexer.block_parser.parse_mode` sets how blocks are numbered. **Choose before the first start and never change it.**

| Value | Block numbers |
|---|---|
| `single_state_slot_aligned` | Block number = Solana slot. One block per slot, empty slots included, skipped slots are holes. Two indexers give the same numbers and hashes. **Use this.** |
| `single_state` | Blocks are numbered in order as Hercules produces them. |

## Providers

- `block_loader.client.providers`: your node. Add more nodes if you have them.
- `block_loader.client.emergency_providers`: used when the providers in the first list cannot serve. Put a provider with full history here. It is your way back after a long stop.

A provider with a smaller log limit can return a cut log. With `reject_truncated_logs` on, Hercules then does not record that transaction and writes an error line. It does not record it wrong.

Hercules asks each provider `getFirstAvailableBlock` every 15 s; one failed or refused answer marks it offline until the next good one. With the same URL in both lists, both go offline together and loading pauses; after 30 s with no provider Hercules exits and Docker restarts it. A repeated URL is no backup. For the proxy it is no backup either: it warns at start that failover stays off.

## Admin port

`admin_rpc` answers `inSync`, `lastIndexedSlot`, `lastSolanaStorageSlot` and `lastEthereumStorageSlot`. With a `block_producer` configured it also has methods that **write**. Never publish this port. The starter kit binds it inside the container only.

## Start and check

```bash
docker compose up -d hercules
docker compose logs -f hercules
```

After about 10 seconds the loader starts. Check the progress:

```bash
docker compose exec -T hercules curl -s http://127.0.0.1:8000 -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"lastIndexedSlot"}'
solana slot --url <SOLANA_RPC_URL> --commitment confirmed
```

Expected: `{"jsonrpc":"2.0","result":<slot>,"id":1}`. The slot grows. After the catch-up it stays close to the second command's slot.

**Catch-up.** When Hercules is behind, it loads as fast as your node answers: on Solana devnet with the kit's settings (v0.9.0, December 2026) about 65 slots a second. Measured through a forwarder, that was about 350 requests a second, about 23% of them refused. Hercules retries; calls through the proxy can fail meanwhile ([page 10](10-running-it.md#common-errors)). If your node refuses requests, set `block_loader.batch_size` lower in `templates/hercules-config.yml` and [apply it](10-running-it.md#change-a-setting). At `4` the same node refused none, at about 55 slots and 245 requests a second.

## Settings

The full file is [`templates/hercules-config.yml`](../../examples/run-a-chain/templates/hercules-config.yml). "Kit" is the value in the template.

| Setting | What it does | Default | Kit |
|---|---|---|---|
| `start_slot` | First slot for an empty database. | required | registration slot |
| `admin_rpc` | Admin listen address. | required | `127.0.0.1:8000` |
| `mode` | `Indexer` follows the chain. `Recovery` rechecks stored slots. | `Indexer` | `Indexer` |
| `indexing_interval_ms` | Pause of the loader and parser when caught up. | `400` | `100` |
| `block_loader.program_id` | Program whose transactions are loaded. | required | your program id |
| `block_loader.commitment` | Commitment of loaded blocks. | required | `confirmed` |
| `block_loader.batch_size` | Slots loaded per pass. | `128` | `64` |
| `block_loader.block_retries` | Retries of a block read. | `100` | `100` |
| `block_loader.tx_retries` | Retries of a transaction read. | `100` | `100` |
| `block_loader.retry_int_sec` | Seconds between retries. | `1` | `1` |
| `block_loader.index_head_slot` | Loads through the newest confirmed slot. | `false` | `true` |
| `block_loader.finalize_after_recheck` | Rechecks a slot's blocks before marking it finalized. | `false` | `true` |
| `block_loader.finalize_interval_ms` | Runs the finalized update at least this often. | off | `5000` |
| `block_loader.index_cpi_rome_calls` | Keeps transactions that call your chain from another Solana program. Must equal the parser's setting. | `false` | `true` |
| `block_loader.refetch_truncated_logs` | Reads a transaction with a cut log once more from the first providers. | `false` | `false` |
| `storage.pg_reads_off_workers` | Runs database reads on the blocking thread pool. | `false` | `true` |
| `storage.one_leg_per_evm_tx` | Records the Solana signature of every EVM transaction in a shared Solana transaction. | `false` | `true` |
| `storage.connection.max_connections` | Database pool size. | `32` | `16` |
| `storage.connection.connection_timeout_sec` | Wait for a pool connection. | `60` | `30` |
| `rollup_indexer.index_head_slot` | Parses through the newest stored slot. | `false` | `true` |
| `rollup_indexer.reorg_cursor_never_forward` | A reorg never moves the parser forward past unparsed slots. | `false` | `true` |
| `rollup_indexer.max_slot_history` | Slots the parser keeps in memory. PostgreSQL rows are not deleted. | unset | `4096` |
| `block_parser.chain_id` | Your chain. | required | your chain id |
| `block_parser.parse_mode` | Block numbering. | required | `single_state_slot_aligned` |
| `block_parser.per_instruction_tx_result` | Each EVM transaction gets only its own logs, result and gas. | `false` | `true` |
| `block_parser.index_cpi_rome_calls` | Indexes calls made by another Solana program. Needs the line above. | `false` | `true` |
| `block_parser.rome_program_logs_only` | Reads only log lines written by the rome-evm program. | `false` | `true` |
| `block_parser.reject_truncated_logs` | Does not record a transaction whose log was cut. | `false` | `true` |
| `block_parser.solana_v1_sender_bound_id_slot` | From this slot, a transaction signed by a Solana wallet gets an id bound to that wallet. | unset | registration slot |
| `block_parser.settle_deposit_synthesis.enable_slot` | From this slot, an inbound bridge settlement appears as a deposit transaction. | required inside the block (no block: off) | registration slot |
| `block_parser.settle_deposit_synthesis.gas_mint_decimals` | Decimals of your gas mint. | required inside the block | your decimals |
| `block_producer.type` | Block producer. | none | `single_state` |

Rules:

- Forward-only settings apply to slots indexed after you turn them on. Turn them on before the first start, as the kit does.
- `solana_v1_sender_bound_id_slot` here and in the proxy **must be the same number**.

Next: [Proxy](08-proxy.md).

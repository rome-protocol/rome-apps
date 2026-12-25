# 10. Running it

## Metrics

The proxy serves Prometheus metrics on `metrics_host`:

| Metric | Meaning |
|---|---|
| `rome_proxy_rpc_requests_total{method,status}` | Requests, `status` is `success` or `error`. |
| `rome_proxy_rpc_duration_seconds{method}` | Latency histogram. |
| `rome_proxy_rpc_in_flight{method}` | Requests in progress. |
| `rome_proxy_onchain_failures_recorded_total{route}` | On-chain failures recorded while the guards are on. |
| `rome_proxy_guard_refusals_total{reason}` | Sends refused by the guards. |
| `rome_proxy_historical_state_refusals_total{method}` | Old-block reads refused. |
| `rome_solana_failover_active{node}` | `1` for the node in use. `node="0"` is `rpc_url`. Only with failover on. |

`GET /healthz` answers `200` while the process serves.

Hercules has no metrics endpoint in this image. Watch its admin RPC (`lastIndexedSlot`, see [page 7](07-database-and-hercules.md)) and its log.

Both services can also send OpenTelemetry data: set `ENABLE_OTEL_METRICS=true` or `ENABLE_OTEL_TRACING=true` and `OTLP_RECEIVER_URL` in `.env`, then `docker compose up -d`.

For debug lines set both `LOG_LEVEL=debug` and `LOG_FILTER=debug` (or a module filter such as `info,rome_evm_client=debug`, which shows Hercules' reads and retries) in `.env`, then `docker compose up -d`. That [recreates the proxy](#stop-or-restart-the-proxy).

## Alerts

These thresholds are examples. Set your own from your traffic.

| Alert when | Threshold | First thing to check |
|---|---|---|
| Hercules stops moving | `lastIndexedSlot` does not change for 3 minutes | Hercules log, node health |
| Hercules is behind | more than 1000 slots behind the confirmed slot for 10 minutes | node load, provider limits |
| A payer is low | below 5 SOL warn, below 3 SOL page | fund it |
| Proxy serves nothing | no requests for 15 minutes on a chain that has traffic | proxy log |
| Proxy errors | more than 10% of requests for 5 minutes | proxy log, node |
| Proxy is slow | p99 latency above 5 s for 5 minutes | node and confirmation latency |
| On the fallback node | `rome_solana_failover_active{node="0"}` is `0` | your node |
| A cut log | Hercules logs `Log truncated` | the node's log limit |
| A service restarts again and again | more than 5 restarts in an hour | its log |

Payer balances are not in the metrics. Check them from cron:

```bash
for k in keys/payer*.json; do
  echo "$k $(solana balance "$(solana-keygen pubkey "$k")" --url <SOLANA_RPC_URL>)"
done
```

## Change a setting

The proxy and Hercules read their config once, at start. `docker compose up -d` does not restart a container when only the content of a config file changed. The old value then stays in use, with no error.

1. Change the value in `.env` (price, node URLs, fee recipients) or the setting in `templates/`.
2. Write the config files again:

   ```bash
   ./render.sh
   ```

3. Restart the service that reads the value: `proxy`, `hercules`, or both (for example after a new node URL). If you restart the proxy, first [stop its traffic](#stop-or-restart-the-proxy).

   ```bash
   docker compose restart proxy
   ```

4. Check:

   ```bash
   export RPC=http://127.0.0.1:9090   # your RPC_BIND and RPC_PORT
   docker compose logs --tail 50 proxy
   ./smoke.sh --read-only
   cast gas-price --rpc-url "$RPC"    # after a price change
   ```

   Expected: the log shows no error, the smoke script ends with `0 failed`, and the gas price is the new one ([page 4](04-gas-token.md#price-sources) has the formula).

Some values in `.env` are used by Compose itself: `ROME_APPS_VERSION`, `ROME_APPS_NETWORK`, `KEYS_UID`, `KEYS_GID`, `RPC_BIND`, `RPC_PORT`, `METRICS_PORT`, `LOG_FILTER`, `LOG_LEVEL` and the three OpenTelemetry values. Apply those with `docker compose up -d`, which recreates the proxy: [stop its traffic](#stop-or-restart-the-proxy) first. A `restart` does not pick them up.

Do not change `POSTGRES_PASSWORD` in `.env` alone. The database keeps the password it was created with. Do not change the settings that [page 7](07-database-and-hercules.md) says to choose once.

## Stop or restart the proxy

The proxy does not finish requests in progress when it stops. This holds for `docker compose restart`, `stop`, `down`, and an `up -d` that recreates it. First stop traffic to port 9090 at your reverse proxy and wait until the requests in progress are done. Afterwards, look up each transaction that got no answer with `eth_getTransactionReceipt`, and send it again if it has no receipt.

## Backups

- **Keys.** Offline and encrypted. Without the payer keys you cannot recover the rent in their holder accounts.
- **Database.** Back it up daily:

  ```bash
  docker compose exec -T postgres pg_dump -U rome -Fc rome > rome-$(date -u +%F).dump
  ```

  Expected: a non-empty file. Test a restore into a second database, then drop it. `<DATE>` is the date in the file name.

  ```bash
  docker compose exec -T postgres createdb -U rome rome_restore
  docker compose exec -T postgres pg_restore -U rome -d rome_restore --exit-on-error < rome-<DATE>.dump
  docker compose exec -T postgres psql -U rome -d rome_restore -tAc 'select count(*) from eth_block'
  docker compose exec -T postgres dropdb -U rome rome_restore
  ```

  Expected: the third command prints the number of blocks in the backup.

  The database can also be rebuilt from Solana, from `start_slot`. That needs a provider that still has all the blocks, and it takes a long time. Do not rely on it as your only backup.
- **Config.** `.env`, the templates and your changes to them.

## Upgrades

Run the **same version** of proxy and Hercules. The kit sets both from `ROME_APPS_VERSION`. `ROME_APPS_NETWORK` stays the same on an upgrade.

1. Read the release notes.
2. Back up the database.
3. Set the new `ROME_APPS_VERSION` and `PROGRAM_GIT_HASH` in `.env`. If the release changes a template or adds a setting, make that change too.
4. [Stop the proxy's traffic](#stop-or-restart-the-proxy). Then apply: `./render.sh`, `docker compose pull`, then `docker compose up -d`. Migrations run first, then the services.
5. Check:

   ```bash
   export RPC=http://127.0.0.1:9090   # your RPC_BIND and RPC_PORT
   ./preflight.sh
   ETH_KEYSTORE_ACCOUNT=deployer ETH_PASSWORD=<PASSWORD_FILE> ./smoke.sh
   ```

   The account is the one of [page 9](09-first-transactions.md#7-run-the-smoke-script). `./smoke.sh --read-only` needs none and sends nothing.

Do not assume that a migration can be undone. To go back, set the old version. If the old version does not start, restore the backup.

Rome upgrades the on-chain program. Each program build has a matching release of the services. After an upgrade of the program or of your services, check which build is on chain:

```bash
curl -s "$RPC" -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"rome_buildInfo"}' | jq -r .result.program.git_hash
```

Expected: the program build that Rome named for the release you run. `./smoke.sh` makes the same comparison with `PROGRAM_GIT_HASH`. If they differ, move to the release Rome names.

`rome_isCompatible` compares only the major and minor version numbers, which can stay the same across releases. `"result":false` means the services do not fit the program. `true` does not prove that they are the right release.

## RPC failover

- **Proxy.** `solana.failover`: after 2 failed calls it moves to the fallback. After 2 healthy probes it moves back.
- **Hercules.** `emergency_providers`: used when the first providers cannot serve.

Test it once before you need it: stop the proxy's path to your node on devnet and watch `rome_solana_failover_active`.

## Common errors

| Message | Cause | Fix |
|---|---|---|
| `v1 gate (...) not active on this cluster` | The cluster or node does not have SIMD-0385 active. | Use a cluster and node version that do. |
| `503` or `429` from your node in the proxy or Hercules log, or a call that fails with `rpc client error ... Status(503` | A request limit of the node or provider, most often during a catch-up. Hercules retries and logs few of these. Without a second provider the proxy does not retry a 503: that call fails. With one, it sends the call once more to the fallback, and after 2 failed calls in a row it stays there until your node is healthy again ([RPC failover](#rpc-failover)). | Check the limit and the refused requests on the node's side. Send the call again. If Hercules is catching up, lower `block_loader.batch_size` ([page 7](07-database-and-hercules.md#start-and-check)). |
| `chain_id is not registered: <id>` | Wrong program id, chain id or cluster. | Run `get-rollups` with the same values. |
| `Gas_price is less than the minimum value: a < b` | The price moved, or the client set it too low. | Ask `eth_gasPrice` again. Send with `--legacy`. |
| `fee_recipients or holders expected` | A payer entry has both or neither. | Set exactly one. |
| `Failed to open payer keypair file` | Path or permissions. | Check `./keys` and `KEYS_UID`, `KEYS_GID`. |
| `bind source path does not exist: .../config/...` or `.../keys` | The config was not rendered, or `keys/` does not exist. | Create the keys ([page 6](06-keys-and-funding.md)), then run `./render.sh`. |
| `Error: Failed to read config file`, and under `Caused by:` the line `Is a directory (os error 21)` | Docker made a directory where the config file belongs. A short mount (`./file:/path`) does that when the file is missing. | `docker compose down`, then `sudo rm -r config`, `./render.sh`, `docker compose up -d`. |
| `password authentication failed for user "rome"` | The database was created with another password, for example by an earlier devnet run. | Put that password back in `.env`. If the database is from devnet and this is mainnet, see [the start of the guide](README.md). |
| The proxy stops at start on the price source | A pool cannot be read and has no `fallback`. | Fix the pool address, or add a `fallback`. Then [apply the change](#change-a-setting). |
| Sends succeed, no receipts | Hercules is behind or stopped. | `lastIndexedSlot`, Hercules log. |
| Sends fail, payers low | No SOL. | Fund the payers. |
| `index_cpi_rome_calls requires block_parser.per_instruction_tx_result` | One Hercules setting without the other. | Set both, then [apply the change](#change-a-setting). |

## When you ask for help

Send the release version, the program id, your chain id, the failing Solana signature or EVM hash, and the log lines. Remove API keys and passwords first.

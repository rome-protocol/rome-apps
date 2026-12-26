# 3. Solana node

Your stack needs a Solana RPC node that keeps transaction history and full program logs. A plain default node is not enough.

## Start flags

Start from Anza's guide for an RPC node, for your cluster. Keep the cluster's `--known-validator`, `--entrypoint` and `--expected-genesis-hash` values from the Solana docs. Make sure these flags are set:

```bash
agave-validator \
  --identity /home/sol/validator-keypair.json \
  --ledger /mnt/ledger \
  --accounts /mnt/accounts \
  --no-voting \
  --private-rpc \
  --full-rpc-api \
  --enable-rpc-transaction-history \
  --enable-extended-tx-metadata-storage \
  --log-messages-bytes-limit 2000000 \
  --limit-ledger-size 100000000 \
  --rpc-port 8899 \
  --rpc-bind-address <PRIVATE_IP> \
  --known-validator <PUBKEY> \
  --entrypoint <HOST:PORT> \
  --expected-genesis-hash <HASH>
```

| Flag | Why the stack needs it |
|---|---|
| `--full-rpc-api` | Enables `getBlock`, `getTransaction`, `getSignaturesForAddress`, `sendTransaction` and the rest of the full API. |
| `--enable-rpc-transaction-history` | Lets the node answer for past blocks and transactions. Hercules reads both. |
| `--enable-extended-tx-metadata-storage` | Stores program logs and inner instructions with each transaction. Hercules builds receipts and EVM logs from them. |
| `--log-messages-bytes-limit` | The Solana default keeps only 10,000 bytes of log per transaction. A large EVM event passes that, the log is cut, and the indexer cannot record the transaction correctly. Use 2,000,000. |
| `--limit-ledger-size` | How much history the node keeps, in shreds. |
| `--private-rpc`, `--rpc-bind-address` | Keeps the RPC off the public internet. |

The node's WebSocket listens on the RPC port plus one (8900).

The log limit applies to blocks the node processes after it starts with the flag. It does not repair blocks that are already stored. Set it before your chain's first transaction.

## History retention

Hercules starts at your registration slot. If it is stopped for longer than your node keeps blocks, your node can no longer serve the gap.

- With `--limit-ledger-size 100000000`, one devnet node held about two days of blocks. This is one measurement. Your node will differ.
- Give Hercules a second provider with full history as `emergency_providers` ([page 7](07-database-and-hercules.md)).
- Start Hercules soon after registration.

## RPC methods the stack calls

`getAccountInfo`, `getMultipleAccounts`, `getBalance`, `getMinimumBalanceForRentExemption`, `getSlot`, `getFirstAvailableBlock`, `getBlock`, `getSignaturesForAddress`, `getTransaction`, `getLatestBlockhash`, `sendTransaction`, `getSignatureStatuses`, `getRecentPrioritizationFees`, and also:

- `getHealth`: the proxy's failover probe calls it on `rpc_url` every 5 seconds when `solana.failover` is on. The kit turns failover on. If the method is blocked, the proxy moves to the fallback node and stays there.
- `isBlockhashValid`: the CLI's `deposit` calls it while it waits for its transaction.
- the WebSocket `logsSubscribe`: the proxy, only when `solana.confirm.mode` is `ws` or `hybrid`. The kit uses `poll` ([page 8](08-proxy.md#solana)).

If your node or provider allows only listed methods, allow all of these. `preflight.sh` and the Solana command-line tools also call `getVersion`.

The stack does not call `getProgramAccounts`. You do not need account indexes.

## Health check

```bash
curl -s http://<NODE>:8899 -H 'content-type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"getHealth"}'
```

Expected:

```json
{"jsonrpc":"2.0","result":"ok","id":1}
```

A node that is behind returns an error instead. This shows how far behind it is (`devnet` or `mainnet-beta` is the reference):

```bash
solana catchup <NODE_IDENTITY_PUBKEY> http://<NODE>:8899 --url devnet
```

The starter kit's `preflight.sh` checks the methods, the WebSocket and, as far as RPC allows, the log limit. **No RPC method reports the log limit.** A simulated transaction does not show it either. Check the flag on the node itself:

```bash
ps -eo args | grep -o -- '--log-messages-bytes-limit [0-9][0-9]*'
```

Expected: `--log-messages-bytes-limit 2000000`. The smoke test on [page 9](09-first-transactions.md) then proves it end to end with a large event.

## A hosted RPC instead

A hosted RPC provider can stand in for your node on **devnet**, and serve as the failover and backfill provider on mainnet. Check these points first, then run `preflight.sh` against it:

- **Log limit.** It is a node setting. You cannot change it on a hosted endpoint. Unless the provider states that it keeps longer logs, assume 10,000 bytes. A large EVM event is then cut.
- **Rate limits.** With the kit's settings and no user traffic (Solana devnet, v0.9.0, December 2026) the services make about 41 requests a second, about 3.5 million a day: about 34 a second from Hercules (3.0 million a day) and 7 from the proxy (0.6 million). Hercules asks for every slot and reads every transaction of the rome-evm program, those of other chains on the program too, so the number grows with their traffic and yours. A catch-up after a stop needs much more, see [page 7](07-database-and-hercules.md#start-and-check). Your node or your provider plan must allow this. Do not use the free public endpoints (`api.devnet.solana.com`, `api.mainnet-beta.solana.com`) to run a chain.
- **History.** Ask how far back `getBlock` and `getSignaturesForAddress` go.
- **WebSocket.** `preflight.sh` checks that it answers. With the kit's `confirm.mode: poll` the proxy does not use it.
- **API keys.** A key in the URL ends up in config files. Protect them. The proxy has `redact_upstream_errors` and `redact_panic_payloads` to keep URLs out of error messages.

Next: [Gas token](04-gas-token.md).

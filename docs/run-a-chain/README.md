# Run your own Rome chain

A Rome chain is an EVM chain that runs inside a Solana program. This guide is for a team that runs its own chain: its own Solana RPC node, database, indexer, JSON-RPC proxy and gas token.

Read the pages in order.

1. [Overview](01-overview.md)
2. [What you need](02-requirements.md)
3. [Solana node](03-solana-node.md)
4. [Gas token](04-gas-token.md)
5. [Registration](05-registration.md)
6. [Keys and funding](06-keys-and-funding.md)
7. [Database and Hercules](07-database-and-hercules.md)
8. [Proxy](08-proxy.md)
9. [First transactions](09-first-transactions.md)
10. [Running it](10-running-it.md)

The starter kit with Docker Compose, config templates and check scripts is in [`examples/run-a-chain`](../../examples/run-a-chain/README.md).

Do the whole guide on Solana devnet first. Then repeat it on mainnet-beta.

**Do not reuse the devnet database for mainnet.** Run mainnet on another host. To use the same host, delete the devnet stack and its database first:

```bash
docker compose down -v     # in the starter kit. Deletes the database.
```

A second copy of the kit in another directory is not enough. The Compose project name is fixed (`rome-chain`), so both copies use the same database. With the devnet database, Hercules continues from the last devnet slot and ignores the new `START_SLOT`. It can then wait with no error. With a new `POSTGRES_PASSWORD`, the migrations cannot log in. `./preflight.sh` checks the slots in the database.

In this guide, "Default" means what the code does when the setting is absent. "Kit" means the value in the starter kit. Limits, sizes and alert levels are examples: set them for your traffic.

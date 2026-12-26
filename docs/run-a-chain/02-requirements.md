# 2. What you need

## Machines

| Machine | Runs | Sizing |
|---|---|---|
| Stack host | proxy, Hercules | 4 vCPU / 16 GB RAM for one chain. Size it for your traffic. |
| Database | PostgreSQL 18 | Size it for your traffic. On mainnet, use high availability and backups. |
| Solana RPC node | Agave validator, not voting | See below. |

For a devnet trial, the database can run on the stack host. The starter kit does that.

Keep the Solana node on its own machine. Its port range and its disk and memory use get in the way of other services.

### Solana node

One measurement each from two Solana **devnet** RPC nodes (August 2026):

| | Node A | Node B |
|---|---|---|
| Machine | 16 cores, 186 GiB RAM, two 1.7 TB NVMe disks | 24 cores / 48 threads, 377 GiB RAM, two 3.5 TB NVMe disks |
| Accounts database | 363 GB | 363 GB |
| Ledger | 392 GB, with about two days of blocks kept | 53 GB, shortly after its first start |
| Validator process memory | 44 GB | 37 GB |

The NVMe disks hold the ledger and the accounts.

Mainnet-beta is much heavier than devnet. Size a mainnet node from Anza's published hardware requirements for RPC nodes, not from the numbers above.

Database size grows with your chain's history. Hercules does not delete old rows. Watch the disk.

## Ports

| Port | Service | Who may reach it |
|---|---|---|
| 9090 | proxy JSON-RPC and WebSocket | your users, through your TLS reverse proxy |
| 9091 | proxy `/metrics` and `/healthz` | your monitoring only |
| 8000 | Hercules admin RPC | nobody outside the host. It has methods that write. |
| 5432 | PostgreSQL | proxy and Hercules only |
| 8899 | Solana RPC | proxy, Hercules, CLI only |
| 8900 | Solana WebSocket | proxy and `preflight.sh` only |
| validator gossip and data ports (`--dynamic-port-range`) | Solana node | the Solana cluster |

## Software

| What | Version |
|---|---|
| Agave on the RPC node | 4.5.0 or later |
| PostgreSQL | 18 |
| Docker with Compose v2 | current |
| `git`, `curl`, `jq`, `openssl`, `envsubst` (package `gettext`) | current |
| Solana CLI (`solana`, `solana-keygen`) | current |
| Foundry (`cast`, `forge`) for the examples | the commands were tried with 1.5.1 |
| `spl-token`, to create and inspect the gas mint ([page 4](04-gas-token.md)) | current |
| Node.js with `npm`, to name the gas token ([page 4](04-gas-token.md#add-the-name-and-symbol)) and deploy the wrapper factory ([page 9](09-first-transactions.md#contracts-most-apps-need)) | current |
| `python3`, to wrap the gas token ([page 9](09-first-transactions.md#wrap-your-gas-token)) | current |
| rome-apps image | `ghcr.io/rome-protocol/rome-apps:<VERSION>-<NETWORK>`, for example `v0.9.1-testnet`. Rome tells you the version, and it goes into `.env`. The network is `testnet` or `mainnet`, the build of the program ([page 5](05-registration.md#the-image-tag)). |

Where to get them:

- `solana`, `solana-keygen` and `spl-token` are in the `solana-release` archive at <https://github.com/anza-xyz/agave/releases> (tried: 4.5.2).
- Foundry: <https://github.com/foundry-rs/foundry/releases/tag/v1.5.1>.
- Node.js LTS: <https://nodejs.org/en/download>.
- Docker: <https://docs.docker.com/engine/install/>.

The services send only Solana version 1 transactions (SIMD-0385). The cluster must have that feature active. The proxy checks it at start and stops if it is not. The preflight script checks it too.

## What to have ready

- A chain id that is not in use. Check [chainlist.org](https://chainlist.org), and [check it on the program](05-registration.md#before-you-send-check-your-chain-id-on-the-program). Pick a number below 2^52 so wallets accept it.
- The gas token mint on the right cluster ([page 4](04-gas-token.md)).
- A TLS certificate and a domain for the JSON-RPC endpoint.
- A second Solana RPC provider for failover ([page 3](03-solana-node.md)).

Next: [Solana node](03-solana-node.md).

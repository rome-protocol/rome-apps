# 1. Overview

## The pieces

```
  wallets, apps, ethers / viem / cast
                |  Ethereum JSON-RPC (:9090)
                v
  +-------------------------+          +-----------------------+
  |          proxy          |  reads   |      PostgreSQL       |
  | simulates calls, builds |<---------| blocks, receipts, logs|
  | and signs Solana txs    |          +-----------------------+
  +-------------------------+                      ^
                |                                  | writes
                |                      +-----------------------+
                |  send, read accounts |       Hercules        |
                |                      |       (indexer)       |
                v                      +-----------------------+
  +-------------------------+   read blocks and    |
  |   your Solana RPC node  |<---------------------+
  +-------------------------+        transactions
                |
  Solana cluster: the rome-evm program holds your chain's state
```

- **rome-evm program.** A Solana program that executes EVM transactions. Balances, code and storage are Solana accounts. Source: [rome-protocol/rome-evm](https://github.com/rome-protocol/rome-evm). Several chains share one program. Balances, code and storage are kept per chain id.
- **Proxy.** Speaks Ethereum JSON-RPC. It emulates each call, builds the Solana transaction, signs it with your payer keys and waits for Solana to confirm it. A returned transaction hash means the transaction is confirmed on Solana.
- **Hercules.** Reads Solana blocks and the program's transactions. It writes Ethereum-style blocks, receipts and logs to PostgreSQL.
- **CLI.** Admin commands: list chains, create treasury accounts, deposit gas, manage holder accounts.
- **Your gas token.** An SPL token. Users pay gas in it. On your chain it is the native coin, with 18 decimals.

## Who does what

| Rome | You |
|---|---|
| Registers your chain id and gas mint in the program. | Run the Solana node, PostgreSQL, Hercules and the proxy. |
| Deploys and upgrades the rome-evm program. | Create and control the gas token. |
| Tells you the program id, the release that matches it and its program build. | Create, fund and protect all keys. |
| | Choose the price source, monitor, back up, upgrade. |

## What is permanent

- **The chain id.** Once registered on a program, it cannot be registered again.
- **The gas mint.** It is bound to the chain id at registration.

The program has no instruction that changes or removes a registration. Decide both with care. Try the whole setup on devnet first.

Some indexer choices are also effectively permanent. The block numbering mode is one of them. See [page 7](07-database-and-hercules.md).

Next: [What you need](02-requirements.md).

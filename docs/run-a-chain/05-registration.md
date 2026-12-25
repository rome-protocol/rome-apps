# 5. Registration

Only Rome can register a chain. The program accepts the registration instruction from one key that Rome holds.

## Before you send: check your chain id on the program

Registration is permanent. So check first that no chain on the program has your chain id.

- Devnet program: `RPTWwELXAY4KC9ZPHhaxp7Sq1hHtU3HNEgLbSegCcWf`. This read works with the image `ghcr.io/rome-protocol/rome-apps:v0.9.0-testnet`.
- Mainnet-beta: Ask Rome for the program id before you choose a chain id.

```bash
docker run --rm --entrypoint ./cli ghcr.io/rome-protocol/rome-apps:v0.9.0-testnet \
  -p <PROGRAM_ID> -u <SOLANA_RPC_URL> get-rollups
```

Expected: the line `Get rollups`, then one line for each chain on the program, and none with `chain: <CHAIN_ID>,`. The container must be able to reach the RPC URL.

Also look in Rome's public chain list, <https://github.com/rome-protocol/rome-registry>.

## What to send Rome

| Item | Example |
|---|---|
| Solana cluster | `devnet` or `mainnet-beta` |
| Chain id | `<CHAIN_ID>` |
| Gas mint address on that cluster | `<GAS_MINT>` |
| Single state | `true` |

Send these four values to your contact at Rome Protocol. If you have none yet, use this form: <https://forms.gle/FTqouv1govNVEC9U7>.

The mint must already exist on that cluster. Registration reads it.

**Check the mint before you send it.** Registration binds it to your chain id permanently, and it does not check for a transfer hook or a transfer fee. In [`examples/run-a-chain`](../../examples/run-a-chain/README.md):

```bash
SOLANA_RPC_URL='<SOLANA_RPC_URL>' GAS_MINT=<GAS_MINT> ./preflight.sh --mint
```

Expected: `0 failed`. It proves [the three mint rules](04-gas-token.md#mint-rules-the-program-enforces). Read every `WARN` line.

## What Rome returns

- the **program id**,
- confirmation that the chain is registered,
- the **release version** of the rome-apps image that matches the program. It goes in `.env` as `ROME_APPS_VERSION`,
- the **program build** of that release: the `git_hash` of the on-chain program. It goes in `.env` as `PROGRAM_GIT_HASH`.

## The image tag

Every release has two images, one for each network build of the program:

| Program on | The program is built with | `<NETWORK>` | Image |
|---|---|---|---|
| Solana devnet | `testnet` | `testnet` | `ghcr.io/rome-protocol/rome-apps:<VERSION>-testnet` |
| Solana mainnet-beta | `mainnet` | `mainnet` | `ghcr.io/rome-protocol/rome-apps:<VERSION>-mainnet` |

`<VERSION>` is the release with its `v`, for example `v0.9.0`. There is no tag without the suffix, and no `-devnet` tag. The two images differ in the registration key compiled into them, the same as the two program builds. `get-program-build-info` below shows the build of your program. The kit takes `ROME_APPS_VERSION` and `ROME_APPS_NETWORK` from `.env`, and `./preflight.sh` compares the network with the program.

## Confirm it on-chain

The CLI is in the rome-apps image. It reads only, and needs no config file or key:

```bash
docker run --rm --entrypoint ./cli ghcr.io/rome-protocol/rome-apps:<VERSION>-<NETWORK> \
  -p <PROGRAM_ID> -u <SOLANA_RPC_URL> get-rollups
```

Expected: one line for each chain on the program. Yours looks like this:

```
OwnerInfo { chain: <CHAIN_ID>, mint: Some(<GAS_MINT>), slot: <SLOT>, single_state: true }
```

Check all four values:

- `chain` is your chain id.
- `mint` is your gas mint. If it is wrong, stop. It cannot be changed.
- `slot` is the registration slot. **Write it down.** It is `START_SLOT` for Hercules.
- `single_state` is `true`.

The container must be able to reach the RPC URL. `localhost` inside a container is the container itself.

Check the program too:

```bash
docker run --rm --entrypoint ./cli ghcr.io/rome-protocol/rome-apps:<VERSION>-<NETWORK> \
  -p <PROGRAM_ID> -u <SOLANA_RPC_URL> get-program-build-info
```

Expected: one line like this:

```
rome-evm build info: BuildInfo { version: "...", compile_datetime: "...", rustc_version: "...", cargo_cfg_feature: "...", git_hash: "<PROGRAM_GIT_HASH>" }
```

`git_hash` must be the program build that Rome named for the release. If it is not, do not start the services. Ask Rome which release matches.

`cargo_cfg_feature` is a list, for example `custom-heap,testnet`. It must name your `<NETWORK>`. If it does not, use the image of the network it does name.

`version` is not the release number. It can stay the same from one release to the next. Do not compare it with the image tag.

## Create the treasury accounts

Each chain has 64 treasury accounts in the program. Create them once, before the first contract deploy. Any funded Solana key can pay, for example a payer key. It costs about 0.022 SOL (devnet, December 2026).

The next commands use the starter kit's `cli` service. Fill in `.env`, create the keys, fund the payers and run `./render.sh` first ([kit README](../../examples/run-a-chain/README.md)).

```bash
docker compose run --rm cli -p <PROGRAM_ID> -c <CHAIN_ID> -u <SOLANA_RPC_URL> \
  -k /keys/payer1.json create-treasure
```

Expected: `treasure accounts have been created`.

Check:

```bash
docker compose run --rm cli -p <PROGRAM_ID> -c <CHAIN_ID> -u <SOLANA_RPC_URL> get-treasure-balance
```

Expected: 64 numbered lines, then totals.

Next: [Keys and funding](06-keys-and-funding.md).

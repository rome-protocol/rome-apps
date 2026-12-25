# Starter kit: run a Rome chain

PostgreSQL, the schema migrations, Hercules and the proxy of one Rome chain, with Docker Compose. Read the guide first: [`docs/run-a-chain`](../../docs/run-a-chain/README.md). Your Solana RPC node is not part of this kit.

| File | What it is |
|---|---|
| `.env.example` | Every value you fill in. |
| `templates/` | Config files of the proxy and Hercules, annotated. |
| `render.sh` | Writes `config/` from `templates/` and `.env`. |
| `docker-compose.yml` | The services. The database and the Hercules admin port are not published. |
| `preflight.sh` | Checks node, gas mint, registration, image network, payers and database. `--mint` checks only the gas mint. Sends nothing. |
| `smoke.sh` | Checks a running chain. `--read-only` sends nothing. |
| `create-token-metadata.mjs` | Names your gas token ([page 4](../../docs/run-a-chain/04-gas-token.md#add-the-name-and-symbol)). |
| `create-token-metadata.test.mjs` | Its test, without network: `node --test create-token-metadata.test.mjs`, beside the script in a `rome-solidity` checkout. |

## Order

1. Set up your [Solana node](../../docs/run-a-chain/03-solana-node.md) and your [gas token](../../docs/run-a-chain/04-gas-token.md), with its name and symbol. Check the mint before you ask for registration:

   ```bash
   SOLANA_RPC_URL='<SOLANA_RPC_URL>' GAS_MINT=<GAS_MINT> ./preflight.sh --mint
   ```

   Expected: `0 failed`.

2. [Register](../../docs/run-a-chain/05-registration.md): [check your chain id on the program](../../docs/run-a-chain/05-registration.md#before-you-send-check-your-chain-id-on-the-program), then send Rome your chain id and gas mint. Get the program id, the release version and its program build. Confirm with `get-rollups` and note the registration slot.
3. Fill in the settings. `START_SLOT` is the registration slot. `ROME_APPS_NETWORK` is `testnet` or `mainnet`, the build of the program ([page 5](../../docs/run-a-chain/05-registration.md#the-image-tag)).

   ```bash
   cp .env.example .env && chmod 600 .env
   ```

4. [Create the keys](../../docs/run-a-chain/06-keys-and-funding.md#create-the-keys) (the payer keys in `keys/`) and [fund the payers](../../docs/run-a-chain/06-keys-and-funding.md#fund-the-payers).
5. Render the config files:

   ```bash
   ./render.sh
   ```

   Expected: `wrote config/proxy-config.yml` and `wrote config/hercules-config.yml`.

6. Create the treasury accounts ([page 5](../../docs/run-a-chain/05-registration.md#create-the-treasury-accounts)).
7. Start the database and run the migrations:

   ```bash
   docker compose up -d postgres
   docker compose run --rm migrate
   ```

8. Check everything:

   ```bash
   ./preflight.sh
   ```

   Expected: `0 failed`. Read every `WARN` line. If you change `.env` to fix a `FAIL`, run `./render.sh` again: the services read `config/`, not `.env`.

9. Start:

   ```bash
   docker compose up -d
   docker compose ps -a
   ```

   Expected: `postgres`, `hercules` and `proxy` are running, `proxy` is healthy, `migrate` has exited with code 0.

10. [Fund a user and send the first transactions](../../docs/run-a-chain/09-first-transactions.md). Then run the [smoke script](../../docs/run-a-chain/09-first-transactions.md#7-run-the-smoke-script).

## Change a setting

Edit `.env` or `templates/`, run `./render.sh`, then `docker compose restart proxy` (or `hercules`). `docker compose up -d` alone keeps the old config in use. See [Change a setting](../../docs/run-a-chain/10-running-it.md#change-a-setting).

Before you restart or stop the proxy, see [Stop or restart the proxy](../../docs/run-a-chain/10-running-it.md#stop-or-restart-the-proxy).

## Stop and reset

```bash
docker compose down        # stops the services, keeps the database
docker compose down -v     # also deletes the database
```

Before you restart or stop the proxy, see [Stop or restart the proxy](../../docs/run-a-chain/10-running-it.md#stop-or-restart-the-proxy).

Before you move this host from devnet to mainnet, run `docker compose down -v`. See [the guide](../../docs/run-a-chain/README.md).

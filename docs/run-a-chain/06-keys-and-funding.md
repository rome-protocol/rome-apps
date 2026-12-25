# 6. Keys and funding

## The keys

| Key | Kind | What it can do | Where it lives |
|---|---|---|---|
| Payer keys | Solana keypairs | Sign and pay for every transaction your proxy sends. Spend their own SOL. Close their holder accounts and get that rent back. | On the stack host, readable by the proxy only. |
| Fee recipient keys | EVM keys | Spend the gas your users paid. | Offline. The proxy needs only the **address**. |
| Mint and freeze authority | Solana keys | Control your gas token. | Offline, or a multisig. |
| Deployer key | EVM key | Owns what you deploy. | Your normal contract-key process. |

The chain's pool of gas tokens sits in a token account owned by the program. No key of yours moves it directly. It moves when users deposit and withdraw.

The program also has the treasury accounts from [page 5](05-registration.md). Each EVM transaction makes your payer move a small fixed amount into one of them (`TREASURE_LAMPORTS` in `program/src/config.rs`). Those accounts belong to the program.

## Payers and lanes

The proxy sends transactions through **lanes**. Each fee recipient of each payer is one lane, and one lane carries one transaction at a time.

```
lanes = number of payers × fee recipients per payer
```

The starter kit has 4 payers with one recipient each. Add fee recipients to a payer to add lanes without funding more keys.

Each payer entry has `payer_keypair` and **one** of:

- `fee_recipients`: a list of EVM addresses. Use this.
- `number_holders`: a number of lanes with no fee recipient. No gas is charged on these lanes.

## Create the keys

In `examples/run-a-chain`, the payer keys:

```bash
mkdir -p keys/fee-recipients && chmod 700 keys
for i in 1 2 3 4; do
  solana-keygen new --no-bip39-passphrase --silent -o keys/payer$i.json
done
solana-keygen pubkey keys/payer1.json
```

Expected: `Wrote new keypair to keys/payer1.json` and so on for each key, then the address of `payer1`. `--silent` keeps the recovery phrases off the screen.

Fee recipients, as password-protected keystores:

```bash
cast wallet new keys/fee-recipients fee-recipient-1
```

Expected: it asks for a password and prints the address. Repeat for 2, 3 and 4. Put the addresses in `.env` as `FEE_RECIPIENT_1` to `FEE_RECIPIENT_4`. Then move the keystores off the host.

The deployer key, which [page 9](09-first-transactions.md) uses:

```bash
mkdir -p "$HOME/.foundry/keystores"
cast wallet new "$HOME/.foundry/keystores" deployer
```

Expected: a password prompt, then the address.

The mint authority is the key you made on [page 4](04-gas-token.md#create-the-mint).

The containers run as `KEYS_UID:KEYS_GID` from `.env`. Set these to the owner of `keys/` (`id -u`, `id -g`), so the proxy can read files that only you can read.

## Fund the payers

A payer pays in SOL:

- the Solana fee and the priority fee of each transaction,
- the rent of new accounts that your users' transactions create,
- the rent of its own holder accounts (large transactions are built up in them),
- the program's per-transaction treasury amount.

The sender's gas covers the fee, the treasury amount and the rent of accounts that hold balances, code and storage. It arrives at the fee recipient **in your gas token**, not in SOL. You must keep the payers filled with SOL yourself.

```bash
solana transfer "$(solana-keygen pubkey keys/payer1.json)" <AMOUNT_SOL> \
  --allow-unfunded-recipient --url <SOLANA_RPC_URL>
```

This pays from your Solana CLI's default keypair (`solana config get`). Add `--from <KEYPAIR> --fee-payer <KEYPAIR>` to use another one.

Check:

```bash
solana balance "$(solana-keygen pubkey keys/payer1.json)" --url <SOLANA_RPC_URL>
```

How much:

- To start, **10 SOL** per payer is more than a normal set of first contract deployments needs.
- Example alert levels for a running chain: warn below **5 SOL** per payer, page below **3 SOL**. `preflight.sh` warns and fails at the same levels. Change them with `WARN_PAYER_SOL` and `MIN_PAYER_SOL`.

Fund each payer above the level where your alert warns.

## Holder accounts (optional)

A large transaction is staged in holder accounts, one set per payer and lane. The services create them as needed. You can create them at full size before traffic starts. This uses each payer's SOL for rent.

```bash
docker compose run --rm cli -p <PROGRAM_ID> -c <CHAIN_ID> -u <SOLANA_RPC_URL> \
  allocate-resources /opt/proxy-config.yml
```

Expected: `resources have been allocated`. Then:

```bash
docker compose run --rm cli -p <PROGRAM_ID> -c <CHAIN_ID> -u <SOLANA_RPC_URL> \
  resources /opt/proxy-config.yml
```

Expected: the accounts of each payer and their lamports. `deallocate-resources /opt/proxy-config.yml` closes them and returns the rent to the payers.

## Keeping keys

- Never commit `keys/`, `.env` or `config/`. The kit's `.gitignore` excludes them.
- Deploy contracts from a key made for this chain and used on no other chain.
- Never put a private key on a command line. Other users of the host can read it.
- The CLI takes the RPC URL on the command line. Give it a URL without an API key, such as your own node.
- Back up payer and fee recipient keys, offline and encrypted.
- Keep only as much SOL in the payers as you need.

Next: [Database and Hercules](07-database-and-hercules.md).

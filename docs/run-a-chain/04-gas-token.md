# 4. Gas token

Users pay gas on your chain in one SPL token. You create it and control it. The program binds it to your chain id at registration, permanently.

## Mint rules the program enforces

**1. The mint is owned by the SPL Token program or Token-2022.** From `program/src/api/reg_owner.rs` in [rome-evm](https://github.com/rome-protocol/rome-evm):

```rust
let spl_program = state.owner(&mint_)?;
assert!(spl_program == spl_token_interface::ID || spl_program == spl_token_2022_interface::ID);
```

**2. At most 18 decimals.** Same file (`RSOL_DECIMALS` is 18):

```rust
let (_, decimals) = mint_owner_decimals(state, &mint_)?;

if RSOL_DECIMALS < decimals {
    return Err(TooHighSplDecimals(decimals, mint_))
}
```

**3. No active transfer hook and no active transfer fee.** Every gas deposit moves your token through `checked_transfer` in `program/src/state/aux.rs`:

```rust
if let Some(hook) = profile.hook_program {
    return Err(NonEvmCallError(format!(
        "mint {mint} has an armed transfer hook {hook}; \
         hooked transfers are not supported"
    )));
}
if let Some(bps) = profile.fee_bps {
    return Err(NonEvmCallError(format!(
        "mint {mint} has an armed transfer fee ({bps} bps); \
         fee-bearing transfers are not supported"
    )));
}
```

Registration does not check rule 3. A mint with a hook or a fee can be registered, and then no one can deposit. A Token-2022 mint with these extensions present but not active passes, but its authority can activate them later and stop deposits.

## Our recommendation

- Use the legacy **SPL Token** program.
- Use **6 or 9 decimals**. Amounts on your chain are in wei (18 decimals). A deposit must be a multiple of `10^(18 - decimals)`.
- Give the mint **name and symbol metadata**. Apps and the ERC-20 wrapper read it.
- Decide on the **freeze authority**. Whoever holds it can freeze the chain's token account and stop deposits and withdrawals. Remove it if you do not need it.
- Protect the **mint authority** like a treasury key.

Check your mint:

```bash
spl-token display <MINT> --url <RPC>
```

Expected: the program is `Tokenkeg...`, the decimals are what you chose, and no extensions are listed.

**Check rules 1-3 before you ask for registration.** The binding is permanent. In [`examples/run-a-chain`](../../examples/run-a-chain/README.md):

```bash
SOLANA_RPC_URL='<SOLANA_RPC_URL>' GAS_MINT=<MINT> ./preflight.sh --mint
```

It needs `curl` and `jq`, reads the mint and sends nothing. Expected:

```
== gas mint
PASS  gas mint is an SPL Token mint
PASS  gas mint decimals: 6
PASS  gas mint has no active transfer hook or fee

0 failed, 0 warnings
```

A Token-2022 mint or a freeze authority adds a `WARN` line. A Token-2022 mint that is non-transferable, or that creates token accounts frozen, gets a `FAIL` line: your token could not be deposited. Any `FAIL` line means: do not register this mint.

## Price sources

The proxy needs a price: **how many of your gas tokens equal 1 SOL**. It is set in `price_manager` in the proxy config. One gas unit on Rome is one lamport of Solana cost, so:

```
eth_gasPrice (wei) = ceil(rate × 1.02 × 10^9 × gas_price_mul)
```

Example: rate 150 and `gas_price_mul` 1.0 give `eth_gasPrice` = 153 gwei. A transaction that uses 10,000 gas (10,000 lamports of cost) then costs about 0.0015 of your token.

The 1.02 is a margin, so that a price read a moment ago is still accepted. A transaction with a gas price below `ceil(rate × 10^9 × gas_price_mul)` is refused.

The rate must be above 0.000000001 (1e-9) and below 1,000,000,000 (1e9) gas tokens per SOL. Outside that range the proxy gives no gas price: `eth_gasPrice` returns an error.

The proxy computes the price off-chain. The program reads no price.

| `type` | Reads | Keys | Use it when |
|---|---|---|---|
| `fixed` | nothing | `price` | Your token has no market, or for a first devnet run. You update it by hand ([how](10-running-it.md#change-a-setting)). |
| `meteora_damm_v2_pool` | a Meteora DAMM v2 pool | `pool_address`, `min_price`, `max_price`, `fallback` | Your token has such a pool against wrapped SOL. |
| `meteora_damm_v1_pool` | a Meteora DAMM v1 pool | `pool_address`, `min_price`, `max_price`, `fallback` | Same, with a v1 pool. |
| `rome_dex_pool` | a [rome-dex](https://github.com/rome-protocol/rome-dex) constant-product pool | `dex_program`, `pool`, `min_price`, `max_price`, `min_sol_reserve`, `fallback` | Your token has such a pool against wrapped SOL. |
| `atlas_book` | signed prices stored in a price-book contract on your chain | `book_address`, `base_feed`, `quote_feed`, `max_age_s`, `min_price`, `max_price`, `fallback` | Only if you have that contract and a keeper that updates it. Neither is part of this kit. |
| `hermes_api` | the Pyth Hermes API | `url` | Only if your token is the asset Pyth lists under your mint's symbol. The feed is chosen by symbol. No `fallback`. |

Rules:

- A pool must pair your gas mint with wrapped SOL (`So11111111111111111111111111111111111111112`).
- Pools are read every 15 seconds.
- A pool price can be pushed by one large trade. Set `min_price` and `max_price`.
- Give every pool source a `fallback`, and end the chain with `fixed`. Without a fallback, the proxy does not start when the pool cannot be read, and later keeps serving the last price it read.
- `atlas_book` refuses unknown keys and needs a fallback in practice.

Example: a pool with bounds and a fixed fallback.

```yaml
price_manager:
  type: meteora_damm_v2_pool
  pool_address: "<POOL_ADDRESS>"
  min_price: <LOWEST_TOKENS_PER_SOL>
  max_price: <HIGHEST_TOKENS_PER_SOL>
  fallback:
    type: fixed
    price: <TOKENS_PER_SOL>
```

Check after start:

```bash
cast gas-price --rpc-url http://127.0.0.1:9090
```

Expected: rate × 1.02 × `gas_price_mul` gwei, printed in wei. For rate 150: `153000000000`.

## Gas price multiplier and fee recipient

- `gas_price_mul` (required) multiplies the price. The kit uses 1.0. Above 1.0 the price users pay is higher than the Solana cost.
- **Fee recipients** are EVM addresses in the `payers` list. The gas a user pays goes to the recipient of the lane that sent the transaction, as your native coin. You keep their keys ([page 6](06-keys-and-funding.md)).

Next: [Registration](05-registration.md).

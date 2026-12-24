# Gas-Price Sources and Pools

Rome derives the gas price **off-chain in the proxy**. A `PriceManager` serves a rate in gas
tokens per SOL (the price of SOL in the chain's gas token). `eth_gasPrice` returns it scaled:
for a chain whose gas token is an SPL token, `ceil(rate × 1.02 × 10^9 × gas_price_mul)`.
On-chain the `GASPRICE` opcode just returns the transaction's RLP
`gas_price` field. The program reads no pool, so everything below is a **proxy-side input**,
not an on-chain dependency.

The source is the `price_manager` block of the proxy config. Pool sources poll every 15 s.

## Source types

| `type` | Reads | Other keys | `fallback` |
|--------|-------|------------|------------|
| `rome_dex_pool` | a Rome DEX pool (constant-product `rome-dex` program) | `dex_program`, `pool`, `min_price`, `max_price`, `min_sol_reserve` | optional |
| `meteora_damm_v1_pool` | a Meteora DAMM v1 pool | `pool_address`, `min_price`, `max_price` | optional |
| `meteora_damm_v2_pool` | a Meteora cp-amm (DAMM v2) pool | `pool_address`, `min_price`, `max_price` | optional |
| `atlas_book` | signed Atlas prices in the chain's own `AtlasBook` contract, read from Solana | `book_address`, `base_feed`, `quote_feed`, `max_age_s`, `min_price`, `max_price` | optional in the proxy; always set it (see "Atlas book") |
| `fixed` | nothing: a pinned price | `price` | not used (it never fails) |
| `hermes_api` | the Pyth Hermes API | `url` | not used |

Leaving `fallback` out keeps the behaviour that source always had. A `fallback` key written
on `fixed` or `hermes_api` is ignored.

## Fallback chains (`fallback`)

A pool source can name a `fallback`: another `price_manager` block that serves while the pool
cannot be read. A fallback can have its own fallback, to any depth, so two or three sources
can be configured in order. All three pool types follow the same rule.

### The rule

- A pool read that fails is retried after 1 s. (A top-level Meteora source with no fallback
  keeps its original retry and serving code: it retries a failed read without delay.)
- After a failed read, the source keeps serving its last good price while that price is no
  older than one interval (15 s). Once it is older, the source serves its fallback. The
  fallback applies the same rule to itself, so a chain falls through as far as it needs.
- With no good price yet, the source serves its fallback.
- As soon as the pool reads again, the source serves its own price again.
- If the fallback has no price to give either, the source keeps serving its own last good
  price. A source with no fallback keeps serving its last good price while its pool cannot
  be read, and has no price to give if it never read one.
- In a chain, a Meteora price that the gas price would refuse counts as a failed read, and so
  does a Meteora read whose price math panics on an empty side. A `rome_dex_pool` read is
  refused on the same test (see "Rome DEX pool").

### Boot behaviour

- A pool source with a fallback that cannot be read or built at start (for Meteora, building
  the pool object from chain data included) starts on its fallback and keeps retrying in the
  background. With no fallback, an unreadable pool at start is an error and the proxy does not
  start, as before.
- A fallback that cannot start at boot does not stop the proxy. The source above it serves,
  the fallback's start is retried every second, and the chain below it is used once it has
  started.
- A fallback that stops running after it has started stops the source above it. The proxy
  then exits (`PriceManager exited: …`) and its container restarts it.

### Validation

Every `rome_dex_pool` in a chain is checked at boot, the top source and each nested fallback:
`min_price` and `max_price` must be finite, positive and ordered, and `min_sol_reserve` a finite,
non-negative SOL amount. A bad setting stops the proxy at start. It is not retried in the
background. The Meteora, `fixed` and `hermes_api` blocks carry no such checks.

### Logs

- A pool source in a chain, and every `rome_dex_pool`, logs a failed read at `ERROR` once per
  interval while it keeps failing. The first failure is logged at once.
- It logs one `INFO` line when it reads again, and one when the serving source changes, for
  example `Rome DEX pool <address>: now served by its fallback rome_dex_pool <address>` and later
  `Rome DEX pool <address>: served by its own price again`.
- A fallback that cannot start is logged at `ERROR` with the reason, at once and then once per
  interval while the retries fail, and one `INFO` line says when it has started.
- The per-read `INFO` line names its source: `<label>: current Gas SPL Token price: X` for every
  `rome_dex_pool` and every Meteora source in a chain. A top-level Meteora source without a
  fallback keeps `Current Gas SPL Token price: X`.

### Example

```yaml
price_manager:
  type: rome_dex_pool
  dex_program: "<dex program id>"
  pool: "<first pool>"
  min_sol_reserve: 10
  fallback:
    type: rome_dex_pool
    dex_program: "<dex program id>"
    pool: "<second pool>"
    min_sol_reserve: 10
    fallback:
      type: fixed
      price: 100                # gas tokens per SOL
```

If the first pool cannot be read, then after one interval the second serves. If that one fails
too, after its own interval the fixed price serves. When a pool reads again, it serves again.

## Fixed price (`type: fixed`)

For chains that want a pinned gas price with no external source, `price_manager`
also accepts a `fixed` variant — no pool, no RPC, no polling:

```yaml
price_manager:
  type: fixed
  price: 0.045     # gas-token/SOL, same units as the pools' min_price/max_price
```

`price` is a fixed **rate**, not a final wei value: it flows through the same
`× reserve × 10^(decimals) × gas_price_mul` pipeline as a pool reading, so
`eth_gasPrice` keeps its usual headroom over the submit-validation floor. Tune
`gas_price_mul` if you need `eth_gasPrice` to land on a specific number.

As the last link of a chain it is the price served when every source above it has failed.

## Meteora pools

`meteora_damm_v1_pool` and `meteora_damm_v2_pool` read a Meteora pool whose pair is the chain's
gas token and WSOL. `pool_address` names the pool.

### Reader mechanics (cp-amm)
The cp-amm `Pool` account is 1112 bytes with a fixed layout (identical across
clusters):

| Field | Offset | Type |
|-------|--------|------|
| token_a_mint | 168 | `Pubkey` |
| token_b_mint | 200 | `Pubkey` |
| sqrt_price | 456 | `u128` LE (Q64.64) |

Price of token_a in token_b: `(sqrt_price / 2^64)^2 × 10^(dec_a − dec_b)`, with
decimals read from the two mints. For example `sqrt_price = 5028764307534083343` with WSOL (9 decimals) and USDC (6) is about
74.32 USDC per SOL.

Reader: `rome-sdk/rome-meteora` (`DammV2Pool`); consumed by `MeteoraPriceManager`
via the `MeteoraDammV2Pool` price-manager config variant.

### Manipulation guard (clamp)
A single pool's marginal price can be pushed by one large swap, so the
price-manager applies an optional `min_price` / `max_price` clamp (set in the
`price_manager` config) to bound the derived gas-token price before it reaches
`eth_gasPrice`. Bounds are per-pool config; omit for no clamp.

```yaml
price_manager:
  type: meteora_damm_v2_pool
  pool_address: "<pool address>"
  min_price: 40.0     # USDC per SOL floor (optional)
  max_price: 1000.0   # USDC per SOL ceiling (optional)
  fallback:           # optional: any price_manager block
    type: fixed
    price: 100
```

## Rome DEX pool (`type: rome_dex_pool`)

The gas price can also come from a Rome DEX pool (the constant-product `rome-dex`
program). Each poll reads the pool, its two vaults and its two mints in one
`getMultipleAccounts` call. Off unless `price_manager.type` is `rome_dex_pool`.

| Key | Meaning |
|-----|---------|
| `dex_program` | the Rome DEX program id |
| `pool` | the pool's swap-state account; must be that program's canonical pool address for the pair |
| `min_price` / `max_price` | optional clamp on the derived price, same units as the Meteora variants |
| `min_sol_reserve` | optional; refuse a read when the pool holds less SOL than this (in SOL, decimal) |
| `fallback` | optional nested `price_manager`, served while the pool cannot be read |

The price is gas tokens per SOL: the reserve ratio adjusted for the mints' decimals, rounded
to 6 decimals (half up), then clamped by `min_price` / `max_price`. Reserves are the vault
balance less accrued protocol fees. This is the same unit and direction as the Meteora
sources.

A read is refused when:

- the pool account is not owned by `dex_program`;
- the pool address is not the canonical address the program derives from the pool's own mints
  and fee;
- the state is not version 2, not initialized, or not a constant-product pool;
- the vaults and mints read are not the pool's own, or a vault holds less than its protocol
  fees;
- one side is not WSOL and the other the chain's gas mint;
- the SOL reserve is below `min_sol_reserve`, or a side is empty;
- the final clamped price is not strictly between 1e-9 and 1e9 (the range the gas price
  accepts), or the ratio rounds to zero at 6 decimals.

A refused read keeps the last good price and is retried after 1 s. At boot, a refused first
read stops the proxy when there is no `fallback`, and starts the proxy on the `fallback` when
there is one. After a later refused read, the `fallback` is served once the last good price is
more than one 15 s poll interval old; with no `fallback` the last good price stays in force.
Chains, boot behaviour, validation and logs: "Fallback chains" above.

## Atlas book (`type: atlas_book`)

The gas price can come from signed Atlas prices stored in the chain's own `AtlasBook` contract. An
oracle keeper pushes them. The proxy reads the book from Solana, never with an
`eth_call` on its own chain. Off unless
`price_manager.type` is `atlas_book`. See also section 2.2 of
[`rome-sdk/docs/PROXY_STORAGE_AND_PRICE_SETTINGS.md`](https://github.com/rome-protocol/rome-sdk/blob/main/docs/PROXY_STORAGE_AND_PRICE_SETTINGS.md).
The contract at `book_address` must keep its `_entries` mapping at storage slot 4.

| Key | Meaning |
|-----|---------|
| `book_address` | the `AtlasBook` contract on this chain (`0x`, 20 bytes). Required. |
| `base_feed` | feed id of SOL/USD (bytes4, `0x` hex, for example `"0x0000027b"`). Required. Quote it in YAML: an unquoted `0x0000027b` is read as a number. |
| `quote_feed` | feed id of the chain's gas token / USD (bytes4). Required. Any gas token works; nothing assumes USDC. Quote it. |
| `max_age_s` | oldest accepted age of a feed in seconds, above zero. Applied to each feed separately. Required. |
| `min_price` / `max_price` | optional clamp, same units as the other sources; finite, positive, `min_price` below `max_price` |
| `fallback` | optional nested `price_manager`, served while the book cannot be read |

The price is `base_feed / quote_feed` (both 18-decimal Atlas prices), rounded to 6 decimals (half up), then
clamped: gas tokens per SOL, like the other sources. For a USDC gas token it is about the SOL/USD price.
With `gas_price_mul` 1, `eth_gasPrice` is that price × 1.02 gwei (SOL at 100 USD gives about 102 gwei).

At boot the proxy derives, from the program id, the chain id, `book_address` and each feed id, the
rome-evm storage account that holds the feed's entry. Each poll (every 15 s) reads both accounts and the
Solana Clock in one `getMultipleAccounts` call.

A read is refused when, for either feed:

- the account is missing, not owned by the Rome program, not a storage account, or holds no record for the
  feed (never written);
- the status is not live, or the price is zero;
- the entry's timestamp is after the Solana clock, or the clock minus the timestamp is above `max_age_s`;

or when the clock cannot be read, or the rate is outside the range the gas price accepts (strictly between
1e-9 and 1e9). A refused read follows the fallback rule above.

Rules to keep:

- **Always run a fallback**, ending in a pool or a `fixed` price. With no fallback the source keeps
  serving its last good price while the book is stale.
- **An unknown key in the `atlas_book` block fails the config parse** (a typo in `max_age_s` or a
  clamp stops the proxy at start). The other source types ignore unknown keys.
- **A new book address, or a book rebuilt from changed contract code, moves the storage slots
  without an error.** Change `book_address` with it.
- Keep the keeper's push interval at or below half of `max_age_s`.

### Example

```yaml
price_manager:
  type: atlas_book
  book_address: "0x0000000000000000000000000000000000000000"   # the AtlasBook on this chain
  base_feed: "0x0000027b"    # SOL/USD
  quote_feed: "0x0000028a"   # the gas token / USD
  max_age_s: 100
  fallback:
    type: rome_dex_pool
    dex_program: "<dex program id>"
    pool: "<pool address>"
    min_sol_reserve: 10
    fallback:
      type: fixed
      price: 100
```

# 9. First transactions

Commands in this page run in `examples/run-a-chain`. Set:

```bash
export RPC=http://127.0.0.1:9090   # your RPC_BIND and RPC_PORT
```

## 1. Your test key

Use the `deployer` key from [page 6](06-keys-and-funding.md#create-the-keys).

```bash
cast wallet address --account deployer
```

Expected: a password prompt, then the address. Use it as `<USER>` below.

## 2. Give the user gas

A deposit moves your gas token from a Solana wallet into the chain's pool and credits an EVM address.

You need `keys/funder.json`: a Solana keypair that holds your gas token in its associated token account, and some SOL. Make it and fund it:

```bash
solana-keygen new --no-bip39-passphrase --silent -o keys/funder.json
solana transfer "$(solana-keygen pubkey keys/funder.json)" 0.5 --allow-unfunded-recipient --url <SOLANA_RPC_URL>
spl-token transfer <GAS_MINT> 1000 "$(solana-keygen pubkey keys/funder.json)" --fund-recipient --allow-unfunded-recipient --url <SOLANA_RPC_URL>
```

Expected: a signature for the second command and for the third. They pay and send from your Solana CLI's default keypair: it must hold the gas token.

The amount is in wei (18 decimals). 100 tokens is `100000000000000000000`.

```bash
docker compose run --rm cli -p <PROGRAM_ID> -c <CHAIN_ID> -u <SOLANA_RPC_URL> \
  -k /keys/funder.json deposit <USER> 100000000000000000000
```

Expected: `Funds have been deposited: chain_id <CHAIN_ID>, address 0x1234…cdef, ...` with the token balances before and after. The CLI prints the address shortened: the first two and the last two bytes of `<USER>`.

Check:

```bash
cast balance <USER> --ether --rpc-url $RPC
```

Expected: `100.000000000000000000`.

## 3. Wallet setup

In a wallet such as MetaMask, add a network:

| Field | Value |
|---|---|
| Network name | your chain's name |
| RPC URL | your public HTTPS endpoint |
| Chain id | `<CHAIN_ID>` |
| Currency symbol | your token's symbol |
| Decimals | 18 |

The sender pays the price the transaction carries: `gasPrice` in a legacy transaction, `maxFeePerGas` in a type-2 transaction. So set `maxFeePerGas` to the current `eth_gasPrice`, also when a wallet proposes a higher one. If the price moved and the transaction is refused, ask `eth_gasPrice` again.

## 4. Send

```bash
cast send <SOME_ADDRESS> --value 0.5ether --legacy --account deployer --rpc-url $RPC
```

Expected: a receipt with `status  1 (success)` and a `transactionHash`.

The examples use `--legacy` (one gas price). `ether` here means your token.

## 5. Deploy a contract

```bash
mkdir -p /tmp/ping/src && cd /tmp/ping
cat > src/Ping.sol <<'SOL'
// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

contract Ping {
    event Pinged(address indexed from, uint256 n);
    function ping(uint256 n) external { emit Pinged(msg.sender, n); }
}
SOL
forge create src/Ping.sol:Ping --evm-version shanghai --legacy --broadcast \
  --account deployer --rpc-url $RPC
```

Expected: `Deployed to: 0x...` and `Transaction hash: 0x...`.

## 6. Check the receipt and the logs

```bash
cast send <PING> "ping(uint256)" 7 --legacy --account deployer --rpc-url $RPC
cast receipt <HASH> --rpc-url $RPC
cast logs --address <PING> --from-block <BLOCK> --to-block <BLOCK> --rpc-url $RPC
```

Expected: `status  1 (success)`, and one log with your address as the indexed topic and `7` in the data.

A receipt comes from Hercules. If the send returns a hash but no receipt appears, Hercules is behind or has refused the transaction. Read its log.

## 7. Run the smoke script

Back in `examples/run-a-chain`. Put the keystore password in a file that only you can read.

```bash
ETH_KEYSTORE_ACCOUNT=deployer ETH_PASSWORD=<PASSWORD_FILE> ./smoke.sh
```

It checks the chain id, the program build, the gas mint, the block height, the price, `eth_getLogs` by block hash, a transfer and a contract that emits a 12,000-byte event. The large event is the proof that your node and indexer keep long logs.

## Before you port contracts

Read [EVM Semantics Divergences](https://github.com/rome-protocol/rome-evm#evm-semantics-divergences). The important one: Rome does not meter gas per opcode, so the 2300-gas stipend of `transfer()` and `send()` does not protect against reentrancy. Use a reentrancy guard.

## Contracts most apps need

All from the public [rome-solidity](https://github.com/rome-protocol/rome-solidity) repository, except Multicall3.

| Contract | What it is for |
|---|---|
| `ERC20SPLNamedFactory` | Gives any SPL token, your gas token included, an ERC-20 wrapper. |
| `WrappedGasFacade` (`contracts/wrap/`) | A WETH9-like `deposit` and `withdraw` for the native coin. Needs the wrapper of your gas mint. Call `ensureAta()` once after deploy. Before `withdraw`, the caller grants the facade with `approve_spl` on the helper precompile (`0xff00000000000000000000000000000000000009`); an ERC-20 `approve` on the wrapper is not enough. It is for wallet accounts, not for calls from another contract. |
| Multicall3 | Batched reads for front ends. Source: [mds1/multicall](https://github.com/mds1/multicall). |
| Oracle contracts (`contracts/oracle/`) | Solana price feeds behind the Chainlink interface, if your apps need prices. |

### Deploy the wrapper factory

Use the `rome-solidity` checkout you made on [page 4](04-gas-token.md#add-the-name-and-symbol). Run these commands in it.

Add your chain to `networks` in `hardhat.config.ts`:

```ts
mychain: {
  type: "http",
  chainType: "l1",
  chainId: <CHAIN_ID>,
  url: "<YOUR_RPC_URL>",
  accounts: [configVariable("MYCHAIN_PRIVATE_KEY")],
  gasPrice: <GAS_PRICE_WEI>n, // from: cast gas-price
},
```

Use the `deployer` key of [step 1](#1-your-test-key): it has gas from step 2. `keystore set` asks for a new password for Hardhat's keystore, then for the private key. `cast wallet private-key --account deployer` prints it: run it on a terminal that is not logged, paste it at the prompt, then clear the terminal. Each later script run asks for the Hardhat password.

```bash
npx hardhat keystore set MYCHAIN_PRIVATE_KEY
npx hardhat compile
npx tsx scripts/erc20spl/deploy-named-factory.ts --network mychain --no-grandfather
```

Expected: a dry run. It prints the nonce, the grandfather hash and the address it would create. Nothing is sent. Then send, with the two values it printed:

```bash
npx tsx scripts/erc20spl/deploy-named-factory.ts --network mychain --no-grandfather \
  --send --expect-nonce <N> --expect-grandfather-hash <HASH>
```

### Wrap your gas token

The factory takes the name and symbol from the mint's metadata: the name is cut to 25 bytes and gets ` (Rome)`, the symbol is cut to 10 bytes. Convert the mint address to 32 bytes, then register it. `<FACTORY>` is the address the deploy printed. The commands use `RPC`, set at the top of this page.

```bash
MINT_HEX=$(python3 -c 'import sys
a = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
n = 0
for c in sys.argv[1]: n = n * 58 + a.index(c)
print("0x" + n.to_bytes(32, "big").hex())' <GAS_MINT>)

cast send <FACTORY> "add_spl_token_with_metadata(bytes32)" $MINT_HEX --legacy --account deployer --rpc-url $RPC
cast call <FACTORY> "token_by_mint(bytes32)(address)" $MINT_HEX --rpc-url $RPC
```

Expected: the second command prints the wrapper's address. It is not zero.

Next: [Running it](10-running-it.md).

// Creates the Metaplex Token Metadata account (name, symbol, URI) of an SPL Token mint.
// The ERC-20 wrapper of your gas token takes its name and symbol from this account.
//
// Needs @solana/web3.js. Copy this file into a rome-solidity checkout after "npm install".
//
//   node create-token-metadata.mjs --rpc <URL> --mint <MINT> \
//     --mint-authority <KEYPAIR_FILE> --payer <KEYPAIR_FILE> \
//     --name "<NAME>" --symbol <SYMBOL> [--uri <URI>] [--send]
//
// Without --send it checks and simulates only. Keys are read from files, never from arguments.
// Give --rpc a URL without an API key: other users of the host can read a command line. For a URL
// with a key, leave --rpc out and set SOLANA_RPC_URL in the environment.
// Test: create-token-metadata.test.mjs.
import { readFileSync, realpathSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import {
  Connection,
  Keypair,
  PublicKey,
  SystemProgram,
  Transaction,
  TransactionInstruction,
  sendAndConfirmTransaction,
} from "@solana/web3.js";

export const METADATA_PROGRAM = new PublicKey("metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s");
const TOKEN_PROGRAM = new PublicKey("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA");

export function metadataAddress(mint) {
  const seeds = [Buffer.from("metadata"), METADATA_PROGRAM.toBuffer(), mint.toBuffer()];
  return PublicKey.findProgramAddressSync(seeds, METADATA_PROGRAM)[0];
}

// A Borsh string: 4 bytes of length, then the bytes. The limit is in bytes, and is the program's.
function text(value, limit, label) {
  const bytes = Buffer.from(value, "utf8");
  if (bytes.length > limit) throw new Error(`${label} is longer than ${limit} bytes`);
  const length = Buffer.alloc(4);
  length.writeUInt32LE(bytes.length);
  return Buffer.concat([length, bytes]);
}

// CreateMetadataAccountV3 (instruction 33). The mint authority is also the update authority.
export function createInstruction({ mint, authority, payer, name, symbol, uri = "" }) {
  const data = Buffer.concat([
    Buffer.from([33]),
    text(name, 32, "name"),
    text(symbol, 10, "symbol"),
    text(uri, 200, "uri"),
    Buffer.from([0, 0]), // seller fee: none
    Buffer.from([0, 0, 0]), // no creators, no collection, no uses
    Buffer.from([1]), // is mutable: the update authority can change it later
    Buffer.from([0]), // no collection details
  ]);
  const meta = (pubkey, isSigner, isWritable) => ({ pubkey, isSigner, isWritable });
  return new TransactionInstruction({
    programId: METADATA_PROGRAM,
    keys: [
      meta(metadataAddress(mint), false, true),
      meta(mint, false, false),
      meta(authority, true, false), // mint authority
      meta(payer, true, true), // payer
      meta(authority, true, false), // update authority
      meta(SystemProgram.programId, false, false),
    ],
    data,
  });
}

// The mint exists, `authority` is its mint authority, and it has no metadata yet.
export async function checkMint(connection, mint, authority) {
  const account = await connection.getParsedAccountInfo(mint);
  const info = account.value?.data?.parsed;
  if (info?.type !== "mint") throw new Error(`${mint.toBase58()} is not a token mint`);
  if (!account.value.owner.equals(TOKEN_PROGRAM)) {
    throw new Error("this script handles SPL Token mints only");
  }
  if (info.info.mintAuthority !== authority.toBase58()) {
    throw new Error(`the mint authority is ${info.info.mintAuthority}, not ${authority.toBase58()}`);
  }
  const metadata = metadataAddress(mint);
  if (await connection.getAccountInfo(metadata)) {
    throw new Error(`metadata already exists: ${metadata.toBase58()}`);
  }
}

// The error names the file only. A parse error would quote what is in it, and that can be a key.
function keypair(file) {
  const content = readFileSync(file, "utf8");
  try {
    return Keypair.fromSecretKey(Uint8Array.from(JSON.parse(content)));
  } catch {
    throw new Error(`${file} is not a Solana keypair file`);
  }
}

// Checks, simulates and, with `send`, creates the account and reads it back.
export async function run(connection, { mint, authority, payer, name, symbol, uri, send }, log = console.log) {
  const instruction = createInstruction({
    mint,
    authority: authority.publicKey,
    payer: payer.publicKey,
    name,
    symbol,
    uri,
  });
  await checkMint(connection, mint, authority.publicKey);

  const transaction = new Transaction().add(instruction);
  transaction.feePayer = payer.publicKey;
  const signers = [payer, authority];

  const simulation = await connection.simulateTransaction(transaction, signers);
  if (simulation.value.err) {
    const logs = (simulation.value.logs ?? []).join("\n");
    throw new Error(`simulation failed: ${JSON.stringify(simulation.value.err)}\n${logs}`);
  }
  const metadata = metadataAddress(mint);
  log(`mint:     ${mint.toBase58()}`);
  log(`metadata: ${metadata.toBase58()}`);
  log(`simulation: ok, ${simulation.value.unitsConsumed} compute units`);

  if (!send) {
    log("nothing was sent. Run again with --send.");
    return;
  }
  const signature = await sendAndConfirmTransaction(connection, transaction, signers);
  log(`signature: ${signature}`);

  // Read it back: key (1 byte), update authority (32), mint (32), then name, symbol, URI.
  const stored = (await connection.getAccountInfo(metadata))?.data;
  if (!stored) throw new Error("the metadata account is not there after the send");
  let offset = 65;
  const next = () => {
    const length = stored.readUInt32LE(offset);
    const value = stored.subarray(offset + 4, offset + 4 + length).toString("utf8").replace(/\0+$/, "");
    offset += 4 + length;
    return value;
  };
  log(`update authority: ${new PublicKey(stored.subarray(1, 33)).toBase58()}`);
  log(`name:   ${next()}`);
  log(`symbol: ${next()}`);
  log(`uri:    ${next()}`);
}

async function main() {
  const { values: args } = parseArgs({
    options: {
      rpc: { type: "string", default: process.env.SOLANA_RPC_URL },
      mint: { type: "string" },
      "mint-authority": { type: "string" },
      payer: { type: "string" },
      name: { type: "string" },
      symbol: { type: "string" },
      uri: { type: "string", default: "" },
      send: { type: "boolean", default: false },
    },
  });
  for (const option of ["rpc", "mint", "mint-authority", "payer", "name", "symbol"]) {
    if (!args[option]) throw new Error(`--${option} is required`);
  }
  await run(new Connection(args.rpc, "confirmed"), {
    mint: new PublicKey(args.mint),
    authority: keypair(args["mint-authority"]),
    payer: keypair(args.payer),
    name: args.name,
    symbol: args.symbol,
    uri: args.uri,
    send: args.send,
  });
}

// Runs only when started as a program, not when the test imports it.
if (process.argv[1] && pathToFileURL(realpathSync(process.argv[1])).href === import.meta.url) {
  main().catch((error) => {
    console.error(`error: ${error.message}`);
    process.exit(1);
  });
}

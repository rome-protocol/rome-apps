// Test of create-token-metadata.mjs. No network. Run it beside the script, in the same
// rome-solidity checkout:
//
//   node --test create-token-metadata.test.mjs
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { Keypair, PublicKey } from "@solana/web3.js";
import { createInstruction, metadataAddress, run } from "./create-token-metadata.mjs";

// A devnet transaction that created a metadata account, as the node returns it from
// getTransaction (encoding "json"):
// 2v8A2YnJgot3JrkQUYedmuSQ5aa5scdyKSBsaWbn58DfKDnxoYWzBVyoZNX234mzMMpQFKmdRcfxkAEWUuJncaXq
const RECORDED = {
  accountKeys: [
    "8Eu6czRgrJ5UVhmB31YPPBSJk3nPYiY5DBtCc7MsXJKp",
    "2ufrDYfKXb2tsSz18AdUiFcPc5dewSogiAi2R6oAnhPB",
    "4HZq1a9QpgNjTrWgyMAwoPFPbZfRuxkP8VLjgndqeoJT",
    "11111111111111111111111111111111",
    "A4wHeK57CuGPobSoMFd4JyfpR5kR3JAMzD8puXDo42Bo",
    "metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s",
  ],
  header: { numRequiredSignatures: 2, numReadonlySignedAccounts: 1, numReadonlyUnsignedAccounts: 3 },
  programIdIndex: 5,
  accounts: [2, 4, 1, 0, 1, 3],
  data: "FZ3DoX93vXfFPfCCb8nPXCRZK9MZGjaDE1vMcZFfB15XzFsio",
};

function base58Bytes(value) {
  const alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";
  let number = 0n;
  for (const c of value) number = number * 58n + BigInt(alphabet.indexOf(c));
  const hex = number.toString(16);
  const zeros = value.length - value.replace(/^1+/, "").length;
  return Buffer.concat([Buffer.alloc(zeros), Buffer.from(hex.length % 2 ? `0${hex}` : hex, "hex")]);
}

const key = (index) => new PublicKey(RECORDED.accountKeys[index]);
const payer = key(0);
const authority = key(1);
const mint = key(4);
const args = { mint, authority, payer, name: "Example Gas", symbol: "EXGAS" };

test("the instruction data is that of the recorded transaction", () => {
  assert.equal(createInstruction(args).data.toString("hex"), base58Bytes(RECORDED.data).toString("hex"));
});

test("the program and the accounts are those of the recorded transaction", () => {
  const { accountKeys, header, accounts, programIdIndex } = RECORDED;
  const signers = header.numRequiredSignatures;
  const expected = accounts.map((index) => ({
    pubkey: accountKeys[index],
    isSigner: index < signers,
    isWritable:
      index < signers
        ? index < signers - header.numReadonlySignedAccounts
        : index < accountKeys.length - header.numReadonlyUnsignedAccounts,
  }));
  const instruction = createInstruction(args);
  assert.equal(instruction.programId.toBase58(), accountKeys[programIdIndex]);
  assert.deepEqual(
    instruction.keys.map((k) => ({ ...k, pubkey: k.pubkey.toBase58() })),
    expected,
  );
  assert.equal(metadataAddress(mint).toBase58(), accountKeys[2]);
});

test("a name, symbol or URI over its length limit is refused", () => {
  assert.throws(() => createInstruction({ ...args, name: "n".repeat(33) }), /name is longer than 32 bytes/);
  assert.throws(() => createInstruction({ ...args, symbol: "s".repeat(11) }), /symbol is longer than 10 bytes/);
  assert.throws(() => createInstruction({ ...args, uri: "u".repeat(201) }), /uri is longer than 200 bytes/);
  // The limit counts bytes, not characters: 17 two-byte characters are 34 bytes.
  assert.throws(() => createInstruction({ ...args, name: "é".repeat(17) }), /name is longer than 32 bytes/);
  createInstruction({ ...args, name: "n".repeat(32), symbol: "s".repeat(10), uri: "u".repeat(200) });
});

// A stand-in for the node: an SPL Token mint with the given authority. Anything that would
// simulate or send fails the test.
function node({ mintAuthority, metadata = null }) {
  const reached = () => assert.fail("a refused mint must not be simulated or sent");
  return {
    getParsedAccountInfo: async () => ({
      value: {
        owner: new PublicKey("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"),
        data: { parsed: { type: "mint", info: { mintAuthority } } },
      },
    }),
    getAccountInfo: async () => metadata,
    simulateTransaction: reached,
    sendTransaction: reached,
  };
}

const signer = Keypair.generate();
const send = { mint, authority: signer, payer: Keypair.generate(), name: "Name", symbol: "SYM", send: true };

test("a wrong mint authority is refused", async () => {
  await assert.rejects(run(node({ mintAuthority: authority.toBase58() }), send), /the mint authority is/);
});

test("a mint that already has metadata is refused", async () => {
  const connection = node({ mintAuthority: signer.publicKey.toBase58(), metadata: { data: Buffer.alloc(1) } });
  await assert.rejects(run(connection, send), /metadata already exists/);
});

test("a key file that is not a keypair is refused without quoting it", () => {
  const script = fileURLToPath(new URL("./create-token-metadata.mjs", import.meta.url));
  const folder = mkdtempSync(join(tmpdir(), "metadata-test-"));
  const file = join(folder, "key.json");
  const bytes = JSON.stringify(Array.from(Keypair.generate().secretKey));
  // A key exported as base58 text, an array with a typing error, an array that is too short.
  const contents = ["4NotAKeyButShapedLikeOne", bytes.replace(",", ",O"), "[11,22,33]"];
  try {
    for (const content of contents) {
      writeFileSync(file, content);
      // It stops at the key file, before the node is asked anything.
      const options = ["--rpc", "http://127.0.0.1:1", "--mint", mint.toBase58(), "--name", "Name", "--symbol", "SYM"];
      const result = spawnSync(process.execPath, [script, ...options, "--mint-authority", file, "--payer", file], {
        encoding: "utf8",
      });
      assert.equal(result.stderr, `error: ${file} is not a Solana keypair file\n`);
      assert.equal(result.stdout, "");
      assert.equal(result.status, 1);
    }
  } finally {
    rmSync(folder, { recursive: true, force: true });
  }
});

test("without --rpc the URL is SOLANA_RPC_URL", () => {
  const script = fileURLToPath(new URL("./create-token-metadata.mjs", import.meta.url));
  const start = (url) =>
    spawnSync(process.execPath, [script, "--mint", mint.toBase58()], {
      encoding: "utf8",
      env: { ...process.env, SOLANA_RPC_URL: url },
    }).stderr;
  assert.equal(start("http://127.0.0.1:1"), "error: --mint-authority is required\n");
  assert.equal(start(""), "error: --rpc is required\n");
});

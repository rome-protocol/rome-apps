//! Read a stored Solana block (Hercules `sol_block.block_data`) as the
//! `getTransaction` results the enrich workers already analyse.
//!
//! Hercules stores each slot's block as the JSON the RPC returned for
//! `getBlock` with `encoding = base64`: every transaction is
//! `{"transaction": ["<base64 wire bytes>", "base64"], "meta": {..}, "version": ..}`.
//! `meta` is the same object `getTransaction` returns, so only the transaction
//! itself needs decoding. This module parses the wire format (legacy, v0 and v1)
//! far enough to give the fields the workers read (signatures, account keys,
//! header, recent blockhash, and each instruction's program index, account
//! indexes and data) in the `json` encoding's shape. Address-table lookups are
//! not decoded: the loaded addresses come from `meta.loadedAddresses`.
//!
//! Everything here is pure (no I/O) so it is tested on real fetched JSON.
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

const SIG_LEN: usize = 64;
const KEY_LEN: usize = 32;
/// First byte of a v1 message (`0x80 | 1`).
const V1_PREFIX: u8 = 0x81;
/// Config-mask bits of a v1 message: priority fee (two bits), compute-unit
/// limit, loaded-accounts size, heap size. Any other bit is not understood.
const V1_MASK_PRIORITY_FEE: u32 = 0b11;
const V1_MASK_KNOWN: u32 = 0b1_1111;

/// One instruction as it sits in the wire message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WireIx {
    pub program_id_index: u8,
    pub accounts: Vec<u8>,
    pub data: Vec<u8>,
}

/// The parts of a wire transaction the workers read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WireTx {
    pub signatures: Vec<[u8; SIG_LEN]>,
    /// numRequiredSignatures, numReadonlySignedAccounts, numReadonlyUnsignedAccounts.
    pub header: [u8; 3],
    /// Static account keys only.
    pub account_keys: Vec<[u8; KEY_LEN]>,
    pub recent_blockhash: [u8; KEY_LEN],
    pub instructions: Vec<WireIx>,
    /// `Some(n)` for a versioned message (0 or 1), `None` for legacy.
    pub version: Option<u8>,
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        let out = self.buf.get(self.pos..end)?;
        self.pos = end;
        Some(out)
    }
    fn byte(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }
    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }
    /// Solana short-vec length: 7 bits per byte, little endian, at most 3 bytes.
    fn short_len(&mut self) -> Option<usize> {
        let mut len = 0usize;
        for shift in [0u32, 7, 14] {
            let b = self.byte()?;
            len |= ((b & 0x7f) as usize) << shift;
            if b & 0x80 == 0 {
                return Some(len);
            }
        }
        None
    }
    fn keys(&mut self, n: usize) -> Option<Vec<[u8; KEY_LEN]>> {
        (0..n).map(|_| self.array::<KEY_LEN>()).collect()
    }
}

/// Parse wire bytes of a legacy, v0 or v1 transaction. `None` when the bytes are
/// malformed or use a format this reader does not know (the caller then treats
/// the block as unreadable and falls back to the RPC).
pub(crate) fn parse_wire_tx(raw: &[u8]) -> Option<WireTx> {
    if raw.first() == Some(&V1_PREFIX) {
        parse_v1(raw)
    } else {
        parse_legacy_or_v0(raw)
    }
}

fn parse_legacy_or_v0(raw: &[u8]) -> Option<WireTx> {
    let mut r = Reader { buf: raw, pos: 0 };
    let n_sigs = r.short_len()?;
    let signatures: Vec<[u8; SIG_LEN]> = (0..n_sigs).map(|_| r.array::<SIG_LEN>()).collect::<Option<_>>()?;
    // A v0 message starts with 0x80 | version; a legacy message with its header.
    let version = if r.buf.get(r.pos)? & 0x80 != 0 {
        let v = r.byte()? & 0x7f;
        if v != 0 {
            return None;
        }
        Some(0)
    } else {
        None
    };
    let header: [u8; 3] = r.array()?;
    let n_keys = r.short_len()?;
    let account_keys = r.keys(n_keys)?;
    let recent_blockhash = r.array()?;
    let n_ix = r.short_len()?;
    let mut instructions = Vec::with_capacity(n_ix);
    for _ in 0..n_ix {
        let program_id_index = r.byte()?;
        let n_acc = r.short_len()?;
        let accounts = r.take(n_acc)?.to_vec();
        let n_data = r.short_len()?;
        let data = r.take(n_data)?.to_vec();
        instructions.push(WireIx { program_id_index, accounts, data });
    }
    Some(WireTx { signatures, header, account_keys, recent_blockhash, instructions, version })
}

/// v1: prefix, header, config mask (u32 LE), lifetime hash, instruction count,
/// address count, addresses, the config values the mask names, one 4-byte header
/// per instruction (program index, account count, data length u16 LE), then each
/// instruction's accounts and data, and last the signatures.
fn parse_v1(raw: &[u8]) -> Option<WireTx> {
    let mut r = Reader { buf: raw, pos: 1 };
    let header: [u8; 3] = r.array()?;
    let mask = u32::from_le_bytes(r.array()?);
    if mask & !V1_MASK_KNOWN != 0 || (mask & V1_MASK_PRIORITY_FEE != 0 && mask & V1_MASK_PRIORITY_FEE != V1_MASK_PRIORITY_FEE) {
        return None;
    }
    let recent_blockhash = r.array()?;
    let n_ix = r.byte()? as usize;
    let n_keys = r.byte()? as usize;
    let account_keys = r.keys(n_keys)?;
    let mut config_bytes = 0usize;
    if mask & V1_MASK_PRIORITY_FEE != 0 {
        config_bytes += 8;
    }
    for bit in [0b100u32, 0b1000, 0b1_0000] {
        if mask & bit != 0 {
            config_bytes += 4;
        }
    }
    r.take(config_bytes)?;
    let mut ix_headers = Vec::with_capacity(n_ix);
    for _ in 0..n_ix {
        let h: [u8; 4] = r.array()?;
        ix_headers.push((h[0], h[1] as usize, u16::from_le_bytes([h[2], h[3]]) as usize));
    }
    let mut instructions = Vec::with_capacity(n_ix);
    for (program_id_index, n_acc, n_data) in ix_headers {
        let accounts = r.take(n_acc)?.to_vec();
        let data = r.take(n_data)?.to_vec();
        instructions.push(WireIx { program_id_index, accounts, data });
    }
    let n_sigs = header[0] as usize;
    let signatures: Vec<[u8; SIG_LEN]> = (0..n_sigs).map(|_| r.array::<SIG_LEN>()).collect::<Option<_>>()?;
    if r.pos != raw.len() {
        return None;
    }
    Some(WireTx { signatures, header, account_keys, recent_blockhash, instructions, version: Some(1) })
}

fn b58(bytes: &[u8]) -> String {
    bs58::encode(bytes).into_string()
}

impl WireTx {
    /// The transaction id: the first signature, base58.
    pub(crate) fn signature(&self) -> Option<String> {
        self.signatures.first().map(|s| b58(s))
    }

    /// The `transaction` object of a `getTransaction` result in `json` encoding,
    /// limited to the fields the workers read.
    fn to_json(&self) -> Value {
        json!({
            "signatures": self.signatures.iter().map(|s| b58(s)).collect::<Vec<_>>(),
            "message": {
                "header": {
                    "numRequiredSignatures": self.header[0],
                    "numReadonlySignedAccounts": self.header[1],
                    "numReadonlyUnsignedAccounts": self.header[2],
                },
                "accountKeys": self.account_keys.iter().map(|k| b58(k)).collect::<Vec<_>>(),
                "recentBlockhash": b58(&self.recent_blockhash),
                "instructions": self.instructions.iter().map(|ix| json!({
                    "programIdIndex": ix.program_id_index,
                    "accounts": ix.accounts,
                    "data": b58(&ix.data),
                })).collect::<Vec<_>>(),
            },
        })
    }
}

#[derive(Deserialize)]
struct StoredBlock {
    #[serde(default, rename = "blockTime")]
    block_time: Option<i64>,
    /// Required: a stored block that does not list its transactions is unreadable,
    /// never an empty block (an empty block would make every wanted signature absent).
    transactions: Vec<StoredTx>,
}

#[derive(Deserialize)]
struct StoredTx {
    transaction: Value,
    #[serde(default)]
    meta: Value,
    #[serde(default)]
    version: Option<Value>,
}

/// What reading one stored block produced.
#[derive(Debug, Default)]
pub(crate) struct BlockScan {
    /// The wanted signatures this block holds, each as a `getTransaction` result
    /// (`transaction`, `meta`, `slot`, `blockTime`, `version`).
    pub found: HashMap<String, Value>,
    /// True when some transaction in the block could not be decoded. A wanted
    /// signature missing from such a block is not known to be absent.
    pub unreadable: bool,
}

/// Decode the transactions of one stored block and return those whose signature
/// is in `wanted`. `Err` when the block JSON itself does not parse.
pub(crate) fn scan_block(
    slot: i64,
    block_data: &[u8],
    wanted: &HashSet<String>,
) -> Result<BlockScan, serde_json::Error> {
    let block: StoredBlock = serde_json::from_slice(block_data)?;
    let mut scan = BlockScan::default();
    for tx in block.transactions {
        let wire = tx
            .transaction
            .as_array()
            .filter(|a| a.get(1).and_then(Value::as_str) == Some("base64"))
            .and_then(|a| a.first())
            .and_then(Value::as_str)
            .and_then(|s| base64_decode(s))
            .and_then(|raw| parse_wire_tx(&raw));
        let Some(wire) = wire else {
            scan.unreadable = true;
            continue;
        };
        let Some(sig) = wire.signature() else {
            scan.unreadable = true;
            continue;
        };
        if !wanted.contains(&sig) {
            continue;
        }
        let version = tx.version.unwrap_or_else(|| match wire.version {
            Some(v) => json!(v),
            None => json!("legacy"),
        });
        scan.found.insert(
            sig,
            json!({
                "slot": slot,
                "blockTime": block.block_time,
                "version": version,
                "transaction": wire.to_json(),
                "meta": tx.meta,
            }),
        );
    }
    Ok(scan)
}

fn base64_decode(s: &str) -> Option<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.decode(s).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    // A real Hadrian block (slot 521562437) as `getBlock` returned it with
    // `encoding = base64`, the shape Hercules stores: 14 transactions, legacy,
    // v0 and v1. Next to it, the `getTransaction` result of each signature.
    const BLOCK: &str = include_str!("../../tests/fixtures/hercules/block_521562437.json");
    const RPC: &str = include_str!("../../tests/fixtures/hercules/rpc_results_521562437.json");
    /// The Rome tx of that block whose logs carry a CPI (the CPI-detail tx).
    const CPI_SIG: &str =
        "4wnjqPnji4gwqgQKMGedCKJsh5ZPfYMuQh7C2eFgJx3Ndeymv6WrD5uL3FsQBXmazwVS7fio4wW1HX6nGdAzHJo5";

    fn rpc_results() -> HashMap<String, Value> {
        serde_json::from_str(RPC).unwrap()
    }

    fn all_sigs() -> HashSet<String> {
        rpc_results().keys().cloned().collect()
    }

    /// The fields the workers read from `transaction`, taken from either source.
    fn read_fields(tx: &Value) -> Value {
        let m = &tx["message"];
        json!({
            "sig0": tx["signatures"][0],
            "header": m["header"],
            "accountKeys": m["accountKeys"],
            "recentBlockhash": m["recentBlockhash"],
            "instructions": m["instructions"].as_array().unwrap().iter().map(|ix| json!({
                "programIdIndex": ix["programIdIndex"],
                "accounts": ix["accounts"],
                "data": ix["data"],
            })).collect::<Vec<_>>(),
        })
    }

    #[test]
    fn every_transaction_decodes_to_what_the_rpc_returned() {
        let rpc = rpc_results();
        let scan = scan_block(521562437, BLOCK.as_bytes(), &all_sigs()).unwrap();
        assert!(!scan.unreadable);
        assert_eq!(scan.found.len(), 14, "legacy, v0 and v1 transactions all decode");
        for (sig, stored) in &scan.found {
            let want = &rpc[sig];
            assert_eq!(
                read_fields(&stored["transaction"]),
                read_fields(&want["transaction"]),
                "transaction fields of {sig}"
            );
            assert_eq!(stored["version"], want["version"], "version of {sig}");
            assert_eq!(stored["slot"], want["slot"]);
            assert_eq!(stored["blockTime"], want["blockTime"]);
            // The stored meta is the RPC meta; only `rewards` differs because the
            // block was fetched without rewards, and nothing reads it.
            for key in ["logMessages", "innerInstructions", "preTokenBalances", "postTokenBalances", "loadedAddresses", "err", "status"] {
                assert_eq!(stored["meta"][key], want["meta"][key], "meta.{key} of {sig}");
            }
        }
    }

    #[test]
    fn the_formats_in_the_block_are_all_covered() {
        let scan = scan_block(1, BLOCK.as_bytes(), &all_sigs()).unwrap();
        let mut versions: Vec<String> = scan.found.values().map(|v| v["version"].to_string()).collect();
        versions.sort();
        versions.dedup();
        assert_eq!(versions, vec!["\"legacy\"", "0", "1"]);
    }

    #[test]
    fn only_wanted_signatures_are_returned() {
        let wanted: HashSet<String> = [CPI_SIG.to_string()].into();
        let scan = scan_block(1, BLOCK.as_bytes(), &wanted).unwrap();
        assert_eq!(scan.found.keys().collect::<Vec<_>>(), vec![CPI_SIG]);
        let none = scan_block(1, BLOCK.as_bytes(), &HashSet::from(["nope".to_string()])).unwrap();
        assert!(none.found.is_empty() && !none.unreadable);
    }

    #[test]
    fn a_transaction_that_cannot_be_decoded_marks_the_block_unreadable() {
        let block = json!({"transactions": [
            {"transaction": ["AAAA", "base64"], "meta": null},
            {"transaction": {"signatures": ["x"], "message": {}}, "meta": null},
            {"transaction": ["not base64 !!", "base64"], "meta": null},
        ]});
        let scan = scan_block(1, block.to_string().as_bytes(), &all_sigs()).unwrap();
        assert!(scan.unreadable && scan.found.is_empty());
    }

    #[test]
    fn a_block_that_is_not_json_is_an_error() {
        assert!(scan_block(1, b"\x00\x01 not json", &all_sigs()).is_err());
    }

    #[test]
    fn a_block_without_transactions_is_an_error_not_an_empty_block() {
        assert!(scan_block(1, br#"{"blockTime":1}"#, &all_sigs()).is_err());
    }

    #[test]
    fn an_explicit_empty_transaction_list_is_readable_and_empty() {
        let scan = scan_block(1, br#"{"blockTime":1,"transactions":[]}"#, &all_sigs()).unwrap();
        assert!(scan.found.is_empty() && !scan.unreadable);
    }

    #[test]
    fn truncated_wire_bytes_never_panic() {
        use base64::Engine;
        let block: Value = serde_json::from_str(BLOCK).unwrap();
        for tx in block["transactions"].as_array().unwrap() {
            let raw = base64::engine::general_purpose::STANDARD
                .decode(tx["transaction"][0].as_str().unwrap())
                .unwrap();
            assert!(parse_wire_tx(&raw).is_some());
            for cut in 0..raw.len() {
                let _ = parse_wire_tx(&raw[..cut]);
            }
            // Bytes after the end of a v1 transaction are rejected.
            if raw[0] == V1_PREFIX {
                let mut longer = raw.clone();
                longer.push(0);
                assert!(parse_wire_tx(&longer).is_none());
            }
        }
    }

    #[test]
    fn unknown_v1_config_bits_and_message_versions_are_not_guessed() {
        let mut v1 = vec![V1_PREFIX, 1, 0, 0];
        v1.extend_from_slice(&0b10_0000u32.to_le_bytes());
        v1.extend_from_slice(&[0u8; 32]);
        v1.extend_from_slice(&[0, 0]);
        v1.extend_from_slice(&[0u8; 64]);
        assert!(parse_wire_tx(&v1).is_none(), "unknown config bit");
        let mut half_fee = v1.clone();
        half_fee[4..8].copy_from_slice(&0b01u32.to_le_bytes());
        assert!(parse_wire_tx(&half_fee).is_none(), "half a priority-fee pair");
        let mut ok = v1.clone();
        ok[4..8].copy_from_slice(&0u32.to_le_bytes());
        assert!(parse_wire_tx(&ok).is_some());
        // legacy-style signature block, then a message with version prefix 2
        let mut v2 = vec![1u8];
        v2.extend_from_slice(&[0u8; 64]);
        v2.push(0x82);
        v2.extend_from_slice(&[0u8; 80]);
        assert!(parse_wire_tx(&v2).is_none());
    }

    #[test]
    fn short_vec_lengths_over_127_decode() {
        let mut r = Reader { buf: &[0x80, 0x01, 0x7f, 0xff, 0xff, 0x03], pos: 0 };
        assert_eq!(r.short_len(), Some(128));
        assert_eq!(r.short_len(), Some(127));
        assert_eq!(r.short_len(), Some(0xffff));
        let mut bad = Reader { buf: &[0x80, 0x80, 0x80, 0x01], pos: 0 };
        assert_eq!(bad.short_len(), None, "more than three bytes");
    }
}

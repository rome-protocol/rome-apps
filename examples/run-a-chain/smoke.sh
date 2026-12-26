#!/usr/bin/env bash
# Checks a running chain through its proxy.
#
#   ./smoke.sh --read-only   reads only, sends nothing
#   ./smoke.sh               also sends three small transactions from your test account
#
# The test account is a Foundry keystore with some gas on the chain:
#   ETH_KEYSTORE_ACCOUNT=<name> ETH_PASSWORD=<password file> ./smoke.sh
# Optional: RPC (default http://127.0.0.1:9090), CHAIN_ID, GAS_MINT and PROGRAM_GIT_HASH
# (else from .env).
set -uo pipefail
cd "$(dirname "$0")" || exit 1
# shellcheck source=env.sh
. ./env.sh
if [ -f "${ENV_FILE:-.env}" ]; then
  load_env "${ENV_FILE:-.env}" || exit 1
fi

RPC=${RPC:-http://127.0.0.1:9090}
read_only=0
[ "${1:-}" != "--read-only" ] || read_only=1

# Init code of a contract that answers every call with one event of 12,000 bytes (LOG0).
BIG_EVENT=0x6007600c60003960076000f3612ee06000a000
BIG_EVENT_BYTES=12000

# rome_mintId answers with the 32 bytes of the address. This writes them in base58, as GAS_MINT
# is written: one "1" for each leading zero byte, then the rest as one big number.
# shellcheck disable=SC2016 # $names are jq variables
MINT_BASE58='
  if type == "array" and length == 32 then . else error("not a mint") end
  | ((map(. != 0) | index(true)) // length) as $zeros
  | reduce .[] as $byte ([];
      reduce range(length) as $i ({d: ., carry: $byte};
          (.d[$i] * 256 + .carry) as $v
          | .d[$i] = $v % 58
          | .carry = ($v / 58 | floor))
      | until(.carry == 0; .d += [.carry % 58] | .carry = (.carry / 58 | floor))
      | .d)
  | [range($zeros) | 0] + reverse
  | map("123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"[.:. + 1])
  | join("")'

fails=0
pass() { echo "PASS  $*"; }
warn() { echo "WARN  $*"; }
fail() { echo "FAIL  $*"; fails=$((fails + 1)); }
done_() {
  echo
  echo "$fails failed"
  [ "$fails" -eq 0 ]
  exit
}

# call <method> <params>: sets RESULT, or returns 1 with WHY.
call() {
  local body
  RESULT=
  WHY=
  if ! body=$(printf 'url = "%s"\n' "$RPC" |
    curl -sS --max-time 20 -H 'content-type: application/json' \
      -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$1\",\"params\":$2}" -K - 2>/dev/null) ||
    ! jq -e . >/dev/null 2>&1 <<<"$body"; then
    WHY="no JSON answer"
    return 1
  fi
  if jq -e '.error' >/dev/null <<<"$body"; then
    WHY=$(jq -r '"\(.error.code) \(.error.message)"' <<<"$body")
    return 1
  fi
  RESULT=$(jq -r '.result' <<<"$body")
}

for t in curl jq; do
  command -v "$t" >/dev/null || { fail "tool not found: $t"; done_; }
done
[ -n "${CHAIN_ID:-}" ] || { fail "CHAIN_ID is not set"; done_; }

echo "== reads through $RPC"
if call eth_chainId '[]' && [ "$((RESULT))" = "$CHAIN_ID" ]; then
  pass "chain id $CHAIN_ID"
else
  fail "chain id is not $CHAIN_ID ${WHY:-(got $((RESULT)))}"
  done_
fi

# The version that rome_isCompatible compares is the crate version. It can stay the same across
# releases, so the program build is checked too.
if call rome_isCompatible '[]'; then
  if [ "$RESULT" = true ]; then
    pass "program and services have the same major.minor version (coarse check)"
  else
    fail "services do not match the program version"
  fi
else
  warn "rome_isCompatible: $WHY"
fi

if call rome_buildInfo '[]' && build=$(jq -er '.program.git_hash' <<<"$RESULT" 2>/dev/null); then
  if [ -z "${PROGRAM_GIT_HASH:-}" ]; then
    warn "PROGRAM_GIT_HASH is not set; the program on chain is build $build"
  elif [ "$build" = "$PROGRAM_GIT_HASH" ]; then
    pass "program build $build is the one the release names"
  else
    fail "program build is $build, the release names $PROGRAM_GIT_HASH"
  fi
else
  warn "rome_buildInfo: ${WHY:-no program build in the answer}"
fi

if call rome_mintId '[]'; then
  if ! mint=$(jq -er "$MINT_BASE58" <<<"$RESULT" 2>/dev/null); then
    fail "rome_mintId did not return a mint: $RESULT"
  elif [ -z "${GAS_MINT:-}" ]; then
    warn "GAS_MINT is not set; the chain's mint is $mint"
  elif [ "$mint" = "$GAS_MINT" ]; then
    pass "gas mint $GAS_MINT"
  else
    fail "the chain's gas mint is $mint, not $GAS_MINT"
  fi
else
  warn "rome_mintId: $WHY"
fi

if call eth_blockNumber '[]'; then
  first=$((RESULT))
  sleep "${BLOCK_WAIT:-5}"
  if call eth_blockNumber '[]' && [ "$((RESULT))" -gt "$first" ]; then
    pass "block height moves ($first -> $((RESULT)))"
  else
    fail "block height does not move from $first: check Hercules"
  fi
else
  fail "eth_blockNumber $WHY"
fi

if call eth_gasPrice '[]' && [ "$((RESULT))" -gt 0 ]; then
  pass "gas price $((RESULT)) wei"
else
  fail "no gas price ${WHY}"
fi

# With logs_by_block_hash on, an unknown hash is an error; off, the hash is ignored.
if call eth_getLogs "[{\"blockHash\":\"0x$(printf '%064d' 0)\"}]"; then
  warn "eth_getLogs ignores blockHash: logs_by_block_hash is off"
elif [ "$WHY" != "-32000 unknown block" ]; then
  warn "eth_getLogs by blockHash: $WHY"
else
  # A block with a log among the last 1000 when there is one, else the current block.
  first=${first:-0}
  n=$(printf '0x%x' "$first")
  if call eth_getLogs "[{\"fromBlock\":\"$(printf '0x%x' $((first > 1000 ? first - 1000 : 0)))\",\"toBlock\":\"$n\"}]"; then
    n=$(jq -r --arg n "$n" 'last.blockNumber // $n' <<<"$RESULT")
  fi
  hash='' by_range='' by_hash=''
  call eth_getBlockByNumber "[\"$n\",false]" && hash=$(jq -r '.hash // empty' <<<"$RESULT")
  call eth_getLogs "[{\"fromBlock\":\"$n\",\"toBlock\":\"$n\"}]" && by_range=$(jq -cS . <<<"$RESULT")
  [ -z "$hash" ] || ! call eth_getLogs "[{\"blockHash\":\"$hash\"}]" || by_hash=$(jq -cS . <<<"$RESULT")
  if [ -n "$by_range" ] && [ "$by_hash" = "$by_range" ]; then
    pass "eth_getLogs by blockHash equals the range answer (block $((n)), $(jq length <<<"$by_range") logs)"
  else
    fail "eth_getLogs by blockHash differs from the range answer for block $((n)) ${WHY}"
  fi
fi

if [ "$read_only" -eq 1 ]; then
  done_
fi

echo "== transactions"
command -v cast >/dev/null || { fail "tool not found: cast (Foundry)"; done_; }
if ! sender=$(cast wallet address </dev/null 2>/dev/null); then
  fail "no test account: set ETH_KEYSTORE_ACCOUNT and ETH_PASSWORD, or use --read-only"
  done_
fi

balance=$(cast balance "$sender" --rpc-url "$RPC" 2>/dev/null)
if [ -n "$balance" ] && [ "$balance" != 0 ]; then
  pass "test account $sender has $balance wei"
else
  fail "test account $sender has no gas: deposit first"
  done_
fi

# send <args for cast send>: sets RECEIPT and returns 0 when the transaction succeeded.
send() {
  RECEIPT=$(cast send --legacy --json --rpc-url "$RPC" --timeout "${SEND_TIMEOUT:-90}" "$@" </dev/null) &&
    [ "$(jq -r '.status' <<<"$RECEIPT")" = "0x1" ]
}

if send "$sender" --value 1; then
  pass "transfer $(jq -r '.transactionHash' <<<"$RECEIPT")"
else
  fail "transfer did not succeed"
  done_
fi

if send --create "$BIG_EVENT"; then
  contract=$(jq -r '.contractAddress' <<<"$RECEIPT")
  pass "contract deployed at $contract"
else
  fail "contract deploy did not succeed"
  done_
fi

# 0x plus two characters for each byte
want=$((2 + BIG_EVENT_BYTES * 2))
if send "$contract"; then
  got=$(jq -r '.logs[0].data // "" | length' <<<"$RECEIPT")
  block=$(jq -r '.blockNumber' <<<"$RECEIPT")
  if [ "$got" -eq "$want" ]; then
    pass "receipt holds the whole $BIG_EVENT_BYTES-byte event"
  else
    fail "receipt event is $got characters, expected $want: check the node's log limit"
  fi
  if call eth_getLogs "[{\"address\":\"$contract\",\"fromBlock\":\"$block\",\"toBlock\":\"$block\"}]" &&
    [ "$(jq -r 'length' <<<"$RESULT")" = 1 ] &&
    [ "$(jq -r '.[0].data | length' <<<"$RESULT")" -eq "$want" ]; then
    pass "eth_getLogs returns the event"
  else
    fail "eth_getLogs does not return the event ${WHY}"
  fi
  if call eth_getLogs "[{\"address\":\"$contract\",\"blockHash\":\"$(jq -r '.blockHash' <<<"$RECEIPT")\"}]" &&
    [ "$(jq -r 'length' <<<"$RESULT")" = 1 ]; then
    pass "eth_getLogs by blockHash returns the event"
  else
    warn "eth_getLogs by blockHash does not return the event: is logs_by_block_hash on?"
  fi
else
  fail "no successful receipt for the large event: check the node's log limit and the Hercules log"
fi

done_

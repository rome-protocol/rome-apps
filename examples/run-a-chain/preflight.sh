#!/usr/bin/env bash
# Checks a chain's setup before (and after) "docker compose up". It only reads: it sends no
# transaction. Exit code 0 = no FAIL line.
#
#   ./preflight.sh          everything
#   ./preflight.sh --mint   only the gas mint, before you ask for registration. It needs curl, jq,
#                           SOLANA_RPC_URL and GAS_MINT (from the environment or .env).
#
# Optional environment:
#   LOG_PROBE_SIGNATURE  a transaction on your node whose log is over 10,000 bytes
#   LOG_SCAN_LIMIT       recent program transactions to look at (default 10)
#   MIN_PAYER_SOL        FAIL below this (default 3)
#   WARN_PAYER_SOL       WARN below this (default 5)
#   ROME_CLI             command that runs the rome CLI (default: docker compose run --rm -T cli)
#   PSQL                 command that runs psql on the chain database
#   ENV_FILE, KEYS_DIR, CONFIG_DIR
set -uo pipefail
cd "$(dirname "$0")" || exit 1
# shellcheck source=env.sh
. ./env.sh
mint_only=0
case ${1:-} in
  '') ;;
  --mint) mint_only=1 ;;
  *) echo "usage: ./preflight.sh [--mint]" >&2; exit 2 ;;
esac
if [ "$mint_only" -eq 0 ] || [ -f "${ENV_FILE:-.env}" ]; then
  load_env "${ENV_FILE:-.env}" || exit 1
fi

KEYS_DIR=${KEYS_DIR:-keys}
CONFIG_DIR=${CONFIG_DIR:-config}
LOG_SCAN_LIMIT=${LOG_SCAN_LIMIT:-10}
MIN_PAYER_SOL=${MIN_PAYER_SOL:-3}
WARN_PAYER_SOL=${WARN_PAYER_SOL:-5}
read -r -a CLI <<<"${ROME_CLI:-docker compose run --rm -T cli}"
read -r -a PSQL_CMD <<<"${PSQL:-docker compose exec -T postgres psql -U rome -d rome}"

TOKEN_PROGRAM=TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA
TOKEN_2022_PROGRAM=TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb
TX_V1_FEATURE=txv1aq4pp281K9um3tnPgkfX8UqtFT6wcVW3hNezGLL

fails=0
warns=0
pass() { echo "PASS  $*"; }
warn() { echo "WARN  $*"; warns=$((warns + 1)); }
fail() { echo "FAIL  $*"; fails=$((fails + 1)); }

# rpc <url> <method> <params>: the URL goes to curl on stdin, not on its command line.
rpc() {
  printf 'url = "%s"\n' "$1" |
    curl -sS --max-time "${RPC_TIMEOUT:-20}" -H 'content-type: application/json' \
      -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$2\",\"params\":$3}" -K - 2>/dev/null
}

# call <method> <params> [url]: sets RESULT to .result, or returns 1 with WHY.
call() {
  local body
  RESULT=
  WHY=
  if ! body=$(rpc "${3:-$SOLANA_RPC_URL}" "$1" "$2") || ! jq -e . >/dev/null 2>&1 <<<"$body"; then
    WHY="no JSON answer"
    return 1
  fi
  if jq -e '.error' >/dev/null <<<"$body"; then
    WHY=$(jq -r '"\(.error.code) \(.error.message)"' <<<"$body")
    return 1
  fi
  RESULT=$(jq -c '.result' <<<"$body")
}

# method <label> <method> <params> <jq test on the result>
method() {
  if call "$2" "$3" && jq -e "$4" >/dev/null 2>&1 <<<"$RESULT"; then
    pass "$1"
  else
    fail "$1 ${WHY:-unexpected answer}"
  fi
}

check_gas_mint() {
  echo "== gas mint"
  if call getAccountInfo "[\"$GAS_MINT\",{\"encoding\":\"jsonParsed\"}]" &&
    jq -e '.value.data.parsed.type == "mint"' >/dev/null 2>&1 <<<"$RESULT"; then
    owner=$(jq -r '.value.owner' <<<"$RESULT")
    case $owner in
      "$TOKEN_PROGRAM") pass "gas mint is an SPL Token mint" ;;
      "$TOKEN_2022_PROGRAM") warn "gas mint is a Token-2022 mint: read the gas token page" ;;
      *) fail "gas mint is owned by $owner, not a token program" ;;
    esac
    decimals=$(jq -r '.value.data.parsed.info.decimals' <<<"$RESULT")
    if [ "$decimals" -gt 18 ]; then
      fail "gas mint has $decimals decimals; the program allows 18 at most"
    elif [ "$mint_only" -eq 0 ] && [ "$decimals" != "$GAS_MINT_DECIMALS" ]; then
      fail "gas mint has $decimals decimals, GAS_MINT_DECIMALS is $GAS_MINT_DECIMALS"
    else
      pass "gas mint decimals: $decimals"
    fi
    # Hercules reads the rendered file, not .env.
    if [ "$mint_only" -eq 0 ]; then
      rendered=$(sed -n 's/^ *gas_mint_decimals: *\([0-9][0-9]*\).*/\1/p' "$CONFIG_DIR/hercules-config.yml" 2>/dev/null)
      if [ -n "$rendered" ] && [ "$rendered" != "$decimals" ]; then
        fail "$CONFIG_DIR/hercules-config.yml has gas_mint_decimals $rendered, the mint has $decimals: fix .env, then ./render.sh"
      fi
    fi
    if jq -e '[.value.data.parsed.info.extensions[]? |
        select((.extension == "transferHook" and (.state.programId // null) != null) or
               (.extension == "transferFeeConfig" and
                ([.state.olderTransferFee.transferFeeBasisPoints,
                  .state.newerTransferFee.transferFeeBasisPoints] | max) > 0))] | length > 0' \
      >/dev/null <<<"$RESULT"; then
      fail "gas mint has an active transfer hook or transfer fee: deposits would be refused"
    else
      pass "gas mint has no active transfer hook or fee"
    fi
    if jq -e 'any(.value.data.parsed.info.extensions[]?; .extension == "nonTransferable")' \
      >/dev/null <<<"$RESULT"; then
      fail "gas mint is non-transferable: deposits would be refused"
    fi
    if jq -e 'any(.value.data.parsed.info.extensions[]?;
        .extension == "defaultAccountState" and .state.accountState == "frozen")' \
      >/dev/null <<<"$RESULT"; then
      fail "gas mint creates token accounts frozen (defaultAccountState): deposits would be refused"
    fi
    if jq -e '.value.data.parsed.info.freezeAuthority // empty' >/dev/null <<<"$RESULT"; then
      warn "gas mint has a freeze authority"
    fi
  else
    fail "gas mint $GAS_MINT could not be read as a mint ${WHY}"
  fi
}

finish() {
  echo
  echo "$fails failed, $warns warnings"
  [ "$fails" -eq 0 ]
  exit
}

if [ "$mint_only" -eq 1 ]; then
  for t in curl jq; do
    command -v "$t" >/dev/null || fail "tool not found: $t"
  done
  for v in SOLANA_RPC_URL GAS_MINT; do
    [ -n "${!v:-}" ] || fail "not set: $v"
  done
  [ "$fails" -eq 0 ] || finish
  check_gas_mint
  finish
fi

echo "== tools and settings"
for t in curl jq solana-keygen awk; do
  command -v "$t" >/dev/null || fail "tool not found: $t"
done
[ "$fails" -eq 0 ] || exit 1
missing=0
for v in SOLANA_RPC_URL SOLANA_WS_URL SOLANA_BACKUP_RPC_URL PROGRAM_ID CHAIN_ID GAS_MINT \
  GAS_MINT_DECIMALS START_SLOT POSTGRES_PASSWORD ROME_APPS_VERSION ROME_APPS_NETWORK; do
  if [ -z "${!v:-}" ]; then
    fail "not set in .env: $v"
    missing=1
  fi
done
[ "$missing" -eq 0 ] || exit 1
pass ".env has the required values"

# The image tag is <ROME_APPS_VERSION>-<ROME_APPS_NETWORK>.
case $ROME_APPS_NETWORK in
  testnet | mainnet) ;;
  *) fail "ROME_APPS_NETWORK must be testnet or mainnet, not $ROME_APPS_NETWORK" ;;
esac
case $ROME_APPS_VERSION in
  *-testnet | *-mainnet) fail "ROME_APPS_VERSION is the release only (for example v0.9.1): the network goes in ROME_APPS_NETWORK" ;;
esac
[ "$fails" -eq 0 ] || exit 1

for f in proxy-config.yml hercules-config.yml; do
  if [ -d "$CONFIG_DIR/$f" ]; then
    fail "$CONFIG_DIR/$f is a directory, not a file: sudo rm -r $CONFIG_DIR, then ./render.sh"
  elif [ ! -f "$CONFIG_DIR/$f" ]; then
    fail "$CONFIG_DIR/$f is missing (run ./render.sh)"
  elif grep -qF "\${" "$CONFIG_DIR/$f"; then
    fail "$CONFIG_DIR/$f still has an unfilled \${...}"
  else
    pass "$CONFIG_DIR/$f is rendered"
  fi
done

echo "== Solana RPC node"
method "getHealth" getHealth '[]' '. == "ok"'
method "getVersion" getVersion '[]' '."solana-core"'
method "getLatestBlockhash" getLatestBlockhash '[]' '.value.blockhash'
blockhash=$(jq -r '.value.blockhash // empty' <<<"$RESULT" 2>/dev/null)
method "isBlockhashValid (CLI)" isBlockhashValid "[\"$blockhash\",{\"commitment\":\"processed\"}]" \
  '.value | type == "boolean"'
method "getSlot (confirmed)" getSlot '[{"commitment":"confirmed"}]' 'type == "number"'
method "getRecentPrioritizationFees" getRecentPrioritizationFees '[[]]' 'type == "array"'
method "getMinimumBalanceForRentExemption" getMinimumBalanceForRentExemption '[0]' 'type == "number"'
method "getBalance" getBalance "[\"$PROGRAM_ID\"]" '.value | type == "number"'
method "getMultipleAccounts" getMultipleAccounts \
  "[[\"$PROGRAM_ID\",\"$TX_V1_FEATURE\"],{\"encoding\":\"base64\"}]" '.value | length == 2'
method "program account is executable" getAccountInfo \
  "[\"$PROGRAM_ID\",{\"encoding\":\"base64\",\"dataSlice\":{\"offset\":0,\"length\":0}}]" \
  '.value.executable == true'

if call getAccountInfo "[\"$TX_V1_FEATURE\",{\"encoding\":\"base64\"}]" &&
  [ "$(jq -r '.value.data[0] // empty' <<<"$RESULT" | base64 -d 2>/dev/null | od -An -tu1 -N1 | tr -d ' ')" = "1" ]; then
  pass "version 1 transactions (SIMD-0385) are active"
else
  fail "version 1 transactions (SIMD-0385) are not active: the proxy will not start ${WHY}"
fi

if call getSlot '[{"commitment":"finalized"}]'; then
  slot=$RESULT
  method "getBlock (finalized)" getBlock \
    "[$slot,{\"encoding\":\"base64\",\"transactionDetails\":\"signatures\",\"rewards\":false,\"maxSupportedTransactionVersion\":1,\"commitment\":\"finalized\"}]" \
    '.blockhash'
else
  fail "getSlot (finalized) $WHY"
fi

first_block=
if call getFirstAvailableBlock '[]'; then
  first_block=$RESULT
  pass "getFirstAvailableBlock ($first_block)"
  if [ "$first_block" -gt "$START_SLOT" ]; then
    warn "the node no longer has START_SLOT $START_SLOT: an empty database needs the backup provider"
  fi
else
  fail "getFirstAvailableBlock $WHY"
fi

sigs=()
if call getSignaturesForAddress "[\"$PROGRAM_ID\",{\"limit\":$LOG_SCAN_LIMIT,\"commitment\":\"confirmed\"}]"; then
  pass "getSignaturesForAddress"
  while IFS= read -r s; do
    [ -n "$s" ] && sigs+=("$s")
  done < <(jq -r '.[].signature' <<<"$RESULT")
else
  fail "getSignaturesForAddress $WHY (start the node with --enable-rpc-transaction-history)"
fi

if [ "${#sigs[@]}" -gt 0 ]; then
  method "getSignatureStatuses" getSignatureStatuses \
    "[[\"${sigs[0]}\"],{\"searchTransactionHistory\":true}]" '.value | length == 1'
else
  warn "no transaction of the program on this node: getTransaction was not checked"
fi

# The node's log limit is not reported by any RPC method. A recorded transaction can show it.
probe=()
if [ -n "${LOG_PROBE_SIGNATURE:-}" ]; then
  probe=("$LOG_PROBE_SIGNATURE")
elif [ "${#sigs[@]}" -gt 0 ]; then
  probe=("${sigs[@]}")
fi
fetched=0
largest=0
cut=0
no_logs=0
if [ "${#probe[@]}" -gt 0 ]; then
  for s in "${probe[@]}"; do
    call getTransaction "[\"$s\",{\"encoding\":\"base64\",\"maxSupportedTransactionVersion\":1,\"commitment\":\"confirmed\"}]" || break
    [ "$RESULT" != null ] || continue
    fetched=$((fetched + 1))
    if ! jq -e '.meta.logMessages | type == "array"' >/dev/null <<<"$RESULT"; then
      no_logs=1
      continue
    fi
    size=$(jq '[.meta.logMessages[] | utf8bytelength] | add // 0' <<<"$RESULT")
    [ "$size" -le "$largest" ] || largest=$size
    if jq -e '.meta.logMessages | index("Log truncated")' >/dev/null <<<"$RESULT"; then
      cut=1
    fi
  done
  if [ "$fetched" -eq 0 ]; then
    fail "getTransaction ${WHY:-found nothing}"
  elif [ "$no_logs" -eq 1 ]; then
    fail "getTransaction returns no log messages (start the node with --enable-extended-tx-metadata-storage)"
  else
    pass "getTransaction returns log messages"
  fi
fi
if [ "$cut" -eq 1 ]; then
  fail "a transaction has a cut log: set --log-messages-bytes-limit (blocks processed before the flag stay cut)"
elif [ "$largest" -gt 10000 ]; then
  pass "the node keeps logs over 10,000 bytes (saw $largest)"
else
  warn "log limit not proven (largest log seen: $largest bytes). Check the node's flag, then run smoke.sh"
fi

ws_http=$SOLANA_WS_URL
case $ws_http in
  ws://*) ws_http="http://${ws_http#ws://}" ;;
  wss://*) ws_http="https://${ws_http#wss://}" ;;
esac
ws_key=$(head -c 16 /dev/urandom | base64) # the handshake takes 16 random bytes
ws_status=$(printf 'url = "%s"\n' "$ws_http" |
  curl -sS -i -N --http1.1 --max-time 3 -H 'Connection: Upgrade' -H 'Upgrade: websocket' \
    -H 'Sec-WebSocket-Version: 13' -H "Sec-WebSocket-Key: $ws_key" \
    -K - 2>/dev/null | head -n 1)
if [[ $ws_status == *" 101"* ]]; then
  pass "WebSocket accepts a connection"
else
  fail "WebSocket did not answer with 101 (SOLANA_WS_URL)"
fi

if call getFirstAvailableBlock '[]' "$SOLANA_BACKUP_RPC_URL"; then
  pass "backup provider answers"
  if [ "$SOLANA_BACKUP_RPC_URL" = "$SOLANA_RPC_URL" ]; then
    warn "SOLANA_BACKUP_RPC_URL equals SOLANA_RPC_URL: no failover and no backfill source"
  elif [ "$RESULT" -gt "$START_SLOT" ]; then
    warn "the backup provider no longer has START_SLOT $START_SLOT"
  fi
else
  fail "backup provider $WHY"
fi

check_gas_mint

echo "== registration"
# The "cli" service mounts the proxy config and keys/, so it cannot run without them.
rollups=
cli_ready=1
if [ ! -f "$CONFIG_DIR/proxy-config.yml" ] || [ ! -d "$KEYS_DIR" ]; then
  cli_ready=0
else
  rollups=$("${CLI[@]}" -p "$PROGRAM_ID" -u "$SOLANA_RPC_URL" get-rollups </dev/null 2>/dev/null)
fi
line=$(grep "chain: $CHAIN_ID," <<<"$rollups" | head -n 1)
if [ "$cli_ready" -eq 0 ]; then
  fail "registration not checked: create the keys and run ./render.sh first"
elif [ -z "$line" ]; then
  fail "chain $CHAIN_ID is not in get-rollups for this program (or the CLI did not run)"
else
  pass "chain $CHAIN_ID is registered"
  if [[ $line == *"mint: Some($GAS_MINT)"* ]]; then
    pass "registered gas mint matches GAS_MINT"
  else
    fail "registered gas mint differs from GAS_MINT: $line"
  fi
  reg_slot=$(sed -n 's/.*slot: \([0-9][0-9]*\).*/\1/p' <<<"$line")
  if [ -n "$reg_slot" ] && [ "$START_SLOT" -gt "$reg_slot" ]; then
    warn "START_SLOT $START_SLOT is after the registration slot $reg_slot"
  else
    pass "START_SLOT is not after the registration slot ($reg_slot)"
  fi
fi

echo "== image network"
# An image of the other network build holds another registration key than the program.
if [ "$cli_ready" -eq 0 ]; then
  fail "image network not checked: create the keys and run ./render.sh first"
else
  info=$("${CLI[@]}" -p "$PROGRAM_ID" -u "$SOLANA_RPC_URL" get-program-build-info </dev/null 2>/dev/null)
  features=$(sed -n 's/.*cargo_cfg_feature: "\([^"]*\)".*/\1/p' <<<"$info" | head -n 1)
  if [ -z "$features" ]; then
    fail "cannot read the program build (get-program-build-info)"
  elif [[ ",$features," == *",$ROME_APPS_NETWORK,"* ]]; then
    pass "the program is built with $features: ROME_APPS_NETWORK=$ROME_APPS_NETWORK fits"
  else
    fail "the program is built with $features, ROME_APPS_NETWORK is $ROME_APPS_NETWORK"
  fi
fi

echo "== payers"
payer_files=$(grep -o '/keys/[^" ]*\.json' "$CONFIG_DIR/proxy-config.yml" 2>/dev/null)
[ -n "$payer_files" ] || fail "no payer keypair in $CONFIG_DIR/proxy-config.yml"
for path in $payer_files; do
  file="$KEYS_DIR/${path#/keys/}"
  if ! pubkey=$(solana-keygen pubkey "$file" 2>/dev/null); then
    fail "cannot read payer keypair $file"
    continue
  fi
  [ -n "$(find "$file" -maxdepth 0 -user "${KEYS_UID:-1000}" 2>/dev/null)" ] ||
    warn "$file is not owned by KEYS_UID ${KEYS_UID:-1000}: the proxy may not be able to read it"
  if ! call getBalance "[\"$pubkey\"]"; then
    fail "getBalance of $pubkey $WHY"
    continue
  fi
  lamports=$(jq -r '.value' <<<"$RESULT")
  sol=$(awk -v l="$lamports" 'BEGIN { printf "%.4f", l / 1e9 }')
  level=$(awk -v s="$sol" -v min="$MIN_PAYER_SOL" -v low="$WARN_PAYER_SOL" \
    'BEGIN { print (s + 0 < min + 0) ? "fail" : (s + 0 < low + 0) ? "warn" : "pass" }')
  "$level" "payer $pubkey has $sol SOL"
done

echo "== database"
if count=$("${PSQL_CMD[@]}" -tAc 'select count(*) from __diesel_schema_migrations' </dev/null 2>/dev/null) &&
  [[ $count =~ ^[0-9]+$ ]]; then
  if [ "$count" -ge 30 ]; then
    pass "database reachable, $count migrations applied"
    # Hercules resumes after the highest slot it holds. It reads START_SLOT only when it holds
    # none, so blocks of another cluster or of an earlier run must not be in the database.
    if ! slots=$("${PSQL_CMD[@]}" -tAc "select coalesce(min(slot_number), 0) || ' ' || coalesce(max(slot_number), 0) from sol_block" </dev/null 2>/dev/null) ||
      ! [[ $slots =~ ^[0-9]+\ [0-9]+$ ]]; then
      fail "cannot read the slots in the database"
    elif [ "${slots#* }" -eq 0 ]; then
      pass "database holds no blocks: Hercules will start at START_SLOT"
    elif [ "${slots% *}" -lt "$START_SLOT" ]; then
      fail "database has blocks from slot ${slots% *}, before START_SLOT $START_SLOT. If it is from an earlier run, delete it: docker compose down -v"
    elif ! call getSlot '[{"commitment":"confirmed"}]'; then
      fail "database slots not compared with the cluster: getSlot $WHY"
    elif [ "${slots#* }" -gt $((RESULT + 1000)) ]; then
      fail "database has slot ${slots#* }, ahead of the node's slot $RESULT. Check that the node is not behind. If the database is from another cluster, delete it: docker compose down -v"
    else
      pass "database blocks (slot ${slots% *} to ${slots#* }) fit START_SLOT and the cluster"
    fi
  else
    fail "database has $count migrations, expected 30 or more (docker compose run --rm migrate)"
  fi
else
  fail "cannot read the database (docker compose up -d postgres; docker compose run --rm migrate)"
fi

finish

#!/usr/bin/env bash
# Renders templates/*.yml into config/*.yml with the values from .env.
set -euo pipefail
cd "$(dirname "$0")"
# shellcheck source=env.sh
. ./env.sh
load_env "${ENV_FILE:-.env}"

vars=(PROGRAM_ID CHAIN_ID GAS_MINT_DECIMALS START_SLOT GAS_TOKENS_PER_SOL
  SOLANA_RPC_URL SOLANA_WS_URL SOLANA_BACKUP_RPC_URL
  FEE_RECIPIENT_1 FEE_RECIPIENT_2 FEE_RECIPIENT_3 FEE_RECIPIENT_4 POSTGRES_PASSWORD)

command -v envsubst >/dev/null || { echo "envsubst not found (package gettext)" >&2; exit 1; }

missing=0
for v in "${vars[@]}"; do
  if [ -z "${!v:-}" ]; then
    echo "not set in .env: $v" >&2
    missing=1
  fi
done
[ "$missing" -eq 0 ] || exit 1

out=${CONFIG_DIR:-config}
mkdir -p "$out"
umask 077 # the files hold the database password
for f in proxy-config.yml hercules-config.yml; do
  if [ -d "$out/$f" ]; then
    echo "$out/$f is a directory, not a file: sudo rm -r $out, then ./render.sh" >&2
    exit 1
  fi
done
# shellcheck disable=SC2016 # envsubst wants the names written as ${NAME}
list=$(printf '${%s} ' "${vars[@]}")
for f in proxy-config.yml hercules-config.yml; do
  envsubst "$list" <"templates/$f" >"$out/$f"
  echo "wrote $out/$f"
done

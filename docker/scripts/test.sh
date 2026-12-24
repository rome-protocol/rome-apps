#!/usr/bin/env bash
# Tests for resolve-refs.sh, version-guard.sh, sibling-refs.conf and the pins in the
# workflows and the Dockerfile. No network: the sibling repositories are local and
# docker is a stub.
#
# usage: docker/scripts/test.sh
set -uo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
export GIT_AUTHOR_NAME=test GIT_AUTHOR_EMAIL=test@example.com
export GIT_COMMITTER_NAME=test GIT_COMMITTER_EMAIL=test@example.com

passed=0
failed=0

# check <name> <expected exit code> <text the output must contain> <command...>
check() {
  local name=$1 want_rc=$2 want=$3 out rc
  shift 3
  out=$("$@" 2>&1)
  rc=$?
  if [ "$rc" -eq "$want_rc" ] && [[ $out == *"$want"* ]]; then
    passed=$((passed + 1))
    printf 'ok   - %s\n' "$name"
  else
    failed=$((failed + 1))
    printf 'FAIL - %s\n       exit %s (wanted %s), output: %s\n' "$name" "$rc" "$want_rc" "$out"
  fi
}

# Three sibling repositories, each with one commit on main.
repos=$tmp/repos
for repo in rome-sdk rome-evm mollusk; do
  git init -q -b main "$repos/$repo.git"
  git -C "$repos/$repo.git" commit -q --allow-empty -m one
done
head_of() { git -C "$repos/$1.git" rev-parse "$2^{commit}"; }

refs() { REPO_BASE=$repos "$here/resolve-refs.sh" "$@"; }

# --- before and after the release tag exists ---
tag=v1.0.0
write() { printf '%s\n' "$@" >"$tmp/refs.env"; }
write "ROME_SDK_REF=$tag" "ROME_EVM_REF=$tag" "MOLLUSK_REF=$tag" FALLBACK_REF=main
file=$tmp/release.env
cp "$tmp/refs.env" "$file"

check "no tags yet: CI uses the fallback branch" 0 "rome_sdk=$(head_of rome-sdk main)" refs "$file"
check "no tags yet: the fallback is announced" 0 "rome-evm has no tag $tag yet, using main" refs "$file"
check "no tags yet: publishing fails" 1 "publishing needs a tag" refs --release "$file"

# Tag each sibling, one of them with an annotated tag, then move main on.
git -C "$repos/rome-sdk.git" tag "$tag"
git -C "$repos/rome-evm.git" tag -a -m release "$tag"
git -C "$repos/mollusk.git" tag "$tag"
for repo in rome-sdk rome-evm mollusk; do
  git -C "$repos/$repo.git" commit -q --allow-empty -m two
done

expected=$(printf 'rome_sdk=%s\nrome_evm=%s\nmollusk=%s' \
  "$(head_of rome-sdk "$tag")" "$(head_of rome-evm "$tag")" "$(head_of mollusk "$tag")")
check "publishing uses the tagged commits, not main" 0 "$expected" refs --release "$file"
check "CI uses the tagged commits too" 0 "$expected" refs "$file"

# --- the refs file of this repository ---
# Give the local repositories the tags it names, then it must resolve as a release does.
real=$here/../sibling-refs.conf
for pair in ROME_SDK_REF:rome-sdk ROME_EVM_REF:rome-evm MOLLUSK_REF:mollusk; do
  value=$(sed -n "s/^${pair%:*}=//p" "$real")
  [[ $value =~ ^[0-9a-f]{40}$ ]] || git -C "$repos/${pair#*:}.git" tag -f "$value" >/dev/null 2>&1
done
check "docker/sibling-refs.conf is complete and well formed" 0 "mollusk=" refs --release "$real"

# --- other refs files ---
commit=$(head_of rome-sdk main)

write "ROME_SDK_REF=$commit" "ROME_EVM_REF=$tag" "MOLLUSK_REF=$tag" FALLBACK_REF=main
check "a full commit hash is used as written" 0 "rome_sdk=$commit" refs --release "$tmp/refs.env"
write ROME_SDK_REF=main "ROME_EVM_REF=$tag" "MOLLUSK_REF=$tag" FALLBACK_REF=main
check "publishing from a branch name fails" 1 "publishing needs a tag" refs --release "$tmp/refs.env"
write "ROME_SDK_REF=$tag" "ROME_EVM_REF=$tag" FALLBACK_REF=main
check "a missing line fails" 1 "must set MOLLUSK_REF" refs "$tmp/refs.env"
write "ROME_SDK_REF=$tag" "ROME_SDK_REF=$tag" "ROME_EVM_REF=$tag" "MOLLUSK_REF=$tag" FALLBACK_REF=main
check "a repeated line fails" 1 "must set ROME_SDK_REF" refs "$tmp/refs.env"
# The value must reach the file as written.
# shellcheck disable=SC2016
write 'ROME_SDK_REF=$(exit 0)' "ROME_EVM_REF=$tag" "MOLLUSK_REF=$tag" FALLBACK_REF=main
check "shell text in a value fails" 1 "must set ROME_SDK_REF" refs "$tmp/refs.env"
write ROME_SDK_REF=v9.9.9 "ROME_EVM_REF=$tag" "MOLLUSK_REF=$tag" FALLBACK_REF=gone
check "a missing fallback branch fails" 1 "has no branch gone" refs "$tmp/refs.env"
check "an unreadable repository fails, it does not fall back" 1 "cannot read rome-sdk" \
  env "REPO_BASE=$tmp/nowhere" "$here/resolve-refs.sh" "$file"
check "a missing refs file fails" 1 "usage" refs "$tmp/absent.env"

# --- version-guard.sh, with a stub in place of docker ---
mkdir "$tmp/bin"
cat >"$tmp/bin/docker" <<'STUB'
#!/usr/bin/env bash
[ "$1 $2 $3" = "buildx imagetools inspect" ] || { echo "unexpected docker call: $*"; exit 99; }
case $STUB in
  published) echo "Name: $4"; exit 0 ;;
  absent) echo "ERROR: $4: not found" >&2; exit 1 ;;
  no-manifest) echo "ERROR: manifest unknown" >&2; exit 1 ;;
  denied) echo "ERROR: failed to authorize: 403 Forbidden" >&2; exit 1 ;;
  no-plugin) echo "docker: 'buildx' is not a docker command." >&2; exit 1 ;;
  no-command) echo "sh: docker-buildx: command not found" >&2; exit 127 ;;
esac
STUB
chmod +x "$tmp/bin/docker"

image=ghcr.io/example/app
guard() {
  local stub=$1
  shift
  PATH="$tmp/bin:$PATH" STUB=$stub "$here/version-guard.sh" "$@"
}

check "a new version gives the full tag" 0 "ref=$image:v0.9.0-testnet" guard absent "$image" v0.9.0 testnet
check "'manifest unknown' also means not published" 0 "ref=$image:v0.9.0-mainnet" guard no-manifest "$image" v0.9.0 mainnet
check "a suffix is allowed" 0 "ref=$image:v1.2.3-rc.1-testnet" guard absent "$image" v1.2.3-rc.1 testnet
check "a published tag is never overwritten" 1 "never overwritten" guard published "$image" v0.9.0 testnet
check "a registry refusal stops the publish" 1 "cannot tell" guard denied "$image" v0.9.0 testnet
check "a missing buildx stops the publish" 1 "cannot tell" guard no-plugin "$image" v0.9.0 testnet
check "a missing command stops the publish" 1 "cannot tell" guard no-command "$image" v0.9.0 testnet
for bad in "" 0.9.0 v0.9 v01.0.0 v0.9.0- v0.9.0/x 'v0.9.0 x' 'v0.9.0;x' main latest; do
  check "version '$bad' is refused" 1 "not a release version" guard absent "$image" "$bad" testnet
done
check "an unknown network is refused" 1 "unknown network" guard absent "$image" v0.9.0 ci

# --- pins ---
# Lines that use an action without a full commit hash and the tag it stands for.
unpinned_actions() {
  grep -hE '^[[:space:]]*(- )?uses:' "$root"/.github/workflows/*.yml |
    grep -vE 'uses: [A-Za-z0-9_./-]+@[0-9a-f]{40} # v[0-9]+(\.[0-9]+)*$'
}
# Images named in the Dockerfile without a digest (later stages build on "base").
unpinned_images() {
  grep -E '^(FROM|# syntax=)' "$root/docker/Dockerfile" |
    grep -vE '@sha256:[0-9a-f]{64}( AS [a-z]+)?$|^FROM base AS [a-z]+$'
}
check "every action is pinned by commit hash" 1 "" unpinned_actions
check "every base image is pinned by digest" 1 "" unpinned_images

printf '\n%s passed, %s failed\n' "$passed" "$failed"
[ "$failed" -eq 0 ]

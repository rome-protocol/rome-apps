#!/usr/bin/env bash
# Turn docker/sibling-refs.conf into one commit hash for each sibling repository.
#
# usage: resolve-refs.sh [--release] <refs-file>
# prints: rome_sdk=<commit>, rome_evm=<commit>, mollusk=<commit>
#
# A tag that does not exist yet is replaced by FALLBACK_REF. With --release
# (used to publish images) it is an error instead. A repository that cannot be
# read is always an error.
set -euo pipefail

repo_base=${REPO_BASE:-https://github.com/rome-protocol}

die() { echo "resolve-refs: $*" >&2; exit 1; }

release=0
if [ "${1:-}" = --release ]; then
  release=1
  shift
fi
if [ "$#" -ne 1 ] || [ ! -r "$1" ]; then
  die "usage: resolve-refs.sh [--release] <refs-file>"
fi
refs_file=$1

# The value of one setting. The file is read as text, never sourced.
setting() {
  local value
  value=$(sed -n "s/^$1=//p" "$refs_file")
  [[ $value =~ ^[A-Za-z0-9][A-Za-z0-9._/-]*$ ]] ||
    die "$refs_file must set $1 exactly once, to a tag, branch or commit hash"
  printf '%s' "$value"
}

# The commit a tag or branch points at in a sibling repository, empty if it has none.
# An annotated tag lists its commit on the "^{}" line.
commit_of() {
  local repo=$1 ref=$2 listed
  listed=$(git ls-remote "$repo_base/$repo.git" "$ref" "$ref^{}") || die "cannot read $repo"
  printf '%s\n' "$listed" | awk -v ref="$ref" '
    $2 == ref "^{}" { peeled = $1 }
    $2 == ref { plain = $1 }
    END { if (peeled != "") print peeled; else if (plain != "") print plain }'
}

resolve() {
  local key=$1 repo=$2 ref fallback commit
  ref=$(setting "$key") || exit 1
  if [[ $ref =~ ^[0-9a-f]{40}$ ]]; then
    printf '%s' "$ref"
    return 0
  fi
  commit=$(commit_of "$repo" "refs/tags/$ref") || exit 1
  if [ -z "$commit" ]; then
    [ "$release" -eq 0 ] || die "$repo has no tag $ref; publishing needs a tag or a commit hash"
    fallback=$(setting FALLBACK_REF) || exit 1
    echo "resolve-refs: $repo has no tag $ref yet, using $fallback" >&2
    commit=$(commit_of "$repo" "refs/heads/$fallback") || exit 1
    [ -n "$commit" ] || die "$repo has no branch $fallback"
  fi
  printf '%s' "$commit"
}

# Each "|| exit 1" matters: a failure inside $(...) does not stop the script by itself.
sdk=$(resolve ROME_SDK_REF rome-sdk) || exit 1
evm=$(resolve ROME_EVM_REF rome-evm) || exit 1
mollusk=$(resolve MOLLUSK_REF mollusk) || exit 1
printf 'rome_sdk=%s\nrome_evm=%s\nmollusk=%s\n' "$sdk" "$evm" "$mollusk"

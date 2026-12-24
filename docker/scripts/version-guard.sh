#!/usr/bin/env bash
# Decide whether an image may be published.
#
# usage: version-guard.sh <image> <version> <testnet|mainnet>
# prints: ref=<image>:<version>-<network>
#
# Fails when the version is not a release version, or when the tag is already
# published: a published version tag is never overwritten. If the registry does
# not give a clear answer, it fails too.
set -euo pipefail

die() { echo "version-guard: $*" >&2; exit 1; }

[ "$#" -eq 3 ] || die "usage: version-guard.sh <image> <version> <testnet|mainnet>"
image=$1
version=$2
network=$3

[[ $version =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z][0-9A-Za-z.-]{0,60})?$ ]] ||
  die "'$version' is not a release version (vMAJOR.MINOR.PATCH, optionally -suffix)"
case $network in
  testnet | mainnet) ;;
  *) die "unknown network '$network'" ;;
esac

ref="$image:$version-$network"
if output=$(docker buildx imagetools inspect "$ref" 2>&1); then
  die "$ref is already published and is never overwritten"
fi
case $output in
  *"$ref: not found"* | *"manifest unknown"* | *"name unknown"*) ;;
  *) die "cannot tell whether $ref exists: $output" ;;
esac
printf 'ref=%s\n' "$ref"

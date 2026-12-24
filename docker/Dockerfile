# syntax=docker/dockerfile:1.4@sha256:9ba7531bd80fb0a858632727cf7a112fbfd19b17e94c4e84ced81e24ef1a0dbc

# The build context is the parent folder of the sibling checkouts (see the Docker
# section of README.md). linux/amd64 only.

# Same compiler version as rust-toolchain.toml; change both together.
FROM rust:1.93.1-slim-trixie@sha256:c0a38f5662afdb298898da1d70b909af4bda4e0acff2dc52aea6360a9b9c6956 AS base

RUN apt-get update -qq && \
    apt-get upgrade -y -qq && \
    apt-get install -y -qq --no-install-recommends \
    perl pkg-config libssl-dev \
    libpq-dev build-essential \
    curl protobuf-compiler cmake libudev-dev git ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# The Solana CLI, from the release archive of Anza, which maintains the Agave
# client. The version is the one the on-chain program is built with (rome-evm
# Cargo.toml, [workspace.metadata.cli]). The checksum is the SHA-256 that GitHub
# lists for the release asset; change both together.
FROM base AS solana
ARG SOLANA_VERSION=v4.3.0
ARG SOLANA_SHA256=c97289a8abb1d0efb497d8b5cb285baabd9b7f8ea6647f5d145c5dc8ff3611e8

RUN test "$(dpkg --print-architecture)" = amd64 || { echo "this image builds for linux/amd64 only" >&2; exit 1; } && \
    curl --proto '=https' --tlsv1.2 -sSfL --retry 3 -o /tmp/solana.tar.bz2 \
      "https://github.com/anza-xyz/agave/releases/download/${SOLANA_VERSION}/solana-release-x86_64-unknown-linux-gnu.tar.bz2" && \
    echo "${SOLANA_SHA256}  /tmp/solana.tar.bz2" | sha256sum -c - && \
    mkdir -p /out && \
    tar -xjf /tmp/solana.tar.bz2 -C /out --no-same-owner --strip-components=2 solana-release/bin/solana

FROM base AS builder
ARG FEATURE

COPY ./rome-evm /opt/rome-evm
COPY ./rome-sdk /opt/rome-sdk
# rome-sdk depends on ../mollusk by path, so mollusk must sit beside it.
COPY ./mollusk /opt/mollusk
COPY ./rome-apps /opt/rome-apps

WORKDIR /opt/rome-apps/

# BuildKit cache mounts:
# - /usr/local/cargo/registry + git: avoid re-downloading + re-decoding every crate
# - /opt/rome-apps/target: avoid re-linking unchanged crates across builds
# Cache-mount contents are NOT layered into the final image, so binaries must
# be copied to /out/ (a real directory) before the mount unmounts, so the
# runtime stage can pick them up via COPY --from=builder /out/...
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=/opt/rome-apps/target,sharing=locked \
    RUSTFLAGS="-D warnings" cargo build --release --features "${FEATURE}" --no-default-features && \
    ls -l /opt/rome-apps/target/release/ && \
    mkdir -p /out && \
    cp /opt/rome-apps/target/release/proxy \
       /opt/rome-apps/target/release/cli \
       /opt/rome-apps/target/release/hercules \
       /opt/rome-apps/target/release/rome-via-api \
       /opt/rome-apps/target/release/rome-via-sync \
       /opt/rome-apps/target/release/rome-via-enrich \
       /opt/rome-apps/target/release/rome-audit \
       /out/

RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    cargo install diesel_cli --no-default-features --features postgres

FROM base AS runtime

COPY --from=solana /out/solana /usr/bin/solana
COPY --from=builder /usr/local/cargo/bin/diesel /opt
COPY --from=builder /out/proxy /opt/
COPY --from=builder /out/cli /opt/
COPY --from=builder /out/hercules /opt/
COPY --from=builder /out/rome-via-api /opt/
COPY --from=builder /out/rome-via-sync /opt/
COPY --from=builder /out/rome-via-enrich /opt/
COPY --from=builder /out/rome-audit /opt/
COPY ./rome-apps/docker/entrypoint.sh /opt/
COPY ./rome-apps/docker/cli.sh /opt/
COPY ./rome-apps/docker/cli-deploy.sh /opt/
COPY ./rome-apps/docker/apply_migrations /opt/
COPY ./rome-sdk/rome-evm-client/src/indexer/pg_storage/migrations /opt/migrations

RUN groupadd --system rome && \
    useradd --system --gid rome --create-home --shell /bin/bash rome && \
    chown -R rome:rome /opt

USER rome:rome

WORKDIR /opt

ENTRYPOINT ["./entrypoint.sh"]

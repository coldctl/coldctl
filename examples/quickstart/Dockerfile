# syntax=docker/dockerfile:1
#
# Quickstart image: coldctl, the PostgreSQL connector and the DuckDB CLI in one
# container, for the disposable local demo in this directory. NOT a deployment
# image; use the repository Dockerfile and DOCKER.md for that.
#
# Why a separate image: release builds only run signed connector packages that
# are installed from a connector registry. Until a signed release is published,
# the demo builds the connector from this checkout and enables coldctl's
# development connector path (debug assertions in coldctl-core only, plus
# COLDCTL_ALLOW_UNVERIFIED_CONNECTOR=1). Everything else is an optimized build.
#
# Build context is the repository root (see compose.yaml). The root .dockerignore
# only admits Cargo.toml, Cargo.lock and crates/, which is all this needs.

FROM rust:1.89-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config libssl-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
RUN --mount=type=cache,id=coldctl-quickstart-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=coldctl-quickstart-target,target=/src/target,sharing=locked \
    cargo build --release --locked -p coldctl -p coldctl-connector-postgres \
        --config 'profile.release.package.coldctl-core.debug-assertions=true' \
    && mkdir -p /out \
    && cp target/release/coldctl target/release/coldctl-connector-postgres /out/

FROM debian:bookworm-slim AS duckdb
ARG DUCKDB_VERSION=1.2.2
ARG TARGETARCH
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl unzip \
    && rm -rf /var/lib/apt/lists/* \
    && case "${TARGETARCH:-amd64}" in \
         amd64) arch=amd64 ;; \
         arm64) arch=aarch64 ;; \
         *) echo "unsupported architecture: ${TARGETARCH}" >&2; exit 1 ;; \
       esac \
    && curl -fsSL -o /tmp/duckdb.zip \
         "https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_VERSION}/duckdb_cli-linux-${arch}.zip" \
    && unzip -o /tmp/duckdb.zip -d /usr/local/bin \
    && chmod 755 /usr/local/bin/duckdb \
    && rm /tmp/duckdb.zip

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -g 10001 coldctl \
    && useradd -u 10001 -g 10001 -m -d /home/coldctl coldctl \
    && mkdir -p /var/lib/coldctl /usr/local/lib/coldctl \
    && chown 10001:10001 /var/lib/coldctl
COPY --from=build /out/coldctl /out/coldctl-connector-postgres /usr/local/lib/coldctl/
COPY --from=duckdb /usr/local/bin/duckdb /usr/local/bin/duckdb
# `coldctl ...` inside this container always uses the state volume.
RUN printf '%s\n' '#!/bin/sh' 'exec /usr/local/lib/coldctl/coldctl --data-dir /var/lib/coldctl "$@"' \
        > /usr/local/bin/coldctl \
    && chmod 755 /usr/local/bin/coldctl
USER 10001:10001
ENV HOME=/home/coldctl \
    COLDCTL_ALLOW_UNVERIFIED_CONNECTOR=1 \
    COLDCTL_POSTGRES_CONNECTOR=/usr/local/lib/coldctl/coldctl-connector-postgres
# Fetch DuckDB's S3 extension at build time so queries work without a download later.
RUN duckdb -c "INSTALL httpfs;"
WORKDIR /var/lib/coldctl
CMD ["sleep", "infinity"]

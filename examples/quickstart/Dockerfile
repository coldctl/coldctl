# syntax=docker/dockerfile:1
#
# Quickstart image: a published coldctl release, its signed PostgreSQL connector
# and the DuckDB CLI, for the disposable local demo in this directory. NOT a
# deployment image; use the repository Dockerfile and DOCKER.md for that.
#
# Nothing is compiled. The agent archive is checked against the release's
# SHA256SUMS, and the connector is installed through the signed registry with
# the same pinned root as scripts/install.sh, exactly as a user would install it.
# The release workflow publishes this image as ghcr.io/coldctl/coldctl-quickstart.
# To run this checkout's unreleased code, use `scripts/demo.sh --from-source`.

ARG UBUNTU=ubuntu:24.04@sha256:24737cef17f4e22b1977df7d9a05e77c4e28b7da5b8911f8d8ccda136bf3573c

FROM ${UBUNTU} AS fetch
ARG COLDCTL_VERSION
# Keep in sync with ROOT_SHA256 in scripts/install.sh (sha256 of release/root.json).
ARG ROOT_SHA256=4d9385f1efc3899ebe52000e0d40961ba8788d2b290c2508c76faf395b2218c1
ARG DUCKDB_VERSION=1.2.2
RUN test -n "${COLDCTL_VERSION}" || { echo "COLDCTL_VERSION build argument is required" >&2; exit 1; }
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl unzip \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /fetch
RUN set -eu; \
    base="https://github.com/coldctl/coldctl/releases/download/v${COLDCTL_VERSION}"; \
    stem="coldctl-${COLDCTL_VERSION}-x86_64-unknown-linux-gnu"; \
    curl -fsSLO "$base/SHA256SUMS"; \
    curl -fsSLO "$base/$stem.tar.gz"; \
    curl -fsSLO "$base/root.json"; \
    grep "  $stem.tar.gz\$" SHA256SUMS | sha256sum -c -; \
    echo "${ROOT_SHA256}  root.json" | sha256sum -c -; \
    tar -xzf "$stem.tar.gz"; \
    install -m 755 "$stem/coldctl" /fetch/coldctl; \
    curl -fsSL -o duckdb.zip "https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_VERSION}/duckdb_cli-linux-amd64.zip"; \
    unzip -o duckdb.zip -d /fetch; \
    chmod 755 /fetch/duckdb

FROM ${UBUNTU}
ARG COLDCTL_VERSION
ARG ROOT_SHA256=4d9385f1efc3899ebe52000e0d40961ba8788d2b290c2508c76faf395b2218c1
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3t64 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -g 10001 coldctl \
    && useradd -u 10001 -g 10001 -m -d /home/coldctl coldctl \
    && mkdir -p /var/lib/coldctl /usr/local/lib/coldctl \
    && chown 10001:10001 /var/lib/coldctl
COPY --from=fetch /fetch/coldctl /usr/local/lib/coldctl/coldctl
COPY --from=fetch /fetch/duckdb /usr/local/bin/duckdb
COPY --from=fetch /fetch/root.json /usr/local/lib/coldctl/root.json
# `coldctl ...` inside this container always uses the state volume.
RUN printf '%s\n' '#!/bin/sh' 'exec /usr/local/lib/coldctl/coldctl --data-dir /var/lib/coldctl "$@"' \
        > /usr/local/bin/coldctl \
    && chmod 755 /usr/local/bin/coldctl
USER 10001:10001
ENV HOME=/home/coldctl
# Install the signed connector into the state directory; Docker copies it into the
# demo's fresh state volume. The release's own download URL holds its registry.
RUN coldctl init \
    && coldctl connector registry \
         --url "https://github.com/coldctl/coldctl/releases/download/v${COLDCTL_VERSION}/" \
         --root /usr/local/lib/coldctl/root.json --root-sha256 "${ROOT_SHA256}" \
    && coldctl connector install postgres --version "${COLDCTL_VERSION}" \
    && coldctl connector doctor \
    && duckdb -c "INSTALL httpfs;"
LABEL org.opencontainers.image.source=https://github.com/coldctl/coldctl \
      org.opencontainers.image.description="coldctl quickstart demo (not for production)" \
      org.opencontainers.image.version="${COLDCTL_VERSION}"
WORKDIR /var/lib/coldctl
CMD ["sleep", "infinity"]

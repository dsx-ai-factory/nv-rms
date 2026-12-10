#
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# ── Stage 1: Builder ──
# Rust toolchain + protoc (for tonic build scripts). Compiles the release binary
# and runs tests. Used as the base for CI test/lint/coverage jobs.
#
# Builder dependencies are installed without apt-get: some CI runners (notably
# aarch64) fail apt metadata verification with "invalid signature" errors.

FROM rust:1.96-bookworm AS production-build

ARG TARGETARCH
ARG PROTOC_VERSION=28.3

# protoc binary only (prost/tonic do not need libprotobuf-dev).
RUN set -eux; \
    arch="${TARGETARCH:-$(dpkg --print-architecture)}"; \
    case "${arch}" in \
        amd64) protoc_arch=x86_64 ;; \
        arm64) protoc_arch=aarch_64 ;; \
        *) echo "unsupported architecture: ${arch}" >&2; exit 1 ;; \
    esac; \
    curl -fsSL -o /tmp/protoc.zip \
        "https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/protoc-${PROTOC_VERSION}-linux-${protoc_arch}.zip"; \
    unzip -o /tmp/protoc.zip -d /usr/local bin/protoc 'include/*'; \
    rm /tmp/protoc.zip; \
    protoc --version

WORKDIR /app

# Tests and SSH host-key defaults require a stable home directory. Do not rely
# on the floating Rust base image to define HOME.
ENV HOME=/root

# Install the pinned toolchain and its components (see rust-toolchain.toml).
# The base image default is 1.96.1; rust-toolchain.toml pins 1.96.0. Installing
# components before this file is present targets the wrong toolchain and breaks
# `cargo fmt` / `cargo clippy` in CI (including on aarch64 runners).
COPY rust-toolchain.toml .
RUN rustc --version \
    && cargo install cargo-llvm-cov@0.6.21 cargo-deny@0.20.2 --locked

COPY . .

# Container builds use the default linker; lld is installed via apt for local dev
# (see .cargo/config.toml) but apt is avoided in this image (see stage header).
# vergen-gitcl needs git CLI + a .git dir at compile time, but .git is
# excluded from the build context via .dockerignore.  Inject the values
# as build-time env vars instead; vergen 9.x uses them as overrides.
ARG VERGEN_GIT_SHA
ARG VERGEN_GIT_DESCRIBE

# librms and tonic-client-wrapper build only as dependencies here: as selected
# members, their default features (librms `client`, tonic-client-wrapper
# `tls-ring`) would unify into the shipped binaries' dependency graph.
RUN sed -i '/fuse-ld=lld/d' .cargo/config.toml \
    && cargo build --release --workspace --exclude librms --exclude tonic-client-wrapper

# Pre-compile test and benchmark binaries so the CI run-tests and run-benchmarks jobs don't need to recompile
FROM production-build AS builder
RUN cargo test --workspace --release --no-run \
    && cargo bench --workspace --no-run


# ── Stage 2: Release ──
# Minimal runtime image with the service binary, the NVFWUPD CLI for operator
# diagnostics, and runtime tools used by firmware activation paths.

FROM nvcr.io/nvidia/base/ubuntu:noble-20261120.1@sha256:83f1b064a50512287718d82b40a56aa22f8bf79d3031aa966cc82ae863bfa01d AS release

RUN apt-get update && apt-get install -y --no-install-recommends \
        apt \
        ca-certificates \
        ipmitool \
        libapt-pkg6.0 \
        libpam-modules \
        libpam-modules-bin \
        libpam-runtime \
        libpam0g \
        libpcre2-8-0 \
        perl-base \
        zlib1g \
    && rm -rf /var/lib/apt/lists/*

COPY --from=production-build /app/target/release/rackmanagementservice /usr/local/bin/
COPY --from=production-build /app/target/release/nvfwupd /usr/local/bin/

EXPOSE 8801

# RMS reads all runtime configuration from a TOML file (default
# /etc/rms/config.toml). No configuration is baked into the image; supply it at
# run time via a read-only bind mount (Docker) or a ConfigMap volume (Kubernetes):
#
#   docker run -v "$PWD/config.toml:/etc/rms/config.toml:ro" \
#     -e DATABASE_URL="postgres://..." rms-api:latest
#
# See docker/config.example.toml for a documented template. Override the path
# with `--config <path>` if needed.
ENTRYPOINT ["rackmanagementservice"]

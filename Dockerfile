# syntax=docker/dockerfile:1
#
# The `krusta` binary with Krusta Studio built in, as a small non-root image. By default it
# runs `krusta studio` on 0.0.0.0:4200; arguments after the image name are more
# `krusta studio` flags, for example `--server https://agents.example.com`. See docs/deploy/docker.md.
#
# Multi-arch: the UI and the binary are built on the build machine's platform and the binary
# is cross-compiled for the target, so `docker buildx build --platform linux/amd64,linux/arm64`
# needs no emulation for the compile.

ARG RUST_VERSION=1
ARG NODE_VERSION=22

# 1. The Studio UI, into crates/krusta-studio/assets (identical for every platform).
FROM --platform=$BUILDPLATFORM node:${NODE_VERSION}-bookworm-slim AS ui
WORKDIR /src
RUN corepack enable
COPY package.json pnpm-lock.yaml pnpm-workspace.yaml ./
COPY ui/package.json ui/
RUN pnpm install --frozen-lockfile --filter @krusta/ui
COPY ui ui
RUN pnpm --dir ui exec vite build

# 2. The `krusta` binary, cross-compiled for the target platform. The Rust version comes from
# rust-toolchain.toml (installed below), not from RUST_VERSION, which only picks the base image
# (it needs rustup 1.28 or later, for `rustup toolchain install` without arguments).
FROM --platform=$BUILDPLATFORM rust:${RUST_VERSION}-bookworm AS build
ARG TARGETARCH
WORKDIR /src
COPY rust-toolchain.toml ./
RUN case "$TARGETARCH" in \
      amd64) echo x86_64-unknown-linux-gnu > /rust-target ;; \
      arm64) echo aarch64-unknown-linux-gnu > /rust-target ;; \
      *) echo "unsupported architecture: $TARGETARCH" >&2; exit 1 ;; \
    esac \
 && if [ "$TARGETARCH" = arm64 ] && [ "$(uname -m)" != aarch64 ]; then \
      apt-get update && apt-get install -y --no-install-recommends gcc-aarch64-linux-gnu libc6-dev-arm64-cross \
      && rm -rf /var/lib/apt/lists/*; \
    fi \
 && if [ "$TARGETARCH" = amd64 ] && [ "$(uname -m)" != x86_64 ]; then \
      apt-get update && apt-get install -y --no-install-recommends gcc-x86-64-linux-gnu libc6-dev-amd64-cross \
      && rm -rf /var/lib/apt/lists/*; \
    fi \
 && rustup toolchain install \
 && rustup target add "$(cat /rust-target)"
# Cross linkers for both targets. On a native build (target = build machine) the RUN below
# unsets them, because Debian's native `gcc` is the right linker there.
ENV CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
    CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc
COPY . .
COPY --from=ui /src/crates/krusta-studio/assets crates/krusta-studio/assets
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target,id=krusta-target-$TARGETARCH \
    if [ "$(uname -m)" = "$(cut -d- -f1 /rust-target)" ]; then \
      unset CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER; \
    fi \
 && KRUSTA_STUDIO_REQUIRE_UI=1 cargo build --release --locked -p krusta-cli --target "$(cat /rust-target)" \
 && cp "target/$(cat /rust-target)/release/krusta" /krusta

# 3. Runtime: glibc and nothing else, as an unprivileged user.
FROM gcr.io/distroless/cc-debian12:nonroot
LABEL org.opencontainers.image.source="https://github.com/krusta-ai/krusta" \
      org.opencontainers.image.description="The krusta command with Krusta Studio built in" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0"
COPY --from=build /krusta /usr/local/bin/krusta
EXPOSE 4200
ENTRYPOINT ["/usr/local/bin/krusta", "studio", "--addr", "0.0.0.0:4200"]

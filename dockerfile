# An example of using standalone Python builds with multistage images.

# Compile the rail-decoder PyO3 extension in its own stage, scoped to
# rail-decoder/ only, so unrelated repo changes don't bust its cache.
#
# This stage runs on the BUILD platform and cross-compiles for TARGETARCH
# (zig as the linker, maturin's bundled CPython sysconfig standing in for a
# target interpreter), so the arm64 wheel is built natively instead of under
# QEMU emulation, which is an order of magnitude slower for arrow. The output
# is a manylinux_2_17 wheel, which installs on the bookworm builder below.
# build-essential is still needed: cargo links build.rs and proc-macros for
# the host with the system cc; zig only links the target artifact.
FROM --platform=$BUILDPLATFORM ghcr.io/astral-sh/uv:bookworm-slim AS rust-builder
ARG TARGETARCH
WORKDIR /build
RUN apt-get update && \
    apt-get install -y --no-install-recommends curl build-essential ca-certificates protobuf-compiler && \
    rm -rf /var/lib/apt/lists/*
COPY rail-decoder/ rail-decoder/
# sharing=locked: buildx builds amd64 and arm64 in parallel, and both would
# otherwise race to bootstrap rustup into the same cache mounts.
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=cache,target=/root/.rustup,sharing=locked \
    --mount=type=cache,target=/root/.cargo,sharing=locked \
    --mount=type=cache,target=/build/rail-decoder/target,sharing=locked \
    case "$TARGETARCH" in \
    amd64) RUST_TARGET=x86_64-unknown-linux-gnu ;; \
    arm64) RUST_TARGET=aarch64-unknown-linux-gnu ;; \
    *) echo "unsupported TARGETARCH: $TARGETARCH" >&2; exit 1 ;; \
    esac && \
    ( [ -x /root/.cargo/bin/cargo ] || curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal ) && \
    . "$HOME/.cargo/env" && \
    rustup default stable && \
    rustup target add "$RUST_TARGET" && \
    mkdir -p /tmp/wheels && \
    cd rail-decoder && \
    uvx --python 3.13 --from 'maturin[zig]' maturin build --release \
    --target "$RUST_TARGET" --zig --interpreter python3.13 --out /tmp/wheels

# First, build the application in the `/app` directory
FROM ghcr.io/astral-sh/uv:bookworm-slim AS builder
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy

# Omit development dependencies
ENV UV_NO_DEV=1

# Configure the Python directory so it is consistent
ENV UV_PYTHON_INSTALL_DIR=/python

# Only use the managed Python version
ENV UV_PYTHON_PREFERENCE=only-managed

# Install Python before the project for caching
RUN uv python install 3.13

WORKDIR /app
RUN --mount=type=cache,target=/root/.cache/uv \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    uv sync --locked --no-install-project
COPY . /app
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked

COPY --from=rust-builder /tmp/wheels /tmp/wheels
RUN --mount=type=cache,target=/root/.cache/uv \
    uv pip install /tmp/wheels/*.whl

# Then, use a final image without uv
FROM debian:bookworm-slim

# pyarrow's S3FileSystem (analysis/curated_fs.py) goes through the AWS C++
# SDK, which verifies TLS against the OS trust store -- unlike boto3, which
# rides on Python's bundled certifi regardless of what's installed at the OS
# level. Without this package that store is empty, so any pyarrow S3 call
# fails with "unable to get local issuer certificate" even though boto3 calls
# in the same container succeed. Never caught before because gold always read
# curated/ off local disk in the monolithic task; the stage split's
# --silver-dir s3://... path is the first thing to ever exercise it.
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Setup a non-root user
RUN groupadd --system --gid 999 nonroot \
    && useradd --system --gid 999 --uid 999 --create-home nonroot

# Copy the Python version
COPY --from=builder /python /python

# Copy the application from the builder
COPY --from=builder --chown=nonroot:nonroot /app /app

# Place executables in the environment at the front of the path
ENV PATH="/app/.venv/bin:$PATH"

# Use the non-root user to run our application
USER nonroot

# Use `/app` as the working directory
WORKDIR /app

# Liveness: the poll loop refreshes poll_state/.heartbeat every tick. If it
# hasn't been touched in the last 2 minutes the loop is hung or dead, so report
# unhealthy and let an external supervisor (autoheal) restart the container.
# start-period covers startup before the first tick writes the file.
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD find /app/data/poll_state/.heartbeat -mmin -2 2>/dev/null | grep -q . || exit 1

# Run the application by default
CMD ["python", "main.py", "--frequency", "15"]
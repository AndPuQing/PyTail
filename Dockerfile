# syntax=docker/dockerfile:1

# ---------------------------------------------------------------------------
# Build stage
# ---------------------------------------------------------------------------
# `src/generated/{ui.css,ui.js}` are committed, so `cargo build` alone produces
# the complete binary: neither Bun nor Tailwind has to run inside the image.
FROM rust:1-slim-bookworm AS builder

ENV CARGO_TERM_COLOR=always \
    CARGO_INCREMENTAL=0

WORKDIR /build

SHELL ["/bin/bash", "-o", "pipefail", "-c"]

COPY Cargo.toml Cargo.lock ./

# Compile the dependency graph against a stub crate first. This layer only
# changes when `Cargo.toml`/`Cargo.lock` change, so CI's layer cache keeps the
# expensive release build (LTO, one codegen unit) of the dependencies. The stub
# artifacts of this crate are removed again so the real build cannot reuse them.
RUN mkdir -p src/bin \
 && : > src/lib.rs \
 && printf 'fn main() {}\n' > src/main.rs \
 && for bin in fanout_bench hot_path_bench root_summary_bench; do \
      printf 'fn main() {}\n' > "src/bin/${bin}.rs"; \
    done \
 && cargo build --release --locked --bin pytail \
 && rm -rf src target/release/pytail target/release/deps/*pytail*

COPY src ./src

# `COPY` preserves the source mtimes, which may be older than the artifacts
# built above; touching them guarantees Cargo recompiles this crate.
RUN find src -type f -exec touch {} + \
 && cargo build --release --locked --bin pytail \
 && install -Dm0755 target/release/pytail /out/pytail

# ---------------------------------------------------------------------------
# Runtime stage
# ---------------------------------------------------------------------------
FROM debian:bookworm-slim AS runtime

ARG VERSION=dev
ARG REVISION=unknown
ARG SOURCE=https://github.com/AndPuQing/PyTail

LABEL org.opencontainers.image.title="PyTail" \
      org.opencontainers.image.description="Incremental PyPI Simple API caching mirror" \
      org.opencontainers.image.url="$SOURCE" \
      org.opencontainers.image.source="$SOURCE" \
      org.opencontainers.image.documentation="$SOURCE#readme" \
      org.opencontainers.image.version="$VERSION" \
      org.opencontainers.image.revision="$REVISION"

# `ca-certificates` is what makes the TLS upstreams (PyPI, PyTorch, mirrors)
# reachable; the binary is otherwise self-contained (bundled SQLite, rustls,
# mimalloc). The package version is deliberately unpinned so rebuilds keep
# picking up current CA roots.
# hadolint ignore=DL3008
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 pytail \
 && useradd --system --uid 10001 --gid pytail --home-dir /data \
      --shell /usr/sbin/nologin pytail \
 && mkdir -p /data \
 && chown 10001:10001 /data

COPY --from=builder /out/pytail /usr/local/bin/pytail

# Cache directory: project pages, package blobs and `index.sqlite3`.
VOLUME ["/data"]

# Numeric so `runAsNonRoot` checks (Kubernetes, OpenShift) can verify it.
USER 10001:10001
WORKDIR /data

EXPOSE 3141

# Extra flags can be appended, e.g.
#   docker run … pytail --cache-max-size 20G --torch-flat-index
# or replace the command entirely:
#   docker run … --help
ENTRYPOINT ["/usr/local/bin/pytail"]
CMD ["--bind", "0.0.0.0:3141", "--cache-dir", "/data"]

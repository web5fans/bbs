# Use the official Rust image.
# https://hub.docker.com/_/rust
FROM rust:latest AS builder
WORKDIR /build
ENV PROTOC_NO_VENDOR 1
# native-tls (reqwest / tokio-tungstenite) links against OpenSSL, whose
# headers and pkg-config are needed at build time.
RUN apt-get update && \
    apt-get install -y --no-install-recommends pkg-config libssl-dev && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*
COPY . /build/
RUN cargo build --release

# Slim runtime: the binary only needs glibc, OpenSSL (native-tls) and CA
# certificates at runtime — the Rust toolchain that rust:latest carries is
# not required to run it. (sqlx talks to PostgreSQL over pure Rust, so no
# libpq is needed here, unlike web5-indexer.)
FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && (apt-get install -y --no-install-recommends libssl3 \
        || apt-get install -y --no-install-recommends libssl3t64) \
    && rm -rf /var/lib/apt/lists/*
RUN useradd -m bbs
USER bbs
COPY --from=builder /build/target/release/bbs /usr/bin/bbs
# The k8s deployment overrides this with its own command (config mounted at
# /etc/bbs/config.toml); keep a sane default for a bare `docker run`.
CMD ["bbs", "-c", "/etc/bbs/config.toml"]
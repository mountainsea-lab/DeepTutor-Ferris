# Multi-stage pure-Rust production image for DeepTutor (`deeptutor-server` + `deeptutor-cli`).
# Zero Python runtime required; defaults to `DEEPTUTOR_STANDALONE_RUST=1`.

FROM rust:1.86-bookworm AS builder

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY app ./app
COPY crates ./crates

RUN cargo build --release -p deeptutor-server -p deeptutor-cli

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /src/target/release/deeptutor-server /usr/local/bin/deeptutor-server
COPY --from=builder /src/target/release/deeptutor /usr/local/bin/deeptutor

ENV DEEPTUTOR_STANDALONE_RUST=1 \
    DEEPTUTOR_HOME=/var/lib/deeptutor \
    DEEPTUTOR_BIND_HOST=0.0.0.0 \
    PORT=8001 \
    RUST_LOG=deeptutor_server=info,warn

VOLUME ["/var/lib/deeptutor"]
EXPOSE 8001

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8001/health/ready || exit 1

ENTRYPOINT ["/usr/local/bin/deeptutor-server"]

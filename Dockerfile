# syntax=docker/dockerfile:1.7

# =============================================================================
# Stage 1: Build pure-Rust deeptutor-server & deeptutor CLI (headless, zero GTK)
# =============================================================================
FROM rust:1-bookworm AS rust-builder

ARG TARGETARCH
WORKDIR /src

# Copy workspace manifests & sources (apps/desktop-tauri is excluded in .dockerignore)
COPY Cargo.toml Cargo.lock ./
COPY app ./app
COPY crates ./crates

RUN --mount=type=cache,id=cargo-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cargo-git,target=/usr/local/cargo/git \
    --mount=type=cache,id=cargo-target-${TARGETARCH},target=/src/target \
    CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
    cargo build --release -p deeptutor-server -p deeptutor-cli \
    && mkdir -p /out \
    && cp /src/target/release/deeptutor-server /out/deeptutor-server \
    && cp /src/target/release/deeptutor /out/deeptutor

# =============================================================================
# Stage 2: Build Next.js standalone Web UI on native build host architecture
# =============================================================================
FROM --platform=$BUILDPLATFORM node:22-bookworm-slim AS web-builder

ARG APP_VERSION=docker
WORKDIR /src/web

COPY web/package.json web/package-lock.json ./
RUN --mount=type=cache,id=npm-cache,target=/root/.npm \
    npm ci --legacy-peer-deps

COPY web ./
ENV DEEPTUTOR_SKIP_NEXT_TYPECHECK=1 \
    DEEPTUTOR_RELEASE_VERSION=${APP_VERSION} \
    NEXT_TELEMETRY_DISABLED=1

RUN npm run build

# =============================================================================
# Stage 3: Minimal multi-arch runtime image (no Python, no Rust toolchain)
# =============================================================================
FROM node:22-bookworm-slim AS runtime

ARG APP_VERSION=docker
LABEL org.opencontainers.image.title="DeepTutor-Ferris" \
      org.opencontainers.image.description="Pure-Rust AI-native learning companion with embedded RAG/GraphRAG and Next.js Web UI" \
      org.opencontainers.image.source="https://github.com/mountainsea-lab/DeepTutor-Ferris" \
      org.opencontainers.image.version="${APP_VERSION}"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl tini \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=rust-builder /out/deeptutor-server /app/bin/deeptutor-server
COPY --from=rust-builder /out/deeptutor /app/bin/deeptutor
COPY --from=web-builder /src/web/.next/standalone /app/web
COPY scripts/docker/entrypoint.sh /app/entrypoint.sh

RUN sed -i 's/\r$//' /app/entrypoint.sh \
    && chmod +x /app/entrypoint.sh /app/bin/deeptutor-server /app/bin/deeptutor \
    && ln -sf /app/bin/deeptutor /usr/local/bin/deeptutor \
    && mkdir -p /app/data

ENV DEEPTUTOR_HOME=/app \
    DEEPTUTOR_STANDALONE_RUST=1 \
    DEEPTUTOR_BIND_HOST=0.0.0.0 \
    BACKEND_PORT=8001 \
    FRONTEND_PORT=3000 \
    FRONTEND_HOST=0.0.0.0 \
    NODE_ENV=production

EXPOSE 3000 8001
VOLUME ["/app/data"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD curl -fsS "http://127.0.0.1:${BACKEND_PORT}/health/live" || exit 1

ENTRYPOINT ["/usr/bin/tini", "--", "/app/entrypoint.sh"]

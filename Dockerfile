# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder

WORKDIR /app

# Build with persistent BuildKit caches for cargo registry, git deps, and target dir
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=cache,id=news-api-cargo-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=news-api-cargo-git,target=/usr/local/cargo/git \
    --mount=type=cache,id=news-api-target,target=/app/target \
    cargo build --release --locked --bin news_api \
    && cp /app/target/release/news_api /app/news_api \
    && strip /app/news_api

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --shell /bin/sh appuser

WORKDIR /app
COPY --from=builder /app/news_api /app/news_api
RUN chown appuser:appuser /app/news_api

USER appuser

ENV HOST=0.0.0.0 \
    PORT=8000 \
    RUST_LOG=info

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["/app/news_api", "--healthcheck"]

ENTRYPOINT ["/app/news_api"]

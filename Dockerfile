# syntax=docker/dockerfile:1

FROM --platform=linux/amd64 rust:1-bookworm AS builder

WORKDIR /app

# Dependency cache layer
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src \
    && echo "pub fn _placeholder() {}" > src/lib.rs \
    && echo "fn main() {}" > src/main.rs \
    && cargo build --release --locked --bin news_api \
    && rm -rf src

# Build real application
COPY src ./src
RUN touch src/lib.rs src/main.rs \
    && cargo build --release --locked --bin news_api \
    && strip /app/target/release/news_api

FROM --platform=linux/amd64 debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --shell /bin/sh appuser

WORKDIR /app
COPY --from=builder /app/target/release/news_api /app/news_api
RUN chown appuser:appuser /app/news_api

USER appuser

ENV HOST=0.0.0.0 \
    PORT=8000 \
    RUST_LOG=info

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["/app/news_api", "--healthcheck"]

ENTRYPOINT ["/app/news_api"]

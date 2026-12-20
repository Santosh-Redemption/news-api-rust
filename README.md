# news_api-rust

Strict 1:1 drop-in Rust rewrite of the Python FastAPI News Intelligence & Map Contract HTTP/SSE API server (`News/backend/app/main.py` and `app/api/*`).

The Python ML/LLM worker (`News/backend/app/worker.py`, `pipeline/*`) and Alembic migrations remain untouched on the shared ParadeDB (PostgreSQL 17 + PostGIS + `pg_trgm` + `pgvector`) database.

## Stack

- **Rust**: Edition 2024, MSRV `1.94` (verified on `1.99.0`)
- **HTTP / Runtime**: `axum 0.8.9`, `tokio 1.55.0`, `tower 0.5.3`, `tower-http 0.7.1`
- **Database**: `sqlx 0.9.1` (`tls-rustls-ring-webpki`, `postgres`, `uuid`, `chrono`, `rust_decimal`, `json`)
- **Caching**: `moka 0.12.16` (7 bounded TTL caches matching Python's invalidation matrix)
- **Realtime**: `PgListener("news_events")` + `tokio::sync::broadcast` `SseHub` + `Last-Event-ID` replay

## API Routes (15 total)

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/health` | Liveness probe (`{"status":"ok"}`) |
| `GET` | `/api/v1/pins` | Map pins GeoJSON (`overlay=news\|alerts`, `mode=day_slice`) |
| `GET` | `/api/v1/pins/news/{cluster_id}` | Single cluster detail (with 5-hop merge redirect) |
| `GET` | `/api/v1/alerts` | Official alerts list |
| `GET` | `/api/v1/alerts/{alert_id}` | Official alert detail |
| `GET` | `/api/v1/news/search` | Bounded v2.4 hybrid search (BM25 `SAVEPOINT` + `pg_trgm` + Gazetteer/Outlet RRF) |
| `GET` | `/api/v1/news/clusters` | 24-param filtered cluster list with 9 keyset cursor modes |
| `GET` | `/api/v1/news/clusters/{cluster_id}/trace` | Provenance, revisions, articles & 10-hop/25-cluster thread |
| `GET` | `/api/v1/news/facets` | Disjunctive 6-dimension facet counts |
| `GET` | `/api/v1/news/filter-options` | Active outlets and upazilas/city corporations |
| `GET` | `/api/v1/news/events` | Public Developing Events spotlight & history |
| `GET` | `/api/v1/news/events/{event_id}` | Full Developing Event chronological dossier |
| `POST` | `/api/v1/admin/news/events` | Bearer-protected Developing Event creation |
| `PATCH` | `/api/v1/admin/news/events/{event_id}` | Bearer-protected tri-state override & alert retirement |
| `GET` | `/api/v1/events/stream` | SSE stream with channel filtering, `Last-Event-ID` replay & 25s heartbeats |

## Local Development

```bash
cp .env.example .env

# Run unit + live ParadeDB integration tests (expects ParadeDB on localhost:5433)
DATABASE_URL=postgres://postgres:postgres@localhost:5433/postgres cargo test

# Build release binary
cargo build --release --locked --bin news_api
```

Built-in container healthcheck mode:

```bash
/app/news_api --healthcheck
```

## Live Side-by-Side Parity Diff

`scripts/parity_diff.py` uses Python 3 stdlib only and diffs HTTP status, headers (`ETag`, `Cache-Control`, `Access-Control-*`, `X-Query-Time`), conditional `304`, cursor payloads, error envelopes, and SSE framing across all 15 routes:

```bash
python3 scripts/parity_diff.py \
  --py-url http://127.0.0.1:8001 \
  --rs-url http://127.0.0.1:8002 \
  --admin-key parity-test-secret
```

Last verified run: **`56 passed, 0 diffs`** (`cargo test`: **73 unit + 7 integration passed, 0 warnings**).

## Measured Memory Footprint

Measured immediately after the 56-case live parity sweep against local ParadeDB (`localhost:5433`):

| Server | Warm RSS | Notes |
| --- | --- | --- |
| Python FastAPI (`uvicorn --workers 1`) | `128.6 MiB` (`131728 KiB`) | Local parity run |
| `news_api-rust` (release binary) | `15.1 MiB` (`15464 KiB`) | **8.5x reduction** (target: `< 50 MiB`) |
| `news_api-rust` (Docker container) | `2.7 MiB` (`2.711MiB`) | After `/health` + `/api/v1/pins`; image `151.79 MiB` (`debian:bookworm-slim` + `ca-certificates`) |

## Docker Build & Run

```bash
docker build --platform linux/amd64 -t news-api-rust:local .

docker run --rm -p 8000:8000 \
  -e DATABASE_URL="postgresql+asyncpg://postgres:postgres@host.docker.internal:5433/postgres" \
  -e ADMIN_API_KEY="" \
  news-api-rust:local
```

## Azure `vm-api` Cutover & Rollback

On Azure `vm-api` (`Standard_B2ats_v2`, 1 GiB RAM behind Caddy):

1. Keep `News/deploy/azure/api/Caddyfile` (`flush_interval -1`) and `.env` **unchanged** — `news_api-rust` natively normalizes `postgresql+asyncpg://` and `?ssl=require`.
2. In `News/deploy/azure/api/docker-compose.yml`, update the `api` service:
   - Change `image:` to `ghcr.io/<owner>/news-api-rust:<sha-or-latest>`.
   - Replace the Python `healthcheck.test` with:
     ```yaml
     test: ["CMD", "/app/news_api", "--healthcheck"]
     ```
     (The minimal Debian image intentionally omits Python and `curl`.)
3. Deploy and smoke test over TLS:
   ```bash
   docker compose pull api && docker compose up -d api
   curl -fsS https://api.aparajeyobangla.live/health
   curl -fsS "https://api.aparajeyobangla.live/api/v1/pins?overlay=news&mode=day_slice" | head -c 200
   curl -N --max-time 3 "https://api.aparajeyobangla.live/api/v1/events/stream"
   ```
4. **Rollback**: Revert `image:` back to `ghcr.io/santosh-redemption/news-api:latest` (and restore the Python `healthcheck.test`), then run `docker compose up -d api`. No database migrations or worker changes are needed.

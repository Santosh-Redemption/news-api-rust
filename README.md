# news-api-rust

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

Last verified run: **`56 passed, 0 diffs`** (`cargo test`: **96 passed, 0 warnings** — 84 unit + 12 integration).

## Measured Memory Footprint

Measured during the cutover parity sweep (local ParadeDB `localhost:5433`) and live Azure `vm-api` (`Standard_B2ats_v2`, 1 GiB RAM):

| Server | Warm RSS | Notes |
| --- | --- | --- |
| Python FastAPI (local, `uvicorn --workers 1`) | `134.43 MiB` (`137656 KiB`) | Local parity run |
| `news-api-rust` (local, release binary) | `14.98 MiB` (`15336 KiB`) | **9.0x reduction** (target: `< 50 MiB`) |
| Python FastAPI (Azure `vm-api`) | `286 MiB` (`32.24%` of `887.1 MiB`) | Pre-cutover live container |
| `news-api-rust` (Azure `vm-api`) | `16.29 MiB` boot / `22.94 MiB` post-smoke (`2.59%`) | **12.5x reduction** live at `https://api.aparajeyobangla.live` |

## Docker Build & Run

```bash
docker build --platform linux/amd64 -t news-api-rust:local .

docker run --rm -p 8000:8000 \
  -e DATABASE_URL="postgresql+asyncpg://postgres:postgres@host.docker.internal:5433/postgres" \
  -e ADMIN_API_KEY="" \
  news-api-rust:local
```

## Azure `vm-api` Deployment & Rollback

Live on Azure `vm-api` (`Standard_B2ats_v2`, 1 GiB RAM behind Caddy at `https://api.aparajeyobangla.live`) running `ghcr.io/santosh-redemption/news-api-rust:latest`:

1. `News/deploy/azure/api/Caddyfile` (`flush_interval -1`) and `.env` stay **unchanged** — `news-api-rust` natively normalizes `postgresql+asyncpg://` and `?ssl=require`.
2. `News/deploy/azure/api/docker-compose.yml` uses:
   - `image: ghcr.io/santosh-redemption/news-api-rust:latest`
   - `test: ["CMD", "/app/news_api", "--healthcheck"]` (the minimal Debian image intentionally omits Python and `curl`).
3. Update and smoke test over TLS:
   ```bash
   docker compose pull api && docker compose up -d api
   curl -fsS https://api.aparajeyobangla.live/health
   curl -fsS "https://api.aparajeyobangla.live/api/v1/pins?overlay=news&mode=day_slice" | head -c 200
   curl -N --max-time 3 "https://api.aparajeyobangla.live/api/v1/events/stream"
   ```
4. **Rollback**: `/opt/news-api/docker-compose.yml.py-backup` is preserved on `vm-api`. Restore it (`cp docker-compose.yml.py-backup docker-compose.yml && docker compose up -d api`) to revert to `ghcr.io/santosh-redemption/news-api:latest`. No database migrations or worker changes are needed.

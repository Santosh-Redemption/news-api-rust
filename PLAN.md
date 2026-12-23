# Rust Rewrite Plan: `news-api-rust`

Strict 1:1 drop-in rewrite of the Python FastAPI News Intelligence & Map Contract HTTP/SSE server (`News/backend/app/main.py` + `app/api/*`) in Rust.

## 1. Context, Scope & Non-Goals

### Current Python Backend Audit (`News/backend`, ~45,686 LOC)

The existing Python backend splits cleanly into two independent runtimes sharing a single ParadeDB (PostgreSQL 17 + PostGIS + `pg_trgm` + `pgvector`) database:

- **HTTP + SSE API Server (~5,300 LOC, zero ML dependencies)**:
  - `app/main.py` (lifespan, CORS, exception handlers, 7 `TTLCache`s, `LISTEN news_events` fan-out loop, `GET /health`).
  - `app/api/` (`__init__.py`, `pins.py`, `alerts.py`, `clusters.py`, `events.py`, `admin_events.py`, `filter_query.py`, `filters_meta.py`, `search.py`, `search_engine.py`, `stream.py`).
  - `app/schemas/` (`map_contract.py`, `portal_api.py`, `alerts_api.py`).
  - `app/db/` (`models.py`, `repositories.py`, `session.py`).
  - `app/config.py`.
  - Two small pure/SQL helper imports from `app/pipeline/`:
    - `normalize_bangla()` from `app/pipeline/normalize.py` (Unicode NFC, Bangla nukta precomposition, zero-width stripping preserving ra-yaphala ZWJ, whitespace collapse).
    - `retire_incident_alerts_for_refs()` and `_compute_affected_dates()` from `app/pipeline/alerts/news_extractor.py` (used by `PATCH /api/v1/admin/news/events/{event_id}` when retiring/archiving a developing event).
  - Packaged by `News/backend/Dockerfile.api` (using `requirements-api.txt`, `--workers 1`, ~88.8 MiB base RSS) and published to `ghcr.io/santosh-redemption/news-api:latest`.
- **Ingestion / ML / LLM Worker (~38,000 LOC, out of scope)**:
  - `app/worker.py`, `app/worker_telemetry.py`, `app/worker_tui.py`, `app/pipeline/*`.
  - 15 Alembic migrations (`alembic/versions/0001..0015`).
  - Runs `BAAI/bge-m3` ONNX/PyTorch embeddings, Transformer NER, Bangladesh gazetteer, cross-lingual clustering, alert pollers, LiteLLM/Instructor summarization, and Textual TUI.

### Rewrite Scope

- Create a standalone Rust crate at `/home/bad/Documents/Labs/Hackathon/news-api-rust`.
- Rewrite **only the HTTP + SSE API server** (all 15 routes, Postgres `LISTEN news_events` + 7 bounded TTL caches, SSE fan-out hub, and `ADMIN_API_KEY`-gated admin overrides).
- **Strict 1:1 drop-in contract compatibility**: identical HTTP paths, query/path/body/header parameters, validation rules, JSON schemas (including conditional field omissions), `ApiErrorResponse` error envelopes and codes, `ETag`/`304`, `Cache-Control`, `X-Query-Time`, CORS headers, `Asia/Dhaka` (`+06:00`) timestamps, and SSE framing/replay/heartbeats. Neither `News/portal` nor `aparajeyo-bangla` should require any client changes.
- Keep `News/backend`'s Python worker and Alembic migrations completely untouched on the shared database.

### Target Production Environment

- **`vm-api`**: Azure `Standard_B2ats_v2` (x64, 1 GiB RAM, 2 GiB swapfile) running the API container behind `caddy:2-alpine`:
  - `reverse_proxy api:8000 { flush_interval -1 }`
  - `encode @compressible zstd gzip` (explicitly excluding `/api/v1/events/stream`)
  - Cloudflare `trusted_proxies static` with `client_ip_headers CF-Connecting-IP X-Forwarded-For`
- **`vm-db`**: Azure `Standard_B2pts_v2` (ARM64, 1 GiB RAM) running `paradedb/paradedb:0.21.5-pg17` over private VNet (`~1 ms` RTT) with self-signed TLS (`ssl=on`, `scram-sha-256`, `max_connections=50`). Clients connect using `?ssl=require`.

### Non-Goals

- No rewrite of `app/worker.py`, ML models, scrapers, alert pollers, LLM summarization, or Textual TUI.
- No schema migrations in Rust (`alembic` in `News/backend` remains the single source of truth).
- No edits to the `News/` repository during the initial build and parity testing phase.
- No API contract redesign (v3 changes are out of scope).

---

## 2. Complete Endpoint & Contract Inventory (All 15 Routes)

All timestamps returned by the API are formatted in `Asia/Dhaka` (`+06:00`) ISO 8601 at second precision (`YYYY-MM-DDTHH:MM:SS+06:00`). All 4xx/5xx errors return:

```json
{
  "error": {
    "code": "STRING",
    "message": "STRING",
    "details": { ... } // omitted when null/absent
  }
}
```

ETag handling across all cached/JSON GET endpoints computes a strong quoted SHA-256 over the exact serialized UTF-8 JSON bytes (`"<sha256-hex>"`). `If-None-Match` supports comma-separated tags, weak `W/` prefix stripping, quote stripping, and `*`, returning `304 Not Modified` with the same `ETag` and cache headers.

### 2.1 `GET /health`
- **Source**: `app/main.py`
- **Auth**: None. No DB query.
- **Response (`200`)**: `{"status":"ok"}`

### 2.2 `GET /api/v1/pins`
- **Source**: `app/api/pins.py`, `app/api/alerts.py`
- **Query Params**:
  - `overlay` (required): `news` or `alerts` (else `400 INVALID_PARAMETER`).
  - `mode` (default `"day_slice"`): must be `"day_slice"` (else `400 INVALID_PARAMETER`).
  - When `overlay=news`:
    - `date` (optional `YYYY-MM-DD` BST, default today BST; invalid -> `400 INVALID_DATE`).
    - `district_id` (optional, trimmed; empty treated as `None`).
    - `travel_alerts_only` (bool, default `false`).
    - **Query**: `news_clusters` where `content_type = 'news'`, `location_precision != 'National'`, `geom IS NOT NULL`, `district_id IS NOT NULL`, `event_time >= lookback_start` (`day_start - 2h`) and `event_time < day_end` (`day_start + 24h`). Optional `district_id` and `is_travel_alert = true`. Ordered `event_time ASC, id ASC`. Selects `ST_X(geom), ST_Y(geom)`.
    - **Response (`200`)**: `NewsDaySliceFeatureCollection` (`type: "FeatureCollection"`, `metadata: { overlay: "news", date, timezone: "Asia/Dhaka", window_default_minutes: 60, decay_tail_minutes: 60, lookback_start_epoch }`, `features: NewsPinFeature[]`).
    - **Cache**: `day_slice_cache` (capacity `256`, TTL `60s`), key `(date_str, norm_district, travel_alerts_only)`.
  - When `overlay=alerts`:
    - `high_priority_only` (bool, default `true`).
    - `district_id` (optional, trimmed).
    - `category` (optional `AlertCategory`, invalid -> `400 INVALID_PARAMETER`).
    - `severity` (optional `AlertSeverity`, invalid -> `400 INVALID_PARAMETER`).
    - **Query**: `alerts JOIN alert_sources` where `alerts.is_active = true`, `alert_sources.is_active = true`, `location_precision != 'National'`, `geom IS NOT NULL`. Optional `is_high_priority = true`, `primary_district_id = $d OR affected_district_ids @> ARRAY[$d]::text[]`, `alert_category = $c`, `severity = $s`. Ordered `is_high_priority DESC, issued_at DESC, id ASC`, `LIMIT 200`.
    - **Response (`200`)**: `AlertOverlayFeatureCollection` (`metadata: { overlay: "alerts", timezone: "Asia/Dhaka", high_priority_only, total_count }`, `features: AlertPinFeature[]`).
    - **Cache**: `alerts_overlay_cache` (capacity `128`, TTL `60s`), key `(high_priority_only, norm_district, norm_category, norm_severity)`.
- **Headers**: `ETag`, `Cache-Control: public, max-age=30, stale-while-revalidate=60`.

### 2.3 `GET /api/v1/pins/news/{cluster_id}`
- **Source**: `app/api/pins.py`
- **Path Param**: `cluster_id` (strict UUID; invalid -> `400 INVALID_ID`).
- **Query**: `cluster_detail_select()` (`news_clusters LEFT JOIN districts LEFT JOIN upazilas` + `ST_X(geom), ST_Y(geom)`) where `id = $cid AND content_type = 'news'`. If not found, follow `cluster_merges` redirects up to `5` hops (cycle-protected) and re-query with `content_type = 'news'`. Miss -> `404 CLUSTER_NOT_FOUND`.
- **Hydration**: `hydrate_pin_details` loads non-wire-duplicate `news_articles JOIN outlets` ordered `published_time ASC, id ASC`, plus `developing_events(id, title_en, title_bn)` if `developing_event_id IS NOT NULL`. Strips `evidence` from `fact_attributions`. Sets `coordinates: null` if `location_precision == "National"` or geom null.
- **Response (`200`)**: `NewsPinDetail` (omits `developing_event_id`, `developing_event_title_en`, `developing_event_title_bn` when `developing_event_id` is absent/not found).
- **Headers**: `ETag`, `Cache-Control: public, max-age=30, stale-while-revalidate=60`.

### 2.4 `GET /api/v1/news/clusters`
- **Source**: `app/api/clusters.py`, `app/api/filter_query.py`, `app/api/search_engine.py`
- **Query Params (24 total, 22 filters + pagination/sort)**:
  1. `precision`: CSV of `LocationPrecision` (`Exact`, `Upazila`, `District-wide`, `National`)
  2. `date`: `YYYY-MM-DD` BST
  3. `from`: `YYYY-MM-DD` BST (start inclusive `00:00:00+06:00`)
  4. `to`: `YYYY-MM-DD` BST (end exclusive next day `00:00:00+06:00`)
  5. `all_dates`: bool (default `false`)
  6. `division_id`: string
  7. `district_id`: string
  8. `upazila_id`: string
  9. `include_mentioned_districts`: bool (default `false`)
  10. `exclude_national`: bool (default `false`)
  11. `category`: CSV of `NewsCategory`
  12. `content_type`: CSV of `ContentType` (`news`, `opinion`, `editorial`, `feature`, `analysis`)
  13. `min_corroboration`: decimal `0.0..=100.0`
  14. `min_sources`: int `1..=100`
  15. `coverage_scope`: `international` | `national` | `local` | `local_only`
  16. `local_only`: bool (default `false`; requires `local_count > 0 AND national_count == 0 AND international_count == 0`)
  17. `travel_alerts_only`: bool (default `false`)
  18. `developing_only`: bool (default `false`; `developing_event_id IN (SELECT id FROM developing_events WHERE status IN ('developing','monitoring') AND is_force_retired = false)`)
  19. `language`: `bn` | `en` | `bilingual` (`bilingual` checks `cluster_languages @> ARRAY['bn','en']`)
  20. `outlet_id`: CSV of outlet IDs (max 20 unique, non-empty segments; matches non-wire-duplicate `news_articles`)
  21. `q`: trimmed non-empty search text
  22. `sort`: `newest` | `oldest` | `corroboration` | `sources` | `relevance`
  23. `limit`: int `1..=50` (default `20`)
  24. `cursor`: URL-safe base64 (no `=` padding) compact JSON keyset cursor
- **Date & Legacy Rules**:
  - Combining `date` with `from`/`to` -> `400 INVALID_PARAMETER`.
  - `from > to` -> `400 INVALID_PARAMETER`.
  - Blank CSV or blank enum values -> `400 INVALID_PARAMETER`.
  - Legacy Map National Banner compatibility: if `precisions == ("National",)` and `!all_dates` and `date == None` and `from == None` and `to == None`, default window to today BST **and** (when `content_type` is unset) default `content_type = ("news",)`.
- **Default Sort Rules**:
  - With `q`: `parsed.sort.unwrap_or("relevance")`.
  - Without `q`: if `local_only || coverage_scope == "local_only"` -> `"corroboration"`; else if `precisions == ("National",)` and `date.is_some()` -> `"oldest"`; else `"newest"`. Explicit `sort=relevance` without `q` maps to `"newest"`.
- **Keyset Cursor Formats** (invalid base64/JSON/mode/fields -> `400 INVALID_CURSOR`):
  - Non-search SQL modes: `desc`, `asc`, `local_corr`, `sources`:
    - `{"mode": "...", "ts": "<ISO>", "id": "<uuid>"}`, plus `"corr": "<decimal-str>"` for `local_corr`/`sources`, plus `"sources": <int>` for `sources`.
  - RRF search modes: `rrf` (`score`, `id`), `rrf_oldest` (`ts`, `id`), `rrf_newest` (`ts`, `id`), `rrf_corroboration` (`ts`, `id`, `corr`), `rrf_sources` (`ts`, `id`, `corr`, `sources`).
- **Search Execution (`q` present)**: calls 3-way RRF (`per_retriever_limit=200`, `score_precision=12`) with `SearchPreFilter`. Fetches matching clusters with `cluster_detail_select()` + filter conditions, sorts/paginates in memory per `_paginate_rrf_rows`, hydrates `NewsPinDetail` for page only.
- **Response (`200`)**: `NewsClusterListResponse` (`date`, `timezone: "Asia/Dhaka"`, `total_count`, `next_cursor`, `items`).
- **Cache**: `clusters_cache` (capacity `256`, TTL `60s`), key `(parsed_filters, today_bst_iso, limit, cursor)`.
- **Headers**: `ETag`, `Cache-Control: public, max-age=30, stale-while-revalidate=60`.

### 2.5 `GET /api/v1/news/clusters/{cluster_id}/trace`
- **Source**: `app/api/clusters.py`
- **Path Param**: `cluster_id` (strict UUID -> `400 INVALID_ID`).
- **Merge Redirect**: follows `cluster_merges` up to `5` hops. Miss -> `404 CLUSTER_NOT_FOUND`.
- **Query & Assembly**:
  - `cluster`: hydrated `NewsPinDetail`.
  - `fact_attributions_detailed`: keeps `evidence` quotes, converting each `evidence[].published_time` to BST ISO when parseable (fallback raw string).
  - `revisions`: `cluster_revisions` ordered `revision_no ASC`, stripping `evidence` from each revision's `fact_attributions`.
  - `all_articles`: all `news_articles JOIN outlets` for `cluster_id` (including wire duplicates + `duplicate_of_article_id`), ordered `published_time ASC, id ASC`.
  - `parent_cluster`: summary of `parent_cluster_id` if present.
  - `followup_clusters`: direct children where `parent_cluster_id = cid`, ordered `event_time ASC, id ASC`.
  - `thread_clusters`: walk up to `10` ancestor hops (`parent_cluster_id`, cycle-protected), BFS downward children capped at `25` total clusters, then add `developing_event_id` siblings up to `25`. Return `[]` if only self (`len <= 1`); else query and order `event_time ASC, id ASC`.
  - `developing_event`: `RelatedDevelopingEventSummary` if `developing_event_id` exists.
- **Response (`200`)**: `ClusterTraceResponse`.
- **Cache**: `cluster_trace_cache` (capacity `256`, TTL `60s`), keyed by requested UUID string (and also stored under resolved UUID string after a merge redirect).
- **Headers**: `ETag`, `Cache-Control: public, max-age=30, stale-while-revalidate=60`.

### 2.6 `GET /api/v1/news/facets`
- **Source**: `app/api/filters_meta.py`
- **Query Params**: Same filter params as `GET /api/v1/news/clusters`, excluding `sort`, `limit`, `cursor`.
- **Execution**:
  - If `q` present, runs 3-way RRF (`per_retriever_limit=200`, `score_precision=12`) and returns empty facets immediately if zero matches; else constrains every facet query with `nc.id = ANY($rrf_ids)`.
  - Computes `total_count` (`skip_dimension=None`) and 6 disjunctive dimensions (omitting count==0 buckets):
    - `categories` (`skip_dimension="category"`, ordered `count DESC, category ASC`)
    - `divisions` (`skip_dimension="division"`, inner join `districts`, ordered `count DESC, division_id ASC`)
    - `precisions` (`skip_dimension="precision"`, ordered `count DESC, location_precision ASC`)
    - `content_types` (`skip_dimension="content_type"`, ordered `count DESC, content_type ASC`)
    - `languages` (`skip_dimension="language"`, buckets `bn`, `en`, `bilingual`)
    - `coverage_scopes` (`skip_dimension="coverage_scope"`, buckets `international`, `national`, `local`, `local_only`)
- **Response (`200`)**: `NewsFacetsResponse`.
- **Cache**: `facets_cache` (capacity `256`, TTL `30s`), key `(parsed_filters, today_bst_iso)`.
- **Headers**: `ETag`, `Cache-Control: public, max-age=30`.

### 2.7 `GET /api/v1/news/filter-options`
- **Source**: `app/api/filters_meta.py`
- **Query Params**:
  - `district_id` (optional; validated against `districts.id`, unknown -> `400 INVALID_PARAMETER`).
  - `include_outlets` (bool, default `true`).
  - `include_upazilas` (bool, default `false`; upazilas returned when `district_id` is set OR `include_upazilas=true`).
- **Queries**:
  - Active `outlets` ordered by scope priority (`international`=1, `national`=2, `local`=3), then `name_en ASC`.
  - `upazilas` (optionally filtered by `district_id`) ordered `name_en ASC`.
- **Response (`200`)**: `NewsFilterOptionsResponse`.
- **Headers**: `ETag`, `Cache-Control: public, max-age=300`.

### 2.8 `GET /api/v1/news/search`
- **Source**: `app/api/search.py`, `app/api/search_engine.py`
- **Query Params & Validation** (returns `details: {"field": ..., "reason": ...}`):
  - `q` (required, trimmed non-empty, `<= 200` chars, `normalize_bangla(q)` non-empty -> `missing` / `blank` / `too_long`).
  - `q_alt` (optional, same constraints when provided).
  - `lang`: `bn` | `en` (if omitted, detect `bn` if any char in `'\u{0980}'..='\u{09FF}'` in normalized `q`, else `en`).
  - `division_id`, `district_id`, `upazila_id`: verified against DB tables (`divisions`, `districts`, `upazilas`) plus hierarchy containment (`unknown_division`, `unknown_district`, `unknown_upazila`, `geo_hierarchy_mismatch`).
  - `include_mentioned_districts` (strict bool `"true"|"1"|"false"|"0"`, default `true`).
  - `category`: CSV of `NewsCategory` (default `[]`).
  - `from`, `to`: BST `YYYY-MM-DD`, cannot be later than today (`400 INVALID_DATE`, reason `invalid_format` or `future_date`). Defaults: both omitted -> `[today-6d, today]`; only `to` -> `[to-6d, to]`; only `from` -> `[from, min(from+29d, today)]`. Rejects `from > to` (`date_range_inverted`) and `(to - from) > 29` (`date_range_exceeded`).
  - `precision`: CSV of `LocationPrecision` (default all 4 values).
  - `min_corroboration`: finite float `0.0..=100.0` (rejects NaN/Inf/blank/out-of-range).
  - `travel_alerts_only`: strict bool (default `false`).
  - `include_claims`: strict bool (default `false`).
  - `sort`: `relevance` | `recent` (default `relevance`).
  - `limit`: base-10 digits only, `1..=10` (default `5`).
- **Execution**:
  - Pre-filter: `content_type = "news"`, `[from 00:00+06, to+1d 00:00+06)`, `exclude_national = has_geo_filter` (`division_id || district_id || upazila_id`).
  - Calls 3-way RRF (`per_retriever_limit=50`, `score_precision=6`) with `[q_trimmed]` or `[q_trimmed, q_alt_trimmed]`.
  - Sorts matches by `(-score, -event_time_epoch, id)` for `relevance` or `(-event_time_epoch, -score, id)` for `recent`; takes top `limit`; hydrates `NewsPinDetail`.
  - Computes `cluster_languages` from `news_clusters.cluster_languages` (filtered to `bn`/`en`, sorted unique), falling back to source article languages.
  - **Conditional omission**: when `include_claims=false`, omit the `fact_attributions` JSON key entirely from each item.
- **Response (`200`)**: `NewsSearchResponse` (`query` with `from` alias, `timezone: "Asia/Dhaka"`, `retrieval_mode: "lexical_hybrid"`, `total_count`, `items`).
- **Cache**: `search_cache` (capacity `256`, TTL `60s`).
- **Headers**: `ETag`, `Cache-Control: public, max-age=60`, `X-Query-Time: <BST ISO>`.

### 2.9 `GET /api/v1/alerts`
- **Source**: `app/api/alerts.py`
- **Query Params**:
  - `high_priority_only` (bool, default `false` — note difference from `/pins?overlay=alerts` which defaults to `true`).
  - `district_id`, `category`, `severity`.
  - `limit` (int `1..=200`, default `50`).
- **Query**: active alerts joined with active `alert_sources`, **including** National alerts (`coordinates: null`). Ordered `is_high_priority DESC, issued_at DESC, id ASC`.
- **Response (`200`)**: `AlertListResponse` (`timezone: "Asia/Dhaka"`, `total_count`, `items: AlertDetail[]`).
- **Headers**: `ETag`, `Cache-Control: public, max-age=30, stale-while-revalidate=60`.

### 2.10 `GET /api/v1/alerts/{alert_id}`
- **Source**: `app/api/alerts.py`
- **Path Param**: `alert_id` (strict UUID -> `400 INVALID_ID`).
- **Query**: `alerts JOIN alert_sources` by `id` (regardless of `is_active`). Miss -> `404 ALERT_NOT_FOUND`.
- **Response (`200`)**: `AlertDetail`.
- **Headers**: `ETag`, `Cache-Control: public, max-age=30, stale-while-revalidate=60`.

### 2.11 `GET /api/v1/news/events`
- **Source**: `app/api/events.py`
- **Query Params**:
  - `include_recent` (bool, default `false`).
  - `limit` (int `1..=50`, default `20`).
  - `tier` (`crisis` | `trending`, optional).
- **Queries**:
  - Active: `status IN ('developing','monitoring') AND is_force_retired = false`, optional `sensitivity_tier = $tier`, ordered `is_pinned_spotlight DESC, pinned_at DESC NULLS LAST, spotlight_score DESC, last_development_at DESC, id ASC`, `LIMIT $limit`.
  - Recent (when `include_recent=true`): `status IN ('resolved','archived') AND last_development_at >= now() - 14 days`, optional `sensitivity_tier = $tier`, ordered `last_development_at DESC, spotlight_score DESC, id ASC`, `LIMIT $limit`.
- **Summary Hydration (`build_developing_event_summaries`)**:
  - Batch-load member clusters ordered `event_time ASC, created_at ASC, id ASC`.
  - Batch-load district names for `primary_district_id` and cluster `district_id`s.
  - Batch-load non-wire-duplicate `news_articles JOIN outlets` (explicit narrow column select — never load `body`, `body_norm`, `raw_html_zstd`, `minhash_sig`, `dense_embedding`, `title_embedding`).
  - `recent_steps`: up to 3 milestones — if `count <= 3`, all indices; else `[0, max_by(corroboration_index, idx) in 1..count-1, count-1]`. `day_number = max(1, (cl_bst_date - earliest_bst_date).days + 1)`.
  - `sources`: deduplicated by `outlet_id`, partitioned so cited outlets come first (present in `event.fact_attributions[].outlet_ids`, or case-insensitive `[outlet_id]`, `[outlet_name_en]`, or `[outlet_name_bn]` appears in `situation_summary_en`/`situation_summary_bn`), capped at `12`.
- **Response (`200`)**: `DevelopingEventListResponse` (`timezone: "Asia/Dhaka"`, `generated_at`, `spotlight_event` = first active or `null`, `other_active_events` = rest of active, `recent_events`).
- **Cache**: `developing_events_cache` (capacity `64`, TTL `30s`), key `("list", include_recent, limit, tier)`.
- **Headers**: `ETag`, `Cache-Control: public, max-age=30`.

### 2.12 `GET /api/v1/news/events/{event_id}`
- **Source**: `app/api/events.py`
- **Path Param**: `event_id` (strict UUID -> `400 INVALID_ID`). Miss -> `404 EVENT_NOT_FOUND`.
- **Response (`200`)**: `DevelopingEventDetail` (flattens all `DevelopingEventSummary` fields + stripped `fact_attributions` + chronological `developments`: `[{ step_no, day_number, bst_date, cluster: NewsPinDetail }]`).
- **Cache**: `developing_events_cache` (capacity `64`, TTL `30s`), key `("detail", event_id_canonical)`.
- **Headers**: `ETag`, `Cache-Control: public, max-age=30`.

### 2.13 `POST /api/v1/admin/news/events`
- **Source**: `app/api/admin_events.py`
- **Auth**: Static Bearer `ADMIN_API_KEY`:
  - Empty configured `ADMIN_API_KEY` -> `503 ADMIN_DISABLED`.
  - Missing/malformed `Authorization` or non-Bearer or empty token -> `401 UNAUTHORIZED`.
  - Constant-time comparison (`subtle::ConstantTimeEq`); mismatch -> `401 UNAUTHORIZED`.
- **Body (`deny_unknown_fields`)**:
  - `cluster_ids`: `Vec<Uuid>` (non-empty; deduplicated preserving order; any missing -> `404 CLUSTER_NOT_FOUND`).
  - `sensitivity_tier`: `"crisis" | "trending"`.
  - `is_pinned_spotlight`: bool (default `false`).
  - `title_en`, `title_bn`, `situation_summary_en`, `situation_summary_bn`: optional strings.
- **Transaction**:
  1. If `is_pinned_spotlight`, unpin all other rows (`is_pinned_spotlight = false, pinned_at = NULL`).
  2. Insert `developing_events` row (`status = "developing"`, default title/summary from root/latest cluster, `is_manual_title`/`is_manual_summary`, `current_revision_no = 1`).
  3. Attach clusters (`developing_event_id = event.id, event_membership_locked = true`).
  4. Recompute aggregates and deterministic `spotlight_score`:
     - Base: `(developing, crisis)=1000`, `(developing, trending)=500`, `(monitoring, crisis)=420`, `(monitoring, trending)=150`, else `0`.
     - Corroboration: `min(unique_orig, 40)*3.5 + min(scopes_present, 3)*20 + min(distinct_bst_days, 10)*12 + max_corr*0.5`.
     - Decay: `max(0, quiet_hours - 12)*1.5`.
     - Result: `round(max(0, base + corroboration - decay), 2)`.
  5. Insert `realtime_outbox` (`event_type = "developing_event_upserted"`, `affected_dates` sorted unique BST dates from clusters, `payload = summary`).
  6. Commit, invalidate `developing_events_cache`, `clusters_cache`, `cluster_trace_cache`.
- **Response (`201 Created`)**: `DevelopingEventSummary`.

### 2.14 `PATCH /api/v1/admin/news/events/{event_id}`
- **Source**: `app/api/admin_events.py`
- **Auth**: Same Bearer `ADMIN_API_KEY` check.
- **Path Param**: `event_id` (strict UUID -> `400 INVALID_ID`). Miss -> `404 EVENT_NOT_FOUND`.
- **Body (`deny_unknown_fields`)** with tri-state semantics (`Option<Option<String>>` distinguishing omitted vs explicit `null` vs string):
  - `is_pinned_spotlight`, `status`, `is_force_retired`, `sensitivity_tier`.
  - `title_en`, `title_bn` (if any provided and all provided are `null`, sets `is_manual_title = false`; else updates non-null values and sets `is_manual_title = true`).
  - `situation_summary_en`, `situation_summary_bn` (same rule for `is_manual_summary`).
  - `attach_cluster_ids` (all must exist -> `404 CLUSTER_NOT_FOUND`; sets `developing_event_id = eid, event_membership_locked = true`).
  - `detach_cluster_ids` (sets `developing_event_id = NULL, event_membership_locked = true` where currently attached to `eid`).
- **Force-retire rule**: if `is_force_retired == true` and status in `("developing", "monitoring")`, set `status = "archived"`.
- **Side effects in same transaction**:
  - Recompute aggregates + `spotlight_score`; increment `current_revision_no += 1`; update `updated_at = now()`.
  - If `status IN ('resolved','archived')` or `is_force_retired`, call `retire_incident_alerts_for_refs(source_id = "news-incident-alerts", external_ids = ["event:{id}"])`:
    - Deactivates active matching rows (`is_active = false, expires_at = now_utc, updated_at = now_utc`).
    - For each retired alert, inserts `realtime_outbox` (`event_type = "alert_expired"`, `affected_dates` using BST D+1 rule whenever BST hour >= 22).
  - Emit `developing_event_retired` (`{"id", "status"}`) if status in `("resolved", "archived")`, else `developing_event_upserted` (`summary`).
  - Commit, invalidate `developing_events_cache`, `clusters_cache`, `cluster_trace_cache`.
- **Response (`200 OK`)**: `DevelopingEventSummary`.

### 2.15 `GET /api/v1/events/stream`
- **Source**: `app/api/stream.py`
- **Query Param**: `channels` (CSV, default `"news:breaking"`; empty tokens skipped; if empty list defaults to `news:breaking`).
  - Allowed tokens: `news:breaking`, `events:developing`, `district:<id>` (non-empty `<id>`), `alerts:high`, `alerts:all`.
  - Unknown token -> `400 INVALID_PARAMETER`.
- **Header**: `Last-Event-ID` (parses numeric prefix before `-`, e.g., `"1795660200-1"` -> `1795660200`).
- **Channel Matching Rules**:
  - `cluster_upserted` | `national_cluster_upserted` | `cluster_removed`: matches if `has_breaking` OR (`district_id` in `subs.districts`).
  - `developing_event_upserted` | `developing_event_retired`: matches if `has_breaking` OR `has_events_developing`.
  - `alert_expired`: matches if `has_alerts_all` OR `has_alerts_high`.
  - `alert_upserted`: matches if `has_alerts_all` OR (`has_alerts_high` AND `payload.is_high_priority == true`).
- **Stream Lifecycle**:
  - Immediately emits `: connected\n\n`.
  - If `last_seq` parsed, replays `SELECT seq, event_type, district_id, payload FROM realtime_outbox WHERE seq > $1 ORDER BY seq ASC`, deduplicating via `seen_seqs`.
  - Streams live events from `SseHub` (skipping any `seq` already in `seen_seqs`).
  - Emits `: heartbeat\n\n` every `25s` of inactivity.
  - Wire format: `id: {seq}\nevent: {event_type}\ndata: {payload_json}\n\n`.
- **Headers**: `Content-Type: text/event-stream`, `Cache-Control: no-cache`, `Connection: keep-alive`, `X-Accel-Buffering: no`.

---

## 3. Rust Architecture, Crate Stack & Module Layout

### 3.1 Crate Stack (Rust Edition 2024, `rustc 1.99+`)

All crate versions below were verified against crates.io on 2026-12-21. Note that `sqlx 0.9.1` requires `rust_version >= 1.94.0`.

| Purpose | Crate & Version | Rationale |
|---|---|---|
| HTTP & SSE | `axum = "0.8.9"` | Native Tokio integration, typed extractors, built-in SSE response support |
| Runtime | `tokio = { version = "1.55.0", features = ["rt-multi-thread", "macros", "signal", "sync", "time", "net"] }` | Standard async runtime with SIGTERM/SIGINT shutdown |
| Middleware | `tower = "0.5.3"`, `tower-http = { version = "0.7.1", features = ["cors", "trace"] }` | Exact CORS config and request tracing |
| Database | `sqlx = { version = "0.9.1", features = ["runtime-tokio", "tls-rustls-ring-webpki", "postgres", "uuid", "chrono", "rust_decimal", "json"] }` | Runtime SQL + `QueryBuilder` + native `PgListener` (no compile-time macro issues with ParadeDB `@@@` / `pdb.match`); `tls-rustls-ring-webpki` avoids `aws-lc-rs` CMake build dependency in Docker while supporting Azure `PgSslMode::Require` TLS |
| TTL Caches | `moka = { version = "0.12.16", features = ["future"] }` | Lock-free concurrent bounded caches with TTL and selective key invalidation |
| Serialization | `serde = { version = "1.0.230", features = ["derive"] }`, `serde_json = "1.0.157"` | Exact JSON shapes and conditional field omission |
| Types | `uuid = { version = "1.29.3", features = ["v4", "serde"] }`, `chrono = { version = "0.4.46", features = ["serde"] }`, `rust_decimal = { version = "1.43.0", features = ["serde-with-str"] }` | Fixed `+06:00` BST offset (Bangladesh has no DST); exact `Numeric(5,2)`/`Numeric(8,2)` parity |
| Crypto / Encoding | `sha2 = "0.11.3"`, `hex = "0.4.3"`, `base64 = "0.23.1"`, `subtle = "2.6.1"` | SHA-256 ETag, URL-safe base64 cursors, constant-time `ADMIN_API_KEY` comparison |
| Bangla Normalization | `unicode-normalization = "0.1.26"`, `regex = "1.13.2"` | Exact NFC + nukta precomposition + ra-yaphala ZWJ preservation |
| Config & Logging | `dotenvy = "0.15.7"`, `tracing = "0.1.45"`, `tracing-subscriber = "0.3.24"` | Env/.env loading and structured logs |
| Cancellation | `tokio-util = "0.7.20"` | Clean shutdown of `PgListener` and SSE tasks |
| Testing (dev) | `reqwest = "0.13.5"` | Integration tests and live HTTP/SSE checks |

### 3.2 Directory Layout (`/home/bad/Documents/Labs/Hackathon/news-api-rust`)

```text
news-api-rust/
├── Cargo.toml
├── Cargo.lock
├── Dockerfile
├── .env.example
├── PLAN.md
├── README.md
├── .github/
│   └── workflows/
│       └── publish-api-image.yml
├── scripts/
│   └── parity_diff.py           # Live Python FastAPI vs Rust side-by-side HTTP/SSE diff runner
├── src/
│   ├── main.rs                  # CLI (--healthcheck), tracing init, bind, graceful shutdown
│   ├── lib.rs                   # build_app(state) + AppState for reuse by integration tests
│   ├── config.rs                # Env parsing, DATABASE_URL/SSL normalization, defaults
│   ├── error.rs                 # ApiError -> ApiErrorResponse JSON, Axum rejection mappers
│   ├── time.rs                  # Fixed +06:00 BST helpers, ISO formatting, D+1 affected_dates
│   ├── bangla.rs                # Exact normalize_bangla() port + Bangla script detection
│   ├── etag.rs                  # SHA-256 quoted ETag, If-None-Match matching, 304 builder
│   ├── cache.rs                 # AppCaches (7 Moka caches) + targeted invalidation methods
│   ├── sse.rs                   # SseHub (broadcast channel), ChannelSubscription, frame formatting
│   ├── db/
│   │   ├── mod.rs
│   │   ├── pool.rs              # PgPoolOptions, Azure TLS (?ssl=require), TCP keepalive
│   │   ├── listener.rs          # PgListener("news_events") reconnect loop + outbox drain
│   │   └── repo.rs              # Cluster hydration, merge redirects, alerts, events, outbox
│   ├── models/
│   │   ├── mod.rs
│   │   ├── map_contract.rs      # GeoJSON, NewsPinDetail, NewsSearch*, DevelopingEvent*
│   │   ├── portal_api.rs        # ClusterTraceResponse, Facets, FilterOptions, enums
│   │   └── alerts_api.rs        # AlertOverlay*, AlertDetail, AlertListResponse, SSE payloads
│   ├── search/
│   │   ├── mod.rs
│   │   ├── filter.rs            # ParsedClusterFilters, date resolver, SQL conditions builder
│   │   └── rrf.rs               # 3-way SQL RRF (ParadeDB BM25 SAVEPOINT + pg_trgm + entity/outlet)
│   └── routes/
│       ├── mod.rs
│       ├── health.rs            # GET /health
│       ├── pins.rs              # GET /api/v1/pins, GET /api/v1/pins/news/{cluster_id}
│       ├── alerts.rs            # GET /api/v1/alerts, GET /api/v1/alerts/{alert_id}
│       ├── clusters.rs          # GET /api/v1/news/clusters, GET /api/v1/news/clusters/{id}/trace
│       ├── filters_meta.rs      # GET /api/v1/news/facets, GET /api/v1/news/filter-options
│       ├── search.rs            # GET /api/v1/news/search
│       ├── events.rs            # GET /api/v1/news/events, GET /api/v1/news/events/{id}
│       ├── admin_events.rs      # POST /api/v1/admin/news/events, PATCH /api/v1/admin/news/events/{id}
│       └── stream.rs            # GET /api/v1/events/stream
└── tests/
    ├── common/mod.rs            # DB pool setup, mock-date isolation helper
    ├── unit_*.rs                # Pure-logic parity tests
    └── integration_*.rs         # ParadeDB + master_plan/contracts/news_map/mocks parity tests
```

### 3.3 Database Pool, Azure TLS & Keepalive

- **DSN normalization (`config.rs`)**:
  - Accept `postgresql+asyncpg://...`, `postgres://...`, and `postgresql://...` seamlessly (same `DATABASE_URL` env var as Python).
  - Translate asyncpg query param `ssl=require` (or `sslmode=require`) into `PgSslMode::Require` (rustls TLS encryption without CA verification, required for Azure `vm-db`'s self-signed `/certs/server.crt`).
  - Support `ssl=verify-full` / `sslmode=verify-full` and `ssl=disable` / `sslmode=disable` if explicitly set.
- **Pool sizing & resilience (`db/pool.rs`)**:
  - `max_connections = 8` (matches Python `pool_size=4 + max_overflow=4` against `vm-db` `max_connections=50`).
  - `min_connections = 1`.
  - `acquire_timeout = 15s`.
  - `idle_timeout = 180s` (below Azure silent idle TCP drop at ~240s).
  - `test_before_acquire(true)` (matches `pool_pre_ping=True`).
  - Postgres session option: `-c idle_in_transaction_session_timeout=60s`.
  - Socket keepalive (`socket2` or SQLx/Tokio TCP keepalive): `TCP_KEEPIDLE=60s`, `TCP_KEEPINTVL=10s`, `TCP_KEEPCNT=3`.
  - Query execution timeout guard matching `DB_COMMAND_TIMEOUT_SECONDS = 180` (with fast timeouts on API reads).

### 3.4 Caching, `LISTEN news_events` & Invalidation Matrix

All 7 bounded caches use `moka::future::Cache<K, (Bytes, HeaderValue)>` storing pre-serialized UTF-8 JSON bytes and pre-computed quoted SHA-256 `ETag`:

| Cache | Max Capacity | TTL | Invalidated By |
|---|---|---|---|
| `day_slice_cache` | `256` | `60s` | News events: evict matching `affected_dates` keys (key `.0`); clear all if `affected_dates` is empty |
| `alerts_overlay_cache` | `128` | `60s` | `alert_upserted`, `alert_expired` |
| `search_cache` | `256` | `60s` | News events (`cluster_upserted`, `national_cluster_upserted`, `cluster_removed`) |
| `facets_cache` | `256` | `30s` | News events |
| `developing_events_cache` | `64` | `30s` | `developing_event_upserted`, `developing_event_retired`, admin POST/PATCH |
| `clusters_cache` | `256` | `60s` | News events, developing events, admin POST/PATCH |
| `cluster_trace_cache` | `256` | `60s` | News events, developing events, admin POST/PATCH |

`db/listener.rs` maintains a dedicated `PgListener`:
- On connect/reconnect, if `last_seq == 0`, runs `SELECT COALESCE(MAX(seq), 0) FROM realtime_outbox`.
- Calls `listener.listen("news_events")`.
- On any notification, drains `SELECT seq, event_type, district_id, affected_dates, payload FROM realtime_outbox WHERE seq > $1 ORDER BY seq ASC`.
- Applies cache invalidation per the matrix above, publishes `SseOutboxEvent` to `SseHub`, and advances `last_seq`.
- On error, logs warning, sleeps `1s`, and reconnects until `CancellationToken` fires.

---

## 4. Contract Parity Pitfalls & Edge Cases Checklist

1. **Conditional field omission in `NewsPinDetail`**: When `developing_event_id` is `None` (or linked event row missing), omit all three keys (`developing_event_id`, `developing_event_title_en`, `developing_event_title_bn`) from JSON — do **not** emit `null`.
2. **Conditional field omission in `NewsSearchItem`**: When `include_claims=false`, omit the `fact_attributions` key entirely — do **not** emit `"fact_attributions": null`.
3. **`"from"` field alias**: `NewsSearchEcho` serializes `from_date` as `"from"`. Both `/clusters`, `/facets`, and `/search` read query param `from` (not `from_date`).
4. **`normalize_bangla()` exact order**: Unicode NFC **first**, then precomposed nukta replacements (`\u{09AF}\u{09BC}->\u{09DF}`, `\u{09A1}\u{09BC}->\u{09DC}`, `\u{09A2}\u{09BC}->\u{09DD}`, `\u{09AC}\u{09BC}->\u{09B0}`) — **never NFC after** — then strip `\u{200B}`, `\u{200C}`, `\u{FEFF}` and stray `\u{200D}` **except** inside Bangla ra-yaphala (`\u{09B0}\u{200D}\u{09CD}\u{09AF}` or `\u{09B0}\u{09CD}\u{200D}\u{09AF}`), then collapse ASCII/Unicode whitespace and trim.
5. **ParadeDB BM25 `SAVEPOINT` fallback**: Wrap Retriever 1 (`@@@ pdb.match(...)`) in an explicit `SAVEPOINT` inside a transaction/connection so punctuation-only or non-tokenizable queries roll back to the savepoint cleanly and degrade to `pg_trgm` + Gazetteer/Outlet without aborting the outer transaction.
6. **Admin `PATCH` tri-state fields**: Distinguish omitted JSON field vs explicit `null` vs string value using a custom Serde deserializer (`DoubleOption<T>`) for `title_en`, `title_bn`, `situation_summary_en`, `situation_summary_bn` so explicit `null` clears `is_manual_title` / `is_manual_summary`.
7. **`Decimal` vs `f64` precision**: Keep `corroboration_index` and `spotlight_score` as `rust_decimal::Decimal` internally for exact cursor comparison and cursor string serialization (`corr`), converting to `f64` in JSON responses matching Pydantic `float(...)`.
8. **ETag matching rules**: Match comma-separated `If-None-Match` values after stripping optional `W/` prefix and surrounding quotes; handle `*` wildcard; return `304` with `ETag` and `Cache-Control` (and `X-Query-Time` on `/search`).
9. **CORS headers**: Exact match to `main.py`: `allow_origins` from `CORS_ORIGINS` (comma-separated, trimmed), `allow_credentials(true)`, `allow_methods([GET, POST, PATCH, OPTIONS])`, `allow_headers` allowing `If-None-Match`, `Last-Event-ID`, etc., `expose_headers(["ETag", "X-Query-Time"])`.
10. **Axum extractor rejection mapping**: Never return plain-text Axum `400`/`422` errors. Map missing/invalid query params, path params, and JSON body rejections into `ApiErrorResponse` JSON (`INVALID_DATE` when field name contains `"date"`, `INVALID_ID` when field name contains `"id"`, else `INVALID_PARAMETER`).
11. **`_compute_affected_dates` BST midnight rollover**: Convert timestamps to `Asia/Dhaka` (`+06:00`); append `D+1` whenever `hour >= 22` (matching Python `news_extractor.py`).
12. **Azure `?ssl=require` normalization**: SQLx rejects asyncpg's `ssl=require` query param unless mapped explicitly to `PgSslMode::Require`. Parse URL query parameters carefully so the exact same `DATABASE_URL` env var works unchanged on Azure `vm-api`.
13. **Minimal Docker image healthcheck**: Distroless/minimal Debian runtime images lack `python` and `curl`. Support a `--healthcheck` flag in the `news_api` binary itself that performs a quick TCP/HTTP `GET http://127.0.0.1:${PORT}/health` probe and exits `0`/`1`.

---

## 5. Phased Implementation Plan

### Phase 1: Core Runtime & Infrastructure
- **Files**: `Cargo.toml`, `src/lib.rs`, `src/main.rs`, `src/config.rs`, `src/error.rs`, `src/time.rs`, `src/etag.rs`, `src/db/mod.rs`, `src/db/pool.rs`, `src/routes/mod.rs`, `src/routes/health.rs`.
- **Deliverables**:
  - Workspace config parsing (`DATABASE_URL` + `?ssl=require` normalization, `CORS_ORIGINS`, `NEWS_PORTAL_BASE_URL`, `MAP_BASE_URL`, `ADMIN_API_KEY`, `PORT`, `HOST`).
  - `ApiError` + Axum error/rejection serialization into `ApiErrorResponse`.
  - Fixed `+06:00` BST time utilities (`today_bst`, `parse_bst_date`, `to_bst_iso`, `to_epoch`, `compute_affected_dates`).
  - SHA-256 `ETag`, `If-None-Match`, `304 Not Modified` builder.
  - SQLx pool with Azure keepalives & `idle_in_transaction_session_timeout=60s`.
  - `GET /health`, CORS layer, `tracing` setup, graceful SIGTERM/SIGINT shutdown, and `--healthcheck` CLI mode.
- **Gate**: `cargo check` and unit tests for `config`, `time`, `etag`, `error` pass; `GET /health` returns `200 {"status":"ok"}`.

### Phase 2: Contract Schemas, Bangla Normalizer & Shared Hydration
- **Files**: `src/models/{mod,map_contract,portal_api,alerts_api}.rs`, `src/bangla.rs`, `src/db/repo.rs`.
- **Deliverables**:
  - All Serde structs/enums matching `map_contract.py`, `portal_api.py`, and `alerts_api.py` (with custom serializers for `NewsPinDetail` and `NewsSearchItem` conditional key omission, and `from` alias on `NewsSearchEcho`).
  - Exact `normalize_bangla()` + `detect_lang()` port.
  - Repository helpers: `cluster_detail_select`, `hydrate_pin_details`, `resolve_merged_cluster_id` (5-hop cycle-protected), `list_cluster_revisions`, `list_active_alerts`, `get_alert_by_id`, `list_active_developing_events`, `get_developing_event_with_clusters`, `insert_outbox_event`.
- **Gate**: Unit tests verify `normalize_bangla()` parity on nuktas/ra-yaphala/ZWJ/whitespace and exact JSON serialization/omission rules for every contract struct.

### Phase 3: Map Pins & Official Alerts Endpoints
- **Files**: `src/cache.rs`, `src/routes/pins.rs`, `src/routes/alerts.rs`.
- **Deliverables**:
  - `AppCaches` wrapping all 7 bounded Moka caches with typed invalidation helpers.
  - `GET /api/v1/pins` (`overlay=news` and `overlay=alerts`), `GET /api/v1/pins/news/{cluster_id}` (with merge redirect).
  - `GET /api/v1/alerts`, `GET /api/v1/alerts/{alert_id}`.
- **Gate**: Integration tests against local ParadeDB match `news_day_slice.geojson.json` and alerts contract fixtures.

### Phase 4: Advanced Filter Engine, 3-Way RRF Search, Clusters, Trace, Facets & Filter Options
- **Files**: `src/search/{mod,filter,rrf}.rs`, `src/routes/{search,clusters,filters_meta}.rs`.
- **Deliverables**:
  - `ParsedClusterFilters`, CSV/enum/date/outlet parsers, legacy National Banner defaults, SQL condition builder with `skip_dimension` support.
  - Shared 3-way SQL RRF engine (`ParadeDB BM25` in `SAVEPOINT` + `pg_trgm word_similarity >= 0.30` + Gazetteer/Outlet exact & `ILIKE` match, `RRF_K = 60`).
  - Base64url keyset cursor codec for all SQL and RRF sort modes.
  - `GET /api/v1/news/search` (with strict geo hierarchy DB checks and `X-Query-Time`).
  - `GET /api/v1/news/clusters` and `GET /api/v1/news/clusters/{cluster_id}/trace` (including `thread_clusters` ancestor/BFS/sibling traversal).
  - `GET /api/v1/news/facets` and `GET /api/v1/news/filter-options`.
- **Gate**: Unit tests for filter parser, date windows, and cursors; integration tests for RRF search (Bangla + English + punctuation-only fallback), pagination, trace threads, and disjunctive facets.

### Phase 5: Developing Events Public & Admin APIs
- **Files**: `src/routes/events.rs`, `src/routes/admin_events.rs`.
- **Deliverables**:
  - `build_developing_event_summaries` (milestone `recent_steps`, citation-prioritized `sources` capped at 12, narrow article column select).
  - `GET /api/v1/news/events` and `GET /api/v1/news/events/{event_id}`.
  - Constant-time Bearer `ADMIN_API_KEY` guard (`503 ADMIN_DISABLED` / `401 UNAUTHORIZED`).
  - `POST /api/v1/admin/news/events` and `PATCH /api/v1/admin/news/events/{event_id}` with tri-state manual title/summary, deterministic `spotlight_score`, SQL aggregate recompute, `retire_incident_alerts_for_refs` (`alert_expired` outbox emission), `developing_event_upserted`/`developing_event_retired` outbox emission, and cache invalidation.
- **Gate**: Integration tests covering auth fail-closed, create/pin/unpin, attach/detach, force-retire alert expiration, and manual override clearing.

### Phase 6: Realtime Outbox `PgListener`, Cache Eviction & SSE Stream
- **Files**: `src/db/listener.rs`, `src/sse.rs`, `src/routes/stream.rs`.
- **Deliverables**:
  - `SseHub` backed by `tokio::sync::broadcast` (capacity `256`, graceful lag handling).
  - Background `PgListener("news_events")` loop with `last_seq` bootstrap, reconnect backoff, targeted cache invalidation matrix, and `SseHub` broadcast.
  - `GET /api/v1/events/stream` with channel validation, `Last-Event-ID` prefix parsing & outbox replay, `seen_seqs` dedup, `: connected\n\n`, and `25s` `: heartbeat\n\n`.
- **Gate**: Integration tests verifying channel isolation (`news:breaking`, `events:developing`, `district:*`, `alerts:high`, `alerts:all`), `Last-Event-ID` replay, dedup, live outbox push, and cache eviction on notify.

### Phase 7: Dual-Layer Parity Suite, Docker & GHCR Packaging
- **Files**: `tests/integration_*.rs`, `scripts/parity_diff.py`, `Dockerfile`, `.env.example`, `.github/workflows/publish-api-image.yml`, `README.md`.
- **Deliverables**:
  - Multi-stage `linux/amd64` `Dockerfile` (builder using `rust:1.99-bookworm` or `rust:1-bookworm` >= 1.94 for `sqlx 0.9.1` MSRV, minimal `debian:bookworm-slim` runtime with non-root user, `ca-certificates`, `HEALTHCHECK` using `/app/news_api --healthcheck`).
  - `.env.example` documenting all required/optional environment variables.
  - `.github/workflows/publish-api-image.yml` building and pushing `linux/amd64` image to GHCR.
  - Live side-by-side `scripts/parity_diff.py` comparing Python FastAPI vs `news-api-rust` across all 15 routes, error cases, ETag/304, CORS, and SSE streams.
  - Azure `vm-api` cutover & rollback notes in `README.md` (swap image tag behind Caddy, zero DB/worker changes).
- **Gate**: All Rust unit/integration tests pass, `parity_diff.py` reports zero diffs on all 15 routes, `docker build --platform linux/amd64` succeeds, container RSS verified comfortably below Python's `88.8 MiB` baseline.

---

## 6. Dual-Layer Parity Verification & Cutover Criteria

1. **Layer 1 — Rust Unit Tests (`cargo test --lib`)**:
   - `normalize_bangla()` nuktas, ra-yaphala ZWJ, stray ZWJ, zero-width chars, whitespace.
   - BST timezone formatting, `parse_bst_date()`, `compute_affected_dates()` `hour >= 22` D+1 rollover.
   - SHA-256 ETag computation, `W/` prefix, multi-tag and `*` `If-None-Match`.
   - Cursor encode/decode round-trip and malformed rejection across all SQL and RRF modes.
   - Filter parser, CSV/blank/range rejections, legacy National Banner defaults.
   - `spotlight_score` formula parity and `DoubleOption` tri-state PATCH deserialization.
   - `ChannelSubscription` parsing and `_matches_channel` filtering.
   - Conditional JSON key omission (`NewsPinDetail.developing_event_*`, `NewsSearchItem.fact_attributions`).
2. **Layer 2 — ParadeDB & Contract Mock Integration Tests (`cargo test --test '*'`)**:
   - Runs against local ParadeDB (`postgresql://postgres:postgres@localhost:5433/postgres`).
   - Verifies exact equality with `News/../master_plan/contracts/news_map/mocks/` fixtures (using the same mock-date isolation pattern as `test_contract_parity.py`).
   - Exercises BM25 + `pg_trgm` + Gazetteer/Outlet RRF, punctuation-only `SAVEPOINT` fallback, merge redirects, admin auth/overrides/alert retirement, and SSE replay/live delivery.
3. **Layer 3 — Side-by-Side Live Diff (`scripts/parity_diff.py`)**:
   - Launches/targets Python FastAPI (`:8001`) and `news-api-rust` (`:8002`) against the same ParadeDB instance.
   - Sends identical requests covering all 15 endpoints, `If-None-Match` -> `304`, CORS preflight, validation/404/401/503 errors, admin POST/PATCH (on throwaway test rows), and SSE frames.
   - Asserts matching HTTP status, required headers (`ETag`, `Cache-Control`, `Access-Control-*`, `X-Query-Time` format), and deep JSON equality (key sets, types, array ordering, values).
4. **Production Cutover Gates**:
   - Zero parity diffs in Layer 2 and Layer 3.
   - `docker build --platform linux/amd64` succeeds and `--healthcheck` passes inside container.
   - Idle & warm RSS measured under load (target: `< 50 MiB` on `vm-api`'s 1 GiB RAM).
   - Smoke test against Azure `vm-db` over `?ssl=require`: `/health`, `/api/v1/pins`, `/api/v1/news/search`, `/api/v1/events/stream`.
   - Rollback plan: revert image reference in `News/deploy/azure/api/docker-compose.yml` to the Python GHCR image tag.

---

## 7. Linear Workflow (`AparajeyoBangla` / `APA`)

Development of `news-api-rust` is tracked in Linear under team **AparajeyoBangla (`APA`)**, project **`news-api-rust`**:

- **Structure**: 7 Project Milestones (Phases 1–7), 1 Project Document mirroring this `PLAN.md`, and 19 granular dependency-linked issues (`isBlockedBy` chains across milestones).
- **Workflow Convention**:
  1. Move an issue to **In Progress** when starting work on it.
  2. When implementation finishes, post a verification comment on the issue recording the exact commands, test results, and parity checks run.
  3. Transition the issue to **Done** only once its verification gate passes.

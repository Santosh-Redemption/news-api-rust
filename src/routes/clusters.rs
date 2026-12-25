use std::cmp::Reverse;
use std::collections::{HashMap, HashSet, VecDeque};
use std::str::FromStr;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::get;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{FromRow, Postgres, QueryBuilder};
use uuid::Uuid;

use crate::AppState;
use crate::cache::CachedResponse;
use crate::db::repo::{
    CLUSTER_DETAIL_SELECT_SQL, ClusterDetailRow, EffectiveDevelopingFilter,
    fetch_cluster_detail_by_id, hydrate_pin_details, hydrate_pin_details_with_filter,
    list_cluster_revisions,
    resolve_effective_developing_filter, resolve_merged_cluster_id, safe_coverage_breakdown,
    strip_fact_attributions,
};
use crate::error::{ApiError, AppPath, AppQuery};
use crate::routes::parse_bool_query_param;
use crate::etag::{compute_etag, etag_response_from_bytes};
use crate::models::map_contract::{
    DEFAULT_TIMEZONE, DevelopingEventStatus, DevelopingEventTier, LanguageCode, LocationPrecision,
    NewsClusterListResponse, OutletScope,
};
use crate::models::portal_api::{
    ClusterRevisionItem, ClusterTraceResponse, RelatedClusterSummary,
    RelatedDevelopingEventSummary, TraceArticleItem, TraceEvidenceQuote, TraceFactAttribution,
};
use crate::search::filter::{
    ParsedClusterFilters, parse_cluster_filters, push_cluster_conditions, resolve_date_bounds,
    to_search_pre_filter,
};
use crate::search::rrf::compute_rrf_scores;
use crate::time::{format_evidence_time, parse_uuid, to_bst_iso, today_bst};

const CLUSTER_CACHE_HEADERS: &[(&str, &str)] =
    &[("Cache-Control", "public, max-age=30, stale-while-revalidate=60")];
const SOURCES_COUNT_SQL: &str = "COALESCE((nc.coverage_breakdown->>'unique_original_count')::int, 0)";
const DEFAULT_LIMIT: i64 = 20;
const MIN_LIMIT: i64 = 1;
const MAX_LIMIT: i64 = 50;
const RRF_PER_RETRIEVER_LIMIT: i64 = 200;
const RRF_SCORE_PRECISION: u32 = 12;
const MERGE_MAX_HOPS: usize = 5;
const THREAD_MAX_ANCESTOR_HOPS: usize = 10;
const THREAD_MAX_CLUSTERS: usize = 25;

#[derive(Debug, Deserialize)]
struct ListClustersQuery {
    precision: Option<String>,
    date: Option<String>,
    #[serde(rename = "from")]
    from_raw: Option<String>,
    #[serde(rename = "to")]
    to_raw: Option<String>,
    all_dates: Option<String>,
    division_id: Option<String>,
    district_id: Option<String>,
    upazila_id: Option<String>,
    include_mentioned_districts: Option<String>,
    exclude_national: Option<String>,
    category: Option<String>,
    content_type: Option<String>,
    min_corroboration: Option<String>,
    min_sources: Option<String>,
    coverage_scope: Option<String>,
    local_only: Option<String>,
    travel_alerts_only: Option<String>,
    developing_only: Option<String>,
    language: Option<String>,
    outlet_id: Option<String>,
    q: Option<String>,
    sort: Option<String>,
    limit: Option<String>,
    cursor: Option<String>,
}

#[derive(Debug, FromRow)]
struct TraceArticleRow {
    id: Uuid,
    outlet_id: String,
    outlet_name_en: String,
    outlet_name_bn: String,
    outlet_scope: String,
    language: String,
    title: String,
    url: String,
    published_time: DateTime<Utc>,
    is_wire_duplicate: bool,
    duplicate_of_article_id: Option<Uuid>,
}

#[derive(Debug, FromRow)]
struct RelatedClusterRow {
    id: Uuid,
    headline_en: String,
    headline_bn: String,
    event_time: DateTime<Utc>,
    corroboration_index: Decimal,
    location_precision: String,
    district_name_en: Option<String>,
    district_name_bn: Option<String>,
}

#[derive(Debug, FromRow)]
struct DevelopingEventSummaryRow {
    id: Uuid,
    status: String,
    sensitivity_tier: String,
    title_en: String,
    title_bn: String,
    cluster_count: i32,
    distinct_bst_days: i32,
}

#[derive(Debug, FromRow)]
struct ParentLinkRow {
    id: Uuid,
    parent_cluster_id: Option<Uuid>,
}

/// Mount `/api/v1/news/clusters` and `/api/v1/news/clusters/{cluster_id}/trace`.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/news/clusters", get(list_news_clusters))
        .route("/api/v1/news/clusters/{cluster_id}/trace", get(get_cluster_trace))
}

fn parse_optional_f64(raw: Option<&str>, name: &str) -> Result<Option<f64>, ApiError> {
    let Some(val) = raw else {
        return Ok(None);
    };
    let trimmed = val.trim();
    if trimmed.is_empty() {
        return Err(ApiError::invalid_parameter(format!(
            "Parameter '{name}' must be a valid number."
        )));
    }
    let parsed = trimmed.parse::<f64>().map_err(|_| {
        ApiError::invalid_parameter(format!("Parameter '{name}' must be a valid number."))
    })?;
    Ok(Some(parsed))
}

fn parse_optional_i32(raw: Option<&str>, name: &str) -> Result<Option<i32>, ApiError> {
    let Some(val) = raw else {
        return Ok(None);
    };
    let trimmed = val.trim();
    if trimmed.is_empty() {
        return Err(ApiError::invalid_parameter(format!(
            "Parameter '{name}' must be a valid integer."
        )));
    }
    let parsed = trimmed.parse::<i32>().map_err(|_| {
        ApiError::invalid_parameter(format!("Parameter '{name}' must be a valid integer."))
    })?;
    Ok(Some(parsed))
}

fn parse_limit(raw: Option<&str>) -> Result<i64, ApiError> {
    let Some(val) = raw else {
        return Ok(DEFAULT_LIMIT);
    };
    let trimmed = val.trim();
    let parsed = trimmed.parse::<i64>().map_err(|_| {
        ApiError::invalid_parameter(format!(
            "Parameter 'limit' must be an integer between {MIN_LIMIT} and {MAX_LIMIT}."
        ))
    })?;
    if !(MIN_LIMIT..=MAX_LIMIT).contains(&parsed) {
        return Err(ApiError::invalid_parameter(format!(
            "Parameter 'limit' must be between {MIN_LIMIT} and {MAX_LIMIT}."
        )));
    }
    Ok(parsed)
}

fn encode_cursor(payload: &Value) -> String {
    let raw = serde_json::to_vec(payload).expect("cursor JSON serialization cannot fail");
    URL_SAFE_NO_PAD.encode(raw)
}

fn decode_cursor(cursor: &str, expected_mode: &str) -> Result<Value, ApiError> {
    if cursor.is_empty() || !cursor.is_ascii() {
        return Err(ApiError::invalid_cursor("Invalid pagination cursor."));
    }
    let trimmed = cursor.trim_end_matches('=');
    let pad_len = cursor.len() - trimmed.len();
    if pad_len > 2 || trimmed.contains('=') {
        return Err(ApiError::invalid_cursor("Invalid pagination cursor."));
    }
    let decoded = URL_SAFE_NO_PAD
        .decode(trimmed.as_bytes())
        .map_err(|_| ApiError::invalid_cursor("Invalid pagination cursor."))?;
    let data: Value = serde_json::from_slice(&decoded)
        .map_err(|_| ApiError::invalid_cursor("Invalid pagination cursor."))?;
    let Some(obj) = data.as_object() else {
        return Err(ApiError::invalid_cursor("Invalid pagination cursor."));
    };
    if obj.get("mode").and_then(Value::as_str) != Some(expected_mode) {
        return Err(ApiError::invalid_cursor("Invalid pagination cursor."));
    }
    Ok(data)
}

fn parse_cursor_timestamp(value: Option<&Value>) -> Result<DateTime<Utc>, ApiError> {
    let raw = value
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::invalid_cursor("Invalid pagination cursor."))?;
    if let Ok(dt) = DateTime::parse_from_rfc3339(raw) {
        return Ok(dt.with_timezone(&Utc));
    }
    if let Some(normalized) = raw.find(' ').map(|_| raw.replacen(' ', "T", 1))
        && let Ok(dt) = DateTime::parse_from_rfc3339(&normalized)
    {
        return Ok(dt.with_timezone(&Utc));
    }
    Err(ApiError::invalid_cursor("Invalid pagination cursor."))
}

fn parse_cursor_uuid(value: Option<&Value>, err_msg: &str) -> Result<Uuid, ApiError> {
    let raw = value
        .and_then(Value::as_str)
        .ok_or_else(|| ApiError::invalid_cursor(err_msg))?;
    Uuid::parse_str(raw).map_err(|_| ApiError::invalid_cursor(err_msg))
}

fn parse_cursor_f64(value: Option<&Value>, err_msg: &str) -> Result<f64, ApiError> {
    let parsed = match value {
        Some(Value::Number(n)) => n.as_f64(),
        Some(Value::String(s)) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
    .ok_or_else(|| ApiError::invalid_cursor(err_msg))?;
    if !parsed.is_finite() {
        return Err(ApiError::invalid_cursor(err_msg));
    }
    Ok(parsed)
}

fn parse_cursor_decimal(value: Option<&Value>) -> Result<Decimal, ApiError> {
    let raw = match value {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => return Err(ApiError::invalid_cursor("Invalid pagination cursor.")),
    };
    Decimal::from_str(&raw).map_err(|_| ApiError::invalid_cursor("Invalid pagination cursor."))
}

fn parse_cursor_i32(value: Option<&Value>) -> Result<i32, ApiError> {
    match value {
        Some(Value::Number(n)) => n
            .as_i64()
            .and_then(|v| i32::try_from(v).ok())
            .ok_or_else(|| ApiError::invalid_cursor("Invalid pagination cursor.")),
        Some(Value::String(s)) => s
            .trim()
            .parse::<i32>()
            .map_err(|_| ApiError::invalid_cursor("Invalid pagination cursor.")),
        _ => Err(ApiError::invalid_cursor("Invalid pagination cursor.")),
    }
}

fn cluster_sources_count(row: &ClusterDetailRow) -> i32 {
    row.coverage_breakdown
        .get("unique_original_count")
        .and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)))
        .unwrap_or(0) as i32
}

fn round_score(score: f64, precision: u32) -> f64 {
    let factor = 10_f64.powi(precision as i32);
    (score * factor).round_ties_even() / factor
}

fn effective_non_search_sort(parsed: &ParsedClusterFilters) -> &'static str {
    let effective_local_only =
        parsed.local_only || parsed.coverage_scope.as_deref() == Some("local_only");
    match parsed.sort.as_deref() {
        None => {
            if effective_local_only {
                "corroboration"
            } else if parsed.precisions.len() == 1
                && parsed.precisions[0] == "National"
                && parsed.date.is_some()
            {
                "oldest"
            } else {
                "newest"
            }
        }
        Some("relevance") | Some("newest") => "newest",
        Some("oldest") => "oldest",
        Some("corroboration") => "corroboration",
        Some("sources") => "sources",
        Some(_) => "newest",
    }
}

fn sql_cursor_mode_for_sort(effective_sort: &str) -> &'static str {
    match effective_sort {
        "oldest" => "asc",
        "corroboration" => "local_corr",
        "sources" => "sources",
        _ => "desc",
    }
}

fn paginate_rrf_rows(
    matched_rows: Vec<ClusterDetailRow>,
    rrf_scores: &HashMap<Uuid, f64>,
    sort_mode: &str,
    cursor: Option<&str>,
    limit: usize,
) -> Result<(Vec<ClusterDetailRow>, i64, Option<String>), ApiError> {
    if sort_mode == "relevance" {
        let mut scored_rows: Vec<(f64, String, ClusterDetailRow)> = matched_rows
            .into_iter()
            .filter_map(|row| {
                let raw_score = *rrf_scores.get(&row.id)?;
                let id_str = row.id.to_string();
                Some((round_score(raw_score, RRF_SCORE_PRECISION), id_str, row))
            })
            .collect();
        scored_rows.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        let total_count = scored_rows.len() as i64;

        if let Some(cur_raw) = cursor {
            let cur = decode_cursor(cur_raw, "rrf")?;
            let cur_score = parse_cursor_f64(cur.get("score"), "Invalid RRF pagination cursor.")?;
            let cur_id =
                parse_cursor_uuid(cur.get("id"), "Invalid RRF pagination cursor.")?.to_string();
            scored_rows.retain(|(sc, id_str, _)| {
                *sc < cur_score || (*sc == cur_score && id_str.as_str() > cur_id.as_str())
            });
        }

        let has_more = scored_rows.len() > limit;
        let page_scored: Vec<(f64, String, ClusterDetailRow)> =
            scored_rows.into_iter().take(limit).collect();
        let next_cursor = if has_more && let Some(last) = page_scored.last() {
            Some(encode_cursor(&json!({
                "mode": "rrf",
                "score": last.0,
                "id": last.1,
            })))
        } else {
            None
        };
        let rows = page_scored.into_iter().map(|(_, _, r)| r).collect();
        return Ok((rows, total_count, next_cursor));
    }

    let cursor_mode = match sort_mode {
        "oldest" => "rrf_oldest",
        "newest" => "rrf_newest",
        "corroboration" => "rrf_corroboration",
        _ => "rrf_sources",
    };

    let mut ordered = matched_rows;
    match sort_mode {
        "oldest" => {
            ordered.sort_by_key(|r| (r.event_time, r.id));
        }
        "newest" => {
            ordered.sort_by_key(|r| Reverse((r.event_time, r.id)));
        }
        "corroboration" => {
            ordered.sort_by_key(|r| Reverse((r.corroboration_index, r.event_time, r.id)));
        }
        _ => {
            ordered.sort_by_key(|r| {
                Reverse((
                    cluster_sources_count(r),
                    r.corroboration_index,
                    r.event_time,
                    r.id,
                ))
            });
        }
    }

    let total_count = ordered.len() as i64;
    if let Some(cur_raw) = cursor {
        let cur = decode_cursor(cur_raw, cursor_mode)?;
        let cur_ts = parse_cursor_timestamp(cur.get("ts"))?;
        let cur_uuid = parse_cursor_uuid(cur.get("id"), "Invalid pagination cursor.")?;
        let cur_corr = if matches!(sort_mode, "corroboration" | "sources") {
            Some(parse_cursor_decimal(cur.get("corr"))?)
        } else {
            None
        };
        let cur_sources = if sort_mode == "sources" {
            Some(parse_cursor_i32(cur.get("sources"))?)
        } else {
            None
        };

        match sort_mode {
            "oldest" => {
                ordered.retain(|r| (r.event_time, r.id) > (cur_ts, cur_uuid));
            }
            "newest" => {
                ordered.retain(|r| (r.event_time, r.id) < (cur_ts, cur_uuid));
            }
            "corroboration" => {
                let c = cur_corr.expect("validated above");
                ordered.retain(|r| {
                    (r.corroboration_index, r.event_time, r.id) < (c, cur_ts, cur_uuid)
                });
            }
            _ => {
                let s = cur_sources.expect("validated above");
                let c = cur_corr.expect("validated above");
                ordered.retain(|r| {
                    (
                        cluster_sources_count(r),
                        r.corroboration_index,
                        r.event_time,
                        r.id,
                    ) < (s, c, cur_ts, cur_uuid)
                });
            }
        }
    }

    let has_more = ordered.len() > limit;
    let page_rows: Vec<ClusterDetailRow> = ordered.into_iter().take(limit).collect();
    let next_cursor = if has_more && let Some(last) = page_rows.last() {
        let mut payload = json!({
            "mode": cursor_mode,
            "ts": last.event_time.to_rfc3339(),
            "id": last.id.to_string(),
        });
        if matches!(sort_mode, "corroboration" | "sources") {
            payload["corr"] = Value::String(last.corroboration_index.to_string());
        }
        if sort_mode == "sources" {
            payload["sources"] = Value::from(cluster_sources_count(last));
        }
        Some(encode_cursor(&payload))
    } else {
        None
    };

    Ok((page_rows, total_count, next_cursor))
}

fn push_sql_cursor_and_order(
    qb: &mut QueryBuilder<Postgres>,
    cursor_mode: &str,
    cursor: Option<&str>,
    has_where: &mut bool,
) -> Result<(), ApiError> {
    if let Some(cur_raw) = cursor {
        let cur = decode_cursor(cur_raw, cursor_mode)?;
        let cur_ts = parse_cursor_timestamp(cur.get("ts"))?;
        let cur_uuid = parse_cursor_uuid(cur.get("id"), "Invalid pagination cursor.")?;
        let cur_corr = if matches!(cursor_mode, "local_corr" | "sources") {
            Some(parse_cursor_decimal(cur.get("corr"))?)
        } else {
            None
        };
        let cur_sources = if cursor_mode == "sources" {
            Some(parse_cursor_i32(cur.get("sources"))?)
        } else {
            None
        };

        if *has_where {
            qb.push(" AND ");
        } else {
            qb.push(" WHERE ");
            *has_where = true;
        }

        match cursor_mode {
            "sources" => {
                let s = cur_sources.expect("validated above");
                let c = cur_corr.expect("validated above");
                qb.push("(");
                qb.push(SOURCES_COUNT_SQL);
                qb.push(" < ");
                qb.push_bind(s);
                qb.push(" OR (");
                qb.push(SOURCES_COUNT_SQL);
                qb.push(" = ");
                qb.push_bind(s);
                qb.push(" AND (nc.corroboration_index < ");
                qb.push_bind(c);
                qb.push(" OR (nc.corroboration_index = ");
                qb.push_bind(c);
                qb.push(" AND (nc.event_time < ");
                qb.push_bind(cur_ts);
                qb.push(" OR (nc.event_time = ");
                qb.push_bind(cur_ts);
                qb.push(" AND nc.id < ");
                qb.push_bind(cur_uuid);
                qb.push("))))))");
            }
            "local_corr" => {
                let c = cur_corr.expect("validated above");
                qb.push("(nc.corroboration_index < ");
                qb.push_bind(c);
                qb.push(" OR (nc.corroboration_index = ");
                qb.push_bind(c);
                qb.push(" AND (nc.event_time < ");
                qb.push_bind(cur_ts);
                qb.push(" OR (nc.event_time = ");
                qb.push_bind(cur_ts);
                qb.push(" AND nc.id < ");
                qb.push_bind(cur_uuid);
                qb.push("))))");
            }
            "asc" => {
                qb.push("(nc.event_time > ");
                qb.push_bind(cur_ts);
                qb.push(" OR (nc.event_time = ");
                qb.push_bind(cur_ts);
                qb.push(" AND nc.id > ");
                qb.push_bind(cur_uuid);
                qb.push("))");
            }
            _ => {
                qb.push("(nc.event_time < ");
                qb.push_bind(cur_ts);
                qb.push(" OR (nc.event_time = ");
                qb.push_bind(cur_ts);
                qb.push(" AND nc.id < ");
                qb.push_bind(cur_uuid);
                qb.push("))");
            }
        }
    }

    match cursor_mode {
        "sources" => {
            qb.push(" ORDER BY ");
            qb.push(SOURCES_COUNT_SQL);
            qb.push(" DESC, nc.corroboration_index DESC, nc.event_time DESC, nc.id DESC");
        }
        "local_corr" => {
            qb.push(" ORDER BY nc.corroboration_index DESC, nc.event_time DESC, nc.id DESC");
        }
        "asc" => {
            qb.push(" ORDER BY nc.event_time ASC, nc.id ASC");
        }
        _ => {
            qb.push(" ORDER BY nc.event_time DESC, nc.id DESC");
        }
    }

    Ok(())
}

/// List National or filtered Portal clusters with keyset pagination and hybrid RRF search.
async fn list_news_clusters(
    State(state): State<AppState>,
    headers: HeaderMap,
    AppQuery(params): AppQuery<ListClustersQuery>,
) -> Result<Response, ApiError> {
    let all_dates = parse_bool_query_param(params.all_dates.as_deref(), false, "all_dates")?;
    let include_mentioned_districts = parse_bool_query_param(
        params.include_mentioned_districts.as_deref(),
        false,
        "include_mentioned_districts",
    )?;
    let exclude_national =
        parse_bool_query_param(params.exclude_national.as_deref(), false, "exclude_national")?;
    let local_only = parse_bool_query_param(params.local_only.as_deref(), false, "local_only")?;
    let travel_alerts_only = parse_bool_query_param(
        params.travel_alerts_only.as_deref(),
        false,
        "travel_alerts_only",
    )?;
    let developing_only =
        parse_bool_query_param(params.developing_only.as_deref(), false, "developing_only")?;
    let min_corroboration =
        parse_optional_f64(params.min_corroboration.as_deref(), "min_corroboration")?;
    let min_sources = parse_optional_i32(params.min_sources.as_deref(), "min_sources")?;
    let limit = parse_limit(params.limit.as_deref())?;

    let mut parsed = parse_cluster_filters(
        params.precision.as_deref(),
        params.category.as_deref(),
        params.content_type.as_deref(),
        params.date.as_deref(),
        params.from_raw.as_deref(),
        params.to_raw.as_deref(),
        all_dates,
        params.division_id.as_deref(),
        params.district_id.as_deref(),
        params.upazila_id.as_deref(),
        include_mentioned_districts,
        exclude_national,
        min_corroboration,
        min_sources,
        params.coverage_scope.as_deref(),
        local_only,
        travel_alerts_only,
        developing_only,
        params.language.as_deref(),
        params.outlet_id.as_deref(),
        params.q.as_deref(),
        params.sort.as_deref(),
    )?;
    if parsed.developing_only {
        let (_policy, filter) = resolve_effective_developing_filter(&state.pool).await?;
        parsed.developing_filter = filter;
    }

    let today = today_bst();
    let (start_dt, end_dt, response_date) = resolve_date_bounds(&parsed, today)?;

    let cache_key = json!([
        parsed.cache_key_string(),
        today.format("%Y-%m-%d").to_string(),
        limit,
        params.cursor,
    ])
    .to_string();

    if let Some(cached) = state.caches.clusters.get(&cache_key).await {
        return Ok(etag_response_from_bytes(
            cached.body,
            &headers,
            Some(&cached.etag),
            StatusCode::OK,
            CLUSTER_CACHE_HEADERS,
        ));
    }

    let (page_rows, total_count, next_cursor) = if let Some(ref query_text) = parsed.q {
        let pre_filter = to_search_pre_filter(&parsed, start_dt, end_dt);
        let rrf_scores = compute_rrf_scores(
            &state.pool,
            std::slice::from_ref(query_text),
            Some(&pre_filter),
            RRF_PER_RETRIEVER_LIMIT,
            Some(RRF_SCORE_PRECISION),
        )
        .await?;

        if rrf_scores.is_empty() {
            let payload = NewsClusterListResponse {
                date: response_date,
                timezone: DEFAULT_TIMEZONE.to_string(),
                total_count: 0,
                next_cursor: None,
                items: Vec::new(),
            };
            let body_bytes = Bytes::from(serde_json::to_vec(&payload).map_err(|err| {
                tracing::error!(error = %err, "Failed to serialize empty clusters response");
                ApiError::internal("An internal server error occurred.")
            })?);
            let etag = compute_etag(&body_bytes);
            if params.cursor.is_none() {
                state
                    .caches
                    .clusters
                    .insert(
                        cache_key,
                        CachedResponse {
                            body: body_bytes.clone(),
                            etag: etag.clone(),
                        },
                    )
                    .await;
            }
            return Ok(etag_response_from_bytes(
                body_bytes,
                &headers,
                Some(&etag),
                StatusCode::OK,
                CLUSTER_CACHE_HEADERS,
            ));
        }

        let rrf_ids: Vec<Uuid> = rrf_scores.keys().copied().collect();
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(CLUSTER_DETAIL_SELECT_SQL);
        let mut has_where = false;
        push_cluster_conditions(
            &mut qb,
            &parsed,
            start_dt,
            end_dt,
            None,
            "nc",
            &mut has_where,
        );
        if has_where {
            qb.push(" AND ");
        } else {
            qb.push(" WHERE ");
        }
        qb.push("nc.id = ANY(");
        qb.push_bind(rrf_ids);
        qb.push(")");

        let matched_rows = qb
            .build_query_as::<ClusterDetailRow>()
            .fetch_all(&state.pool)
            .await?;

        let effective_sort = parsed.sort.as_deref().unwrap_or("relevance");
        paginate_rrf_rows(
            matched_rows,
            &rrf_scores,
            effective_sort,
            params.cursor.as_deref(),
            limit as usize,
        )?
    } else {
        let mut count_qb: QueryBuilder<Postgres> =
            QueryBuilder::new("SELECT COUNT(nc.id) FROM news_clusters nc");
        let mut count_has_where = false;
        push_cluster_conditions(
            &mut count_qb,
            &parsed,
            start_dt,
            end_dt,
            None,
            "nc",
            &mut count_has_where,
        );
        let total_count: i64 = count_qb.build_query_scalar().fetch_one(&state.pool).await?;

        let effective_sort = effective_non_search_sort(&parsed);
        let cursor_mode = sql_cursor_mode_for_sort(effective_sort);

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(CLUSTER_DETAIL_SELECT_SQL);
        let mut has_where = false;
        push_cluster_conditions(
            &mut qb,
            &parsed,
            start_dt,
            end_dt,
            None,
            "nc",
            &mut has_where,
        );
        push_sql_cursor_and_order(
            &mut qb,
            cursor_mode,
            params.cursor.as_deref(),
            &mut has_where,
        )?;
        qb.push(" LIMIT ");
        qb.push_bind(limit + 1);

        let mut rows = qb
            .build_query_as::<ClusterDetailRow>()
            .fetch_all(&state.pool)
            .await?;

        let has_more = rows.len() > limit as usize;
        rows.truncate(limit as usize);

        let next_cursor = if has_more && let Some(last) = rows.last() {
            let mut cursor_payload = json!({
                "mode": cursor_mode,
                "ts": last.event_time.to_rfc3339(),
                "id": last.id.to_string(),
            });
            if matches!(cursor_mode, "local_corr" | "sources") {
                cursor_payload["corr"] = Value::String(last.corroboration_index.to_string());
            }
            if cursor_mode == "sources" {
                cursor_payload["sources"] = Value::from(cluster_sources_count(last));
            }
            Some(encode_cursor(&cursor_payload))
        } else {
            None
        };

        (rows, total_count, next_cursor)
    };

    let items = hydrate_pin_details(
        &state.pool,
        &state.settings.news_portal_base_url,
        &page_rows,
    )
    .await?;

    let payload = NewsClusterListResponse {
        date: response_date,
        timezone: DEFAULT_TIMEZONE.to_string(),
        total_count,
        next_cursor,
        items,
    };

    let body_bytes = Bytes::from(serde_json::to_vec(&payload).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize clusters list response");
        ApiError::internal("An internal server error occurred.")
    })?);
    let etag = compute_etag(&body_bytes);
    state
        .caches
        .clusters
        .insert(
            cache_key,
            CachedResponse {
                body: body_bytes.clone(),
                etag: etag.clone(),
            },
        )
        .await;

    Ok(etag_response_from_bytes(
        body_bytes,
        &headers,
        Some(&etag),
        StatusCode::OK,
        CLUSTER_CACHE_HEADERS,
    ))
}

fn to_related_summary(row: &RelatedClusterRow) -> RelatedClusterSummary {
    RelatedClusterSummary {
        id: row.id.to_string(),
        headline_en: row.headline_en.clone(),
        headline_bn: row.headline_bn.clone(),
        event_time: to_bst_iso(row.event_time),
        corroboration_index: row.corroboration_index.to_f64().unwrap_or(0.0),
        location_precision: row
            .location_precision
            .parse::<LocationPrecision>()
            .unwrap_or(LocationPrecision::National),
        district_name_en: row.district_name_en.clone(),
        district_name_bn: row.district_name_bn.clone(),
    }
}

fn parse_detailed_fact_attributions(raw: &Value) -> Vec<TraceFactAttribution> {
    let Some(items) = raw.as_array() else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let Some(claim_en) = item.get("claim_en").and_then(Value::as_str) else {
            continue;
        };
        let Some(claim_bn) = item.get("claim_bn").and_then(Value::as_str) else {
            continue;
        };
        let outlet_ids = item
            .get("outlet_ids")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();

        let evidence = item
            .get("evidence")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|ev| {
                        let article_id = ev
                            .get("article_id")
                            .and_then(Value::as_str)
                            .map(str::to_owned)?;
                        let outlet_id = ev
                            .get("outlet_id")
                            .and_then(Value::as_str)
                            .map(str::to_owned)?;
                        let outlet_name_en = ev
                            .get("outlet_name_en")
                            .and_then(Value::as_str)
                            .map(str::to_owned)?;
                        let outlet_name_bn = ev
                            .get("outlet_name_bn")
                            .and_then(Value::as_str)
                            .map(str::to_owned)?;
                        let outlet_scope = ev
                            .get("outlet_scope")
                            .and_then(Value::as_str)
                            .and_then(|s| OutletScope::from_str(s).ok())
                            .unwrap_or(OutletScope::Local);
                        let verbatim_quote = ev
                            .get("verbatim_quote")
                            .and_then(Value::as_str)
                            .map(str::to_owned)?;
                        let article_url = ev
                            .get("article_url")
                            .and_then(Value::as_str)
                            .map(str::to_owned)?;
                        let published_time_raw = ev
                            .get("published_time")
                            .and_then(|v| match v {
                                Value::String(s) => Some(s.clone()),
                                _ => None,
                            })
                            .unwrap_or_default();

                        Some(TraceEvidenceQuote {
                            article_id,
                            outlet_id,
                            outlet_name_en,
                            outlet_name_bn,
                            outlet_scope,
                            verbatim_quote,
                            article_url,
                            published_time: format_evidence_time(&published_time_raw),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();

        out.push(TraceFactAttribution {
            claim_en: claim_en.to_owned(),
            claim_bn: claim_bn.to_owned(),
            outlet_ids,
            evidence,
        });
    }
    out
}

async fn load_thread_clusters(
    pool: &sqlx::PgPool,
    cluster: &ClusterDetailRow,
    expand_developing_event: bool,
) -> Result<Vec<RelatedClusterSummary>, sqlx::Error> {
    let mut discovered_ids: HashSet<Uuid> = HashSet::new();
    discovered_ids.insert(cluster.id);

    let mut curr_parent = cluster.parent_cluster_id;
    let mut seen_ancestors: HashSet<Uuid> = HashSet::new();
    seen_ancestors.insert(cluster.id);

    for _ in 0..THREAD_MAX_ANCESTOR_HOPS {
        let Some(pid) = curr_parent else {
            break;
        };
        if !seen_ancestors.insert(pid) {
            break;
        }
        let parent_row = sqlx::query_as::<_, ParentLinkRow>(
            "SELECT id, parent_cluster_id FROM news_clusters WHERE id = $1",
        )
        .bind(pid)
        .fetch_optional(pool)
        .await?;
        let Some(parent) = parent_row else {
            break;
        };
        discovered_ids.insert(parent.id);
        curr_parent = parent.parent_cluster_id;
    }

    let mut frontier: Vec<Uuid> = discovered_ids.iter().copied().collect();
    while !frontier.is_empty() && discovered_ids.len() < THREAD_MAX_CLUSTERS {
        let remaining = (THREAD_MAX_CLUSTERS - discovered_ids.len()) as i64;
        let known: Vec<Uuid> = discovered_ids.iter().copied().collect();
        let child_ids: Vec<Uuid> = sqlx::query_scalar(
            r#"
            SELECT id
            FROM news_clusters
            WHERE parent_cluster_id = ANY($1)
              AND NOT (id = ANY($2))
            ORDER BY event_time ASC, id ASC
            LIMIT $3
            "#,
        )
        .bind(&frontier)
        .bind(&known)
        .bind(remaining)
        .fetch_all(pool)
        .await?;
        if child_ids.is_empty() {
            break;
        }
        for cid in &child_ids {
            discovered_ids.insert(*cid);
        }
        let mut next_frontier = VecDeque::from(child_ids);
        frontier.clear();
        while let Some(id) = next_frontier.pop_front() {
            frontier.push(id);
        }
    }

    if expand_developing_event
        && let Some(dev_ev_id) = cluster.developing_event_id
        && discovered_ids.len() < THREAD_MAX_CLUSTERS
    {
        let remaining = (THREAD_MAX_CLUSTERS - discovered_ids.len()) as i64;
        let known: Vec<Uuid> = discovered_ids.iter().copied().collect();
        let sibling_ids: Vec<Uuid> = sqlx::query_scalar(
            r#"
            SELECT id
            FROM news_clusters
            WHERE developing_event_id = $1
              AND NOT (id = ANY($2))
            ORDER BY event_time ASC, id ASC
            LIMIT $3
            "#,
        )
        .bind(dev_ev_id)
        .bind(&known)
        .bind(remaining)
        .fetch_all(pool)
        .await?;
        for sid in sibling_ids {
            discovered_ids.insert(sid);
        }
    }

    if discovered_ids.len() <= 1 {
        return Ok(Vec::new());
    }

    let id_list: Vec<Uuid> = discovered_ids.into_iter().collect();
    let thread_rows = sqlx::query_as::<_, RelatedClusterRow>(
        r#"
        SELECT
            nc.id,
            nc.headline_en,
            nc.headline_bn,
            nc.event_time,
            nc.corroboration_index,
            nc.location_precision,
            d.name_en AS district_name_en,
            d.name_bn AS district_name_bn
        FROM news_clusters nc
        LEFT JOIN districts d ON nc.district_id = d.id
        WHERE nc.id = ANY($1)
        ORDER BY nc.event_time ASC, nc.id ASC
        "#,
    )
    .bind(&id_list)
    .fetch_all(pool)
    .await?;

    Ok(thread_rows.iter().map(to_related_summary).collect())
}

/// Return full Event Traceback payload (`ClusterTraceResponse`) for the Portal.
async fn get_cluster_trace(
    State(state): State<AppState>,
    AppPath(cluster_id): AppPath<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let mut cid = parse_uuid(&cluster_id)?;
    let requested_key = cid.to_string();

    if let Some(cached) = state.caches.cluster_trace.get(&requested_key).await {
        return Ok(etag_response_from_bytes(
            cached.body,
            &headers,
            Some(&cached.etag),
            StatusCode::OK,
            CLUSTER_CACHE_HEADERS,
        ));
    }

    let mut row = fetch_cluster_detail_by_id(&state.pool, cid, false).await?;
    if row.is_none() {
        let resolved_cid = resolve_merged_cluster_id(&state.pool, cid, MERGE_MAX_HOPS).await?;
        if resolved_cid != cid {
            cid = resolved_cid;
            row = fetch_cluster_detail_by_id(&state.pool, cid, false).await?;
        }
    }
    let Some(detail_row) = row else {
        return Err(ApiError::cluster_not_found(
            "No news cluster found for the given ID.",
        ));
    };

    let developing_filter = if detail_row.developing_event_id.is_some() {
        Some(resolve_effective_developing_filter(&state.pool).await?.1)
    } else {
        None
    };

    let mut details = hydrate_pin_details_with_filter(
        &state.pool,
        &state.settings.news_portal_base_url,
        std::slice::from_ref(&detail_row),
        developing_filter.as_ref(),
    )
    .await?;
    let cluster_detail = details.pop().ok_or_else(|| {
        tracing::error!(cluster_id = %cid, "hydrate_pin_details returned empty vec for existing row");
        ApiError::internal("An internal server error occurred.")
    })?;

    let fact_attributions_detailed = parse_detailed_fact_attributions(&detail_row.fact_attributions);

    let rev_rows = list_cluster_revisions(&state.pool, cid).await?;
    let revisions = rev_rows
        .into_iter()
        .map(|rev| ClusterRevisionItem {
            revision_no: rev.revision_no,
            created_at: to_bst_iso(rev.created_at),
            trigger_article_ids: rev
                .trigger_article_ids
                .into_iter()
                .map(|aid| aid.to_string())
                .collect(),
            what_changed_en: rev.what_changed_en,
            what_changed_bn: rev.what_changed_bn,
            headline_en: rev.headline_en,
            headline_bn: rev.headline_bn,
            summary_en: rev.summary_en,
            summary_bn: rev.summary_bn,
            corroboration_index: rev.corroboration_index.to_f64().unwrap_or(0.0),
            coverage_breakdown: safe_coverage_breakdown(&rev.coverage_breakdown),
            fact_attributions: strip_fact_attributions(&rev.fact_attributions),
        })
        .collect();

    let article_rows = sqlx::query_as::<_, TraceArticleRow>(
        r#"
        SELECT
            na.id,
            o.id AS outlet_id,
            o.name_en AS outlet_name_en,
            o.name_bn AS outlet_name_bn,
            o.scope AS outlet_scope,
            na.language,
            na.title,
            na.url,
            na.published_time,
            na.is_wire_duplicate,
            na.duplicate_of_article_id
        FROM news_articles na
        JOIN outlets o ON na.outlet_id = o.id
        WHERE na.cluster_id = $1
        ORDER BY na.published_time ASC, na.id ASC
        "#,
    )
    .bind(cid)
    .fetch_all(&state.pool)
    .await?;

    let all_articles = article_rows
        .into_iter()
        .map(|art| TraceArticleItem {
            id: art.id.to_string(),
            outlet_id: art.outlet_id,
            outlet_name_en: art.outlet_name_en,
            outlet_name_bn: art.outlet_name_bn,
            outlet_scope: art
                .outlet_scope
                .parse::<OutletScope>()
                .unwrap_or(OutletScope::National),
            language: art
                .language
                .parse::<LanguageCode>()
                .unwrap_or(LanguageCode::En),
            title: art.title,
            url: art.url,
            published_time: to_bst_iso(art.published_time),
            is_wire_duplicate: art.is_wire_duplicate,
            duplicate_of_article_id: art.duplicate_of_article_id.map(|id| id.to_string()),
        })
        .collect();

    let parent_cluster = if let Some(parent_id) = detail_row.parent_cluster_id {
        sqlx::query_as::<_, RelatedClusterRow>(
            r#"
            SELECT
                nc.id,
                nc.headline_en,
                nc.headline_bn,
                nc.event_time,
                nc.corroboration_index,
                nc.location_precision,
                d.name_en AS district_name_en,
                d.name_bn AS district_name_bn
            FROM news_clusters nc
            LEFT JOIN districts d ON nc.district_id = d.id
            WHERE nc.id = $1
            "#,
        )
        .bind(parent_id)
        .fetch_optional(&state.pool)
        .await?
        .as_ref()
        .map(to_related_summary)
    } else {
        None
    };

    let followup_rows = sqlx::query_as::<_, RelatedClusterRow>(
        r#"
        SELECT
            nc.id,
            nc.headline_en,
            nc.headline_bn,
            nc.event_time,
            nc.corroboration_index,
            nc.location_precision,
            d.name_en AS district_name_en,
            d.name_bn AS district_name_bn
        FROM news_clusters nc
        LEFT JOIN districts d ON nc.district_id = d.id
        WHERE nc.parent_cluster_id = $1
        ORDER BY nc.event_time ASC, nc.id ASC
        "#,
    )
    .bind(cid)
    .fetch_all(&state.pool)
    .await?;
    let followup_clusters = followup_rows.iter().map(to_related_summary).collect();

    let developing_event = if let Some(dev_ev_id) = detail_row.developing_event_id {
        let filter = developing_filter
            .as_ref()
            .expect("developing_filter resolved when developing_event_id is Some");
        let mut ev_qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT id, status, sensitivity_tier, title_en, title_bn, \
             cluster_count, distinct_bst_days FROM developing_events WHERE id = ",
        );
        ev_qb.push_bind(dev_ev_id);
        ev_qb.push(" AND is_force_retired = FALSE");
        match filter {
            EffectiveDevelopingFilter::Manual => {
                ev_qb.push(" AND is_approved = TRUE");
            }
            EffectiveDevelopingFilter::Open => {}
            EffectiveDevelopingFilter::Autopilot(auto_ids) => {
                if auto_ids.is_empty() {
                    ev_qb.push(" AND is_approved = TRUE");
                } else {
                    ev_qb.push(
                        " AND (is_approved = TRUE OR (status IN ('developing', 'monitoring') AND id = ANY(",
                    );
                    ev_qb.push_bind(auto_ids.clone());
                    ev_qb.push(")))");
                }
            }
        }
        ev_qb
            .build_query_as::<DevelopingEventSummaryRow>()
            .fetch_optional(&state.pool)
            .await?
            .map(|ev| RelatedDevelopingEventSummary {
                id: ev.id.to_string(),
                status: ev
                    .status
                    .parse::<DevelopingEventStatus>()
                    .unwrap_or(DevelopingEventStatus::Developing),
                sensitivity_tier: ev
                    .sensitivity_tier
                    .parse::<DevelopingEventTier>()
                    .unwrap_or(DevelopingEventTier::Trending),
                title_en: ev.title_en,
                title_bn: ev.title_bn,
                cluster_count: ev.cluster_count,
                distinct_bst_days: ev.distinct_bst_days,
            })
    } else {
        None
    };

    let thread_clusters =
        load_thread_clusters(&state.pool, &detail_row, developing_event.is_some()).await?;

    let trace_payload = ClusterTraceResponse {
        cluster: cluster_detail,
        fact_attributions_detailed,
        revisions,
        all_articles,
        parent_cluster,
        followup_clusters,
        thread_clusters,
        developing_event,
    };

    let body_bytes = Bytes::from(serde_json::to_vec(&trace_payload).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize cluster trace response");
        ApiError::internal("An internal server error occurred.")
    })?);
    let etag = compute_etag(&body_bytes);
    let entry = CachedResponse {
        body: body_bytes.clone(),
        etag: etag.clone(),
    };
    state
        .caches
        .cluster_trace
        .insert(requested_key.clone(), entry.clone())
        .await;
    let resolved_key = cid.to_string();
    if resolved_key != requested_key {
        state
            .caches
            .cluster_trace
            .insert(resolved_key, entry)
            .await;
    }

    Ok(etag_response_from_bytes(
        body_bytes,
        &headers,
        Some(&etag),
        StatusCode::OK,
        CLUSTER_CACHE_HEADERS,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_row(
        id: &str,
        ts: &str,
        corr: &str,
        sources: i64,
    ) -> ClusterDetailRow {
        ClusterDetailRow {
            id: Uuid::parse_str(id).unwrap(),
            parent_cluster_id: None,
            developing_event_id: None,
            district_id: Some("dhaka".to_string()),
            upazila_id: None,
            locality_name_en: None,
            locality_name_bn: None,
            location_precision: "District-wide".to_string(),
            resolved_landmark: None,
            category: "civic".to_string(),
            subcategory: None,
            content_type: "news".to_string(),
            is_travel_alert: false,
            event_time: DateTime::parse_from_rfc3339(ts)
                .unwrap()
                .with_timezone(&Utc),
            event_time_confidence: "high".to_string(),
            event_time_evidence: None,
            published_time: DateTime::parse_from_rfc3339(ts)
                .unwrap()
                .with_timezone(&Utc),
            headline_en: "Headline".to_string(),
            headline_bn: "শিরোনাম".to_string(),
            summary_en: "Summary".to_string(),
            summary_bn: "সারাংশ".to_string(),
            corroboration_index: Decimal::from_str(corr).unwrap(),
            coverage_breakdown: json!({ "unique_original_count": sources }),
            fact_attributions: json!([]),
            cluster_languages: vec!["en".to_string()],
            mentioned_district_ids: vec![],
            current_revision_no: 1,
            district_name_en: Some("Dhaka".to_string()),
            district_name_bn: Some("ঢাকা".to_string()),
            upazila_name_en: None,
            upazila_name_bn: None,
            lon: Some(90.4),
            lat: Some(23.8),
        }
    }

    #[test]
    fn cursor_encode_decode_round_trip_and_no_padding() {
        let payload = json!({
            "mode": "desc",
            "ts": "2026-11-26T10:15:30+00:00",
            "id": "550e8400-e29b-41d4-a716-446655440000"
        });
        let encoded = encode_cursor(&payload);
        assert!(!encoded.contains('='));
        assert!(!encoded.contains('+'));
        assert!(!encoded.contains('/'));

        let decoded = decode_cursor(&encoded, "desc").unwrap();
        assert_eq!(decoded, payload);

        // Padded base64url is also accepted (Python parity).
        let pad = (4 - (encoded.len() % 4)) % 4;
        let padded = format!("{encoded}{}", "=".repeat(pad));
        assert_eq!(decode_cursor(&padded, "desc").unwrap(), payload);
    }

    #[test]
    fn decode_cursor_rejects_malformed_and_wrong_mode() {
        for bad in ["", "!!!", "not-json", "e30", "eyJtb2RlIjoiYXNjIn0", "eyJtb2RlIjoiZGVzYyJ9==="] {
            let err = decode_cursor(bad, "desc").unwrap_err();
            assert_eq!(err.status, StatusCode::BAD_REQUEST);
            assert_eq!(err.code, "INVALID_CURSOR");
        }
        let non_object = URL_SAFE_NO_PAD.encode(br#"[1,2,3]"#);
        assert_eq!(decode_cursor(&non_object, "desc").unwrap_err().code, "INVALID_CURSOR");

        let wrong_mode = encode_cursor(&json!({"mode": "asc"}));
        assert_eq!(decode_cursor(&wrong_mode, "desc").unwrap_err().code, "INVALID_CURSOR");

        let non_ascii = "eyJtb2RlIjoiZGVzYyJ9ঢ";
        assert_eq!(decode_cursor(non_ascii, "desc").unwrap_err().code, "INVALID_CURSOR");
    }

    #[test]
    fn paginate_rrf_relevance_and_tiebreak_round_trip() {
        let r1 = sample_row("00000000-0000-0000-0000-000000000002", "2026-11-26T10:00:00Z", "80.00", 2);
        let r2 = sample_row("00000000-0000-0000-0000-000000000001", "2026-11-26T11:00:00Z", "70.00", 3);
        let r3 = sample_row("00000000-0000-0000-0000-000000000003", "2026-11-26T09:00:00Z", "90.00", 1);

        let mut scores = HashMap::new();
        scores.insert(r1.id, 0.032786885246);
        scores.insert(r2.id, 0.032786885246); // tied score, smaller UUID goes first
        scores.insert(r3.id, 0.016393442623);

        let (page1, total1, cur1) =
            paginate_rrf_rows(vec![r1.clone(), r2.clone(), r3.clone()], &scores, "relevance", None, 2)
                .unwrap();
        assert_eq!(total1, 3);
        assert_eq!(page1.iter().map(|r| r.id).collect::<Vec<_>>(), vec![r2.id, r1.id]);
        let cursor = cur1.expect("expected next_cursor");

        let r3_id = r3.id;
        let (page2, total2, cur2) =
            paginate_rrf_rows(vec![r1, r2, r3], &scores, "relevance", Some(&cursor), 2).unwrap();
        assert_eq!(total2, 3);
        assert_eq!(page2.iter().map(|r| r.id).collect::<Vec<_>>(), vec![r3_id]);
        assert!(cur2.is_none());

        let bad_rrf = encode_cursor(&json!({"mode": "rrf", "score": "nope", "id": "bad"}));
        let err = paginate_rrf_rows(vec![], &scores, "relevance", Some(&bad_rrf), 2).unwrap_err();
        assert_eq!(err.code, "INVALID_CURSOR");
        assert_eq!(err.message, "Invalid RRF pagination cursor.");
    }

    #[test]
    fn paginate_rrf_sources_mode_orders_and_paginates() {
        let r1 = sample_row("00000000-0000-0000-0000-000000000001", "2026-11-26T10:00:00Z", "60.00", 5);
        let r2 = sample_row("00000000-0000-0000-0000-000000000002", "2026-11-26T10:00:00Z", "90.00", 2);
        let r3 = sample_row("00000000-0000-0000-0000-000000000003", "2026-11-26T11:00:00Z", "90.00", 2);
        let scores = HashMap::new();

        let (page1, total1, cur1) =
            paginate_rrf_rows(vec![r1.clone(), r2.clone(), r3.clone()], &scores, "sources", None, 2)
                .unwrap();
        assert_eq!(total1, 3);
        assert_eq!(page1.iter().map(|r| r.id).collect::<Vec<_>>(), vec![r1.id, r3.id]);
        let cursor = cur1.expect("expected next_cursor");
        let decoded = decode_cursor(&cursor, "rrf_sources").unwrap();
        assert_eq!(decoded["sources"], 2);
        assert_eq!(decoded["corr"], "90.00");

        let r2_id = r2.id;
        let (page2, _, cur2) =
            paginate_rrf_rows(vec![r1, r2, r3], &scores, "sources", Some(&cursor), 2).unwrap();
        assert_eq!(page2.iter().map(|r| r.id).collect::<Vec<_>>(), vec![r2_id]);
        assert!(cur2.is_none());
    }

    #[test]
    fn default_non_search_sort_matches_python_rules() {
        let national_dated = parse_cluster_filters(
            Some("National"),
            None, None,
            Some("2026-11-26"),
            None, None, false, None, None, None, false, false, None, None, None, false, false,
            false, None, None, None, None,
        )
        .unwrap();
        assert_eq!(effective_non_search_sort(&national_dated), "oldest");

        let local_only_flag = parse_cluster_filters(
            None, None, None, None, None, None, false, None, None, None, false, false, None, None,
            None, true, false, false, None, None, None, None,
        )
        .unwrap();
        assert_eq!(effective_non_search_sort(&local_only_flag), "corroboration");

        let relevance_no_q = parse_cluster_filters(
            None, None, None, None, None, None, false, None, None, None, false, false, None, None,
            None, false, false, false, None, None, None,
            Some("relevance"),
        )
        .unwrap();
        assert_eq!(effective_non_search_sort(&relevance_no_q), "newest");
    }

    #[test]
    fn parse_detailed_fact_attributions_formats_bst_evidence_time() {
        let raw = json!([
            {
                "claim_en": "Bridge closed",
                "claim_bn": "সেতু বন্ধ",
                "outlet_ids": ["prothom_alo"],
                "evidence": [
                    {
                        "article_id": "a1",
                        "outlet_id": "prothom_alo",
                        "outlet_name_en": "Prothom Alo",
                        "outlet_name_bn": "প্রথম আলো",
                        "verbatim_quote": "Quote text",
                        "article_url": "https://example.com/a1",
                        "published_time": "2026-11-26T04:15:30Z"
                    }
                ]
            }
        ]);
        let parsed = parse_detailed_fact_attributions(&raw);
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].evidence[0].outlet_scope, OutletScope::Local);
        assert_eq!(
            parsed[0].evidence[0].published_time,
            "2026-11-26T10:15:30+06:00"
        );
    }
}

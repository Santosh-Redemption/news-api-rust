//! Cluster search endpoint (v2.4): `GET /api/v1/news/search`.
//!
//! 1:1 port of `News/backend/app/api/search.py`.

use std::collections::HashSet;
use std::str::FromStr;
use std::sync::LazyLock;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::get;
use bytes::Bytes;
use chrono::{Datelike, Duration, NaiveDate};
use regex::Regex;
use serde::Deserialize;
use serde_json::json;
use sqlx::FromRow;
use uuid::Uuid;

use crate::AppState;
use crate::bangla::{detect_lang, normalize_bangla};
use crate::cache::CachedResponse;
use crate::db::repo::{fetch_cluster_details_by_ids, hydrate_pin_details};
use crate::error::{ApiError, AppQuery};
use crate::etag::{compute_etag, etag_response_from_bytes};
use crate::models::map_contract::{
    DEFAULT_TIMEZONE, LanguageCode, LocationPrecision, NewsCategory, NewsSearchEcho,
    NewsSearchItem, NewsSearchResponse, NewsSearchRetrievalMode, NewsSearchSort,
};
use crate::search::filter::{VALID_CATEGORIES, VALID_PRECISIONS, f64_to_corroboration_decimal};
use crate::search::rrf::{SearchPreFilter, compute_rrf_scores};
use crate::time::{bst_day_bounds, now_bst_iso, today_bst};

const VALID_LANGS: &[&str] = &["bn", "en"];
const VALID_SORTS: &[&str] = &["relevance", "recent"];

const MAX_QUERY_CHARS: usize = 200;
const MIN_LIMIT: i64 = 1;
const MAX_LIMIT: i64 = 10;
const DEFAULT_LIMIT: i32 = 5;
const MAX_RANGE_DAYS: i64 = 29; // inclusive 30-day window: (to - from) <= 29
const DEFAULT_LOOKBACK_DAYS: i64 = 6; // inclusive 7-day default window
const PER_RETRIEVER_LIMIT: i64 = 50;
const SCORE_PRECISION: u32 = 6;

static DATE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\d{4}-\d{2}-\d{2}$").expect("valid date regex"));
static INT_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[0-9]+$").expect("valid int regex"));

#[derive(Debug, Deserialize)]
pub struct SearchQuery {
    pub q: Option<String>,
    pub q_alt: Option<String>,
    pub lang: Option<String>,
    pub division_id: Option<String>,
    pub district_id: Option<String>,
    pub include_mentioned_districts: Option<String>,
    pub upazila_id: Option<String>,
    pub category: Option<String>,
    #[serde(rename = "from")]
    pub from_raw: Option<String>,
    #[serde(rename = "to")]
    pub to_raw: Option<String>,
    pub precision: Option<String>,
    pub min_corroboration: Option<String>,
    pub travel_alerts_only: Option<String>,
    pub include_claims: Option<String>,
    pub sort: Option<String>,
    pub limit: Option<String>,
}

#[derive(Debug, FromRow)]
struct DistrictGeoRow {
    division_id: String,
}

#[derive(Debug, FromRow)]
struct UpazilaGeoRow {
    district_id: String,
    division_id: String,
}

/// Validated, normalized query parameters prior to DB geo hierarchy checks.
#[derive(Debug, Clone, PartialEq)]
struct ValidatedSearchParams {
    q_trimmed: String,
    q_norm: String,
    q_alt_trimmed: Option<String>,
    q_alt_norm: Option<String>,
    effective_lang: LanguageCode,
    from_date: NaiveDate,
    to_date: NaiveDate,
    categories: Vec<NewsCategory>,
    precisions: Vec<LocationPrecision>,
    limit_val: i32,
    min_corr_val: Option<f64>,
    inc_mentioned: bool,
    travel_only: bool,
    inc_claims: bool,
    effective_sort: NewsSearchSort,
    division_id: Option<String>,
    district_id: Option<String>,
    upazila_id: Option<String>,
}

/// Mount `GET /api/v1/news/search`.
pub fn router() -> Router<AppState> {
    Router::new().route("/api/v1/news/search", get(search_news_clusters))
}

fn invalid_param(field: &str, reason: &str, message: impl Into<String>) -> ApiError {
    ApiError::invalid_parameter(message).with_details(json!({
        "field": field,
        "reason": reason,
    }))
}

fn invalid_date(field: &str, reason: &str, message: impl Into<String>) -> ApiError {
    ApiError::invalid_date(message).with_details(json!({
        "field": field,
        "reason": reason,
    }))
}

fn parse_search_date(raw: &str, field: &str, today: NaiveDate) -> Result<NaiveDate, ApiError> {
    let cleaned = raw.trim();
    if !DATE_RE.is_match(cleaned) {
        return Err(invalid_date(
            field,
            "invalid_format",
            format!("Invalid date '{raw}' for '{field}'. Expected YYYY-MM-DD in Asia/Dhaka."),
        ));
    }
    let parsed = NaiveDate::parse_from_str(cleaned, "%Y-%m-%d").map_err(|_| {
        invalid_date(
            field,
            "invalid_format",
            format!("Invalid calendar date '{raw}' for '{field}'. Expected YYYY-MM-DD."),
        )
    })?;
    if parsed.year() < 1 {
        return Err(invalid_date(
            field,
            "invalid_format",
            format!("Invalid calendar date '{raw}' for '{field}'. Expected YYYY-MM-DD."),
        ));
    }
    if parsed > today {
        return Err(invalid_date(
            field,
            "future_date",
            format!(
                "Parameter '{field}' cannot be later than today ({} BST).",
                today.format("%Y-%m-%d")
            ),
        ));
    }
    Ok(parsed)
}

fn parse_bool_param(raw: Option<&str>, field: &str, default: bool) -> Result<bool, ApiError> {
    let Some(raw_val) = raw else {
        return Ok(default);
    };
    let cleaned = raw_val.trim().to_ascii_lowercase();
    if cleaned.is_empty() {
        return Err(invalid_param(
            field,
            "blank",
            format!("Parameter '{field}' cannot be blank."),
        ));
    }
    match cleaned.as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(invalid_param(
            field,
            "invalid_format",
            format!("Invalid boolean '{raw_val}' for '{field}'. Expected true or false."),
        )),
    }
}

fn parse_csv_enum<T>(
    raw: Option<&str>,
    field: &str,
    valid_values: &[&str],
    default: &[T],
) -> Result<Vec<T>, ApiError>
where
    T: Copy + FromStr,
{
    let Some(raw_val) = raw else {
        return Ok(default.to_vec());
    };
    let cleaned = raw_val.trim();
    if cleaned.is_empty() {
        return Err(invalid_param(
            field,
            "blank",
            format!("Parameter '{field}' cannot be blank."),
        ));
    }
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for part in cleaned.split(',') {
        let item = part.trim();
        if item.is_empty() {
            return Err(invalid_param(
                field,
                "invalid_enum",
                format!("Empty segment in '{field}'."),
            ));
        }
        if !valid_values.contains(&item) {
            return Err(invalid_param(
                field,
                "invalid_enum",
                format!("Invalid {field} value '{item}'."),
            ));
        }
        if seen.insert(item.to_owned()) {
            let parsed = item.parse::<T>().map_err(|_| {
                invalid_param(
                    field,
                    "invalid_enum",
                    format!("Invalid {field} value '{item}'."),
                )
            })?;
            out.push(parsed);
        }
    }
    Ok(out)
}

fn parse_non_blank_opt(raw: Option<&str>, field: &str) -> Result<Option<String>, ApiError> {
    let Some(raw_val) = raw else {
        return Ok(None);
    };
    let cleaned = raw_val.trim();
    if cleaned.is_empty() {
        return Err(invalid_param(
            field,
            "blank",
            format!("Parameter '{field}' cannot be blank."),
        ));
    }
    Ok(Some(cleaned.to_owned()))
}

fn validate_query_params(
    params: &SearchQuery,
    today: NaiveDate,
) -> Result<ValidatedSearchParams, ApiError> {
    // 1. Validate q and optional q_alt
    let q_raw = params
        .q
        .as_deref()
        .ok_or_else(|| invalid_param("q", "missing", "Query parameter 'q' is required."))?;
    let q_trimmed = q_raw.trim();
    if q_trimmed.is_empty() {
        return Err(invalid_param(
            "q",
            "blank",
            "Query parameter 'q' cannot be blank.",
        ));
    }
    if q_trimmed.chars().count() > MAX_QUERY_CHARS {
        return Err(invalid_param(
            "q",
            "too_long",
            "Query parameter 'q' must be at most 200 characters.",
        ));
    }
    let q_norm = normalize_bangla(q_trimmed);
    if q_norm.is_empty() {
        return Err(invalid_param(
            "q",
            "blank",
            "Query parameter 'q' cannot be blank.",
        ));
    }

    let (q_alt_trimmed, q_alt_norm) = match params.q_alt.as_deref() {
        None => (None, None),
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(invalid_param(
                    "q_alt",
                    "blank",
                    "Parameter 'q_alt' cannot be blank when provided.",
                ));
            }
            if trimmed.chars().count() > MAX_QUERY_CHARS {
                return Err(invalid_param(
                    "q_alt",
                    "too_long",
                    "Parameter 'q_alt' must be at most 200 characters.",
                ));
            }
            let norm = normalize_bangla(trimmed);
            if norm.is_empty() {
                return Err(invalid_param(
                    "q_alt",
                    "blank",
                    "Parameter 'q_alt' cannot be blank when provided.",
                ));
            }
            (Some(trimmed.to_owned()), Some(norm))
        }
    };

    // 2. Validate lang (or detect from normalized q)
    let effective_lang = match params.lang.as_deref() {
        None => detect_lang(&q_norm)
            .parse::<LanguageCode>()
            .unwrap_or(LanguageCode::En),
        Some(raw) => {
            let cleaned = raw.trim();
            if cleaned.is_empty() {
                return Err(invalid_param(
                    "lang",
                    "blank",
                    "Parameter 'lang' cannot be blank.",
                ));
            }
            if !VALID_LANGS.contains(&cleaned) {
                return Err(invalid_param(
                    "lang",
                    "invalid_enum",
                    format!("Invalid lang '{cleaned}'. Expected 'bn' or 'en'."),
                ));
            }
            cleaned.parse::<LanguageCode>().unwrap_or(LanguageCode::En)
        }
    };

    // 3. Validate date window (Asia/Dhaka, max 30 days inclusive)
    let parsed_from = params
        .from_raw
        .as_deref()
        .map(|raw| parse_search_date(raw, "from", today))
        .transpose()?;
    let parsed_to = params
        .to_raw
        .as_deref()
        .map(|raw| parse_search_date(raw, "to", today))
        .transpose()?;

    let (from_date, to_date) = match (parsed_from, parsed_to) {
        (None, None) => (today - Duration::days(DEFAULT_LOOKBACK_DAYS), today),
        (None, Some(to)) => (to - Duration::days(DEFAULT_LOOKBACK_DAYS), to),
        (Some(from), None) => {
            let cap = from + Duration::days(MAX_RANGE_DAYS);
            (from, cap.min(today))
        }
        (Some(from), Some(to)) => (from, to),
    };

    if from_date > to_date {
        return Err(invalid_param(
            "date_range",
            "date_range_inverted",
            "Parameter 'from' must be on or before 'to'.",
        ));
    }
    if (to_date - from_date).num_days() > MAX_RANGE_DAYS {
        return Err(invalid_param(
            "date_range",
            "date_range_exceeded",
            "Date window cannot span more than 30 days (to - from <= 29).",
        ));
    }

    // 4. Validate enum, numeric, boolean, and sort params
    let categories =
        parse_csv_enum::<NewsCategory>(params.category.as_deref(), "category", VALID_CATEGORIES, &[])?;
    let precisions = parse_csv_enum::<LocationPrecision>(
        params.precision.as_deref(),
        "precision",
        VALID_PRECISIONS,
        &LocationPrecision::ALL,
    )?;

    let limit_val = match params.limit.as_deref() {
        None => DEFAULT_LIMIT,
        Some(raw) => {
            let cleaned = raw.trim();
            if cleaned.is_empty() {
                return Err(invalid_param(
                    "limit",
                    "blank",
                    "Parameter 'limit' cannot be blank.",
                ));
            }
            if !INT_RE.is_match(cleaned) {
                return Err(invalid_param(
                    "limit",
                    "invalid_format",
                    format!("Invalid limit '{raw}'. Expected base-10 integer 1-10."),
                ));
            }
            let parsed = match cleaned.parse::<i64>() {
                Ok(v) => v,
                Err(_) => {
                    return Err(invalid_param(
                        "limit",
                        "out_of_range",
                        "Parameter 'limit' must be between 1 and 10.",
                    ));
                }
            };
            if !(MIN_LIMIT..=MAX_LIMIT).contains(&parsed) {
                return Err(invalid_param(
                    "limit",
                    "out_of_range",
                    "Parameter 'limit' must be between 1 and 10.",
                ));
            }
            parsed as i32
        }
    };

    let min_corr_val = match params.min_corroboration.as_deref() {
        None => None,
        Some(raw) => {
            let cleaned = raw.trim();
            if cleaned.is_empty() {
                return Err(invalid_param(
                    "min_corroboration",
                    "blank",
                    "Parameter 'min_corroboration' cannot be blank.",
                ));
            }
            let parsed = cleaned.parse::<f64>().map_err(|_| {
                invalid_param(
                    "min_corroboration",
                    "invalid_format",
                    format!("Invalid min_corroboration '{raw}'."),
                )
            })?;
            if !parsed.is_finite() {
                return Err(invalid_param(
                    "min_corroboration",
                    "invalid_format",
                    format!("Invalid min_corroboration '{raw}'."),
                ));
            }
            if !(0.0..=100.0).contains(&parsed) {
                return Err(invalid_param(
                    "min_corroboration",
                    "out_of_range",
                    "Parameter 'min_corroboration' must be between 0 and 100.",
                ));
            }
            Some(if parsed == 0.0 { 0.0 } else { parsed })
        }
    };

    let inc_mentioned = parse_bool_param(
        params.include_mentioned_districts.as_deref(),
        "include_mentioned_districts",
        true,
    )?;
    let travel_only = parse_bool_param(
        params.travel_alerts_only.as_deref(),
        "travel_alerts_only",
        false,
    )?;
    let inc_claims = parse_bool_param(params.include_claims.as_deref(), "include_claims", false)?;

    let effective_sort = match params.sort.as_deref() {
        None => NewsSearchSort::Relevance,
        Some(raw) => {
            let cleaned = raw.trim();
            if cleaned.is_empty() {
                return Err(invalid_param(
                    "sort",
                    "blank",
                    "Parameter 'sort' cannot be blank.",
                ));
            }
            if !VALID_SORTS.contains(&cleaned) {
                return Err(invalid_param(
                    "sort",
                    "invalid_enum",
                    format!("Invalid sort '{cleaned}'. Expected 'relevance' or 'recent'."),
                ));
            }
            cleaned
                .parse::<NewsSearchSort>()
                .unwrap_or(NewsSearchSort::Relevance)
        }
    };

    let division_id = parse_non_blank_opt(params.division_id.as_deref(), "division_id")?;
    let district_id = parse_non_blank_opt(params.district_id.as_deref(), "district_id")?;
    let upazila_id = parse_non_blank_opt(params.upazila_id.as_deref(), "upazila_id")?;

    Ok(ValidatedSearchParams {
        q_trimmed: q_trimmed.to_owned(),
        q_norm,
        q_alt_trimmed,
        q_alt_norm,
        effective_lang,
        from_date,
        to_date,
        categories,
        precisions,
        limit_val,
        min_corr_val,
        inc_mentioned,
        travel_only,
        inc_claims,
        effective_sort,
        division_id,
        district_id,
        upazila_id,
    })
}

fn build_cache_key(p: &ValidatedSearchParams) -> String {
    let cats: Vec<&str> = p.categories.iter().map(|c| c.as_str()).collect();
    let precs: Vec<&str> = p.precisions.iter().map(|pr| pr.as_str()).collect();
    json!([
        p.q_norm,
        p.q_alt_norm,
        p.effective_lang.as_str(),
        p.division_id,
        p.district_id,
        p.inc_mentioned,
        p.upazila_id,
        cats,
        p.from_date.format("%Y-%m-%d").to_string(),
        p.to_date.format("%Y-%m-%d").to_string(),
        precs,
        p.min_corr_val,
        p.travel_only,
        p.inc_claims,
        p.effective_sort.as_str(),
        p.limit_val,
    ])
    .to_string()
}

fn resolve_cluster_languages(
    raw_langs: &[String],
    sources: &[crate::models::map_contract::ArticleSource],
) -> Vec<LanguageCode> {
    let mut langs: Vec<LanguageCode> = if !raw_langs.is_empty() {
        raw_langs
            .iter()
            .filter_map(|code| match code.as_str() {
                "bn" => Some(LanguageCode::Bn),
                "en" => Some(LanguageCode::En),
                _ => None,
            })
            .collect()
    } else {
        sources.iter().map(|src| src.language).collect()
    };
    langs.sort();
    langs.dedup();
    langs
}

/// Bounded, pre-filtered 3-way SQL RRF search across factual Bangladesh news clusters.
async fn search_news_clusters(
    State(state): State<AppState>,
    headers: HeaderMap,
    AppQuery(params): AppQuery<SearchQuery>,
) -> Result<Response, ApiError> {
    let today = today_bst();
    let p = validate_query_params(&params, today)?;

    // 5. Validate geographic P-codes and hierarchy against canonical tables
    if let Some(ref div_id) = p.division_id {
        let found: Option<String> =
            sqlx::query_scalar("SELECT id FROM divisions WHERE id = $1")
                .bind(div_id)
                .fetch_optional(&state.pool)
                .await?;
        if found.is_none() {
            return Err(invalid_param(
                "division_id",
                "unknown_division",
                format!("Unknown division_id '{div_id}'."),
            ));
        }
    }

    if let Some(ref dist_id) = p.district_id {
        let dist_row: Option<DistrictGeoRow> =
            sqlx::query_as("SELECT division_id FROM districts WHERE id = $1")
                .bind(dist_id)
                .fetch_optional(&state.pool)
                .await?;
        let Some(dist) = dist_row else {
            return Err(invalid_param(
                "district_id",
                "unknown_district",
                format!("Unknown district_id '{dist_id}'."),
            ));
        };
        if let Some(ref div_id) = p.division_id
            && dist.division_id != *div_id
        {
            return Err(invalid_param(
                "district_id",
                "geo_hierarchy_mismatch",
                format!("district_id '{dist_id}' does not lie inside division_id '{div_id}'."),
            ));
        }
    }

    if let Some(ref upz_id) = p.upazila_id {
        let upz_row: Option<UpazilaGeoRow> =
            sqlx::query_as("SELECT district_id, division_id FROM upazilas WHERE id = $1")
                .bind(upz_id)
                .fetch_optional(&state.pool)
                .await?;
        let Some(upz) = upz_row else {
            return Err(invalid_param(
                "upazila_id",
                "unknown_upazila",
                format!("Unknown upazila_id '{upz_id}'."),
            ));
        };
        if let Some(ref dist_id) = p.district_id
            && upz.district_id != *dist_id
        {
            return Err(invalid_param(
                "upazila_id",
                "geo_hierarchy_mismatch",
                format!("upazila_id '{upz_id}' does not lie inside district_id '{dist_id}'."),
            ));
        }
        if let Some(ref div_id) = p.division_id
            && upz.division_id != *div_id
        {
            return Err(invalid_param(
                "upazila_id",
                "geo_hierarchy_mismatch",
                format!("upazila_id '{upz_id}' does not lie inside division_id '{div_id}'."),
            ));
        }
    }

    let query_time = now_bst_iso();
    let response_headers = [
        ("Cache-Control", "public, max-age=60"),
        ("X-Query-Time", query_time.as_str()),
    ];

    // 6. Check in-process TTL cache before executing search SQL
    let cache_key = build_cache_key(&p);
    if let Some(cached) = state.caches.search.get(&cache_key).await {
        return Ok(etag_response_from_bytes(
            cached.body,
            &headers,
            Some(&cached.etag),
            StatusCode::OK,
            &response_headers,
        ));
    }

    // 7. Execute pre-filtered 3-way SQL RRF
    let (start_dt, _) = bst_day_bounds(p.from_date);
    let (_, end_dt) = bst_day_bounds(p.to_date);
    let has_geo_filter = p.division_id.is_some() || p.district_id.is_some() || p.upazila_id.is_some();

    let min_corr_dec = p.min_corr_val.map(f64_to_corroboration_decimal);

    let pre_filter = SearchPreFilter {
        content_type: Some("news".to_owned()),
        start_dt: Some(start_dt),
        end_dt: Some(end_dt),
        division_id: p.division_id.clone(),
        district_id: p.district_id.clone(),
        include_mentioned_districts: p.inc_mentioned,
        upazila_id: p.upazila_id.clone(),
        categories: p.categories.iter().map(|c| c.as_str().to_owned()).collect(),
        precisions: p.precisions.iter().map(|pr| pr.as_str().to_owned()).collect(),
        min_corroboration: min_corr_dec,
        travel_alerts_only: p.travel_only,
        exclude_national: has_geo_filter,
        ..SearchPreFilter::default()
    };

    let mut query_inputs = vec![p.q_trimmed.clone()];
    if let Some(ref q_alt) = p.q_alt_trimmed {
        query_inputs.push(q_alt.clone());
    }

    let rrf_scores = compute_rrf_scores(
        &state.pool,
        &query_inputs,
        Some(&pre_filter),
        PER_RETRIEVER_LIMIT,
        Some(SCORE_PRECISION),
    )
    .await?;

    let mut items = Vec::new();
    if !rrf_scores.is_empty() {
        let matched_ids: Vec<Uuid> = rrf_scores.keys().copied().collect();
        let mut matched_rows = fetch_cluster_details_by_ids(&state.pool, &matched_ids).await?;

        match p.effective_sort {
            NewsSearchSort::Recent => {
                matched_rows.sort_by(|a, b| {
                    b.event_time
                        .cmp(&a.event_time)
                        .then_with(|| rrf_scores[&b.id].total_cmp(&rrf_scores[&a.id]))
                        .then_with(|| a.id.to_string().cmp(&b.id.to_string()))
                });
            }
            NewsSearchSort::Relevance => {
                matched_rows.sort_by(|a, b| {
                    rrf_scores[&b.id]
                        .total_cmp(&rrf_scores[&a.id])
                        .then_with(|| b.event_time.cmp(&a.event_time))
                        .then_with(|| a.id.to_string().cmp(&b.id.to_string()))
                });
            }
        }

        let top_rows: Vec<_> = matched_rows.into_iter().take(p.limit_val as usize).collect();
        let details =
            hydrate_pin_details(&state.pool, &state.settings.news_portal_base_url, &top_rows)
                .await?;

        items.reserve(top_rows.len());
        for (row, detail) in top_rows.iter().zip(details) {
            let cluster_languages =
                resolve_cluster_languages(&row.cluster_languages, &detail.sources);
            let fact_attributions = if p.inc_claims {
                Some(detail.fact_attributions)
            } else {
                None
            };

            items.push(NewsSearchItem {
                id: detail.id,
                pin_type: detail.pin_type,
                district_id: detail.district_id,
                district_name_en: detail.district_name_en,
                district_name_bn: detail.district_name_bn,
                upazila_id: detail.upazila_id,
                upazila_name_en: detail.upazila_name_en,
                upazila_name_bn: detail.upazila_name_bn,
                locality_name_en: detail.locality_name_en,
                locality_name_bn: detail.locality_name_bn,
                location_precision: detail.location_precision,
                resolved_landmark: detail.resolved_landmark,
                coordinates: detail.coordinates,
                category: detail.category,
                subcategory: detail.subcategory,
                is_travel_alert: detail.is_travel_alert,
                event_time: detail.event_time,
                event_time_epoch: detail.event_time_epoch,
                event_time_confidence: detail.event_time_confidence,
                event_time_evidence: detail.event_time_evidence,
                published_time: detail.published_time,
                headline_en: detail.headline_en,
                headline_bn: detail.headline_bn,
                summary_en: detail.summary_en,
                summary_bn: detail.summary_bn,
                corroboration_index: detail.corroboration_index,
                coverage_breakdown: detail.coverage_breakdown,
                fact_attributions,
                sources: detail.sources,
                portal_url: detail.portal_url,
                cluster_languages,
                score: rrf_scores[&row.id],
            });
        }
    }

    let echo = NewsSearchEcho {
        q: p.q_norm,
        q_alt: p.q_alt_norm,
        lang: p.effective_lang,
        division_id: p.division_id,
        district_id: p.district_id,
        include_mentioned_districts: p.inc_mentioned,
        upazila_id: p.upazila_id,
        category: p.categories,
        from_date: p.from_date.format("%Y-%m-%d").to_string(),
        to: p.to_date.format("%Y-%m-%d").to_string(),
        precision: p.precisions,
        min_corroboration: p.min_corr_val,
        travel_alerts_only: p.travel_only,
        include_claims: p.inc_claims,
        sort: p.effective_sort,
        limit: p.limit_val,
    };

    let payload = NewsSearchResponse {
        query: echo,
        timezone: DEFAULT_TIMEZONE.to_owned(),
        retrieval_mode: NewsSearchRetrievalMode::LexicalHybrid,
        total_count: items.len() as i64,
        items,
    };

    let body_bytes = Bytes::from(serde_json::to_vec(&payload).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize search response");
        ApiError::internal("An internal server error occurred.")
    })?);
    let etag = compute_etag(&body_bytes);

    state
        .caches
        .search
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
        &response_headers,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::map_contract::{ArticleSource, OutletScope};

    fn empty_query() -> SearchQuery {
        SearchQuery {
            q: None,
            q_alt: None,
            lang: None,
            division_id: None,
            district_id: None,
            include_mentioned_districts: None,
            upazila_id: None,
            category: None,
            from_raw: None,
            to_raw: None,
            precision: None,
            min_corroboration: None,
            travel_alerts_only: None,
            include_claims: None,
            sort: None,
            limit: None,
        }
    }

    fn today() -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 11, 26).unwrap()
    }

    fn assert_err_details(err: &ApiError, code: &str, field: &str, reason: &str) {
        assert_eq!(err.code, code);
        let d = err.details.as_ref().expect("details present");
        assert_eq!(d["field"], field);
        assert_eq!(d["reason"], reason);
    }

    #[test]
    fn validates_q_and_q_alt_rules() {
        let err = validate_query_params(&empty_query(), today()).unwrap_err();
        assert_err_details(&err, "INVALID_PARAMETER", "q", "missing");

        let mut blank = empty_query();
        blank.q = Some("   ".to_owned());
        let err = validate_query_params(&blank, today()).unwrap_err();
        assert_err_details(&err, "INVALID_PARAMETER", "q", "blank");

        let mut zw_only = empty_query();
        zw_only.q = Some("\u{200b}\u{200c}\u{feff}".to_owned());
        let err = validate_query_params(&zw_only, today()).unwrap_err();
        assert_err_details(&err, "INVALID_PARAMETER", "q", "blank");

        let mut too_long = empty_query();
        too_long.q = Some("ঢ".repeat(201));
        let err = validate_query_params(&too_long, today()).unwrap_err();
        assert_err_details(&err, "INVALID_PARAMETER", "q", "too_long");

        // Exactly 200 Bangla chars is allowed (char count, not byte length).
        let mut exact_200 = empty_query();
        exact_200.q = Some("ঢ".repeat(200));
        let ok = validate_query_params(&exact_200, today()).unwrap();
        assert_eq!(ok.effective_lang, LanguageCode::Bn);

        let mut bad_alt = empty_query();
        bad_alt.q = Some("dhaka".to_owned());
        bad_alt.q_alt = Some("  ".to_owned());
        let err = validate_query_params(&bad_alt, today()).unwrap_err();
        assert_err_details(&err, "INVALID_PARAMETER", "q_alt", "blank");

        let mut long_alt = empty_query();
        long_alt.q = Some("dhaka".to_owned());
        long_alt.q_alt = Some("a".repeat(201));
        let err = validate_query_params(&long_alt, today()).unwrap_err();
        assert_err_details(&err, "INVALID_PARAMETER", "q_alt", "too_long");
    }

    #[test]
    fn normalizes_bangla_and_detects_lang() {
        let mut q = empty_query();
        q.q = Some("  \u{09af}\u{09bc}াকা  ".to_owned());
        let p = validate_query_params(&q, today()).unwrap();
        assert_eq!(p.q_norm, "\u{09df}াকা");
        assert_eq!(p.effective_lang, LanguageCode::Bn);

        let mut en = empty_query();
        en.q = Some("dhaka flood".to_owned());
        let p = validate_query_params(&en, today()).unwrap();
        assert_eq!(p.effective_lang, LanguageCode::En);

        let mut override_lang = empty_query();
        override_lang.q = Some("dhaka".to_owned());
        override_lang.lang = Some("bn".to_owned());
        let p = validate_query_params(&override_lang, today()).unwrap();
        assert_eq!(p.effective_lang, LanguageCode::Bn);

        let mut bad_lang = empty_query();
        bad_lang.q = Some("dhaka".to_owned());
        bad_lang.lang = Some("fr".to_owned());
        let err = validate_query_params(&bad_lang, today()).unwrap_err();
        assert_err_details(&err, "INVALID_PARAMETER", "lang", "invalid_enum");
    }

    #[test]
    fn validates_date_window_defaults_and_bounds() {
        // Neither from nor to -> [today - 6d, today]
        let mut q = empty_query();
        q.q = Some("flood".to_owned());
        let p = validate_query_params(&q, today()).unwrap();
        assert_eq!(p.from_date, NaiveDate::from_ymd_opt(2026, 11, 20).unwrap());
        assert_eq!(p.to_date, today());

        // Only to -> [to - 6d, to]
        q.to_raw = Some("2026-11-15".to_owned());
        let p = validate_query_params(&q, today()).unwrap();
        assert_eq!(p.from_date, NaiveDate::from_ymd_opt(2026, 11, 9).unwrap());
        assert_eq!(p.to_date, NaiveDate::from_ymd_opt(2026, 11, 15).unwrap());

        // Only from -> [from, min(from + 29d, today)]
        q.to_raw = None;
        q.from_raw = Some("2026-11-10".to_owned());
        let p = validate_query_params(&q, today()).unwrap();
        assert_eq!(p.to_date, today());

        q.from_raw = Some("2026-10-01".to_owned());
        let p = validate_query_params(&q, today()).unwrap();
        assert_eq!(p.to_date, NaiveDate::from_ymd_opt(2026, 10, 30).unwrap());

        // Exact 30-day span allowed (29 days difference)
        q.from_raw = Some("2026-10-28".to_owned());
        q.to_raw = Some("2026-11-26".to_owned());
        assert!(validate_query_params(&q, today()).is_ok());

        // 31-day span rejected
        q.from_raw = Some("2026-10-27".to_owned());
        q.to_raw = Some("2026-11-26".to_owned());
        let err = validate_query_params(&q, today()).unwrap_err();
        assert_err_details(&err, "INVALID_PARAMETER", "date_range", "date_range_exceeded");

        // Inverted range rejected
        q.from_raw = Some("2026-11-20".to_owned());
        q.to_raw = Some("2026-11-19".to_owned());
        let err = validate_query_params(&q, today()).unwrap_err();
        assert_err_details(&err, "INVALID_PARAMETER", "date_range", "date_range_inverted");

        // Future date rejected
        q.from_raw = None;
        q.to_raw = Some("2026-11-27".to_owned());
        let err = validate_query_params(&q, today()).unwrap_err();
        assert_err_details(&err, "INVALID_DATE", "to", "future_date");

        // Bad format and invalid calendar date
        q.to_raw = Some("2026/11/20".to_owned());
        let err = validate_query_params(&q, today()).unwrap_err();
        assert_err_details(&err, "INVALID_DATE", "to", "invalid_format");

        q.to_raw = Some("2026-02-30".to_owned());
        let err = validate_query_params(&q, today()).unwrap_err();
        assert_err_details(&err, "INVALID_DATE", "to", "invalid_format");
    }

    #[test]
    fn validates_limit_bools_corroboration_csv_and_sort() {
        let mut base = empty_query();
        base.q = Some("metro".to_owned());

        // Default values
        let p = validate_query_params(&base, today()).unwrap();
        assert_eq!(p.limit_val, 5);
        assert_eq!(p.precisions, LocationPrecision::ALL.to_vec());
        assert!(p.categories.is_empty());
        assert!(p.inc_mentioned);
        assert!(!p.travel_only);
        assert!(!p.inc_claims);
        assert_eq!(p.effective_sort, NewsSearchSort::Relevance);

        // Limit rules
        let mut q = empty_query();
        q.q = Some("metro".to_owned());
        q.limit = Some("10".to_owned());
        assert_eq!(validate_query_params(&q, today()).unwrap().limit_val, 10);

        q.limit = Some("0".to_owned());
        assert_err_details(
            &validate_query_params(&q, today()).unwrap_err(),
            "INVALID_PARAMETER",
            "limit",
            "out_of_range",
        );

        q.limit = Some("11".to_owned());
        assert_err_details(
            &validate_query_params(&q, today()).unwrap_err(),
            "INVALID_PARAMETER",
            "limit",
            "out_of_range",
        );

        q.limit = Some("99999999999999999999999999".to_owned());
        assert_err_details(
            &validate_query_params(&q, today()).unwrap_err(),
            "INVALID_PARAMETER",
            "limit",
            "out_of_range",
        );

        q.limit = Some("+5".to_owned());
        assert_err_details(
            &validate_query_params(&q, today()).unwrap_err(),
            "INVALID_PARAMETER",
            "limit",
            "invalid_format",
        );

        // Strict booleans (yes/no rejected unlike /pins)
        let mut q = empty_query();
        q.q = Some("metro".to_owned());
        q.include_claims = Some("1".to_owned());
        q.include_mentioned_districts = Some("0".to_owned());
        let p = validate_query_params(&q, today()).unwrap();
        assert!(p.inc_claims);
        assert!(!p.inc_mentioned);

        q.travel_alerts_only = Some("yes".to_owned());
        assert_err_details(
            &validate_query_params(&q, today()).unwrap_err(),
            "INVALID_PARAMETER",
            "travel_alerts_only",
            "invalid_format",
        );

        // min_corroboration
        let mut q = empty_query();
        q.q = Some("metro".to_owned());
        q.min_corroboration = Some("NaN".to_owned());
        assert_err_details(
            &validate_query_params(&q, today()).unwrap_err(),
            "INVALID_PARAMETER",
            "min_corroboration",
            "invalid_format",
        );
        q.min_corroboration = Some("100.1".to_owned());
        assert_err_details(
            &validate_query_params(&q, today()).unwrap_err(),
            "INVALID_PARAMETER",
            "min_corroboration",
            "out_of_range",
        );

        // CSV dedup preserving insertion order
        let mut q = empty_query();
        q.q = Some("metro".to_owned());
        q.category = Some("crime, civic, crime".to_owned());
        let p = validate_query_params(&q, today()).unwrap();
        assert_eq!(p.categories, vec![NewsCategory::Crime, NewsCategory::Civic]);

        q.category = Some("crime,,civic".to_owned());
        assert_err_details(
            &validate_query_params(&q, today()).unwrap_err(),
            "INVALID_PARAMETER",
            "category",
            "invalid_enum",
        );

        // Sort enum
        let mut q = empty_query();
        q.q = Some("metro".to_owned());
        q.sort = Some("recent".to_owned());
        assert_eq!(
            validate_query_params(&q, today()).unwrap().effective_sort,
            NewsSearchSort::Recent
        );
        q.sort = Some("newest".to_owned());
        assert_err_details(
            &validate_query_params(&q, today()).unwrap_err(),
            "INVALID_PARAMETER",
            "sort",
            "invalid_enum",
        );
    }

    #[test]
    fn resolve_cluster_languages_matches_python_rules() {
        let src_en = ArticleSource {
            outlet_id: "ds".to_owned(),
            outlet_name_en: "DS".to_owned(),
            outlet_name_bn: "DS".to_owned(),
            outlet_scope: OutletScope::National,
            language: LanguageCode::En,
            is_wire_duplicate: false,
            title: "t".to_owned(),
            url: "https://example.com".to_owned(),
            published_time: "2026-11-26T10:00:00+06:00".to_owned(),
        };
        let mut src_bn = src_en.clone();
        src_bn.language = LanguageCode::Bn;

        // Non-empty cluster_languages takes precedence (sorted, deduped, filtered to bn/en).
        assert_eq!(
            resolve_cluster_languages(
                &["en".to_owned(), "fr".to_owned(), "bn".to_owned(), "en".to_owned()],
                std::slice::from_ref(&src_en),
            ),
            vec![LanguageCode::Bn, LanguageCode::En]
        );
        // Empty raw_langs falls back to source languages.
        assert_eq!(
            resolve_cluster_languages(&[], &[src_en, src_bn]),
            vec![LanguageCode::Bn, LanguageCode::En]
        );
    }

    #[test]
    fn cache_key_is_deterministic_and_sensitive_to_params() {
        let mut q1 = empty_query();
        q1.q = Some("  ঢাকা  ".to_owned());
        let p1 = validate_query_params(&q1, today()).unwrap();

        let mut q2 = empty_query();
        q2.q = Some("ঢাকা".to_owned());
        let p2 = validate_query_params(&q2, today()).unwrap();
        assert_eq!(build_cache_key(&p1), build_cache_key(&p2));

        let mut q3 = empty_query();
        q3.q = Some("ঢাকা".to_owned());
        q3.include_claims = Some("true".to_owned());
        let p3 = validate_query_params(&q3, today()).unwrap();
        assert_ne!(build_cache_key(&p1), build_cache_key(&p3));
    }
}

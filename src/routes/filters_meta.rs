use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::get;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::json;
use sqlx::{FromRow, Postgres, QueryBuilder};
use uuid::Uuid;

use crate::AppState;
use crate::cache::CachedResponse;
use crate::error::{ApiError, AppQuery};
use crate::etag::{build_etag_json_response, compute_etag, etag_response_from_bytes};
use crate::models::map_contract::{LanguageCode, OutletScope};
use crate::models::portal_api::{
    FacetBucket, FilterOptionOutlet, FilterOptionUpazila, NewsFacetsResponse,
    NewsFilterOptionsResponse, UpazilaType,
};
use crate::search::filter::{
    ParsedClusterFilters, parse_cluster_filters, push_cluster_conditions, resolve_date_bounds,
    to_search_pre_filter,
};
use crate::search::rrf::compute_rrf_scores;
use crate::time::today_bst;

const FACETS_CACHE_HEADERS: &[(&str, &str)] = &[("Cache-Control", "public, max-age=30")];
const FILTER_OPTIONS_CACHE_HEADERS: &[(&str, &str)] = &[("Cache-Control", "public, max-age=300")];
const RRF_PER_RETRIEVER_LIMIT: i64 = 200;
const RRF_SCORE_PRECISION: u32 = 12;

#[derive(Debug, Deserialize)]
struct FacetsQuery {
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
}

#[derive(Debug, Deserialize)]
struct FilterOptionsQuery {
    district_id: Option<String>,
    include_outlets: Option<String>,
    include_upazilas: Option<String>,
}

#[derive(Debug, FromRow)]
struct FacetCountRow {
    value: Option<String>,
    count: i64,
}

#[derive(Debug, FromRow)]
struct LanguageFacetRow {
    bn_count: i64,
    en_count: i64,
    bilingual_count: i64,
}

#[derive(Debug, FromRow)]
struct ScopeFacetRow {
    international_count: i64,
    national_count: i64,
    local_count: i64,
    local_only_count: i64,
}

#[derive(Debug, FromRow)]
struct OutletOptionRow {
    id: String,
    name_en: String,
    name_bn: String,
    scope: String,
    language: String,
    district_id: Option<String>,
}

#[derive(Debug, FromRow)]
struct UpazilaOptionRow {
    id: String,
    district_id: String,
    division_id: String,
    #[sqlx(rename = "type")]
    upazila_type: String,
    name_en: String,
    name_bn: String,
}

/// Mount `/api/v1/news/facets` and `/api/v1/news/filter-options`.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/news/facets", get(get_news_facets))
        .route("/api/v1/news/filter-options", get(get_news_filter_options))
}

fn parse_bool_param(raw: Option<&str>, default: bool, name: &str) -> Result<bool, ApiError> {
    let Some(val) = raw else {
        return Ok(default);
    };
    let trimmed = val.trim();
    if trimmed.is_empty() {
        return Ok(default);
    }
    match trimmed.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "y" | "on" | "t" => Ok(true),
        "false" | "0" | "no" | "n" | "off" | "f" => Ok(false),
        _ => Err(ApiError::invalid_parameter(format!(
            "Invalid boolean value '{val}' for parameter '{name}'."
        ))),
    }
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

fn buckets_from_rows(rows: Vec<FacetCountRow>) -> Vec<FacetBucket> {
    rows.into_iter()
        .filter_map(|row| {
            let value = row.value?;
            if row.count > 0 {
                Some(FacetBucket {
                    value,
                    count: row.count,
                })
            } else {
                None
            }
        })
        .collect()
}

fn push_facet_conditions(
    qb: &mut QueryBuilder<Postgres>,
    parsed: &ParsedClusterFilters,
    start_dt: Option<DateTime<Utc>>,
    end_dt: Option<DateTime<Utc>>,
    skip_dimension: Option<&str>,
    rrf_ids: Option<&[Uuid]>,
) {
    let mut has_where = false;
    push_cluster_conditions(
        qb,
        parsed,
        start_dt,
        end_dt,
        skip_dimension,
        "nc",
        &mut has_where,
    );
    if let Some(ids) = rrf_ids {
        if has_where {
            qb.push(" AND ");
        } else {
            qb.push(" WHERE ");
        }
        qb.push("nc.id = ANY(");
        qb.push_bind(ids.to_vec());
        qb.push(")");
    }
}

/// Return disjunctive facet counts and total matched clusters for active feed filters.
async fn get_news_facets(
    State(state): State<AppState>,
    headers: HeaderMap,
    AppQuery(params): AppQuery<FacetsQuery>,
) -> Result<Response, ApiError> {
    let all_dates = parse_bool_param(params.all_dates.as_deref(), false, "all_dates")?;
    let include_mentioned_districts = parse_bool_param(
        params.include_mentioned_districts.as_deref(),
        false,
        "include_mentioned_districts",
    )?;
    let exclude_national =
        parse_bool_param(params.exclude_national.as_deref(), false, "exclude_national")?;
    let local_only = parse_bool_param(params.local_only.as_deref(), false, "local_only")?;
    let travel_alerts_only = parse_bool_param(
        params.travel_alerts_only.as_deref(),
        false,
        "travel_alerts_only",
    )?;
    let developing_only =
        parse_bool_param(params.developing_only.as_deref(), false, "developing_only")?;
    let min_corroboration =
        parse_optional_f64(params.min_corroboration.as_deref(), "min_corroboration")?;
    let min_sources = parse_optional_i32(params.min_sources.as_deref(), "min_sources")?;

    let parsed = parse_cluster_filters(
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
        None,
    )?;

    let today = today_bst();
    let (start_dt, end_dt, _) = resolve_date_bounds(&parsed, today)?;

    let cache_key = json!([
        parsed.cache_key_string(),
        today.format("%Y-%m-%d").to_string(),
    ])
    .to_string();

    if let Some(cached) = state.caches.facets.get(&cache_key).await {
        return Ok(etag_response_from_bytes(
            cached.body,
            &headers,
            Some(&cached.etag),
            StatusCode::OK,
            FACETS_CACHE_HEADERS,
        ));
    }

    let rrf_ids: Option<Vec<Uuid>> = if let Some(ref query_text) = parsed.q {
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
            let empty_payload = NewsFacetsResponse {
                total_count: 0,
                categories: Vec::new(),
                divisions: Vec::new(),
                precisions: Vec::new(),
                content_types: Vec::new(),
                languages: Vec::new(),
                coverage_scopes: Vec::new(),
            };
            let body_bytes = Bytes::from(serde_json::to_vec(&empty_payload).map_err(|err| {
                tracing::error!(error = %err, "Failed to serialize empty facets response");
                ApiError::internal("An internal server error occurred.")
            })?);
            let etag = compute_etag(&body_bytes);
            state
                .caches
                .facets
                .insert(
                    cache_key,
                    CachedResponse {
                        body: body_bytes.clone(),
                        etag: etag.clone(),
                    },
                )
                .await;
            return Ok(etag_response_from_bytes(
                body_bytes,
                &headers,
                Some(&etag),
                StatusCode::OK,
                FACETS_CACHE_HEADERS,
            ));
        }

        Some(rrf_scores.keys().copied().collect())
    } else {
        None
    };

    let rrf_slice = rrf_ids.as_deref();

    let mut total_qb: QueryBuilder<Postgres> =
        QueryBuilder::new("SELECT COUNT(nc.id) FROM news_clusters nc");
    push_facet_conditions(&mut total_qb, &parsed, start_dt, end_dt, None, rrf_slice);
    let total_count: i64 = total_qb.build_query_scalar().fetch_one(&state.pool).await?;

    let mut cat_qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT nc.category AS value, COUNT(nc.id)::bigint AS count FROM news_clusters nc",
    );
    push_facet_conditions(
        &mut cat_qb,
        &parsed,
        start_dt,
        end_dt,
        Some("category"),
        rrf_slice,
    );
    cat_qb.push(" GROUP BY nc.category ORDER BY COUNT(nc.id) DESC, nc.category ASC");
    let cat_rows = cat_qb
        .build_query_as::<FacetCountRow>()
        .fetch_all(&state.pool)
        .await?;

    let mut div_qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT d.division_id AS value, COUNT(nc.id)::bigint AS count \
         FROM news_clusters nc JOIN districts d ON nc.district_id = d.id",
    );
    push_facet_conditions(
        &mut div_qb,
        &parsed,
        start_dt,
        end_dt,
        Some("division"),
        rrf_slice,
    );
    div_qb.push(" GROUP BY d.division_id ORDER BY COUNT(nc.id) DESC, d.division_id ASC");
    let div_rows = div_qb
        .build_query_as::<FacetCountRow>()
        .fetch_all(&state.pool)
        .await?;

    let mut prec_qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT nc.location_precision AS value, COUNT(nc.id)::bigint AS count FROM news_clusters nc",
    );
    push_facet_conditions(
        &mut prec_qb,
        &parsed,
        start_dt,
        end_dt,
        Some("precision"),
        rrf_slice,
    );
    prec_qb.push(
        " GROUP BY nc.location_precision ORDER BY COUNT(nc.id) DESC, nc.location_precision ASC",
    );
    let prec_rows = prec_qb
        .build_query_as::<FacetCountRow>()
        .fetch_all(&state.pool)
        .await?;

    let mut ct_qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT nc.content_type AS value, COUNT(nc.id)::bigint AS count FROM news_clusters nc",
    );
    push_facet_conditions(
        &mut ct_qb,
        &parsed,
        start_dt,
        end_dt,
        Some("content_type"),
        rrf_slice,
    );
    ct_qb.push(" GROUP BY nc.content_type ORDER BY COUNT(nc.id) DESC, nc.content_type ASC");
    let ct_rows = ct_qb
        .build_query_as::<FacetCountRow>()
        .fetch_all(&state.pool)
        .await?;

    let mut lang_qb: QueryBuilder<Postgres> = QueryBuilder::new(
        r#"
        SELECT
            COALESCE(SUM(CASE WHEN nc.cluster_languages @> ARRAY['bn']::text[] THEN 1 ELSE 0 END), 0)::bigint AS bn_count,
            COALESCE(SUM(CASE WHEN nc.cluster_languages @> ARRAY['en']::text[] THEN 1 ELSE 0 END), 0)::bigint AS en_count,
            COALESCE(SUM(CASE WHEN nc.cluster_languages @> ARRAY['bn','en']::text[] THEN 1 ELSE 0 END), 0)::bigint AS bilingual_count
        FROM news_clusters nc
        "#,
    );
    push_facet_conditions(
        &mut lang_qb,
        &parsed,
        start_dt,
        end_dt,
        Some("language"),
        rrf_slice,
    );
    let lang_row = lang_qb
        .build_query_as::<LanguageFacetRow>()
        .fetch_one(&state.pool)
        .await?;
    let languages: Vec<FacetBucket> = [
        ("bn", lang_row.bn_count),
        ("en", lang_row.en_count),
        ("bilingual", lang_row.bilingual_count),
    ]
    .into_iter()
    .filter_map(|(val, cnt)| {
        if cnt > 0 {
            Some(FacetBucket {
                value: val.to_string(),
                count: cnt,
            })
        } else {
            None
        }
    })
    .collect();

    let mut scope_qb: QueryBuilder<Postgres> = QueryBuilder::new(
        r#"
        SELECT
            COALESCE(SUM(CASE WHEN COALESCE((nc.coverage_breakdown->>'international_count')::int, 0) > 0 THEN 1 ELSE 0 END), 0)::bigint AS international_count,
            COALESCE(SUM(CASE WHEN COALESCE((nc.coverage_breakdown->>'national_count')::int, 0) > 0 THEN 1 ELSE 0 END), 0)::bigint AS national_count,
            COALESCE(SUM(CASE WHEN COALESCE((nc.coverage_breakdown->>'local_count')::int, 0) > 0 THEN 1 ELSE 0 END), 0)::bigint AS local_count,
            COALESCE(SUM(CASE WHEN COALESCE((nc.coverage_breakdown->>'local_count')::int, 0) > 0 AND COALESCE((nc.coverage_breakdown->>'national_count')::int, 0) = 0 AND COALESCE((nc.coverage_breakdown->>'international_count')::int, 0) = 0 THEN 1 ELSE 0 END), 0)::bigint AS local_only_count
        FROM news_clusters nc
        "#,
    );
    push_facet_conditions(
        &mut scope_qb,
        &parsed,
        start_dt,
        end_dt,
        Some("coverage_scope"),
        rrf_slice,
    );
    let scope_row = scope_qb
        .build_query_as::<ScopeFacetRow>()
        .fetch_one(&state.pool)
        .await?;
    let coverage_scopes: Vec<FacetBucket> = [
        ("international", scope_row.international_count),
        ("national", scope_row.national_count),
        ("local", scope_row.local_count),
        ("local_only", scope_row.local_only_count),
    ]
    .into_iter()
    .filter_map(|(val, cnt)| {
        if cnt > 0 {
            Some(FacetBucket {
                value: val.to_string(),
                count: cnt,
            })
        } else {
            None
        }
    })
    .collect();

    let payload = NewsFacetsResponse {
        total_count,
        categories: buckets_from_rows(cat_rows),
        divisions: buckets_from_rows(div_rows),
        precisions: buckets_from_rows(prec_rows),
        content_types: buckets_from_rows(ct_rows),
        languages,
        coverage_scopes,
    };

    let body_bytes = Bytes::from(serde_json::to_vec(&payload).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize news facets response");
        ApiError::internal("An internal server error occurred.")
    })?);
    let etag = compute_etag(&body_bytes);
    state
        .caches
        .facets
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
        FACETS_CACHE_HEADERS,
    ))
}

/// Return active outlets and optional per-district upazilas for portal filter pickers.
async fn get_news_filter_options(
    State(state): State<AppState>,
    headers: HeaderMap,
    AppQuery(params): AppQuery<FilterOptionsQuery>,
) -> Result<Response, ApiError> {
    let include_outlets =
        parse_bool_param(params.include_outlets.as_deref(), true, "include_outlets")?;
    let include_upazilas =
        parse_bool_param(params.include_upazilas.as_deref(), false, "include_upazilas")?;

    let clean_district = params
        .district_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let Some(dist_id) = clean_district {
        let exists: Option<String> =
            sqlx::query_scalar("SELECT id FROM districts WHERE id = $1")
                .bind(dist_id)
                .fetch_optional(&state.pool)
                .await?;
        if exists.is_none() {
            return Err(ApiError::invalid_parameter(format!(
                "Unknown district_id '{dist_id}'."
            )));
        }
    }

    let outlets = if include_outlets {
        let rows = sqlx::query_as::<_, OutletOptionRow>(
            r#"
            SELECT id, name_en, name_bn, scope, language, district_id
            FROM outlets
            WHERE is_active IS TRUE
            ORDER BY CASE
                WHEN scope = 'international' THEN 1
                WHEN scope = 'national' THEN 2
                ELSE 3
            END ASC, name_en ASC
            "#,
        )
        .fetch_all(&state.pool)
        .await?;
        rows.into_iter()
            .map(|o| FilterOptionOutlet {
                id: o.id,
                name_en: o.name_en,
                name_bn: o.name_bn,
                scope: o.scope.parse::<OutletScope>().unwrap_or(OutletScope::Local),
                language: o.language.parse::<LanguageCode>().unwrap_or(LanguageCode::En),
                district_id: o.district_id,
            })
            .collect()
    } else {
        Vec::new()
    };

    let upazilas = if clean_district.is_some() || include_upazilas {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT id, district_id, division_id, type, name_en, name_bn FROM upazilas",
        );
        if let Some(dist_id) = clean_district {
            qb.push(" WHERE district_id = ");
            qb.push_bind(dist_id);
        }
        qb.push(" ORDER BY name_en ASC");
        let rows = qb
            .build_query_as::<UpazilaOptionRow>()
            .fetch_all(&state.pool)
            .await?;
        rows.into_iter()
            .map(|u| FilterOptionUpazila {
                id: u.id,
                district_id: u.district_id,
                division_id: u.division_id,
                r#type: u
                    .upazila_type
                    .parse::<UpazilaType>()
                    .unwrap_or(UpazilaType::Upazila),
                name_en: u.name_en,
                name_bn: u.name_bn,
            })
            .collect()
    } else {
        Vec::new()
    };

    let payload = NewsFilterOptionsResponse { outlets, upazilas };
    build_etag_json_response(&payload, &headers, StatusCode::OK, FILTER_OPTIONS_CACHE_HEADERS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_from_rows_skips_null_and_zero_counts() {
        let rows = vec![
            FacetCountRow {
                value: Some("civic".to_string()),
                count: 5,
            },
            FacetCountRow {
                value: None,
                count: 3,
            },
            FacetCountRow {
                value: Some("crime".to_string()),
                count: 0,
            },
            FacetCountRow {
                value: Some("health".to_string()),
                count: -1,
            },
        ];
        assert_eq!(
            buckets_from_rows(rows),
            vec![FacetBucket {
                value: "civic".to_string(),
                count: 5,
            }]
        );
    }

    #[test]
    fn parses_bool_defaults_and_rejects_invalid() {
        assert!(parse_bool_param(None, true, "include_outlets").unwrap());
        assert!(!parse_bool_param(None, false, "include_upazilas").unwrap());
        assert!(parse_bool_param(Some("1"), false, "a").unwrap());
        assert!(!parse_bool_param(Some("0"), true, "a").unwrap());
        assert_eq!(
            parse_bool_param(Some("invalid"), false, "a")
                .unwrap_err()
                .code,
            "INVALID_PARAMETER"
        );
    }
}

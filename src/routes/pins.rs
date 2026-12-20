use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::get;
use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::Deserialize;
use sqlx::{FromRow, Postgres, QueryBuilder};
use uuid::Uuid;

use crate::AppState;
use crate::cache::CachedResponse;
use crate::db::repo::{
    fetch_cluster_detail_by_id, hydrate_pin_details, resolve_merged_cluster_id,
};
use crate::error::{ApiError, AppPath, AppQuery};
use crate::etag::{build_etag_json_response, compute_etag, etag_response_from_bytes};
use crate::models::map_contract::{
    DEFAULT_TIMEZONE, GEOJSON_FEATURE, GEOJSON_FEATURE_COLLECTION, GeoJsonPoint,
    LocalizedPrecision, NewsCategory, NewsDaySliceFeatureCollection, NewsDaySliceMetadata,
    NewsPinFeature, NewsPinProperties, OVERLAY_NEWS, PIN_TYPE_NEWS,
};
use crate::time::{bst_day_bounds, parse_bst_date, parse_uuid, to_bst_iso, to_epoch};

const CACHE_CONTROL_HEADERS: &[(&str, &str)] =
    &[("Cache-Control", "public, max-age=30, stale-while-revalidate=60")];

const DAY_SLICE_SELECT_SQL: &str = r#"
SELECT
    id,
    district_id,
    upazila_id,
    location_precision,
    corroboration_index,
    category,
    is_travel_alert,
    event_time,
    headline_en,
    headline_bn,
    ST_X(geom)::double precision AS lon,
    ST_Y(geom)::double precision AS lat
FROM news_clusters
WHERE content_type = 'news'
  AND location_precision != 'National'
  AND geom IS NOT NULL
  AND district_id IS NOT NULL
"#;

#[derive(Debug, Deserialize)]
pub struct PinsQuery {
    pub overlay: String,
    pub mode: Option<String>,
    pub date: Option<String>,
    pub district_id: Option<String>,
    pub travel_alerts_only: Option<String>,
    pub high_priority_only: Option<String>,
    pub category: Option<String>,
    pub severity: Option<String>,
}

#[derive(Debug, FromRow)]
struct DaySlicePinRow {
    id: Uuid,
    district_id: Option<String>,
    upazila_id: Option<String>,
    location_precision: String,
    corroboration_index: Decimal,
    category: String,
    is_travel_alert: bool,
    event_time: DateTime<Utc>,
    headline_en: String,
    headline_bn: String,
    lon: Option<f64>,
    lat: Option<f64>,
}

/// Mount `/api/v1/pins` and `/api/v1/pins/news/{cluster_id}` routes.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/pins", get(get_pins_day_slice))
        .route("/api/v1/pins/news/{cluster_id}", get(get_news_pin_detail))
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

/// Return 24h BST `day_slice` GeoJSON FeatureCollection for news or active alerts overlay.
async fn get_pins_day_slice(
    State(state): State<AppState>,
    headers: HeaderMap,
    AppQuery(params): AppQuery<PinsQuery>,
) -> Result<Response, ApiError> {
    let mode = params.mode.as_deref().unwrap_or("day_slice");

    if params.overlay == "alerts" {
        if mode != "day_slice" {
            return Err(ApiError::invalid_parameter(format!(
                "Unsupported mode '{mode}'. Expected 'day_slice'."
            )));
        }
        let high_priority_only =
            parse_bool_param(params.high_priority_only.as_deref(), true, "high_priority_only")?;
        return crate::routes::alerts::build_alerts_overlay_response(
            &state,
            &headers,
            high_priority_only,
            params.district_id.as_deref(),
            params.category.as_deref(),
            params.severity.as_deref(),
        )
        .await;
    }

    if params.overlay != "news" {
        return Err(ApiError::invalid_parameter(format!(
            "Unsupported overlay '{}'. Expected 'news' or 'alerts'.",
            params.overlay
        )));
    }
    if mode != "day_slice" {
        return Err(ApiError::invalid_parameter(format!(
            "Unsupported mode '{mode}'. Expected 'day_slice'."
        )));
    }

    let travel_alerts_only =
        parse_bool_param(params.travel_alerts_only.as_deref(), false, "travel_alerts_only")?;
    let target_date = parse_bst_date(params.date.as_deref(), true)?
        .expect("default_today=true guarantees Some");
    let date_str = target_date.format("%Y-%m-%d").to_string();
    let norm_district = params
        .district_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let cache_key = (date_str.clone(), norm_district.clone(), travel_alerts_only);
    if let Some(cached) = state.caches.day_slice.get(&cache_key).await {
        return Ok(etag_response_from_bytes(
            cached.body,
            &headers,
            Some(&cached.etag),
            StatusCode::OK,
            CACHE_CONTROL_HEADERS,
        ));
    }

    let (day_start, day_end) = bst_day_bounds(target_date);
    let lookback_start = day_start - Duration::hours(2);

    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(DAY_SLICE_SELECT_SQL);
    qb.push(" AND event_time >= ");
    qb.push_bind(lookback_start);
    qb.push(" AND event_time < ");
    qb.push_bind(day_end);
    if let Some(ref did) = norm_district {
        qb.push(" AND district_id = ");
        qb.push_bind(did);
    }
    if travel_alerts_only {
        qb.push(" AND is_travel_alert IS TRUE");
    }
    qb.push(" ORDER BY event_time ASC, id ASC");

    let rows = qb
        .build_query_as::<DaySlicePinRow>()
        .fetch_all(&state.pool)
        .await?;

    let mut features = Vec::with_capacity(rows.len());
    for row in rows {
        let (Some(lon), Some(lat), Some(district_id)) = (row.lon, row.lat, row.district_id) else {
            continue;
        };
        let cid = row.id.to_string();
        features.push(NewsPinFeature {
            r#type: GEOJSON_FEATURE.to_string(),
            id: cid.clone(),
            geometry: GeoJsonPoint::new(lon, lat),
            properties: NewsPinProperties {
                id: cid,
                pin_type: PIN_TYPE_NEWS.to_string(),
                district_id,
                upazila_id: row.upazila_id,
                location_precision: row
                    .location_precision
                    .parse::<LocalizedPrecision>()
                    .unwrap_or(LocalizedPrecision::DistrictWide),
                corroboration_index: row.corroboration_index.to_f64().unwrap_or(0.0),
                category: row
                    .category
                    .parse::<NewsCategory>()
                    .unwrap_or(NewsCategory::Other),
                is_travel_alert: row.is_travel_alert,
                event_time: to_bst_iso(row.event_time),
                event_time_epoch: to_epoch(row.event_time),
                headline_en: row.headline_en,
                headline_bn: row.headline_bn,
            },
        });
    }

    let payload = NewsDaySliceFeatureCollection {
        r#type: GEOJSON_FEATURE_COLLECTION.to_string(),
        metadata: NewsDaySliceMetadata {
            overlay: OVERLAY_NEWS.to_string(),
            date: date_str,
            timezone: DEFAULT_TIMEZONE.to_string(),
            window_default_minutes: 60,
            decay_tail_minutes: 60,
            lookback_start_epoch: lookback_start.timestamp(),
        },
        features,
    };

    let body_bytes = Bytes::from(serde_json::to_vec(&payload).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize news day_slice payload");
        ApiError::internal("An internal server error occurred.")
    })?);
    let etag = compute_etag(&body_bytes);
    state
        .caches
        .day_slice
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
        CACHE_CONTROL_HEADERS,
    ))
}

/// Return full Rich Pin Card payload (`NewsPinDetail`) for a news cluster.
async fn get_news_pin_detail(
    State(state): State<AppState>,
    AppPath(cluster_id): AppPath<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let cid = parse_uuid(&cluster_id)?;
    let mut row = fetch_cluster_detail_by_id(&state.pool, cid, true).await?;
    if row.is_none() {
        let resolved_cid = resolve_merged_cluster_id(&state.pool, cid, 5).await?;
        if resolved_cid != cid {
            row = fetch_cluster_detail_by_id(&state.pool, resolved_cid, true).await?;
        }
    }
    let Some(detail_row) = row else {
        return Err(ApiError::cluster_not_found(
            "No news cluster found for the given ID.",
        ));
    };

    let mut details = hydrate_pin_details(
        &state.pool,
        &state.settings.news_portal_base_url,
        &[detail_row],
    )
    .await?;
    let detail = details.pop().ok_or_else(|| {
        tracing::error!(cluster_id = %cid, "hydrate_pin_details returned empty vec for existing row");
        ApiError::internal("An internal server error occurred.")
    })?;

    build_etag_json_response(&detail, &headers, StatusCode::OK, CACHE_CONTROL_HEADERS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_bool_query_values_and_defaults() {
        assert!(!parse_bool_param(None, false, "travel_alerts_only").unwrap());
        assert!(parse_bool_param(None, true, "high_priority_only").unwrap());
        assert!(!parse_bool_param(Some("  "), false, "travel_alerts_only").unwrap());
        assert!(parse_bool_param(Some("true"), false, "a").unwrap());
        assert!(parse_bool_param(Some("1"), false, "a").unwrap());
        assert!(parse_bool_param(Some("YES"), false, "a").unwrap());
        assert!(parse_bool_param(Some("on"), false, "a").unwrap());
        assert!(!parse_bool_param(Some("false"), true, "a").unwrap());
        assert!(!parse_bool_param(Some("0"), true, "a").unwrap());
        assert!(!parse_bool_param(Some("No"), true, "a").unwrap());
        assert!(!parse_bool_param(Some("off"), true, "a").unwrap());
        assert_eq!(
            parse_bool_param(Some("maybe"), false, "flag")
                .unwrap_err()
                .code,
            "INVALID_PARAMETER"
        );
    }
}

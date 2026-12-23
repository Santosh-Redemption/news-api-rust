use std::str::FromStr;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::get;
use bytes::Bytes;
use serde::Deserialize;

use crate::AppState;
use crate::cache::CachedResponse;
use crate::db::repo::{AlertRow, get_alert_by_id, list_active_alerts};
use crate::error::{ApiError, AppPath, AppQuery};
use crate::routes::parse_bool_query_param;
use crate::etag::{build_etag_json_response, compute_etag, etag_response_from_bytes};
use crate::models::alerts_api::{
    AlertCertainty, AlertDetail, AlertListResponse, AlertLocationPrecision,
    AlertOverlayFeatureCollection, AlertOverlayMetadata, AlertPinFeature, AlertPinProperties,
    AlertSeverity, AlertUrgency, OVERLAY_ALERTS, PIN_TYPE_ALERT,
};
use crate::models::map_contract::{
    AlertCategory, DEFAULT_TIMEZONE, GEOJSON_FEATURE, GEOJSON_FEATURE_COLLECTION, GeoJsonPoint,
};
use crate::time::{parse_uuid, to_bst_iso, to_epoch};

const ALERTS_CACHE_CONTROL: &[(&str, &str)] =
    &[("Cache-Control", "public, max-age=30, stale-while-revalidate=60")];

const DEFAULT_ALERTS_LIMIT: i64 = 50;
const MIN_ALERTS_LIMIT: i64 = 1;
const MAX_ALERTS_LIMIT: i64 = 200;

#[derive(Debug, Deserialize)]
struct ListAlertsQuery {
    high_priority_only: Option<String>,
    district_id: Option<String>,
    category: Option<String>,
    severity: Option<String>,
    limit: Option<String>,
}

fn parse_alerts_limit(raw: Option<&str>) -> Result<i64, ApiError> {
    let Some(val) = raw else {
        return Ok(DEFAULT_ALERTS_LIMIT);
    };
    let parsed = val.trim().parse::<i64>().map_err(|_| {
        ApiError::invalid_parameter(format!(
            "Parameter 'limit' must be an integer between {MIN_ALERTS_LIMIT} and {MAX_ALERTS_LIMIT}."
        ))
    })?;
    if !(MIN_ALERTS_LIMIT..=MAX_ALERTS_LIMIT).contains(&parsed) {
        return Err(ApiError::invalid_parameter(format!(
            "Parameter 'limit' must be between {MIN_ALERTS_LIMIT} and {MAX_ALERTS_LIMIT}."
        )));
    }
    Ok(parsed)
}

fn normalize_opt(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Mount official alert endpoints on an Axum router.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/alerts", get(list_alerts))
        .route("/api/v1/alerts/{alert_id}", get(get_alert_detail))
}

/// Normalized `(district_id, category, severity)` alert filter values.
pub type NormalizedAlertFilters = (Option<String>, Option<String>, Option<String>);

/// Normalize and validate alert query filters, returning HTTP 400 on invalid enums.
pub fn validate_alert_filters(
    district_id: Option<&str>,
    category: Option<&str>,
    severity: Option<&str>,
) -> Result<NormalizedAlertFilters, ApiError> {
    let norm_district = normalize_opt(district_id);
    let norm_category = normalize_opt(category);
    let norm_severity = normalize_opt(severity);

    if let Some(ref cat) = norm_category
        && AlertCategory::from_str(cat).is_err()
    {
        return Err(ApiError::invalid_parameter(format!(
            "Invalid alert category '{cat}'."
        )));
    }
    if let Some(ref sev) = norm_severity
        && AlertSeverity::from_str(sev).is_err()
    {
        return Err(ApiError::invalid_parameter(format!(
            "Invalid alert severity '{sev}'."
        )));
    }

    Ok((norm_district, norm_category, norm_severity))
}

/// Convert an `AlertRow` into the full `AlertDetail` API payload.
pub fn alert_row_to_detail(row: &AlertRow) -> AlertDetail {
    let coordinates = match (row.lon, row.lat) {
        (Some(lon), Some(lat)) if row.location_precision != "National" => Some([lon, lat]),
        _ => None,
    };

    AlertDetail {
        id: row.id.to_string(),
        pin_type: PIN_TYPE_ALERT.to_string(),
        source_id: row.source_id.clone(),
        external_id: row.external_id.clone(),
        source_name_en: row.source_name_en.clone(),
        source_name_bn: row.source_name_bn.clone(),
        agency_en: row.agency_en.clone(),
        agency_bn: row.agency_bn.clone(),
        domain: row.domain.clone(),
        priority_tier: row.priority_tier,
        alert_category: AlertCategory::from_str(&row.alert_category)
            .unwrap_or(AlertCategory::MultiHazard),
        severity: AlertSeverity::from_str(&row.severity).unwrap_or(AlertSeverity::Minor),
        urgency: AlertUrgency::from_str(&row.urgency).unwrap_or(AlertUrgency::Unknown),
        certainty: AlertCertainty::from_str(&row.certainty).unwrap_or(AlertCertainty::Unknown),
        is_high_priority: row.is_high_priority,
        headline_en: row.headline_en.clone(),
        headline_bn: row.headline_bn.clone(),
        summary_en: row.summary_en.clone(),
        summary_bn: row.summary_bn.clone(),
        instruction_en: row.instruction_en.clone(),
        instruction_bn: row.instruction_bn.clone(),
        source_url: row.source_url.clone(),
        primary_district_id: row.primary_district_id.clone(),
        affected_district_ids: row.affected_district_ids.clone(),
        location_precision: AlertLocationPrecision::from_str(&row.location_precision)
            .unwrap_or(AlertLocationPrecision::National),
        coordinates,
        issued_at: to_bst_iso(row.issued_at),
        issued_at_epoch: to_epoch(row.issued_at),
        expires_at: row.expires_at.map(to_bst_iso),
        is_active: row.is_active,
        updated_at: to_bst_iso(row.updated_at),
    }
}

/// Build cached GeoJSON `FeatureCollection` response for `GET /api/v1/pins?overlay=alerts`.
pub async fn build_alerts_overlay_response(
    state: &AppState,
    request_headers: &HeaderMap,
    high_priority_only: bool,
    district_id: Option<&str>,
    category: Option<&str>,
    severity: Option<&str>,
) -> Result<Response, ApiError> {
    let (norm_district, norm_category, norm_severity) =
        validate_alert_filters(district_id, category, severity)?;

    let cache_key = (high_priority_only, norm_district, norm_category, norm_severity);
    if let Some(cached) = state.caches.alerts_overlay.get(&cache_key).await {
        return Ok(etag_response_from_bytes(
            cached.body,
            request_headers,
            Some(&cached.etag),
            StatusCode::OK,
            ALERTS_CACHE_CONTROL,
        ));
    }

    let rows = list_active_alerts(
        &state.pool,
        high_priority_only,
        cache_key.1.as_deref(),
        cache_key.2.as_deref(),
        cache_key.3.as_deref(),
        true,
        MAX_ALERTS_LIMIT,
    )
    .await?;

    let mut features = Vec::with_capacity(rows.len());
    for row in rows {
        let (Some(lon), Some(lat)) = (row.lon, row.lat) else {
            continue;
        };
        if row.location_precision == "National" {
            continue;
        }
        let aid = row.id.to_string();
        features.push(AlertPinFeature {
            r#type: GEOJSON_FEATURE.to_string(),
            id: aid.clone(),
            geometry: GeoJsonPoint::new(lon, lat),
            properties: AlertPinProperties {
                id: aid,
                pin_type: PIN_TYPE_ALERT.to_string(),
                source_id: row.source_id,
                agency_en: row.agency_en,
                agency_bn: row.agency_bn,
                alert_category: AlertCategory::from_str(&row.alert_category)
                    .unwrap_or(AlertCategory::MultiHazard),
                severity: AlertSeverity::from_str(&row.severity).unwrap_or(AlertSeverity::Minor),
                urgency: AlertUrgency::from_str(&row.urgency).unwrap_or(AlertUrgency::Unknown),
                certainty: AlertCertainty::from_str(&row.certainty)
                    .unwrap_or(AlertCertainty::Unknown),
                is_high_priority: row.is_high_priority,
                priority_tier: row.priority_tier,
                district_id: row.primary_district_id,
                affected_district_ids: row.affected_district_ids,
                location_precision: AlertLocationPrecision::from_str(&row.location_precision)
                    .unwrap_or(AlertLocationPrecision::National),
                issued_at: to_bst_iso(row.issued_at),
                issued_at_epoch: to_epoch(row.issued_at),
                expires_at: row.expires_at.map(to_bst_iso),
                headline_en: row.headline_en,
                headline_bn: row.headline_bn,
            },
        });
    }

    let payload = AlertOverlayFeatureCollection {
        r#type: GEOJSON_FEATURE_COLLECTION.to_string(),
        metadata: AlertOverlayMetadata {
            overlay: OVERLAY_ALERTS.to_string(),
            timezone: DEFAULT_TIMEZONE.to_string(),
            high_priority_only,
            total_count: features.len() as i64,
        },
        features,
    };

    let body_vec = serde_json::to_vec(&payload).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize alerts overlay response");
        ApiError::internal("An internal server error occurred.")
    })?;
    let etag = compute_etag(&body_vec);
    let body = Bytes::from(body_vec);

    state
        .caches
        .alerts_overlay
        .insert(
            cache_key,
            CachedResponse {
                body: body.clone(),
                etag: etag.clone(),
            },
        )
        .await;

    Ok(etag_response_from_bytes(
        body,
        request_headers,
        Some(&etag),
        StatusCode::OK,
        ALERTS_CACHE_CONTROL,
    ))
}

/// List active official alerts including National alerts with null coordinates (`GET /api/v1/alerts`).
async fn list_alerts(
    State(state): State<AppState>,
    headers: HeaderMap,
    AppQuery(query): AppQuery<ListAlertsQuery>,
) -> Result<Response, ApiError> {
    let high_priority_only =
        parse_bool_query_param(query.high_priority_only.as_deref(), false, "high_priority_only")?;
    let limit = parse_alerts_limit(query.limit.as_deref())?;

    let (norm_district, norm_category, norm_severity) = validate_alert_filters(
        query.district_id.as_deref(),
        query.category.as_deref(),
        query.severity.as_deref(),
    )?;

    let rows = list_active_alerts(
        &state.pool,
        high_priority_only,
        norm_district.as_deref(),
        norm_category.as_deref(),
        norm_severity.as_deref(),
        false,
        limit,
    )
    .await?;

    let items: Vec<AlertDetail> = rows.iter().map(alert_row_to_detail).collect();
    let payload = AlertListResponse {
        timezone: DEFAULT_TIMEZONE.to_string(),
        total_count: items.len() as i64,
        items,
    };

    build_etag_json_response(&payload, &headers, StatusCode::OK, ALERTS_CACHE_CONTROL)
}

/// Return full `AlertDetail` payload for a single official alert (`GET /api/v1/alerts/{alert_id}`).
async fn get_alert_detail(
    State(state): State<AppState>,
    AppPath(alert_id): AppPath<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let aid = parse_uuid(&alert_id)?;
    let row = get_alert_by_id(&state.pool, aid)
        .await?
        .ok_or_else(|| ApiError::alert_not_found("No alert found for the given ID."))?;

    build_etag_json_response(
        &alert_row_to_detail(&row),
        &headers,
        StatusCode::OK,
        ALERTS_CACHE_CONTROL,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{DateTime, Utc};
    use uuid::Uuid;

    fn sample_alert_row(location_precision: &str, lon: Option<f64>, lat: Option<f64>) -> AlertRow {
        let issued_at = DateTime::parse_from_rfc3339("2026-12-20T04:15:30Z")
            .unwrap()
            .with_timezone(&Utc);
        let updated_at = DateTime::parse_from_rfc3339("2026-12-20T05:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        AlertRow {
            id: Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap(),
            source_id: "bmd".to_string(),
            external_id: "ext-1".to_string(),
            alert_category: "weather_cyclone".to_string(),
            severity: "severe".to_string(),
            urgency: "immediate".to_string(),
            certainty: "likely".to_string(),
            is_high_priority: true,
            headline_en: "Cyclone warning".to_string(),
            headline_bn: "ঘূর্ণিঝড় সতর্কতা".to_string(),
            summary_en: "Coastal alert".to_string(),
            summary_bn: "উপকূলীয় সতর্কতা".to_string(),
            instruction_en: Some("Seek shelter".to_string()),
            instruction_bn: None,
            source_url: Some("https://bmd.gov.bd/alert/1".to_string()),
            affected_district_ids: vec!["chattogram".to_string()],
            primary_district_id: Some("chattogram".to_string()),
            location_precision: location_precision.to_string(),
            issued_at,
            expires_at: None,
            is_active: true,
            updated_at,
            source_name_en: "BMD".to_string(),
            source_name_bn: "আবহাওয়া অধিদপ্তর".to_string(),
            agency_en: "Bangladesh Meteorological Department".to_string(),
            agency_bn: "বাংলাদেশ আবহাওয়া অধিদপ্তর".to_string(),
            domain: "bmd.gov.bd".to_string(),
            priority_tier: 1,
            lon,
            lat,
        }
    }

    #[test]
    fn validate_alert_filters_trims_and_rejects_invalid_enums() {
        let (d, c, s) =
            validate_alert_filters(Some("  dhaka  "), Some(" flood "), Some("  ")).unwrap();
        assert_eq!(d.as_deref(), Some("dhaka"));
        assert_eq!(c.as_deref(), Some("flood"));
        assert_eq!(s, None);

        let err_cat = validate_alert_filters(None, Some("unknown_cat"), None).unwrap_err();
        assert_eq!(err_cat.status, StatusCode::BAD_REQUEST);
        assert_eq!(err_cat.code, "INVALID_PARAMETER");
        assert_eq!(err_cat.message, "Invalid alert category 'unknown_cat'.");

        let err_sev = validate_alert_filters(None, None, Some("critical")).unwrap_err();
        assert_eq!(err_sev.status, StatusCode::BAD_REQUEST);
        assert_eq!(err_sev.code, "INVALID_PARAMETER");
        assert_eq!(err_sev.message, "Invalid alert severity 'critical'.");
    }

    #[test]
    fn alert_row_to_detail_maps_coordinates_and_bst_timestamps() {
        let localized = sample_alert_row("District-wide", Some(91.8), Some(22.35));
        let detail = alert_row_to_detail(&localized);
        assert_eq!(detail.pin_type, "alert");
        assert_eq!(detail.coordinates, Some([91.8, 22.35]));
        assert_eq!(detail.location_precision, AlertLocationPrecision::DistrictWide);
        assert_eq!(detail.issued_at, "2026-12-20T10:15:30+06:00");
        assert_eq!(detail.issued_at_epoch, localized.issued_at.timestamp());
        assert_eq!(detail.expires_at, None);
        assert_eq!(detail.updated_at, "2026-12-20T11:00:00+06:00");

        let national = sample_alert_row("National", Some(90.4), Some(23.8));
        assert_eq!(alert_row_to_detail(&national).coordinates, None);

        let missing_geom = sample_alert_row("Exact", None, Some(23.8));
        assert_eq!(alert_row_to_detail(&missing_geom).coordinates, None);
    }
}

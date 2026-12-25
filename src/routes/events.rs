use std::collections::{HashMap, HashSet};
use std::str::FromStr;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::get;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::Deserialize;
use serde_json::Value;
use sqlx::{FromRow, PgConnection};
use uuid::Uuid;

use crate::AppState;
use crate::cache::CachedResponse;
use crate::db::repo::{
    DevelopingEventRow, build_event_portal_url, get_developing_event_with_clusters,
    hydrate_pin_details, list_active_developing_events, safe_coverage_breakdown,
    strip_fact_attributions,
};
use crate::error::{ApiError, AppPath, AppQuery};
use crate::routes::parse_bool_query_param;
use crate::etag::{compute_etag, etag_response_from_bytes};
use crate::models::map_contract::{
    AlertCategory, ArticleSource, DEFAULT_TIMEZONE, DevelopingEventDetail,
    DevelopingEventDevelopmentItem, DevelopingEventListResponse, DevelopingEventStatus,
    DevelopingEventStepPreview, DevelopingEventSummary, DevelopingEventTier, LanguageCode,
    LocationPrecision, NewsCategory, OutletScope,
};
use crate::time::{bst, now_bst_iso, parse_uuid, to_bst_iso, to_epoch};

const EVENTS_CACHE_CONTROL: &[(&str, &str)] = &[("Cache-Control", "public, max-age=30")];

const DEFAULT_EVENTS_LIMIT: i64 = 20;
const MIN_EVENTS_LIMIT: i64 = 1;
const MAX_EVENTS_LIMIT: i64 = 50;
const DEFAULT_MAX_SUMMARY_SOURCES: usize = 12;

/// Narrow `news_clusters` projection used for milestone previews and timeline math.
#[derive(Debug, Clone, FromRow)]
pub struct EventClusterRow {
    pub id: Uuid,
    pub developing_event_id: Option<Uuid>,
    pub district_id: Option<String>,
    pub event_time: DateTime<Utc>,
    pub headline_en: String,
    pub headline_bn: String,
    pub location_precision: String,
    pub coverage_breakdown: Value,
    pub corroboration_index: Decimal,
}

#[derive(Debug, FromRow)]
struct DistrictNameRow {
    id: String,
    name_en: String,
    name_bn: String,
}

#[derive(Debug, FromRow)]
struct EventArticleSourceRow {
    cluster_id: Uuid,
    outlet_id: String,
    outlet_name_en: String,
    outlet_name_bn: String,
    outlet_scope: String,
    language: String,
    is_wire_duplicate: bool,
    title: String,
    url: String,
    published_time: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
struct ListEventsQuery {
    include_recent: Option<String>,
    limit: Option<String>,
    tier: Option<String>,
}

fn parse_events_limit(raw: Option<&str>) -> Result<i64, ApiError> {
    let Some(val) = raw else {
        return Ok(DEFAULT_EVENTS_LIMIT);
    };
    val.trim().parse::<i64>().map_err(|_| {
        ApiError::invalid_parameter("Request parameter validation failed.").with_details(
            serde_json::json!({
                "errors": [{
                    "type": "int_parsing",
                    "loc": ["query", "limit"],
                    "msg": "Input should be a valid integer",
                    "input": val,
                }]
            }),
        )
    })
}

/// Mount public Developing Events API endpoints on an Axum router.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/news/events", get(list_developing_events))
        .route(
            "/api/v1/news/events/{event_id}",
            get(get_developing_event_detail),
        )
}

/// Select up to 3 milestone indices: root `0`, highest `(corroboration_index, idx)` in
/// `1..count-1`, and latest `count-1`.
pub fn select_recent_step_indices(count: usize, clusters: &[EventClusterRow]) -> Vec<usize> {
    let count = count.min(clusters.len());
    if count <= 3 {
        return (0..count).collect();
    }
    let best_mid = (1..count - 1)
        .max_by(|&a, &b| {
            let corr_a = clusters[a].corroboration_index.to_f64().unwrap_or(0.0);
            let corr_b = clusters[b].corroboration_index.to_f64().unwrap_or(0.0);
            corr_a.total_cmp(&corr_b).then_with(|| a.cmp(&b))
        })
        .expect("count > 3 guarantees non-empty middle range");
    vec![0, best_mid, count - 1]
}

/// Partition sources into `(cited, uncited)` using bracketed summary citations and
/// `fact_attributions[].outlet_ids`.
pub fn partition_cited_sources(
    event: &DevelopingEventRow,
    sources: &[ArticleSource],
    deduplicate: bool,
) -> (Vec<ArticleSource>, Vec<ArticleSource>) {
    let summary_text = format!(
        "{} {}",
        event.situation_summary_en, event.situation_summary_bn
    )
    .to_lowercase();

    let mut claim_outlet_ids: HashSet<String> = HashSet::new();
    if let Some(items) = event.fact_attributions.as_array() {
        for item in items {
            if let Some(outlet_ids) = item.get("outlet_ids").and_then(Value::as_array) {
                for oid in outlet_ids {
                    if let Some(s) = oid.as_str() {
                        claim_outlet_ids.insert(s.to_lowercase());
                    }
                }
            }
        }
    }

    let mut cited = Vec::new();
    let mut uncited = Vec::new();
    let mut seen_outlets: HashSet<String> = HashSet::new();

    for src in sources {
        if deduplicate && !seen_outlets.insert(src.outlet_id.clone()) {
            continue;
        }
        let oid = src.outlet_id.to_lowercase();
        let name_en = src.outlet_name_en.to_lowercase();
        let name_bn = src.outlet_name_bn.to_lowercase();
        let is_cited = (!oid.is_empty() && claim_outlet_ids.contains(&oid))
            || (!oid.is_empty() && summary_text.contains(&format!("[{oid}]")))
            || (!name_en.is_empty() && summary_text.contains(&format!("[{name_en}]")))
            || (!name_bn.is_empty() && summary_text.contains(&format!("[{name_bn}]")));
        if is_cited {
            cited.push(src.clone());
        } else {
            uncited.push(src.clone());
        }
    }

    (cited, uncited)
}

fn pick_summary_sources(
    event: &DevelopingEventRow,
    candidate_sources: &[ArticleSource],
    max_sources: usize,
) -> Vec<ArticleSource> {
    let (mut cited, uncited) = partition_cited_sources(event, candidate_sources, true);
    cited.extend(uncited);
    cited.truncate(max_sources);
    cited
}

/// Batch-hydrate `DevelopingEventSummary` payloads for an ordered slice of `DevelopingEventRow`.
/// Accepts `&mut PgConnection` so callers inside a DB transaction (e.g. admin POST/PATCH) stay atomic.
pub async fn build_developing_event_summaries(
    conn: &mut PgConnection,
    news_portal_base_url: &str,
    events: &[DevelopingEventRow],
) -> Result<Vec<DevelopingEventSummary>, sqlx::Error> {
    if events.is_empty() {
        return Ok(Vec::new());
    }

    let event_ids: Vec<Uuid> = events.iter().map(|ev| ev.id).collect();

    let all_clusters = sqlx::query_as::<_, EventClusterRow>(
        r#"
        SELECT
            id,
            developing_event_id,
            district_id,
            event_time,
            headline_en,
            headline_bn,
            location_precision,
            coverage_breakdown,
            corroboration_index
        FROM news_clusters
        WHERE developing_event_id = ANY($1)
        ORDER BY event_time ASC, created_at ASC, id ASC
        "#,
    )
    .bind(&event_ids)
    .fetch_all(&mut *conn)
    .await?;

    let mut clusters_by_event: HashMap<Uuid, Vec<EventClusterRow>> =
        HashMap::with_capacity(event_ids.len());
    for eid in &event_ids {
        clusters_by_event.insert(*eid, Vec::new());
    }
    let mut cluster_to_event: HashMap<Uuid, Uuid> = HashMap::with_capacity(all_clusters.len());
    let mut cluster_ids: Vec<Uuid> = Vec::with_capacity(all_clusters.len());
    let mut district_id_set: HashSet<String> = HashSet::new();

    for ev in events {
        if let Some(ref did) = ev.primary_district_id {
            district_id_set.insert(did.clone());
        }
    }
    for cl in all_clusters {
        if let Some(ref did) = cl.district_id {
            district_id_set.insert(did.clone());
        }
        if let Some(eid) = cl.developing_event_id {
            cluster_to_event.insert(cl.id, eid);
            cluster_ids.push(cl.id);
            clusters_by_event.entry(eid).or_default().push(cl);
        }
    }

    let mut districts_by_id: HashMap<String, (String, String)> =
        HashMap::with_capacity(district_id_set.len());
    if !district_id_set.is_empty() {
        let district_ids: Vec<String> = district_id_set.into_iter().collect();
        let dist_rows = sqlx::query_as::<_, DistrictNameRow>(
            "SELECT id, name_en, name_bn FROM districts WHERE id = ANY($1)",
        )
        .bind(&district_ids)
        .fetch_all(&mut *conn)
        .await?;
        for row in dist_rows {
            districts_by_id.insert(row.id, (row.name_en, row.name_bn));
        }
    }

    let mut sources_by_event: HashMap<Uuid, Vec<ArticleSource>> =
        HashMap::with_capacity(event_ids.len());
    if !cluster_ids.is_empty() {
        let art_rows = sqlx::query_as::<_, EventArticleSourceRow>(
            r#"
            SELECT
                na.cluster_id,
                o.id AS outlet_id,
                o.name_en AS outlet_name_en,
                o.name_bn AS outlet_name_bn,
                o.scope AS outlet_scope,
                na.language,
                na.is_wire_duplicate,
                na.title,
                na.url,
                na.published_time
            FROM news_articles na
            JOIN outlets o ON na.outlet_id = o.id
            WHERE na.cluster_id = ANY($1)
              AND na.is_wire_duplicate = FALSE
            ORDER BY na.published_time ASC, na.id ASC
            "#,
        )
        .bind(&cluster_ids)
        .fetch_all(&mut *conn)
        .await?;

        for row in art_rows {
            let Some(&eid) = cluster_to_event.get(&row.cluster_id) else {
                continue;
            };
            sources_by_event
                .entry(eid)
                .or_default()
                .push(ArticleSource {
                    outlet_id: row.outlet_id,
                    outlet_name_en: row.outlet_name_en,
                    outlet_name_bn: row.outlet_name_bn,
                    outlet_scope: row
                        .outlet_scope
                        .parse::<OutletScope>()
                        .unwrap_or(OutletScope::National),
                    language: row
                        .language
                        .parse::<LanguageCode>()
                        .unwrap_or(LanguageCode::En),
                    is_wire_duplicate: row.is_wire_duplicate,
                    title: row.title,
                    url: row.url,
                    published_time: to_bst_iso(row.published_time),
                });
        }
    }

    let offset = bst();
    let mut summaries = Vec::with_capacity(events.len());
    for ev in events {
        let ev_clusters = clusters_by_event.get(&ev.id).map(Vec::as_slice).unwrap_or(&[]);
        let earliest_time = ev_clusters
            .iter()
            .map(|cl| cl.event_time)
            .min()
            .unwrap_or(ev.started_at);
        let started_bst_date = earliest_time.with_timezone(&offset).date_naive();

        let selected_indices = select_recent_step_indices(ev_clusters.len(), ev_clusters);
        let mut recent_steps = Vec::with_capacity(selected_indices.len());
        for idx in selected_indices {
            let cl = &ev_clusters[idx];
            let cl_bst_date = cl.event_time.with_timezone(&offset).date_naive();
            let day_number = ((cl_bst_date - started_bst_date).num_days() + 1).max(1) as i32;
            let dist_pair = cl
                .district_id
                .as_deref()
                .and_then(|did| districts_by_id.get(did));
            let original_sources_count =
                safe_coverage_breakdown(&cl.coverage_breakdown).unique_original_count;
            recent_steps.push(DevelopingEventStepPreview {
                cluster_id: cl.id.to_string(),
                step_no: (idx + 1) as i32,
                day_number,
                bst_date: cl_bst_date.format("%Y-%m-%d").to_string(),
                headline_en: cl.headline_en.clone(),
                headline_bn: cl.headline_bn.clone(),
                location_precision: cl
                    .location_precision
                    .parse::<LocationPrecision>()
                    .unwrap_or(LocationPrecision::National),
                district_name_en: dist_pair.map(|(en, _)| en.clone()),
                district_name_bn: dist_pair.map(|(_, bn)| bn.clone()),
                original_sources_count,
                corroboration_index: cl.corroboration_index.to_f64().unwrap_or(0.0),
            });
        }

        let primary_dist = ev
            .primary_district_id
            .as_deref()
            .and_then(|did| districts_by_id.get(did));
        let candidate_sources = sources_by_event
            .get(&ev.id)
            .map(Vec::as_slice)
            .unwrap_or(&[]);

        summaries.push(DevelopingEventSummary {
            id: ev.id.to_string(),
            status: ev
                .status
                .parse::<DevelopingEventStatus>()
                .unwrap_or(DevelopingEventStatus::Developing),
            sensitivity_tier: ev
                .sensitivity_tier
                .parse::<DevelopingEventTier>()
                .unwrap_or(DevelopingEventTier::Trending),
            is_pinned_spotlight: ev.is_pinned_spotlight,
            primary_category: ev
                .primary_category
                .parse::<NewsCategory>()
                .unwrap_or(NewsCategory::Other),
            alert_category: ev
                .alert_category
                .as_deref()
                .and_then(|s| s.parse::<AlertCategory>().ok()),
            title_en: ev.title_en.clone(),
            title_bn: ev.title_bn.clone(),
            situation_summary_en: ev.situation_summary_en.clone(),
            situation_summary_bn: ev.situation_summary_bn.clone(),
            primary_district_id: ev.primary_district_id.clone(),
            primary_district_name_en: primary_dist.map(|(en, _)| en.clone()),
            primary_district_name_bn: primary_dist.map(|(_, bn)| bn.clone()),
            affected_district_ids: ev.affected_district_ids.clone(),
            cluster_count: ev.cluster_count,
            distinct_bst_days: ev.distinct_bst_days,
            unique_original_sources_count: ev.unique_original_sources_count,
            coverage_breakdown: safe_coverage_breakdown(&ev.coverage_breakdown),
            max_corroboration_index: ev.max_corroboration_index.to_f64().unwrap_or(0.0),
            spotlight_score: ev.spotlight_score.to_f64().unwrap_or(0.0),
            started_at: to_bst_iso(ev.started_at),
            started_at_epoch: to_epoch(ev.started_at),
            last_development_at: to_bst_iso(ev.last_development_at),
            last_development_at_epoch: to_epoch(ev.last_development_at),
            recent_steps,
            sources: pick_summary_sources(ev, candidate_sources, DEFAULT_MAX_SUMMARY_SOURCES),
            portal_url: build_event_portal_url(news_portal_base_url, ev.id),
        });
    }

    Ok(summaries)
}

/// List primary spotlight event, concurrent active events, and optional recent history
/// (`GET /api/v1/news/events`).
async fn list_developing_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    AppQuery(query): AppQuery<ListEventsQuery>,
) -> Result<Response, ApiError> {
    let include_recent =
        parse_bool_query_param(query.include_recent.as_deref(), false, "include_recent")?;
    let limit = parse_events_limit(query.limit.as_deref())?;
    if !(MIN_EVENTS_LIMIT..=MAX_EVENTS_LIMIT).contains(&limit) {
        let (err_type, msg, ctx) = if limit < MIN_EVENTS_LIMIT {
            (
                "greater_than_equal",
                format!("Input should be greater than or equal to {MIN_EVENTS_LIMIT}"),
                serde_json::json!({ "ge": MIN_EVENTS_LIMIT }),
            )
        } else {
            (
                "less_than_equal",
                format!("Input should be less than or equal to {MAX_EVENTS_LIMIT}"),
                serde_json::json!({ "le": MAX_EVENTS_LIMIT }),
            )
        };
        return Err(ApiError::invalid_parameter("Request parameter validation failed.")
            .with_details(serde_json::json!({
                "errors": [{
                    "type": err_type,
                    "loc": ["query", "limit"],
                    "msg": msg,
                    "input": limit.to_string(),
                    "ctx": ctx,
                }]
            })));
    }

    let tier = match query.tier.as_deref() {
        None => None,
        Some(raw) => Some(DevelopingEventTier::from_str(raw).map_err(|_| {
            ApiError::invalid_parameter("Request parameter validation failed.").with_details(
                serde_json::json!({
                    "errors": [{
                        "type": "literal_error",
                        "loc": ["query", "tier"],
                        "msg": "Input should be 'crisis' or 'trending'",
                        "input": raw,
                        "ctx": { "expected": "'crisis' or 'trending'" },
                    }]
                }),
            )
        })?),
    };
    let tier_str = tier.map(DevelopingEventTier::as_str);

    let cache_key = format!(
        "list:{}:{}:{}",
        include_recent,
        limit,
        tier_str.unwrap_or("none")
    );
    if let Some(cached) = state.caches.developing_events.get(&cache_key).await {
        return Ok(etag_response_from_bytes(
            cached.body,
            &headers,
            Some(&cached.etag),
            StatusCode::OK,
            EVENTS_CACHE_CONTROL,
        ));
    }

    let (active_events, recent_events) =
        list_active_developing_events(&state.pool, include_recent, limit, tier_str)
            .await?;
    let active_count = active_events.len();
    let mut combined_events = Vec::with_capacity(active_count + recent_events.len());
    combined_events.extend(active_events);
    combined_events.extend(recent_events);

    let mut conn = state.pool.acquire().await?;
    let mut all_summaries = build_developing_event_summaries(
        &mut conn,
        &state.settings.news_portal_base_url,
        &combined_events,
    )
    .await?;
    drop(conn);

    let recent_summaries = all_summaries.split_off(active_count);
    let mut active_iter = all_summaries.into_iter();
    let spotlight_event = active_iter.next();
    let other_active_events: Vec<DevelopingEventSummary> = active_iter.collect();

    let payload = DevelopingEventListResponse {
        timezone: DEFAULT_TIMEZONE.to_string(),
        generated_at: now_bst_iso(),
        spotlight_event,
        other_active_events,
        recent_events: recent_summaries,
    };

    let body_vec = serde_json::to_vec(&payload).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize developing events list response");
        ApiError::internal("An internal server error occurred.")
    })?;
    let etag = compute_etag(&body_vec);
    let body = Bytes::from(body_vec);

    state
        .caches
        .developing_events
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
        &headers,
        Some(&etag),
        StatusCode::OK,
        EVENTS_CACHE_CONTROL,
    ))
}

/// Return full `DevelopingEventDetail` with chronologically ordered member clusters
/// (`GET /api/v1/news/events/{event_id}`).
async fn get_developing_event_detail(
    State(state): State<AppState>,
    AppPath(event_id): AppPath<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let eid = parse_uuid(&event_id)?;
    let cache_key = format!("detail:{eid}");
    if let Some(cached) = state.caches.developing_events.get(&cache_key).await {
        return Ok(etag_response_from_bytes(
            cached.body,
            &headers,
            Some(&cached.etag),
            StatusCode::OK,
            EVENTS_CACHE_CONTROL,
        ));
    }

    let (event, cluster_rows) = get_developing_event_with_clusters(&state.pool, eid)
        .await?
        .ok_or_else(|| {
            ApiError::event_not_found("No developing event found for the given ID.")
        })?;

    let mut conn = state.pool.acquire().await?;
    let summaries = build_developing_event_summaries(
        &mut conn,
        &state.settings.news_portal_base_url,
        std::slice::from_ref(&event),
    )
    .await?;
    drop(conn);
    let summary = summaries
        .into_iter()
        .next()
        .expect("single input event yields one summary");

    let pin_details = hydrate_pin_details(
        &state.pool,
        &state.settings.news_portal_base_url,
        &cluster_rows,
    )
    .await?;

    let offset = bst();
    let earliest_time = cluster_rows
        .iter()
        .map(|row| row.event_time)
        .min()
        .unwrap_or(event.started_at);
    let started_bst_date = earliest_time.with_timezone(&offset).date_naive();

    let mut developments = Vec::with_capacity(cluster_rows.len());
    for (idx, (row, pin_detail)) in cluster_rows.iter().zip(pin_details).enumerate() {
        let cl_bst_date = row.event_time.with_timezone(&offset).date_naive();
        let day_number = ((cl_bst_date - started_bst_date).num_days() + 1).max(1) as i32;
        developments.push(DevelopingEventDevelopmentItem {
            step_no: (idx + 1) as i32,
            day_number,
            bst_date: cl_bst_date.format("%Y-%m-%d").to_string(),
            cluster: pin_detail,
        });
    }

    let detail = DevelopingEventDetail {
        summary,
        fact_attributions: strip_fact_attributions(&event.fact_attributions),
        developments,
    };

    let body_vec = serde_json::to_vec(&detail).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize developing event detail response");
        ApiError::internal("An internal server error occurred.")
    })?;
    let etag = compute_etag(&body_vec);
    let body = Bytes::from(body_vec);

    state
        .caches
        .developing_events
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
        &headers,
        Some(&etag),
        StatusCode::OK,
        EVENTS_CACHE_CONTROL,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_cluster(idx: u128, corr: &str) -> EventClusterRow {
        EventClusterRow {
            id: Uuid::from_u128(idx),
            developing_event_id: Some(Uuid::from_u128(99)),
            district_id: Some("BD1326".to_string()),
            event_time: Utc::now(),
            headline_en: format!("Step {idx}"),
            headline_bn: format!("ধাপ {idx}"),
            location_precision: "District-wide".to_string(),
            coverage_breakdown: json!({ "unique_original_count": 2 }),
            corroboration_index: Decimal::from_str(corr).unwrap(),
        }
    }

    fn sample_event(summary_en: &str, summary_bn: &str, fa: Value) -> DevelopingEventRow {
        let now = Utc::now();
        DevelopingEventRow {
            id: Uuid::from_u128(1),
            status: "developing".to_string(),
            sensitivity_tier: "crisis".to_string(),
            primary_category: "weather_disaster".to_string(),
            alert_category: None,
            title_en: "Cyclone".to_string(),
            title_bn: "ঘূর্ণিঝড়".to_string(),
            situation_summary_en: summary_en.to_string(),
            situation_summary_bn: summary_bn.to_string(),
            fact_attributions: fa,
            primary_district_id: Some("BD1326".to_string()),
            affected_district_ids: vec!["BD1326".to_string()],
            root_cluster_id: None,
            latest_cluster_id: None,
            cluster_count: 1,
            distinct_bst_days: 1,
            unique_original_sources_count: 2,
            coverage_breakdown: json!({}),
            max_corroboration_index: Decimal::ZERO,
            spotlight_score: Decimal::ZERO,
            started_at: now,
            last_development_at: now,
            entity_anchors: vec![],
            is_pinned_spotlight: false,
            pinned_at: None,
            is_force_retired: false,
            is_approved: true,
            approved_at: None,
            is_manual_title: false,
            is_manual_summary: false,
            current_revision_no: 1,
            created_at: now,
            updated_at: now,
        }
    }

    fn sample_source(outlet_id: &str, name_en: &str, name_bn: &str, title: &str) -> ArticleSource {
        ArticleSource {
            outlet_id: outlet_id.to_string(),
            outlet_name_en: name_en.to_string(),
            outlet_name_bn: name_bn.to_string(),
            outlet_scope: OutletScope::National,
            language: LanguageCode::En,
            is_wire_duplicate: false,
            title: title.to_string(),
            url: format!("https://example.com/{outlet_id}"),
            published_time: "2026-12-20T10:00:00+06:00".to_string(),
        }
    }

    #[test]
    fn select_recent_step_indices_picks_root_best_middle_and_latest() {
        assert_eq!(select_recent_step_indices(0, &[]), Vec::<usize>::new());

        let two = vec![sample_cluster(1, "10.0"), sample_cluster(2, "20.0")];
        assert_eq!(select_recent_step_indices(2, &two), vec![0, 1]);

        let three = vec![
            sample_cluster(1, "90.0"),
            sample_cluster(2, "20.0"),
            sample_cluster(3, "30.0"),
        ];
        assert_eq!(select_recent_step_indices(3, &three), vec![0, 1, 2]);

        // Tie on corroboration_index in middle range picks the later index.
        let five = vec![
            sample_cluster(1, "99.0"),
            sample_cluster(2, "50.0"),
            sample_cluster(3, "75.5"),
            sample_cluster(4, "75.5"),
            sample_cluster(5, "10.0"),
        ];
        assert_eq!(select_recent_step_indices(5, &five), vec![0, 3, 4]);
    }

    #[test]
    fn partition_cited_sources_matches_attributions_brackets_and_deduplicates() {
        let ev = sample_event(
            "Officials warned [Daily Star] about rising water.",
            "[প্রথম আলো] জানিয়েছে পরিস্থিতি স্থিতিশীল নয়।",
            json!([
                { "claim_en": "Evacuation began", "claim_bn": "সরিয়ে নেওয়া শুরু", "outlet_ids": ["BBC_BN"] }
            ]),
        );

        let sources = vec![
            sample_source("unmentioned", "Other News", "অন্য খবর", "First"),
            sample_source("daily_star", "Daily Star", "ডেইলি স্টার", "DS 1"),
            sample_source("daily_star", "Daily Star", "ডেইলি স্টার", "DS 2"),
            sample_source("prothom_alo", "Prothom Alo", "প্রথম আলো", "PA 1"),
            sample_source("bbc_bn", "BBC Bangla", "বিবিসি বাংলা", "BBC 1"),
        ];

        let (cited_all, uncited_all) = partition_cited_sources(&ev, &sources, false);
        assert_eq!(cited_all.len(), 4);
        assert_eq!(uncited_all.len(), 1);
        assert_eq!(uncited_all[0].outlet_id, "unmentioned");

        let (cited_dedup, uncited_dedup) = partition_cited_sources(&ev, &sources, true);
        let cited_ids: Vec<&str> = cited_dedup.iter().map(|s| s.outlet_id.as_str()).collect();
        assert_eq!(cited_ids, vec!["daily_star", "prothom_alo", "bbc_bn"]);
        assert_eq!(uncited_dedup.len(), 1);

        // Also matches bracketed [outlet_id] case-insensitively.
        let ev_id_bracket = sample_event("Confirmed by [PROTHOM_ALO].", "", json!([]));
        let (cited_id, uncited_id) = partition_cited_sources(&ev_id_bracket, &sources, true);
        assert_eq!(cited_id.len(), 1);
        assert_eq!(cited_id[0].outlet_id, "prothom_alo");
        assert_eq!(uncited_id.len(), 3);
    }
}

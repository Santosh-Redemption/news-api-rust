use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::Value;
use sqlx::{Executor, FromRow, PgPool, Postgres, QueryBuilder};
use uuid::Uuid;

use crate::models::map_contract::{
    ArticleSource, CoverageBreakdown, EventTimeConfidence, FactAttribution, LanguageCode,
    LocationPrecision, NewsCategory, NewsPinDetail, OutletScope, PIN_TYPE_NEWS,
};
use crate::time::{to_bst_iso, to_epoch};

/// Base SELECT for hydrating `ClusterDetailRow` from `news_clusters` joined with ADM2/ADM3 names.
/// Contains no `WHERE` or `ORDER BY` clause so callers can append predicates directly.
pub const CLUSTER_DETAIL_SELECT_SQL: &str = r#"
SELECT
    nc.id,
    nc.parent_cluster_id,
    nc.developing_event_id,
    nc.district_id,
    nc.upazila_id,
    nc.locality_name_en,
    nc.locality_name_bn,
    nc.location_precision,
    nc.resolved_landmark,
    nc.category,
    nc.subcategory,
    nc.content_type,
    nc.is_travel_alert,
    nc.event_time,
    nc.event_time_confidence,
    nc.event_time_evidence,
    nc.published_time,
    nc.headline_en,
    nc.headline_bn,
    nc.summary_en,
    nc.summary_bn,
    nc.corroboration_index,
    nc.coverage_breakdown,
    nc.fact_attributions,
    nc.cluster_languages,
    nc.mentioned_district_ids,
    nc.current_revision_no,
    d.name_en AS district_name_en,
    d.name_bn AS district_name_bn,
    u.name_en AS upazila_name_en,
    u.name_bn AS upazila_name_bn,
    ST_X(nc.geom)::double precision AS lon,
    ST_Y(nc.geom)::double precision AS lat
FROM news_clusters nc
LEFT JOIN districts d ON nc.district_id = d.id
LEFT JOIN upazilas u ON nc.upazila_id = u.id
"#;

const ALERT_SELECT_SQL: &str = r#"
SELECT
    a.id,
    a.source_id,
    a.external_id,
    a.alert_category,
    a.severity,
    a.urgency,
    a.certainty,
    a.is_high_priority,
    a.headline_en,
    a.headline_bn,
    a.summary_en,
    a.summary_bn,
    a.instruction_en,
    a.instruction_bn,
    a.source_url,
    a.affected_district_ids,
    a.primary_district_id,
    a.location_precision,
    a.issued_at,
    a.expires_at,
    a.is_active,
    a.updated_at,
    s.name_en AS source_name_en,
    s.name_bn AS source_name_bn,
    s.agency_en,
    s.agency_bn,
    s.domain,
    s.priority_tier,
    ST_X(a.geom)::double precision AS lon,
    ST_Y(a.geom)::double precision AS lat
FROM alerts a
JOIN alert_sources s ON a.source_id = s.id
"#;

const DEVELOPING_EVENT_SELECT_SQL: &str = r#"
SELECT
    id,
    status,
    sensitivity_tier,
    primary_category,
    alert_category,
    title_en,
    title_bn,
    situation_summary_en,
    situation_summary_bn,
    fact_attributions,
    primary_district_id,
    affected_district_ids,
    root_cluster_id,
    latest_cluster_id,
    cluster_count,
    distinct_bst_days,
    unique_original_sources_count,
    coverage_breakdown,
    max_corroboration_index,
    spotlight_score,
    started_at,
    last_development_at,
    entity_anchors,
    is_pinned_spotlight,
    pinned_at,
    is_force_retired,
    is_approved,
    approved_at,
    is_manual_title,
    is_manual_summary,
    current_revision_no,
    created_at,
    updated_at
FROM developing_events
"#;

#[derive(Debug, Clone, FromRow)]
pub struct ClusterDetailRow {
    pub id: Uuid,
    pub parent_cluster_id: Option<Uuid>,
    pub developing_event_id: Option<Uuid>,
    pub district_id: Option<String>,
    pub upazila_id: Option<String>,
    pub locality_name_en: Option<String>,
    pub locality_name_bn: Option<String>,
    pub location_precision: String,
    pub resolved_landmark: Option<String>,
    pub category: String,
    pub subcategory: Option<String>,
    pub content_type: String,
    pub is_travel_alert: bool,
    pub event_time: DateTime<Utc>,
    pub event_time_confidence: String,
    pub event_time_evidence: Option<String>,
    pub published_time: DateTime<Utc>,
    pub headline_en: String,
    pub headline_bn: String,
    pub summary_en: String,
    pub summary_bn: String,
    pub corroboration_index: Decimal,
    pub coverage_breakdown: Value,
    pub fact_attributions: Value,
    pub cluster_languages: Vec<String>,
    pub mentioned_district_ids: Vec<String>,
    pub current_revision_no: i32,
    pub district_name_en: Option<String>,
    pub district_name_bn: Option<String>,
    pub upazila_name_en: Option<String>,
    pub upazila_name_bn: Option<String>,
    pub lon: Option<f64>,
    pub lat: Option<f64>,
}

#[derive(Debug, Clone, FromRow)]
pub struct AlertRow {
    pub id: Uuid,
    pub source_id: String,
    pub external_id: String,
    pub alert_category: String,
    pub severity: String,
    pub urgency: String,
    pub certainty: String,
    pub is_high_priority: bool,
    pub headline_en: String,
    pub headline_bn: String,
    pub summary_en: String,
    pub summary_bn: String,
    pub instruction_en: Option<String>,
    pub instruction_bn: Option<String>,
    pub source_url: Option<String>,
    pub affected_district_ids: Vec<String>,
    pub primary_district_id: Option<String>,
    pub location_precision: String,
    pub issued_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub is_active: bool,
    pub updated_at: DateTime<Utc>,
    pub source_name_en: String,
    pub source_name_bn: String,
    pub agency_en: String,
    pub agency_bn: String,
    pub domain: String,
    pub priority_tier: i16,
    pub lon: Option<f64>,
    pub lat: Option<f64>,
}

#[derive(Debug, Clone, FromRow)]
pub struct DevelopingEventRow {
    pub id: Uuid,
    pub status: String,
    pub sensitivity_tier: String,
    pub primary_category: String,
    pub alert_category: Option<String>,
    pub title_en: String,
    pub title_bn: String,
    pub situation_summary_en: String,
    pub situation_summary_bn: String,
    pub fact_attributions: Value,
    pub primary_district_id: Option<String>,
    pub affected_district_ids: Vec<String>,
    pub root_cluster_id: Option<Uuid>,
    pub latest_cluster_id: Option<Uuid>,
    pub cluster_count: i32,
    pub distinct_bst_days: i32,
    pub unique_original_sources_count: i32,
    pub coverage_breakdown: Value,
    pub max_corroboration_index: Decimal,
    pub spotlight_score: Decimal,
    pub started_at: DateTime<Utc>,
    pub last_development_at: DateTime<Utc>,
    pub entity_anchors: Vec<String>,
    pub is_pinned_spotlight: bool,
    pub pinned_at: Option<DateTime<Utc>>,
    pub is_force_retired: bool,
    pub is_approved: bool,
    pub approved_at: Option<DateTime<Utc>>,
    pub is_manual_title: bool,
    pub is_manual_summary: bool,
    pub current_revision_no: i32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct ClusterRevisionRow {
    pub revision_no: i32,
    pub created_at: DateTime<Utc>,
    pub trigger_article_ids: Vec<Uuid>,
    pub what_changed_en: String,
    pub what_changed_bn: String,
    pub headline_en: String,
    pub headline_bn: String,
    pub summary_en: String,
    pub summary_bn: String,
    pub corroboration_index: Decimal,
    pub coverage_breakdown: Value,
    pub fact_attributions: Value,
}

#[derive(Debug, Clone, FromRow)]
pub struct OutboxRow {
    pub seq: i64,
    pub event_type: String,
    pub district_id: Option<String>,
    pub affected_dates: Vec<String>,
    pub payload: Value,
}

#[derive(Debug, FromRow)]
struct ArticleSourceRow {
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

#[derive(Debug, FromRow)]
struct EventTitleRow {
    id: Uuid,
    title_en: String,
    title_bn: String,
}

/// Build canonical Standalone News Portal URL for a cluster (`{base}/cluster/{cluster_id}`).
pub fn build_portal_url(news_portal_base_url: &str, cluster_id: Uuid) -> String {
    let base = news_portal_base_url.trim_end_matches('/');
    format!("{base}/cluster/{cluster_id}")
}

/// Build canonical Standalone News Portal URL for a developing event (`{base}/events/{event_id}`).
pub fn build_event_portal_url(news_portal_base_url: &str, event_id: Uuid) -> String {
    let base = news_portal_base_url.trim_end_matches('/');
    format!("{base}/events/{event_id}")
}

/// Parse stored `coverage_breakdown` JSONB safely, defaulting missing/invalid fields to `0`.
pub fn safe_coverage_breakdown(raw: &Value) -> CoverageBreakdown {
    if let Ok(parsed) = serde_json::from_value::<CoverageBreakdown>(raw.clone()) {
        return parsed;
    }
    let get_i32 = |key: &str| {
        raw.get(key)
            .and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)))
            .unwrap_or(0) as i32
    };
    CoverageBreakdown {
        international_count: get_i32("international_count"),
        national_count: get_i32("national_count"),
        local_count: get_i32("local_count"),
        unique_original_count: get_i32("unique_original_count"),
        syndicated_duplicate_count: get_i32("syndicated_duplicate_count"),
    }
}

/// Strip internal `evidence` arrays from stored `fact_attributions` JSONB.
pub fn strip_fact_attributions(raw: &Value) -> Vec<FactAttribution> {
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
        out.push(FactAttribution {
            claim_en: claim_en.to_owned(),
            claim_bn: claim_bn.to_owned(),
            outlet_ids,
        });
    }
    out
}

/// Fetch a single cluster detail row by UUID, optionally restricted to `content_type = 'news'`.
pub async fn fetch_cluster_detail_by_id(
    pool: &PgPool,
    cid: Uuid,
    news_only: bool,
) -> Result<Option<ClusterDetailRow>, sqlx::Error> {
    let sql = if news_only {
        format!("{CLUSTER_DETAIL_SELECT_SQL} WHERE nc.id = $1 AND nc.content_type = 'news'")
    } else {
        format!("{CLUSTER_DETAIL_SELECT_SQL} WHERE nc.id = $1")
    };
    sqlx::query_as::<_, ClusterDetailRow>(sqlx::AssertSqlSafe(sql))
        .bind(cid)
        .fetch_optional(pool)
        .await
}

/// Batch-fetch cluster detail rows for the given UUIDs.
pub async fn fetch_cluster_details_by_ids(
    pool: &PgPool,
    ids: &[Uuid],
) -> Result<Vec<ClusterDetailRow>, sqlx::Error> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let sql = format!("{CLUSTER_DETAIL_SELECT_SQL} WHERE nc.id = ANY($1)");
    sqlx::query_as::<_, ClusterDetailRow>(sqlx::AssertSqlSafe(sql))
        .bind(ids)
        .fetch_all(pool)
        .await
}

/// Follow `cluster_merges` redirects up to `max_hops` safely (cycle-protected).
pub async fn resolve_merged_cluster_id(
    pool: &PgPool,
    cluster_id: Uuid,
    max_hops: usize,
) -> Result<Uuid, sqlx::Error> {
    let mut current = cluster_id;
    let mut visited = HashSet::new();
    visited.insert(current);
    for _ in 0..max_hops {
        let next_id: Option<Uuid> = sqlx::query_scalar(
            "SELECT survivor_cluster_id FROM cluster_merges WHERE absorbed_cluster_id = $1",
        )
        .bind(current)
        .fetch_optional(pool)
        .await?;
        match next_id {
            Some(id) if visited.insert(id) => {
                current = id;
            }
            _ => break,
        }
    }
    Ok(current)
}

/// Batch-hydrate `NewsPinDetail` payloads for an ordered slice of `ClusterDetailRow`.
pub async fn hydrate_pin_details(
    pool: &PgPool,
    news_portal_base_url: &str,
    rows: &[ClusterDetailRow],
) -> Result<Vec<NewsPinDetail>, sqlx::Error> {
    hydrate_pin_details_with_filter(pool, news_portal_base_url, rows, None).await
}

/// Batch-hydrate `NewsPinDetail` payloads, optionally reusing a pre-resolved developing filter.
pub async fn hydrate_pin_details_with_filter(
    pool: &PgPool,
    news_portal_base_url: &str,
    rows: &[ClusterDetailRow],
    developing_filter: Option<&EffectiveDevelopingFilter>,
) -> Result<Vec<NewsPinDetail>, sqlx::Error> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }

    let cluster_ids: Vec<Uuid> = rows.iter().map(|r| r.id).collect();
    let article_rows = sqlx::query_as::<_, ArticleSourceRow>(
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
    .fetch_all(pool)
    .await?;

    let mut sources_by_cluster: HashMap<Uuid, Vec<ArticleSource>> =
        HashMap::with_capacity(cluster_ids.len());
    for row in article_rows {
        sources_by_cluster
            .entry(row.cluster_id)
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

    let mut seen_event_ids = HashSet::new();
    let event_ids: Vec<Uuid> = rows
        .iter()
        .filter_map(|r| r.developing_event_id)
        .filter(|id| seen_event_ids.insert(*id))
        .collect();

    let mut events_by_id: HashMap<Uuid, (String, String)> = HashMap::with_capacity(event_ids.len());
    if !event_ids.is_empty() {
        let owned_filter;
        let filter = match developing_filter {
            Some(f) => f,
            None => {
                owned_filter = resolve_effective_developing_filter(pool).await?.1;
                &owned_filter
            }
        };
        let mut ev_qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT id, title_en, title_bn FROM developing_events WHERE id = ANY(",
        );
        ev_qb.push_bind(event_ids);
        ev_qb.push(") AND is_force_retired = FALSE");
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
        let ev_rows = ev_qb
            .build_query_as::<EventTitleRow>()
            .fetch_all(pool)
            .await?;
        for ev in ev_rows {
            events_by_id.insert(ev.id, (ev.title_en, ev.title_bn));
        }
    }

    let mut details = Vec::with_capacity(rows.len());
    for row in rows {
        let coordinates = match (row.lon, row.lat) {
            (Some(lon), Some(lat)) if row.location_precision != "National" => Some([lon, lat]),
            _ => None,
        };
        let dev_titles = row
            .developing_event_id
            .and_then(|eid| events_by_id.get(&eid));
        let mut detail = NewsPinDetail {
            id: row.id.to_string(),
            pin_type: PIN_TYPE_NEWS.to_string(),
            district_id: row.district_id.clone(),
            district_name_en: row.district_name_en.clone(),
            district_name_bn: row.district_name_bn.clone(),
            upazila_id: row.upazila_id.clone(),
            upazila_name_en: row.upazila_name_en.clone(),
            upazila_name_bn: row.upazila_name_bn.clone(),
            locality_name_en: row.locality_name_en.clone(),
            locality_name_bn: row.locality_name_bn.clone(),
            location_precision: row
                .location_precision
                .parse::<LocationPrecision>()
                .unwrap_or(LocationPrecision::National),
            resolved_landmark: row.resolved_landmark.clone(),
            coordinates,
            category: row
                .category
                .parse::<NewsCategory>()
                .unwrap_or(NewsCategory::Other),
            subcategory: row.subcategory.clone(),
            is_travel_alert: row.is_travel_alert,
            event_time: to_bst_iso(row.event_time),
            event_time_epoch: to_epoch(row.event_time),
            event_time_confidence: row
                .event_time_confidence
                .parse::<EventTimeConfidence>()
                .unwrap_or(EventTimeConfidence::Fallback),
            event_time_evidence: row.event_time_evidence.clone(),
            published_time: to_bst_iso(row.published_time),
            headline_en: row.headline_en.clone(),
            headline_bn: row.headline_bn.clone(),
            summary_en: row.summary_en.clone(),
            summary_bn: row.summary_bn.clone(),
            corroboration_index: row.corroboration_index.to_f64().unwrap_or(0.0),
            coverage_breakdown: safe_coverage_breakdown(&row.coverage_breakdown),
            fact_attributions: strip_fact_attributions(&row.fact_attributions),
            sources: sources_by_cluster
                .get(&row.id)
                .cloned()
                .unwrap_or_default(),
            portal_url: build_portal_url(news_portal_base_url, row.id),
            developing_event_id: if dev_titles.is_some() {
                row.developing_event_id.map(|id| id.to_string())
            } else {
                None
            },
            developing_event_title_en: dev_titles.map(|(en, _)| en.clone()),
            developing_event_title_bn: dev_titles.map(|(_, bn)| bn.clone()),
        };
        detail.normalize_developing_event_fields();
        details.push(detail);
    }

    Ok(details)
}

/// Fetch append-only revisions for a cluster ordered by `revision_no ASC`.
pub async fn list_cluster_revisions(
    pool: &PgPool,
    cluster_id: Uuid,
) -> Result<Vec<ClusterRevisionRow>, sqlx::Error> {
    sqlx::query_as::<_, ClusterRevisionRow>(
        r#"
        SELECT
            revision_no,
            created_at,
            trigger_article_ids,
            what_changed_en,
            what_changed_bn,
            headline_en,
            headline_bn,
            summary_en,
            summary_bn,
            corroboration_index,
            coverage_breakdown,
            fact_attributions
        FROM cluster_revisions
        WHERE cluster_id = $1
        ORDER BY revision_no ASC
        "#,
    )
    .bind(cluster_id)
    .fetch_all(pool)
    .await
}

/// Return active alerts joined with active alert sources and coordinates.
pub async fn list_active_alerts(
    pool: &PgPool,
    high_priority_only: bool,
    district_id: Option<&str>,
    alert_category: Option<&str>,
    severity: Option<&str>,
    exclude_national: bool,
    limit: i64,
) -> Result<Vec<AlertRow>, sqlx::Error> {
    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(ALERT_SELECT_SQL);
    qb.push(" WHERE a.is_active = TRUE AND s.is_active = TRUE");
    if exclude_national {
        qb.push(" AND a.location_precision != 'National' AND a.geom IS NOT NULL");
    }
    if high_priority_only {
        qb.push(" AND a.is_high_priority = TRUE");
    }
    if let Some(did) = district_id
        && !did.is_empty()
    {
        qb.push(" AND (a.primary_district_id = ");
        qb.push_bind(did);
        qb.push(" OR a.affected_district_ids @> ARRAY[");
        qb.push_bind(did);
        qb.push("]::text[])");
    }
    if let Some(cat) = alert_category
        && !cat.is_empty()
    {
        qb.push(" AND a.alert_category = ");
        qb.push_bind(cat);
    }
    if let Some(sev) = severity
        && !sev.is_empty()
    {
        qb.push(" AND a.severity = ");
        qb.push_bind(sev);
    }
    qb.push(" ORDER BY a.is_high_priority DESC, a.issued_at DESC, a.id ASC LIMIT ");
    qb.push_bind(limit);
    qb.build_query_as::<AlertRow>().fetch_all(pool).await
}

/// Fetch a single alert by UUID joined with its `alert_sources` metadata and coordinates.
pub async fn get_alert_by_id(pool: &PgPool, alert_id: Uuid) -> Result<Option<AlertRow>, sqlx::Error> {
    let sql = format!("{ALERT_SELECT_SQL} WHERE a.id = $1");
    sqlx::query_as::<_, AlertRow>(sqlx::AssertSqlSafe(sql))
        .bind(alert_id)
        .fetch_optional(pool)
        .await
}

/// Singleton row from `developing_event_policy` controlling public visibility rules.
#[derive(Debug, Clone, FromRow)]
pub struct DevelopingEventPolicyRow {
    pub mode: String,
    pub allow_crisis: bool,
    pub allow_trending: bool,
    pub min_corroboration: Decimal,
    pub min_sources: i32,
    pub max_auto_live: i32,
    pub updated_at: DateTime<Utc>,
}

impl Default for DevelopingEventPolicyRow {
    fn default() -> Self {
        Self {
            mode: "manual".to_owned(),
            allow_crisis: true,
            allow_trending: false,
            min_corroboration: Decimal::new(7500, 2),
            min_sources: 4,
            max_auto_live: 5,
            updated_at: Utc::now(),
        }
    }
}

/// Resolved visibility filter derived from `developing_event_policy` (id = 1).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub enum EffectiveDevelopingFilter {
    #[default]
    Manual,
    Open,
    Autopilot(Vec<Uuid>),
}

/// Fetch singleton `developing_event_policy` row (id = 1), defaulting to `manual` if missing.
pub async fn get_developing_event_policy<'e, E>(
    executor: E,
) -> Result<DevelopingEventPolicyRow, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query_as::<_, DevelopingEventPolicyRow>(
        r#"
        SELECT mode, allow_crisis, allow_trending, min_corroboration,
               min_sources, max_auto_live, updated_at
        FROM developing_event_policy
        WHERE id = 1
        "#,
    )
    .fetch_optional(executor)
    .await?;
    Ok(row.unwrap_or_default())
}

/// Return top-N unapproved active event IDs auto-published under `autopilot`.
pub async fn list_auto_live_event_ids<'e, E>(
    executor: E,
    policy: &DevelopingEventPolicyRow,
) -> Result<Vec<Uuid>, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    if policy.mode != "autopilot" {
        return Ok(Vec::new());
    }
    let mut allowed_tiers: Vec<&'static str> = Vec::with_capacity(2);
    if policy.allow_crisis {
        allowed_tiers.push("crisis");
    }
    if policy.allow_trending {
        allowed_tiers.push("trending");
    }
    if allowed_tiers.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query_scalar::<_, Uuid>(
        r#"
        SELECT id
        FROM developing_events
        WHERE is_approved = FALSE
          AND is_force_retired = FALSE
          AND status IN ('developing', 'monitoring')
          AND sensitivity_tier = ANY($1)
          AND max_corroboration_index >= $2
          AND unique_original_sources_count >= $3
        ORDER BY spotlight_score DESC, last_development_at DESC, id ASC
        LIMIT $4
        "#,
    )
    .bind(&allowed_tiers)
    .bind(policy.min_corroboration)
    .bind(policy.min_sources)
    .bind(i64::from(policy.max_auto_live))
    .fetch_all(executor)
    .await
}

/// Resolve the active `EffectiveDevelopingFilter` from the singleton DB policy row.
pub async fn resolve_effective_developing_filter(
    pool: &PgPool,
) -> Result<(DevelopingEventPolicyRow, EffectiveDevelopingFilter), sqlx::Error> {
    let policy = get_developing_event_policy(pool).await?;
    let filter = match policy.mode.as_str() {
        "open" => EffectiveDevelopingFilter::Open,
        "autopilot" => {
            let ids = list_auto_live_event_ids(pool, &policy).await?;
            EffectiveDevelopingFilter::Autopilot(ids)
        }
        _ => EffectiveDevelopingFilter::Manual,
    };
    Ok((policy, filter))
}

/// Resolve `EffectiveDevelopingFilter` using an existing connection or transaction.
pub async fn resolve_effective_developing_filter_on(
    conn: &mut sqlx::PgConnection,
) -> Result<(DevelopingEventPolicyRow, EffectiveDevelopingFilter), sqlx::Error> {
    let policy = get_developing_event_policy(&mut *conn).await?;
    let filter = match policy.mode.as_str() {
        "open" => EffectiveDevelopingFilter::Open,
        "autopilot" => {
            let ids = list_auto_live_event_ids(&mut *conn, &policy).await?;
            EffectiveDevelopingFilter::Autopilot(ids)
        }
        _ => EffectiveDevelopingFilter::Manual,
    };
    Ok((policy, filter))
}

/// Fetch active non-force-retired event IDs publicly visible under `policy`, ordered by spotlight rank.
pub async fn list_effective_live_event_ids_on(
    conn: &mut sqlx::PgConnection,
    policy: &DevelopingEventPolicyRow,
) -> Result<Vec<Uuid>, sqlx::Error> {
    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT id FROM developing_events \
         WHERE is_force_retired = FALSE AND status IN ('developing', 'monitoring')",
    );
    match policy.mode.as_str() {
        "open" => {}
        "autopilot" => {
            let auto_ids = list_auto_live_event_ids(&mut *conn, policy).await?;
            if auto_ids.is_empty() {
                qb.push(" AND is_approved = TRUE");
            } else {
                qb.push(" AND (is_approved = TRUE OR id = ANY(");
                qb.push_bind(auto_ids);
                qb.push("))");
            }
        }
        _ => {
            qb.push(" AND is_approved = TRUE");
        }
    }
    qb.push(
        " ORDER BY is_pinned_spotlight DESC, pinned_at DESC NULLS LAST, \
         spotlight_score DESC, last_development_at DESC, id ASC",
    );
    qb.build_query_scalar::<Uuid>().fetch_all(&mut *conn).await
}

/// Return active (`developing`/`monitoring`) developing events and optional recent (14-day) retired events.
pub async fn list_active_developing_events(
    pool: &PgPool,
    include_recent: bool,
    limit: i64,
    tier: Option<&str>,
) -> Result<(Vec<DevelopingEventRow>, Vec<DevelopingEventRow>), sqlx::Error> {
    let (_policy, filter) = resolve_effective_developing_filter(pool).await?;

    let mut active_qb: QueryBuilder<Postgres> = QueryBuilder::new(DEVELOPING_EVENT_SELECT_SQL);
    active_qb.push(" WHERE status IN ('developing', 'monitoring') AND is_force_retired = FALSE");
    match &filter {
        EffectiveDevelopingFilter::Manual => {
            active_qb.push(" AND is_approved = TRUE");
        }
        EffectiveDevelopingFilter::Open => {}
        EffectiveDevelopingFilter::Autopilot(auto_ids) => {
            if auto_ids.is_empty() {
                active_qb.push(" AND is_approved = TRUE");
            } else {
                active_qb.push(" AND (is_approved = TRUE OR id = ANY(");
                active_qb.push_bind(auto_ids.clone());
                active_qb.push("))");
            }
        }
    }
    if let Some(t) = tier {
        active_qb.push(" AND sensitivity_tier = ");
        active_qb.push_bind(t);
    }
    active_qb.push(
        " ORDER BY is_pinned_spotlight DESC, pinned_at DESC NULLS LAST, \
         spotlight_score DESC, last_development_at DESC, id ASC LIMIT ",
    );
    active_qb.push_bind(limit);
    let active_events = active_qb
        .build_query_as::<DevelopingEventRow>()
        .fetch_all(pool)
        .await?;

    if !include_recent {
        return Ok((active_events, Vec::new()));
    }

    let cutoff = Utc::now() - Duration::days(14);
    let mut recent_qb: QueryBuilder<Postgres> = QueryBuilder::new(DEVELOPING_EVENT_SELECT_SQL);
    recent_qb.push(
        " WHERE status IN ('resolved', 'archived') \
         AND is_force_retired = FALSE \
         AND last_development_at >= ",
    );
    recent_qb.push_bind(cutoff);
    if !matches!(filter, EffectiveDevelopingFilter::Open) {
        recent_qb.push(" AND is_approved = TRUE");
    }
    if let Some(t) = tier {
        recent_qb.push(" AND sensitivity_tier = ");
        recent_qb.push_bind(t);
    }
    recent_qb.push(
        " ORDER BY last_development_at DESC, spotlight_score DESC, id ASC LIMIT ",
    );
    recent_qb.push_bind(limit);
    let recent_events = recent_qb
        .build_query_as::<DevelopingEventRow>()
        .fetch_all(pool)
        .await?;

    Ok((active_events, recent_events))
}

/// Fetch a `DevelopingEventRow` and its chronologically ordered member `ClusterDetailRow`s.
pub async fn get_developing_event_with_clusters(
    pool: &PgPool,
    event_id: Uuid,
) -> Result<Option<(DevelopingEventRow, Vec<ClusterDetailRow>)>, sqlx::Error> {
    let (_policy, filter) = resolve_effective_developing_filter(pool).await?;
    let mut ev_qb: QueryBuilder<Postgres> = QueryBuilder::new(DEVELOPING_EVENT_SELECT_SQL);
    ev_qb.push(" WHERE id = ");
    ev_qb.push_bind(event_id);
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
                ev_qb.push(" AND (is_approved = TRUE OR (status IN ('developing', 'monitoring') AND id = ANY(");
                ev_qb.push_bind(auto_ids);
                ev_qb.push(")))");
            }
        }
    }
    let Some(event) = ev_qb
        .build_query_as::<DevelopingEventRow>()
        .fetch_optional(pool)
        .await?
    else {
        return Ok(None);
    };

    let clusters_sql = format!(
        "{CLUSTER_DETAIL_SELECT_SQL} WHERE nc.developing_event_id = $1 \
         ORDER BY nc.event_time ASC, nc.created_at ASC, nc.id ASC"
    );
    let clusters = sqlx::query_as::<_, ClusterDetailRow>(sqlx::AssertSqlSafe(clusters_sql))
        .bind(event_id)
        .fetch_all(pool)
        .await?;

    Ok(Some((event, clusters)))
}

/// Insert an event into `realtime_outbox` (Postgres trigger emits `pg_notify('news_events', seq)`).
pub async fn insert_outbox_event<'e, E>(
    executor: E,
    event_type: &str,
    district_id: Option<&str>,
    affected_dates: &[String],
    payload: &Value,
) -> Result<i64, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    sqlx::query_scalar::<_, i64>(
        r#"
        INSERT INTO realtime_outbox (event_type, district_id, affected_dates, payload)
        VALUES ($1, $2, $3, $4)
        RETURNING seq
        "#,
    )
    .bind(event_type)
    .bind(district_id)
    .bind(affected_dates)
    .bind(payload)
    .fetch_one(executor)
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn builds_portal_urls_without_double_slash() {
        let cid = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        assert_eq!(
            build_portal_url("https://news.example.com/", cid),
            "https://news.example.com/cluster/550e8400-e29b-41d4-a716-446655440000"
        );
        assert_eq!(
            build_event_portal_url("https://news.example.com///", cid),
            "https://news.example.com/events/550e8400-e29b-41d4-a716-446655440000"
        );
    }

    #[test]
    fn safe_coverage_breakdown_handles_empty_and_partial_objects() {
        assert_eq!(safe_coverage_breakdown(&json!({})), CoverageBreakdown::default());
        assert_eq!(
            safe_coverage_breakdown(&json!({
                "international_count": 1,
                "national_count": 3,
                "local_count": 2,
                "unique_original_count": 6,
                "syndicated_duplicate_count": 4
            })),
            CoverageBreakdown {
                international_count: 1,
                national_count: 3,
                local_count: 2,
                unique_original_count: 6,
                syndicated_duplicate_count: 4,
            }
        );
        assert_eq!(
            safe_coverage_breakdown(&json!({ "national_count": 2 })),
            CoverageBreakdown {
                national_count: 2,
                ..CoverageBreakdown::default()
            }
        );
    }

    #[test]
    fn strip_fact_attributions_drops_evidence_and_handles_missing_outlet_ids() {
        let raw = json!([
            {
                "claim_en": "Road closed",
                "claim_bn": "সড়ক বন্ধ",
                "outlet_ids": ["prothom_alo", "daily_star"],
                "evidence": [{"quote": "internal"}]
            },
            {
                "claim_en": "No outlets key",
                "claim_bn": "আউটলেট নেই"
            },
            {
                "bad": "entry"
            }
        ]);
        let stripped = strip_fact_attributions(&raw);
        assert_eq!(
            stripped,
            vec![
                FactAttribution {
                    claim_en: "Road closed".to_string(),
                    claim_bn: "সড়ক বন্ধ".to_string(),
                    outlet_ids: vec!["prothom_alo".to_string(), "daily_star".to_string()],
                },
                FactAttribution {
                    claim_en: "No outlets key".to_string(),
                    claim_bn: "আউটলেট নেই".to_string(),
                    outlet_ids: vec![],
                },
            ]
        );
        assert!(strip_fact_attributions(&json!({})).is_empty());
    }
}

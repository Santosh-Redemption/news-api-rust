use std::collections::{HashMap, HashSet};
use std::str::FromStr;

use axum::Router;
use axum::body::Body;
use axum::extract::{FromRequestParts, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{patch, post};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgConnection};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use crate::AppState;
use crate::config::Settings;
use crate::db::repo::{DevelopingEventRow, insert_outbox_event, strip_fact_attributions};
use crate::error::{ApiError, AppBytes, AppPath};
use crate::models::DoubleOption;
use crate::models::map_contract::{DevelopingEventStatus, DevelopingEventTier};
use crate::routes::events::build_developing_event_summaries;
use crate::time::{bst, compute_affected_dates, parse_uuid};

const RETURNING_EVENT_COLUMNS: &str = r#"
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
    is_manual_title,
    is_manual_summary,
    current_revision_no,
    created_at,
    updated_at
"#;

/// Request body for `POST /api/v1/admin/news/events`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateDevelopingEventRequest {
    pub cluster_ids: Vec<Uuid>,
    pub sensitivity_tier: DevelopingEventTier,
    #[serde(default)]
    pub is_pinned_spotlight: bool,
    pub title_en: Option<String>,
    pub title_bn: Option<String>,
    pub situation_summary_en: Option<String>,
    pub situation_summary_bn: Option<String>,
}

/// Partial operator override body for `PATCH /api/v1/admin/news/events/{event_id}`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PatchDevelopingEventRequest {
    pub is_pinned_spotlight: Option<bool>,
    pub status: Option<DevelopingEventStatus>,
    pub is_force_retired: Option<bool>,
    pub sensitivity_tier: Option<DevelopingEventTier>,
    #[serde(default, deserialize_with = "crate::models::deserialize_double_option")]
    pub title_en: DoubleOption<String>,
    #[serde(default, deserialize_with = "crate::models::deserialize_double_option")]
    pub title_bn: DoubleOption<String>,
    #[serde(default, deserialize_with = "crate::models::deserialize_double_option")]
    pub situation_summary_en: DoubleOption<String>,
    #[serde(default, deserialize_with = "crate::models::deserialize_double_option")]
    pub situation_summary_bn: DoubleOption<String>,
    pub attach_cluster_ids: Option<Vec<Uuid>>,
    pub detach_cluster_ids: Option<Vec<Uuid>>,
}

#[derive(Debug, FromRow)]
struct ClusterSummarySeedRow {
    id: Uuid,
    event_time: DateTime<Utc>,
    category: String,
    district_id: Option<String>,
    headline_en: String,
    headline_bn: String,
    summary_en: String,
    summary_bn: String,
}

#[derive(Debug, FromRow)]
struct ClusterAggRow {
    id: Uuid,
    event_time: DateTime<Utc>,
    category: String,
    district_id: Option<String>,
    mentioned_district_ids: Vec<String>,
    corroboration_index: Decimal,
    fact_attributions: Value,
}

#[derive(Debug, FromRow)]
struct ArticleAggRow {
    outlet_id: String,
    scope: String,
    is_wire_duplicate: bool,
}

#[derive(Debug, FromRow)]
struct RetiredAlertRow {
    id: Uuid,
    source_id: String,
    alert_category: String,
    severity: String,
    is_high_priority: bool,
    primary_district_id: Option<String>,
    issued_at: DateTime<Utc>,
    expires_at: Option<DateTime<Utc>>,
}

/// Mount admin Developing Events override endpoints on an Axum router.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/admin/news/events", post(create_developing_event_admin))
        .route(
            "/api/v1/admin/news/events/{event_id}",
            patch(patch_developing_event_admin),
        )
}

/// Fail-closed static Bearer authentication against `settings.admin_api_key`.
/// Hashes both values with SHA-256 before `subtle::ConstantTimeEq` comparison so
/// mismatched lengths cannot panic or leak length timing.
pub fn require_admin_auth(settings: &Settings, headers: &HeaderMap) -> Result<(), ApiError> {
    let configured = settings.admin_api_key.as_str();
    if configured.is_empty() {
        return Err(ApiError::admin_disabled(
            "Admin event overrides are disabled (ADMIN_API_KEY is not configured).",
        ));
    }

    let Some(raw_header) = headers.get(AUTHORIZATION) else {
        return Err(ApiError::unauthorized("Missing Authorization Bearer token."));
    };
    let auth_str = raw_header
        .to_str()
        .map_err(|_| ApiError::unauthorized("Invalid Authorization header format."))?;

    let trimmed = auth_str.trim();
    if trimmed.is_empty() {
        return Err(ApiError::unauthorized("Missing Authorization Bearer token."));
    }

    let Some(ws_idx) = trimmed.find(char::is_whitespace) else {
        return Err(ApiError::unauthorized("Invalid Authorization header format."));
    };
    let scheme = &trimmed[..ws_idx];
    let token = trimmed[ws_idx..].trim_start();
    if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
        return Err(ApiError::unauthorized("Invalid Authorization header format."));
    }

    let token_hash = Sha256::digest(token.as_bytes());
    let expected_hash = Sha256::digest(configured.as_bytes());
    if !bool::from(token_hash.ct_eq(&expected_hash)) {
        return Err(ApiError::unauthorized("Invalid admin Bearer token."));
    }

    Ok(())
}

/// Deterministic spotlight ranking score without outlet prestige bias.
pub fn compute_spotlight_score(
    status: &str,
    sensitivity_tier: &str,
    unique_original_sources_count: i32,
    scopes_present: i32,
    distinct_bst_days: i32,
    max_corroboration_index: f64,
    quiet_hours: f64,
) -> f64 {
    if !matches!(status, "developing" | "monitoring") {
        return 0.0;
    }
    let base = match (status, sensitivity_tier) {
        ("developing", "crisis") => 1000.0,
        ("developing", "trending") => 500.0,
        ("monitoring", "crisis") => 420.0,
        ("monitoring", "trending") => 150.0,
        _ => 0.0,
    };
    let corroboration = (unique_original_sources_count.clamp(0, 40) as f64) * 3.5
        + (scopes_present.clamp(0, 3) as f64) * 20.0
        + (distinct_bst_days.clamp(0, 10) as f64) * 12.0
        + max_corroboration_index * 0.5;
    let decay = (quiet_hours - 12.0).max(0.0) * 1.5;
    ((base + corroboration - decay).max(0.0) * 100.0).round_ties_even() / 100.0
}

fn non_empty_or(opt: Option<&str>, fallback: &str) -> String {
    opt.filter(|s| !s.is_empty()).unwrap_or(fallback).to_owned()
}

fn dedupe_uuids(ids: &[Uuid]) -> Vec<Uuid> {
    let mut seen = HashSet::with_capacity(ids.len());
    let mut out = Vec::with_capacity(ids.len());
    for &id in ids {
        if seen.insert(id) {
            out.push(id);
        }
    }
    out
}

fn most_common_string<'a>(items: impl Iterator<Item = &'a str>) -> Option<String> {
    let mut counts: HashMap<&'a str, (usize, usize)> = HashMap::new();
    for (idx, item) in items.enumerate() {
        counts
            .entry(item)
            .and_modify(|(c, _)| *c += 1)
            .or_insert((1, idx));
    }
    counts
        .into_iter()
        .max_by(|(_, (ca, ia)), (_, (cb, ib))| ca.cmp(cb).then_with(|| ib.cmp(ia)))
        .map(|(k, _)| k.to_owned())
}

fn empty_coverage_breakdown_json() -> Value {
    json!({
        "international_count": 0,
        "national_count": 0,
        "local_count": 0,
        "unique_original_count": 0,
        "syndicated_duplicate_count": 0
    })
}

fn duration_seconds_f64(delta: chrono::TimeDelta) -> f64 {
    delta
        .num_microseconds()
        .map(|us| us as f64 / 1_000_000.0)
        .unwrap_or_else(|| delta.num_seconds() as f64)
}

fn json_bytes_response(status: StatusCode, body: Vec<u8>) -> Response {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json; charset=utf-8")
        .body(Body::from(body))
        .expect("valid JSON response")
}

fn parse_admin_json<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, ApiError> {
    serde_json::from_slice(bytes).map_err(|err| {
        ApiError::invalid_parameter("Request parameter validation failed.")
            .with_details(json!({ "errors": [{ "msg": err.to_string() }] }))
    })
}

async fn load_clusters_or_404(
    conn: &mut PgConnection,
    cluster_ids: &[Uuid],
) -> Result<Vec<ClusterSummarySeedRow>, ApiError> {
    let unique_ids = dedupe_uuids(cluster_ids);
    let clusters = sqlx::query_as::<_, ClusterSummarySeedRow>(
        r#"
        SELECT
            id,
            event_time,
            category,
            district_id,
            headline_en,
            headline_bn,
            summary_en,
            summary_bn
        FROM news_clusters
        WHERE id = ANY($1)
        ORDER BY event_time ASC, id ASC
        "#,
    )
    .bind(&unique_ids)
    .fetch_all(&mut *conn)
    .await?;

    if clusters.len() != unique_ids.len() {
        let found: HashSet<Uuid> = clusters.iter().map(|c| c.id).collect();
        let missing: Vec<String> = unique_ids
            .iter()
            .filter(|id| !found.contains(id))
            .map(Uuid::to_string)
            .collect();
        return Err(ApiError::cluster_not_found(format!(
            "Unknown cluster_id(s): {}",
            missing.join(", ")
        )));
    }

    Ok(clusters)
}

/// Recompute `DevelopingEvent` aggregate statistics and `spotlight_score` inside an active
/// transaction, persisting the updated row back to PostgreSQL.
async fn recompute_event_aggregates_sql(
    conn: &mut PgConnection,
    event: &mut DevelopingEventRow,
    now_utc: DateTime<Utc>,
) -> Result<(), sqlx::Error> {
    let clusters = sqlx::query_as::<_, ClusterAggRow>(
        r#"
        SELECT
            id,
            event_time,
            category,
            district_id,
            mentioned_district_ids,
            corroboration_index,
            fact_attributions
        FROM news_clusters
        WHERE developing_event_id = $1
        ORDER BY event_time ASC, created_at ASC, id ASC
        "#,
    )
    .bind(event.id)
    .fetch_all(&mut *conn)
    .await?;

    if clusters.is_empty() {
        event.cluster_count = 0;
        event.distinct_bst_days = 0;
        event.unique_original_sources_count = 0;
        event.coverage_breakdown = empty_coverage_breakdown_json();
        event.max_corroboration_index = Decimal::ZERO;
        event.spotlight_score = Decimal::ZERO;
        event.root_cluster_id = None;
        event.latest_cluster_id = None;
        event.primary_district_id = None;
        event.affected_district_ids = Vec::new();
    } else {
        let offset = bst();
        event.cluster_count = clusters.len() as i32;
        event.root_cluster_id = Some(clusters[0].id);
        event.latest_cluster_id = Some(clusters[clusters.len() - 1].id);
        event.started_at = clusters[0].event_time;
        event.last_development_at = clusters[clusters.len() - 1].event_time;

        let bst_days: HashSet<_> = clusters
            .iter()
            .map(|c| c.event_time.with_timezone(&offset).date_naive())
            .collect();
        event.distinct_bst_days = bst_days.len() as i32;

        event.max_corroboration_index = clusters
            .iter()
            .map(|c| c.corroboration_index)
            .max()
            .unwrap_or(Decimal::ZERO);

        if let Some(primary_cat) = most_common_string(clusters.iter().map(|c| c.category.as_str()))
        {
            event.primary_category = primary_cat;
        }
        event.primary_district_id =
            most_common_string(clusters.iter().filter_map(|c| c.district_id.as_deref()));

        let mut affected = Vec::new();
        let mut seen_dist = HashSet::new();
        for c in &clusters {
            if let Some(ref did) = c.district_id
                && !did.is_empty()
                && seen_dist.insert(did.clone())
            {
                affected.push(did.clone());
            }
            for did in &c.mentioned_district_ids {
                if !did.is_empty() && seen_dist.insert(did.clone()) {
                    affected.push(did.clone());
                }
            }
        }
        event.affected_district_ids = affected;

        let cluster_ids: Vec<Uuid> = clusters.iter().map(|c| c.id).collect();
        let art_rows = sqlx::query_as::<_, ArticleAggRow>(
            r#"
            SELECT na.outlet_id, o.scope, na.is_wire_duplicate
            FROM news_articles na
            JOIN outlets o ON na.outlet_id = o.id
            WHERE na.cluster_id = ANY($1)
            "#,
        )
        .bind(&cluster_ids)
        .fetch_all(&mut *conn)
        .await?;

        let mut original_outlets: HashMap<String, String> = HashMap::new();
        let mut syndicated_dups: i32 = 0;
        for row in art_rows {
            if row.is_wire_duplicate {
                syndicated_dups += 1;
            } else {
                original_outlets
                    .entry(row.outlet_id)
                    .or_insert(row.scope);
            }
        }

        let intl = original_outlets
            .values()
            .filter(|sc| sc.as_str() == "international")
            .count() as i32;
        let nat = original_outlets
            .values()
            .filter(|sc| sc.as_str() == "national")
            .count() as i32;
        let loc = original_outlets
            .values()
            .filter(|sc| sc.as_str() == "local")
            .count() as i32;
        let unique_orig = original_outlets.len() as i32;
        let scopes_present = i32::from(intl > 0) + i32::from(nat > 0) + i32::from(loc > 0);

        event.unique_original_sources_count = unique_orig;
        event.coverage_breakdown = json!({
            "international_count": intl,
            "national_count": nat,
            "local_count": loc,
            "unique_original_count": unique_orig,
            "syndicated_duplicate_count": syndicated_dups
        });

        let has_fact_attributions = event
            .fact_attributions
            .as_array()
            .is_some_and(|arr| !arr.is_empty());
        if !has_fact_attributions {
            let mut combined_fa = Vec::new();
            let candidates: Vec<&ClusterAggRow> = if clusters.len() == 1 {
                vec![&clusters[0]]
            } else {
                vec![&clusters[0], &clusters[clusters.len() - 1]]
            };
            'outer: for candidate in candidates {
                for fa in strip_fact_attributions(&candidate.fact_attributions) {
                    if let Ok(val) = serde_json::to_value(&fa) {
                        combined_fa.push(val);
                    }
                    if combined_fa.len() >= 5 {
                        break 'outer;
                    }
                }
            }
            event.fact_attributions = Value::Array(combined_fa);
        }

        let quiet_hours =
            (duration_seconds_f64(now_utc - event.last_development_at) / 3600.0).max(0.0);
        let score = compute_spotlight_score(
            &event.status,
            &event.sensitivity_tier,
            unique_orig,
            scopes_present,
            event.distinct_bst_days,
            event.max_corroboration_index.to_f64().unwrap_or(0.0),
            quiet_hours,
        );
        event.spotlight_score =
            Decimal::from_str(&format!("{score:.2}")).unwrap_or(Decimal::ZERO);
    }

    sqlx::query(
        r#"
        UPDATE developing_events
        SET
            status = $2,
            sensitivity_tier = $3,
            primary_category = $4,
            title_en = $5,
            title_bn = $6,
            situation_summary_en = $7,
            situation_summary_bn = $8,
            fact_attributions = $9,
            primary_district_id = $10,
            affected_district_ids = $11,
            root_cluster_id = $12,
            latest_cluster_id = $13,
            cluster_count = $14,
            distinct_bst_days = $15,
            unique_original_sources_count = $16,
            coverage_breakdown = $17,
            max_corroboration_index = $18,
            spotlight_score = $19,
            started_at = $20,
            last_development_at = $21,
            is_pinned_spotlight = $22,
            pinned_at = $23,
            is_force_retired = $24,
            is_manual_title = $25,
            is_manual_summary = $26,
            current_revision_no = $27,
            updated_at = $28
        WHERE id = $1
        "#,
    )
    .bind(event.id)
    .bind(&event.status)
    .bind(&event.sensitivity_tier)
    .bind(&event.primary_category)
    .bind(&event.title_en)
    .bind(&event.title_bn)
    .bind(&event.situation_summary_en)
    .bind(&event.situation_summary_bn)
    .bind(&event.fact_attributions)
    .bind(&event.primary_district_id)
    .bind(&event.affected_district_ids)
    .bind(event.root_cluster_id)
    .bind(event.latest_cluster_id)
    .bind(event.cluster_count)
    .bind(event.distinct_bst_days)
    .bind(event.unique_original_sources_count)
    .bind(&event.coverage_breakdown)
    .bind(event.max_corroboration_index)
    .bind(event.spotlight_score)
    .bind(event.started_at)
    .bind(event.last_development_at)
    .bind(event.is_pinned_spotlight)
    .bind(event.pinned_at)
    .bind(event.is_force_retired)
    .bind(event.is_manual_title)
    .bind(event.is_manual_summary)
    .bind(event.current_revision_no)
    .bind(event.updated_at)
    .execute(&mut *conn)
    .await?;

    Ok(())
}

/// Deactivate active `news-incident-alerts` matching `refs` and emit `alert_expired` outbox rows.
pub async fn retire_incident_alerts_for_refs(
    conn: &mut PgConnection,
    refs: &[String],
    now_utc: DateTime<Utc>,
) -> Result<i64, sqlx::Error> {
    let mut seen = HashSet::with_capacity(refs.len());
    let cleaned_refs: Vec<String> = refs
        .iter()
        .map(|r| r.trim())
        .filter(|r| !r.is_empty() && seen.insert(*r))
        .map(str::to_owned)
        .collect();
    if cleaned_refs.is_empty() {
        return Ok(0);
    }

    let retired = sqlx::query_as::<_, RetiredAlertRow>(
        r#"
        UPDATE alerts
        SET
            is_active = FALSE,
            expires_at = $2,
            updated_at = $2
        WHERE source_id = 'news-incident-alerts'
          AND is_active = TRUE
          AND external_id = ANY($1)
        RETURNING
            id,
            source_id,
            alert_category,
            severity,
            is_high_priority,
            primary_district_id,
            issued_at,
            expires_at
        "#,
    )
    .bind(&cleaned_refs)
    .bind(now_utc)
    .fetch_all(&mut *conn)
    .await?;

    if retired.is_empty() {
        return Ok(0);
    }

    for alert in &retired {
        let affected_dates = compute_affected_dates(&[Some(alert.issued_at), alert.expires_at]);
        let payload = json!({
            "id": alert.id.to_string(),
            "source_id": alert.source_id,
            "alert_category": alert.alert_category,
            "severity": alert.severity,
            "is_high_priority": alert.is_high_priority,
            "district_id": alert.primary_district_id,
        });
        insert_outbox_event(
            &mut *conn,
            "alert_expired",
            alert.primary_district_id.as_deref(),
            &affected_dates,
            &payload,
        )
        .await?;
    }

    Ok(retired.len() as i64)
}

/// Extractor that validates the admin Bearer token before path/body extractors run.
struct AdminAuth;

impl FromRequestParts<AppState> for AdminAuth {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        require_admin_auth(&state.settings, &parts.headers)?;
        Ok(Self)
    }
}

/// Manually promote/create a `DevelopingEvent` from one or more `NewsCluster`s
/// (`POST /api/v1/admin/news/events`).
async fn create_developing_event_admin(
    _auth: AdminAuth,
    State(state): State<AppState>,
    AppBytes(body): AppBytes,
) -> Result<Response, ApiError> {
    let payload: CreateDevelopingEventRequest = parse_admin_json(&body)?;
    if payload.cluster_ids.is_empty() {
        return Err(ApiError::invalid_parameter(
            "Field 'cluster_ids' must contain at least one UUID.",
        ));
    }

    let now_utc = Utc::now();
    let mut tx = state.pool.begin().await?;
    let clusters = load_clusters_or_404(&mut tx, &payload.cluster_ids).await?;
    let root_cl = &clusters[0];
    let latest_cl = &clusters[clusters.len() - 1];

    let default_summary_en = if clusters.len() == 1 {
        root_cl.summary_en.clone()
    } else {
        format!("{} {}", root_cl.summary_en, latest_cl.summary_en)
    };
    let default_summary_bn = if clusters.len() == 1 {
        root_cl.summary_bn.clone()
    } else {
        format!("{} {}", root_cl.summary_bn, latest_cl.summary_bn)
    };

    if payload.is_pinned_spotlight {
        sqlx::query(
            r#"
            UPDATE developing_events
            SET is_pinned_spotlight = FALSE, pinned_at = NULL
            WHERE is_pinned_spotlight = TRUE
            "#,
        )
        .execute(&mut *tx)
        .await?;
    }

    let new_id = Uuid::new_v4();
    let title_en = non_empty_or(payload.title_en.as_deref(), &latest_cl.headline_en);
    let title_bn = non_empty_or(payload.title_bn.as_deref(), &latest_cl.headline_bn);
    let situation_summary_en =
        non_empty_or(payload.situation_summary_en.as_deref(), &default_summary_en);
    let situation_summary_bn =
        non_empty_or(payload.situation_summary_bn.as_deref(), &default_summary_bn);
    let is_manual_title = payload.title_en.as_deref().is_some_and(|s| !s.is_empty())
        || payload.title_bn.as_deref().is_some_and(|s| !s.is_empty());
    let is_manual_summary = payload
        .situation_summary_en
        .as_deref()
        .is_some_and(|s| !s.is_empty())
        || payload
            .situation_summary_bn
            .as_deref()
            .is_some_and(|s| !s.is_empty());
    let pinned_at = payload.is_pinned_spotlight.then_some(now_utc);

    let insert_sql = format!(
        r#"
        INSERT INTO developing_events (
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
            started_at,
            last_development_at,
            entity_anchors,
            is_pinned_spotlight,
            pinned_at,
            is_force_retired,
            is_manual_title,
            is_manual_summary,
            current_revision_no,
            created_at,
            updated_at
        )
        VALUES (
            $1, 'developing', $2, $3, NULL, $4, $5, $6, $7, '[]'::jsonb,
            $8, '{{}}'::text[], $9, $10, '{{}}'::text[], $11, $12,
            FALSE, $13, $14, 1, $15, $15
        )
        RETURNING {RETURNING_EVENT_COLUMNS}
        "#
    );

    let mut event = sqlx::query_as::<_, DevelopingEventRow>(sqlx::AssertSqlSafe(insert_sql))
        .bind(new_id)
        .bind(payload.sensitivity_tier.as_str())
        .bind(&latest_cl.category)
        .bind(&title_en)
        .bind(&title_bn)
        .bind(&situation_summary_en)
        .bind(&situation_summary_bn)
        .bind(&latest_cl.district_id)
        .bind(root_cl.event_time)
        .bind(latest_cl.event_time)
        .bind(payload.is_pinned_spotlight)
        .bind(pinned_at)
        .bind(is_manual_title)
        .bind(is_manual_summary)
        .bind(now_utc)
        .fetch_one(&mut *tx)
        .await?;

    let cluster_ids: Vec<Uuid> = clusters.iter().map(|c| c.id).collect();
    sqlx::query(
        r#"
        UPDATE news_clusters
        SET developing_event_id = $1, event_membership_locked = TRUE
        WHERE id = ANY($2)
        "#,
    )
    .bind(event.id)
    .bind(&cluster_ids)
    .execute(&mut *tx)
    .await?;

    recompute_event_aggregates_sql(&mut tx, &mut event, now_utc).await?;

    let summary = build_developing_event_summaries(
        &mut tx,
        &state.settings.news_portal_base_url,
        std::slice::from_ref(&event),
    )
    .await?
    .into_iter()
    .next()
    .expect("single input event yields one summary");

    let offset = bst();
    let mut affected_dates: Vec<String> = clusters
        .iter()
        .map(|c| {
            c.event_time
                .with_timezone(&offset)
                .date_naive()
                .format("%Y-%m-%d")
                .to_string()
        })
        .collect();
    affected_dates.sort();
    affected_dates.dedup();

    let outbox_payload = serde_json::to_value(&summary).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize developing_event_upserted payload");
        ApiError::internal("An internal server error occurred.")
    })?;
    insert_outbox_event(
        &mut *tx,
        "developing_event_upserted",
        event.primary_district_id.as_deref(),
        &affected_dates,
        &outbox_payload,
    )
    .await?;

    let body_vec = serde_json::to_vec(&summary).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize created developing event summary");
        ApiError::internal("An internal server error occurred.")
    })?;

    tx.commit().await?;
    state.caches.invalidate_events_mutation();

    Ok(json_bytes_response(StatusCode::CREATED, body_vec))
}

/// Apply operator overrides (pin, retire, tier, manual text, attach/detach clusters)
/// (`PATCH /api/v1/admin/news/events/{event_id}`).
async fn patch_developing_event_admin(
    _auth: AdminAuth,
    State(state): State<AppState>,
    AppPath(event_id): AppPath<String>,
    AppBytes(body): AppBytes,
) -> Result<Response, ApiError> {
    let payload: PatchDevelopingEventRequest = parse_admin_json(&body)?;
    let eid = parse_uuid(&event_id)?;
    let now_utc = Utc::now();

    let mut tx = state.pool.begin().await?;
    let select_sql = format!(
        "SELECT {RETURNING_EVENT_COLUMNS} FROM developing_events WHERE id = $1 FOR UPDATE"
    );
    let mut event = sqlx::query_as::<_, DevelopingEventRow>(sqlx::AssertSqlSafe(select_sql))
        .bind(eid)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            ApiError::event_not_found("No developing event found for the given ID.")
        })?;

    if let Some(pin) = payload.is_pinned_spotlight {
        if pin {
            sqlx::query(
                r#"
                UPDATE developing_events
                SET is_pinned_spotlight = FALSE, pinned_at = NULL
                WHERE is_pinned_spotlight = TRUE AND id <> $1
                "#,
            )
            .bind(eid)
            .execute(&mut *tx)
            .await?;
            event.is_pinned_spotlight = true;
            event.pinned_at = Some(now_utc);
        } else {
            event.is_pinned_spotlight = false;
            event.pinned_at = None;
        }
    }

    if let Some(tier) = payload.sensitivity_tier {
        event.sensitivity_tier = tier.as_str().to_owned();
    }

    if let Some(status) = payload.status {
        event.status = status.as_str().to_owned();
    }

    if let Some(force_retired) = payload.is_force_retired {
        event.is_force_retired = force_retired;
        if force_retired && matches!(event.status.as_str(), "developing" | "monitoring") {
            event.status = DevelopingEventStatus::Archived.as_str().to_owned();
        }
    }

    let title_any_present = !payload.title_en.is_missing() || !payload.title_bn.is_missing();
    if title_any_present {
        let title_has_value = payload.title_en.is_value() || payload.title_bn.is_value();
        if !title_has_value {
            event.is_manual_title = false;
        } else {
            if let DoubleOption::Value(val) = payload.title_en {
                event.title_en = val;
            }
            if let DoubleOption::Value(val) = payload.title_bn {
                event.title_bn = val;
            }
            event.is_manual_title = true;
        }
    }

    let summary_any_present =
        !payload.situation_summary_en.is_missing() || !payload.situation_summary_bn.is_missing();
    if summary_any_present {
        let summary_has_value =
            payload.situation_summary_en.is_value() || payload.situation_summary_bn.is_value();
        if !summary_has_value {
            event.is_manual_summary = false;
        } else {
            if let DoubleOption::Value(val) = payload.situation_summary_en {
                event.situation_summary_en = val;
            }
            if let DoubleOption::Value(val) = payload.situation_summary_bn {
                event.situation_summary_bn = val;
            }
            event.is_manual_summary = true;
        }
    }

    if let Some(ref attach_ids) = payload.attach_cluster_ids
        && !attach_ids.is_empty()
    {
        let attached = load_clusters_or_404(&mut tx, attach_ids).await?;
        let ids: Vec<Uuid> = attached.iter().map(|c| c.id).collect();
        sqlx::query(
            r#"
            UPDATE news_clusters
            SET developing_event_id = $1, event_membership_locked = TRUE
            WHERE id = ANY($2)
            "#,
        )
        .bind(eid)
        .bind(&ids)
        .execute(&mut *tx)
        .await?;
    }

    if let Some(ref detach_ids) = payload.detach_cluster_ids
        && !detach_ids.is_empty()
    {
        sqlx::query(
            r#"
            UPDATE news_clusters
            SET developing_event_id = NULL, event_membership_locked = TRUE
            WHERE id = ANY($1) AND developing_event_id = $2
            "#,
        )
        .bind(detach_ids)
        .bind(eid)
        .execute(&mut *tx)
        .await?;
    }

    event.current_revision_no += 1;
    event.updated_at = now_utc;
    recompute_event_aggregates_sql(&mut tx, &mut event, now_utc).await?;

    let summary = build_developing_event_summaries(
        &mut tx,
        &state.settings.news_portal_base_url,
        std::slice::from_ref(&event),
    )
    .await?
    .into_iter()
    .next()
    .expect("single input event yields one summary");

    let affected_dates = vec![
        event
            .last_development_at
            .with_timezone(&bst())
            .date_naive()
            .format("%Y-%m-%d")
            .to_string(),
    ];

    let is_retired_status = matches!(event.status.as_str(), "resolved" | "archived");
    if is_retired_status || event.is_force_retired {
        let refs = vec![format!("event:{}", event.id)];
        retire_incident_alerts_for_refs(&mut tx, &refs, now_utc).await?;
    }

    if is_retired_status {
        let retired_payload = json!({
            "id": event.id.to_string(),
            "status": event.status,
        });
        insert_outbox_event(
            &mut *tx,
            "developing_event_retired",
            event.primary_district_id.as_deref(),
            &affected_dates,
            &retired_payload,
        )
        .await?;
    } else {
        let upserted_payload = serde_json::to_value(&summary).map_err(|err| {
            tracing::error!(error = %err, "Failed to serialize developing_event_upserted payload");
            ApiError::internal("An internal server error occurred.")
        })?;
        insert_outbox_event(
            &mut *tx,
            "developing_event_upserted",
            event.primary_district_id.as_deref(),
            &affected_dates,
            &upserted_payload,
        )
        .await?;
    }

    let body_vec = serde_json::to_vec(&summary).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize patched developing event summary");
        ApiError::internal("An internal server error occurred.")
    })?;

    tx.commit().await?;
    state.caches.invalidate_events_mutation();

    Ok(json_bytes_response(StatusCode::OK, body_vec))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn compute_spotlight_score_matches_python_weights_and_decay() {
        assert_eq!(
            compute_spotlight_score("resolved", "crisis", 10, 3, 4, 80.0, 2.0),
            0.0
        );
        assert_eq!(
            compute_spotlight_score("archived", "trending", 10, 3, 4, 80.0, 0.0),
            0.0
        );

        // developing + crisis: 1000 + 10*3.5 + 3*20 + 4*12 + 80*0.5 - 0 = 1183.0
        assert_eq!(
            compute_spotlight_score("developing", "crisis", 10, 3, 4, 80.0, 12.0),
            1183.0
        );

        // Clamping: sources capped at 40, scopes at 3, days at 10; negatives clamped to 0.
        // 500 + 40*3.5 + 3*20 + 10*12 + 50*0.5 - (14.5 - 12.0)*1.5 = 845 - 3.75 = 841.25
        assert_eq!(
            compute_spotlight_score("developing", "trending", 99, 5, 20, 50.0, 14.5),
            841.25
        );

        // Decay cannot drive score below 0.0.
        assert_eq!(
            compute_spotlight_score("monitoring", "trending", -5, -1, -2, 0.0, 500.0),
            0.0
        );

        // monitoring + crisis with unambiguous rounding:
        // 420 + 1*3.5 + 1*20 + 1*12 + 10.0*0.5 - (12.123 - 12.0)*1.5
        // = 460.5 - 0.1845 = 460.3155 -> 460.32
        assert_eq!(
            compute_spotlight_score("monitoring", "crisis", 1, 1, 1, 10.0, 12.123),
            460.32
        );
    }

    #[test]
    fn require_admin_auth_enforces_disabled_missing_format_and_mismatch() {
        let disabled = Settings {
            admin_api_key: String::new(),
            ..Settings::default()
        };
        let err = require_admin_auth(&disabled, &HeaderMap::new()).unwrap_err();
        assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(err.code, "ADMIN_DISABLED");

        let settings = Settings {
            admin_api_key: "super-secret-key".to_string(),
            ..Settings::default()
        };

        let missing = require_admin_auth(&settings, &HeaderMap::new()).unwrap_err();
        assert_eq!(missing.status, StatusCode::UNAUTHORIZED);
        assert_eq!(missing.code, "UNAUTHORIZED");

        let mut bad_scheme = HeaderMap::new();
        bad_scheme.insert(
            AUTHORIZATION,
            HeaderValue::from_static("Basic super-secret-key"),
        );
        assert_eq!(
            require_admin_auth(&settings, &bad_scheme).unwrap_err().code,
            "UNAUTHORIZED"
        );

        let mut no_token = HeaderMap::new();
        no_token.insert(AUTHORIZATION, HeaderValue::from_static("Bearer"));
        assert_eq!(
            require_admin_auth(&settings, &no_token).unwrap_err().code,
            "UNAUTHORIZED"
        );

        let mut short_wrong = HeaderMap::new();
        short_wrong.insert(AUTHORIZATION, HeaderValue::from_static("Bearer x"));
        assert_eq!(
            require_admin_auth(&settings, &short_wrong).unwrap_err().code,
            "UNAUTHORIZED"
        );

        let mut valid = HeaderMap::new();
        valid.insert(
            AUTHORIZATION,
            HeaderValue::from_static("bearer   super-secret-key "),
        );
        assert!(require_admin_auth(&settings, &valid).is_ok());
    }

    #[test]
    fn patch_request_distinguishes_omitted_null_and_value_and_rejects_unknown_fields() {
        let omitted: PatchDevelopingEventRequest = serde_json::from_str("{}").unwrap();
        assert_eq!(omitted.title_en, DoubleOption::Missing);
        assert_eq!(omitted.situation_summary_bn, DoubleOption::Missing);

        let nulled: PatchDevelopingEventRequest =
            serde_json::from_str(r#"{"title_en": null, "title_bn": null}"#).unwrap();
        assert_eq!(nulled.title_en, DoubleOption::Null);
        assert_eq!(nulled.title_bn, DoubleOption::Null);

        let unknown: Result<PatchDevelopingEventRequest, _> =
            serde_json::from_str(r#"{"unknown_field": true}"#);
        assert!(unknown.is_err());
    }
}

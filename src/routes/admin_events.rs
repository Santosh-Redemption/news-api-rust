use std::collections::{HashMap, HashSet};
use std::str::FromStr;

use axum::Router;
use axum::body::Body;
use axum::extract::{FromRequestParts, State};
use axum::http::header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::middleware;
use axum::response::Response;
use axum::routing::{get, patch};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, PgConnection, Postgres, QueryBuilder};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use crate::AppState;
use crate::config::Settings;
use crate::db::repo::{
    DevelopingEventPolicyRow, DevelopingEventRow, get_developing_event_policy, insert_outbox_event,
    list_auto_live_event_ids, list_effective_live_event_ids_on, strip_fact_attributions,
};
use crate::error::{ApiError, AppBytes, AppPath, AppQuery};
use crate::models::DoubleOption;
use crate::models::map_contract::{
    DEFAULT_TIMEZONE, DevelopingEventStatus, DevelopingEventSummary, DevelopingEventTier,
};
use crate::routes::events::build_developing_event_summaries;
use crate::search::rrf::escape_like;
use crate::time::{bst, compute_affected_dates, now_bst_iso, parse_uuid, to_bst_iso};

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
    is_approved,
    approved_at,
    is_manual_title,
    is_manual_summary,
    current_revision_no,
    created_at,
    updated_at
"#;

const DEFAULT_ADMIN_LIST_LIMIT: i64 = 50;
const MIN_ADMIN_LIST_LIMIT: i64 = 1;
const MAX_ADMIN_LIST_LIMIT: i64 = 100;

/// Review bucket filter for `GET /api/v1/admin/news/events`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdminReviewState {
    Pending,
    Live,
    Retired,
    All,
}

impl FromStr for AdminReviewState {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "pending" => Ok(Self::Pending),
            "live" => Ok(Self::Live),
            "retired" => Ok(Self::Retired),
            "all" => Ok(Self::All),
            _ => Err("invalid review_state"),
        }
    }
}

#[derive(Debug, Deserialize)]
struct ListAdminEventsQuery {
    review_state: Option<String>,
    tier: Option<String>,
    q: Option<String>,
    limit: Option<String>,
}

/// Public JSON representation of the singleton `developing_event_policy`.
#[derive(Debug, Clone, Serialize)]
pub struct DevelopingEventPolicyDto {
    pub mode: String,
    pub allow_crisis: bool,
    pub allow_trending: bool,
    pub min_corroboration: f64,
    pub min_sources: i32,
    pub max_auto_live: i32,
    pub updated_at: String,
}

impl From<&DevelopingEventPolicyRow> for DevelopingEventPolicyDto {
    fn from(row: &DevelopingEventPolicyRow) -> Self {
        Self {
            mode: row.mode.clone(),
            allow_crisis: row.allow_crisis,
            allow_trending: row.allow_trending,
            min_corroboration: row.min_corroboration.to_f64().unwrap_or(75.0),
            min_sources: row.min_sources,
            max_auto_live: row.max_auto_live,
            updated_at: to_bst_iso(row.updated_at),
        }
    }
}

/// Counts previewed for a candidate or active publishing policy.
#[derive(Debug, Clone, Serialize)]
pub struct DevelopingEventPolicyPreview {
    pub approved_live: i64,
    pub auto_live: i64,
    pub total_live: i64,
    pub pending: i64,
}

/// Response body for `GET`/`PATCH /api/v1/admin/news/events/policy` and `POST /policy/preview`.
#[derive(Debug, Clone, Serialize)]
pub struct AdminPolicyResponse {
    pub policy: DevelopingEventPolicyDto,
    pub preview: DevelopingEventPolicyPreview,
}

/// Request body for `PATCH /api/v1/admin/news/events/policy` and `POST /policy/preview`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyUpdateRequest {
    pub mode: Option<String>,
    pub allow_crisis: Option<bool>,
    pub allow_trending: Option<bool>,
    pub min_corroboration: Option<f64>,
    pub min_sources: Option<i32>,
    pub max_auto_live: Option<i32>,
}

/// Tab counts returned alongside `GET /api/v1/admin/news/events`.
#[derive(Debug, Clone, Serialize)]
pub struct AdminDevelopingEventCounts {
    pub pending: i64,
    pub live: i64,
    pub auto_live: i64,
    pub retired: i64,
    pub all: i64,
}

/// Admin representation of a `DevelopingEvent`, flattening the public summary and
/// adding operator review metadata without duplicating `is_pinned_spotlight`.
#[derive(Debug, Clone, Serialize)]
pub struct AdminDevelopingEventItem {
    #[serde(flatten)]
    pub summary: DevelopingEventSummary,
    pub is_approved: bool,
    pub is_effective_live: bool,
    pub live_reason: Option<String>,
    pub approved_at: Option<String>,
    pub pinned_at: Option<String>,
    pub is_force_retired: bool,
    pub is_manual_title: bool,
    pub is_manual_summary: bool,
    pub current_revision_no: i32,
    pub created_at: String,
    pub updated_at: String,
}

/// Response body for `GET /api/v1/admin/news/events`.
#[derive(Debug, Clone, Serialize)]
pub struct AdminDevelopingEventListResponse {
    pub timezone: String,
    pub generated_at: String,
    pub policy: DevelopingEventPolicyDto,
    pub counts: AdminDevelopingEventCounts,
    pub items: Vec<AdminDevelopingEventItem>,
}

fn live_status_for_row(
    row: &DevelopingEventRow,
    policy: &DevelopingEventPolicyRow,
    auto_live_set: &HashSet<Uuid>,
) -> (bool, Option<String>) {
    let active = !row.is_force_retired && matches!(row.status.as_str(), "developing" | "monitoring");
    if !active {
        return (false, None);
    }
    if row.is_approved {
        return (true, Some("approved".to_owned()));
    }
    if policy.mode == "open" {
        return (true, Some("open".to_owned()));
    }
    if policy.mode == "autopilot" && auto_live_set.contains(&row.id) {
        return (true, Some("autopilot".to_owned()));
    }
    (false, None)
}

fn to_admin_item(
    row: &DevelopingEventRow,
    summary: DevelopingEventSummary,
    policy: &DevelopingEventPolicyRow,
    auto_live_set: &HashSet<Uuid>,
) -> AdminDevelopingEventItem {
    let (is_effective_live, live_reason) = live_status_for_row(row, policy, auto_live_set);
    AdminDevelopingEventItem {
        summary,
        is_approved: row.is_approved,
        is_effective_live,
        live_reason,
        approved_at: row.approved_at.map(to_bst_iso),
        pinned_at: row.pinned_at.map(to_bst_iso),
        is_force_retired: row.is_force_retired,
        is_manual_title: row.is_manual_title,
        is_manual_summary: row.is_manual_summary,
        current_revision_no: row.current_revision_no,
        created_at: to_bst_iso(row.created_at),
        updated_at: to_bst_iso(row.updated_at),
    }
}

fn is_event_public(event: &DevelopingEventRow) -> bool {
    event.is_approved
        && !event.is_force_retired
        && matches!(event.status.as_str(), "developing" | "monitoring")
}

fn is_event_effective_public(
    event: &DevelopingEventRow,
    policy: &DevelopingEventPolicyRow,
    auto_live_set: &HashSet<Uuid>,
) -> bool {
    live_status_for_row(event, policy, auto_live_set).0
}

fn apply_policy_update(
    base: &DevelopingEventPolicyRow,
    req: &PolicyUpdateRequest,
) -> Result<DevelopingEventPolicyRow, ApiError> {
    let mut next = base.clone();
    if let Some(ref raw_mode) = req.mode {
        let mode = raw_mode.trim().to_ascii_lowercase();
        if !matches!(mode.as_str(), "manual" | "autopilot" | "open") {
            return Err(ApiError::invalid_parameter(
                "Field 'mode' must be 'manual', 'autopilot', or 'open'.",
            ));
        }
        next.mode = mode;
    }
    if let Some(v) = req.allow_crisis {
        next.allow_crisis = v;
    }
    if let Some(v) = req.allow_trending {
        next.allow_trending = v;
    }
    if let Some(v) = req.min_corroboration {
        if !v.is_finite() || !(0.0..=100.0).contains(&v) {
            return Err(ApiError::invalid_parameter(
                "Field 'min_corroboration' must be between 0 and 100.",
            ));
        }
        next.min_corroboration =
            Decimal::from_str(&format!("{v:.2}")).unwrap_or(base.min_corroboration);
    }
    if let Some(v) = req.min_sources {
        if !(1..=50).contains(&v) {
            return Err(ApiError::invalid_parameter(
                "Field 'min_sources' must be between 1 and 50.",
            ));
        }
        next.min_sources = v;
    }
    if let Some(v) = req.max_auto_live {
        if !(1..=50).contains(&v) {
            return Err(ApiError::invalid_parameter(
                "Field 'max_auto_live' must be between 1 and 50.",
            ));
        }
        next.max_auto_live = v;
    }
    Ok(next)
}

async fn compute_policy_preview_on(
    conn: &mut PgConnection,
    policy: &DevelopingEventPolicyRow,
) -> Result<(DevelopingEventPolicyPreview, i64, i64, Vec<Uuid>), sqlx::Error> {
    let base_counts: (i64, i64, i64, i64, i64) = sqlx::query_as(
        r#"
        SELECT
            COUNT(*) FILTER (
                WHERE is_approved = TRUE
                  AND is_force_retired = FALSE
                  AND status IN ('developing', 'monitoring')
            ) AS approved_live,
            COUNT(*) FILTER (
                WHERE is_approved = FALSE
                  AND is_force_retired = FALSE
                  AND status IN ('developing', 'monitoring')
            ) AS unapproved_active,
            COUNT(*) FILTER (
                WHERE is_force_retired = TRUE
                   OR status IN ('resolved', 'archived')
            ) AS retired,
            COUNT(*) AS all_count,
            0::bigint AS unused
        FROM developing_events
        "#,
    )
    .fetch_one(&mut *conn)
    .await?;
    let (approved_live, unapproved_active, retired, all_count, _) = base_counts;

    let (auto_live, auto_ids) = match policy.mode.as_str() {
        "open" => (unapproved_active, Vec::new()),
        "autopilot" => {
            let ids = list_auto_live_event_ids(&mut *conn, policy).await?;
            let n = ids.len() as i64;
            (n, ids)
        }
        _ => (0_i64, Vec::new()),
    };
    let preview = DevelopingEventPolicyPreview {
        approved_live,
        auto_live,
        total_live: approved_live + auto_live,
        pending: (unapproved_active - auto_live).max(0),
    };
    Ok((preview, retired, all_count, auto_ids))
}

/// Request body for `POST /api/v1/admin/news/events`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateDevelopingEventRequest {
    pub cluster_ids: Vec<Uuid>,
    pub sensitivity_tier: DevelopingEventTier,
    #[serde(default)]
    pub is_pinned_spotlight: bool,
    pub is_approved: Option<bool>,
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
    pub is_approved: Option<bool>,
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

async fn add_no_store_header(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// Mount admin Developing Events review & override endpoints on an Axum router.
pub fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/admin/news/events",
            get(list_developing_events_admin).post(create_developing_event_admin),
        )
        .route(
            "/api/v1/admin/news/events/policy",
            get(get_policy_admin).patch(patch_policy_admin),
        )
        .route(
            "/api/v1/admin/news/events/policy/preview",
            axum::routing::post(preview_policy_admin),
        )
        .route(
            "/api/v1/admin/news/events/{event_id}",
            patch(patch_developing_event_admin),
        )
        .layer(middleware::map_response(add_no_store_header))
}

/// Return current publishing policy and live preview counts (`GET /api/v1/admin/news/events/policy`).
async fn get_policy_admin(
    _auth: AdminAuth,
    State(state): State<AppState>,
) -> Result<Response, ApiError> {
    let mut conn = state.pool.acquire().await?;
    let policy = get_developing_event_policy(&mut *conn).await?;
    let (preview, _, _, _) = compute_policy_preview_on(&mut conn, &policy).await?;
    let payload = AdminPolicyResponse {
        policy: DevelopingEventPolicyDto::from(&policy),
        preview,
    };
    let body_vec = serde_json::to_vec(&payload).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize admin policy response");
        ApiError::internal("An internal server error occurred.")
    })?;
    Ok(json_bytes_response(StatusCode::OK, body_vec))
}

/// Preview live counts for a candidate policy without persisting (`POST /api/v1/admin/news/events/policy/preview`).
async fn preview_policy_admin(
    _auth: AdminAuth,
    State(state): State<AppState>,
    AppBytes(body): AppBytes,
) -> Result<Response, ApiError> {
    let req: PolicyUpdateRequest = parse_admin_json(&body)?;
    let mut conn = state.pool.acquire().await?;
    let current = get_developing_event_policy(&mut *conn).await?;
    let candidate = apply_policy_update(&current, &req)?;
    let (preview, _, _, _) = compute_policy_preview_on(&mut conn, &candidate).await?;
    let payload = AdminPolicyResponse {
        policy: DevelopingEventPolicyDto::from(&candidate),
        preview,
    };
    let body_vec = serde_json::to_vec(&payload).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize admin policy preview");
        ApiError::internal("An internal server error occurred.")
    })?;
    Ok(json_bytes_response(StatusCode::OK, body_vec))
}

/// Persist publishing policy updates, sync alerts/SSE diff, and invalidate caches (`PATCH /api/v1/admin/news/events/policy`).
async fn patch_policy_admin(
    _auth: AdminAuth,
    State(state): State<AppState>,
    AppBytes(body): AppBytes,
) -> Result<Response, ApiError> {
    let req: PolicyUpdateRequest = parse_admin_json(&body)?;
    let now_utc = Utc::now();
    let mut tx = state.pool.begin().await?;

    let current = sqlx::query_as::<_, DevelopingEventPolicyRow>(
        r#"
        SELECT mode, allow_crisis, allow_trending, min_corroboration,
               min_sources, max_auto_live, updated_at
        FROM developing_event_policy
        WHERE id = 1
        FOR UPDATE
        "#,
    )
    .fetch_optional(&mut *tx)
    .await?
    .unwrap_or_default();

    let live_before: HashSet<Uuid> = list_effective_live_event_ids_on(&mut tx, &current)
        .await?
        .into_iter()
        .collect();

    let mut next = apply_policy_update(&current, &req)?;
    next.updated_at = now_utc;

    sqlx::query(
        r#"
        INSERT INTO developing_event_policy (
            id, mode, allow_crisis, allow_trending, min_corroboration,
            min_sources, max_auto_live, updated_at
        )
        VALUES (1, $1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (id) DO UPDATE SET
            mode = EXCLUDED.mode,
            allow_crisis = EXCLUDED.allow_crisis,
            allow_trending = EXCLUDED.allow_trending,
            min_corroboration = EXCLUDED.min_corroboration,
            min_sources = EXCLUDED.min_sources,
            max_auto_live = EXCLUDED.max_auto_live,
            updated_at = EXCLUDED.updated_at
        "#,
    )
    .bind(&next.mode)
    .bind(next.allow_crisis)
    .bind(next.allow_trending)
    .bind(next.min_corroboration)
    .bind(next.min_sources)
    .bind(next.max_auto_live)
    .bind(next.updated_at)
    .execute(&mut *tx)
    .await?;

    let live_after = list_effective_live_event_ids_on(&mut tx, &next).await?;
    let live_after_set: HashSet<Uuid> = live_after.iter().copied().collect();

    // Events removed from public visibility under the new policy.
    let removed_ids: Vec<Uuid> = live_before
        .iter()
        .filter(|id| !live_after_set.contains(id))
        .copied()
        .collect();
    if !removed_ids.is_empty() {
        let refs: Vec<String> = removed_ids.iter().map(|id| format!("event:{id}")).collect();
        retire_incident_alerts_for_refs(&mut tx, &refs, now_utc).await?;
        let today_date = vec![now_utc.with_timezone(&bst()).date_naive().format("%Y-%m-%d").to_string()];
        for id in &removed_ids {
            let retired_payload = json!({
                "id": id.to_string(),
                "status": "archived",
            });
            insert_outbox_event(
                &mut *tx,
                "developing_event_retired",
                None,
                &today_date,
                &retired_payload,
            )
            .await?;
        }
    }

    // Cap newly promoted SSE broadcasts at top 20 by spotlight rank to avoid storming clients.
    let added_ids: Vec<Uuid> = live_after
        .iter()
        .filter(|id| !live_before.contains(id))
        .take(20)
        .copied()
        .collect();
    if !added_ids.is_empty() {
        let select_sql = format!(
            "SELECT {RETURNING_EVENT_COLUMNS} FROM developing_events WHERE id = ANY($1) \
             ORDER BY is_pinned_spotlight DESC, pinned_at DESC NULLS LAST, \
             spotlight_score DESC, last_development_at DESC, id ASC"
        );
        let added_rows = sqlx::query_as::<_, DevelopingEventRow>(sqlx::AssertSqlSafe(select_sql))
            .bind(&added_ids)
            .fetch_all(&mut *tx)
            .await?;
        let added_summaries = build_developing_event_summaries(
            &mut tx,
            &state.settings.news_portal_base_url,
            &added_rows,
        )
        .await?;
        let offset = bst();
        for (ev, summary) in added_rows.iter().zip(added_summaries) {
            let affected_dates = vec![
                ev.last_development_at
                    .with_timezone(&offset)
                    .date_naive()
                    .format("%Y-%m-%d")
                    .to_string(),
            ];
            let upserted_payload = serde_json::to_value(&summary).map_err(|err| {
                tracing::error!(error = %err, "Failed to serialize developing_event_upserted payload");
                ApiError::internal("An internal server error occurred.")
            })?;
            insert_outbox_event(
                &mut *tx,
                "developing_event_upserted",
                ev.primary_district_id.as_deref(),
                &affected_dates,
                &upserted_payload,
            )
            .await?;
        }
    }

    let (preview, _, _, _) = compute_policy_preview_on(&mut tx, &next).await?;
    let payload = AdminPolicyResponse {
        policy: DevelopingEventPolicyDto::from(&next),
        preview,
    };
    let body_vec = serde_json::to_vec(&payload).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize updated admin policy");
        ApiError::internal("An internal server error occurred.")
    })?;

    sqlx::query("SELECT pg_notify('news_events', 'policy_updated')")
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;
    state.caches.invalidate_events_mutation();
    state.caches.alerts_overlay.invalidate_all();

    Ok(json_bytes_response(StatusCode::OK, body_vec))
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
        .header(CACHE_CONTROL, "no-store")
        .body(Body::from(body))
        .expect("valid JSON response")
}

fn parse_admin_limit(raw: Option<&str>) -> Result<i64, ApiError> {
    let Some(val) = raw else {
        return Ok(DEFAULT_ADMIN_LIST_LIMIT);
    };
    let parsed = val.trim().parse::<i64>().map_err(|_| {
        ApiError::invalid_parameter("Request parameter validation failed.").with_details(json!({
            "errors": [{
                "type": "int_parsing",
                "loc": ["query", "limit"],
                "msg": "Input should be a valid integer",
                "input": val,
            }]
        }))
    })?;
    if !(MIN_ADMIN_LIST_LIMIT..=MAX_ADMIN_LIST_LIMIT).contains(&parsed) {
        return Err(ApiError::invalid_parameter("Request parameter validation failed.")
            .with_details(json!({
                "errors": [{
                    "type": "value_error",
                    "loc": ["query", "limit"],
                    "msg": format!("Input should be between {MIN_ADMIN_LIST_LIMIT} and {MAX_ADMIN_LIST_LIMIT}"),
                    "input": val,
                }]
            })));
    }
    Ok(parsed)
}

/// List developing events across review states (`GET /api/v1/admin/news/events`).
async fn list_developing_events_admin(
    _auth: AdminAuth,
    State(state): State<AppState>,
    AppQuery(query): AppQuery<ListAdminEventsQuery>,
) -> Result<Response, ApiError> {
    let review_state = match query.review_state.as_deref() {
        None => AdminReviewState::Pending,
        Some(raw) => AdminReviewState::from_str(raw).map_err(|_| {
            ApiError::invalid_parameter("Request parameter validation failed.").with_details(json!({
                "errors": [{
                    "type": "literal_error",
                    "loc": ["query", "review_state"],
                    "msg": "Input should be 'pending', 'live', 'retired', or 'all'",
                    "input": raw,
                }]
            }))
        })?,
    };

    let tier = match query.tier.as_deref() {
        None => None,
        Some(raw) if raw.trim().is_empty() => None,
        Some(raw) => Some(DevelopingEventTier::from_str(raw.trim()).map_err(|_| {
            ApiError::invalid_parameter("Request parameter validation failed.").with_details(json!({
                "errors": [{
                    "type": "literal_error",
                    "loc": ["query", "tier"],
                    "msg": "Input should be 'crisis' or 'trending'",
                    "input": raw,
                }]
            }))
        })?),
    };

    let limit = parse_admin_limit(query.limit.as_deref())?;
    let search_pattern = query
        .q
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("%{}%", escape_like(s)));

    let mut conn = state.pool.acquire().await?;
    let policy = get_developing_event_policy(&mut *conn).await?;
    let (preview, retired_count, all_count, auto_ids) =
        compute_policy_preview_on(&mut conn, &policy).await?;
    let auto_live_set: HashSet<Uuid> = auto_ids.iter().copied().collect();
    let counts = AdminDevelopingEventCounts {
        pending: preview.pending,
        live: preview.total_live,
        auto_live: preview.auto_live,
        retired: retired_count,
        all: all_count,
    };

    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
        "SELECT {RETURNING_EVENT_COLUMNS} FROM developing_events"
    ));
    let mut has_where = false;
    let push_cond = |qb: &mut QueryBuilder<Postgres>, has_where: &mut bool| {
        if *has_where {
            qb.push(" AND ");
        } else {
            qb.push(" WHERE ");
            *has_where = true;
        }
    };

    match review_state {
        AdminReviewState::Pending => {
            push_cond(&mut qb, &mut has_where);
            match policy.mode.as_str() {
                "open" => {
                    qb.push("FALSE");
                }
                "autopilot" if !auto_ids.is_empty() => {
                    qb.push(
                        "is_approved = FALSE AND is_force_retired = FALSE \
                         AND status IN ('developing', 'monitoring') \
                         AND NOT (id = ANY(",
                    );
                    qb.push_bind(auto_ids.clone());
                    qb.push("))");
                }
                _ => {
                    qb.push(
                        "is_approved = FALSE AND is_force_retired = FALSE \
                         AND status IN ('developing', 'monitoring')",
                    );
                }
            }
        }
        AdminReviewState::Live => {
            push_cond(&mut qb, &mut has_where);
            qb.push("is_force_retired = FALSE AND status IN ('developing', 'monitoring')");
            match policy.mode.as_str() {
                "open" => {}
                "autopilot" if !auto_ids.is_empty() => {
                    qb.push(" AND (is_approved = TRUE OR id = ANY(");
                    qb.push_bind(auto_ids.clone());
                    qb.push("))");
                }
                _ => {
                    qb.push(" AND is_approved = TRUE");
                }
            }
        }
        AdminReviewState::Retired => {
            push_cond(&mut qb, &mut has_where);
            qb.push("(is_force_retired = TRUE OR status IN ('resolved', 'archived'))");
        }
        AdminReviewState::All => {}
    }

    if let Some(t) = tier {
        push_cond(&mut qb, &mut has_where);
        qb.push("sensitivity_tier = ");
        qb.push_bind(t.as_str());
    }

    if let Some(ref pattern) = search_pattern {
        push_cond(&mut qb, &mut has_where);
        qb.push("(title_en ILIKE ");
        qb.push_bind(pattern.clone());
        qb.push(" ESCAPE '\\' OR title_bn ILIKE ");
        qb.push_bind(pattern.clone());
        qb.push(" ESCAPE '\\' OR situation_summary_en ILIKE ");
        qb.push_bind(pattern.clone());
        qb.push(" ESCAPE '\\' OR situation_summary_bn ILIKE ");
        qb.push_bind(pattern.clone());
        qb.push(" ESCAPE '\\')");
    }

    match review_state {
        AdminReviewState::Pending => {
            qb.push(" ORDER BY spotlight_score DESC, last_development_at DESC, id ASC");
        }
        AdminReviewState::Live => {
            qb.push(
                " ORDER BY is_pinned_spotlight DESC, pinned_at DESC NULLS LAST, \
                 spotlight_score DESC, last_development_at DESC, id ASC",
            );
        }
        AdminReviewState::Retired | AdminReviewState::All => {
            qb.push(" ORDER BY updated_at DESC, last_development_at DESC, id ASC");
        }
    }
    qb.push(" LIMIT ");
    qb.push_bind(limit);

    let rows = qb
        .build_query_as::<DevelopingEventRow>()
        .fetch_all(&mut *conn)
        .await?;

    let summaries = build_developing_event_summaries(
        &mut conn,
        &state.settings.news_portal_base_url,
        &rows,
    )
    .await?;
    drop(conn);

    let items: Vec<AdminDevelopingEventItem> = rows
        .iter()
        .zip(summaries)
        .map(|(row, summary)| to_admin_item(row, summary, &policy, &auto_live_set))
        .collect();

    let payload = AdminDevelopingEventListResponse {
        timezone: DEFAULT_TIMEZONE.to_string(),
        generated_at: now_bst_iso(),
        policy: DevelopingEventPolicyDto::from(&policy),
        counts,
        items,
    };

    let body_vec = serde_json::to_vec(&payload).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize admin developing events list");
        ApiError::internal("An internal server error occurred.")
    })?;

    Ok(json_bytes_response(StatusCode::OK, body_vec))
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
            is_approved = $25,
            approved_at = $26,
            is_manual_title = $27,
            is_manual_summary = $28,
            current_revision_no = $29,
            updated_at = $30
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
    .bind(event.is_approved)
    .bind(event.approved_at)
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

async fn lock_policy_for_share(
    tx: &mut PgConnection,
) -> Result<DevelopingEventPolicyRow, sqlx::Error> {
    Ok(sqlx::query_as::<_, DevelopingEventPolicyRow>(
        r#"
        SELECT mode, allow_crisis, allow_trending, min_corroboration,
               min_sources, max_auto_live, updated_at
        FROM developing_event_policy
        WHERE id = 1
        FOR SHARE
        "#,
    )
    .fetch_optional(&mut *tx)
    .await?
    .unwrap_or_default())
}

async fn emit_autopilot_evictions(
    tx: &mut PgConnection,
    auto_before: &HashSet<Uuid>,
    auto_after: &HashSet<Uuid>,
    exclude_event_id: Uuid,
    now_utc: DateTime<Utc>,
) -> Result<i64, sqlx::Error> {
    let evicted_auto_ids: Vec<Uuid> = auto_before
        .iter()
        .filter(|id| **id != exclude_event_id && !auto_after.contains(id))
        .copied()
        .collect();
    if evicted_auto_ids.is_empty() {
        return Ok(0);
    }
    let refs: Vec<String> = evicted_auto_ids
        .iter()
        .map(|id| format!("event:{id}"))
        .collect();
    let retired = retire_incident_alerts_for_refs(&mut *tx, &refs, now_utc).await?;
    let today_date = vec![
        now_utc
            .with_timezone(&bst())
            .date_naive()
            .format("%Y-%m-%d")
            .to_string(),
    ];
    for id in &evicted_auto_ids {
        let retired_payload = json!({
            "id": id.to_string(),
            "status": "archived",
        });
        insert_outbox_event(
            &mut *tx,
            "developing_event_retired",
            None,
            &today_date,
            &retired_payload,
        )
        .await?;
    }
    Ok(retired)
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
    let policy = lock_policy_for_share(&mut tx).await?;
    let auto_before: HashSet<Uuid> = list_auto_live_event_ids(&mut *tx, &policy)
        .await?
        .into_iter()
        .collect();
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

    let is_approved = payload.is_approved.unwrap_or(true);
    let effective_pinned = is_approved && payload.is_pinned_spotlight;
    if effective_pinned {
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
    let pinned_at = effective_pinned.then_some(now_utc);
    let approved_at = is_approved.then_some(now_utc);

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
            is_approved,
            approved_at,
            is_manual_title,
            is_manual_summary,
            current_revision_no,
            created_at,
            updated_at
        )
        VALUES (
            $1, 'developing', $2, $3, NULL, $4, $5, $6, $7, '[]'::jsonb,
            $8, '{{}}'::text[], $9, $10, '{{}}'::text[], $11, $12,
            FALSE, $13, $14, $15, $16, 1, $17, $17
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
        .bind(effective_pinned)
        .bind(pinned_at)
        .bind(is_approved)
        .bind(approved_at)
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

    let auto_after_vec = list_auto_live_event_ids(&mut *tx, &policy).await?;
    let auto_live_set: HashSet<Uuid> = auto_after_vec.iter().copied().collect();
    if is_event_effective_public(&event, &policy, &auto_live_set) {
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
    }

    let retired_alerts = if policy.mode == "autopilot" {
        emit_autopilot_evictions(&mut tx, &auto_before, &auto_live_set, event.id, now_utc).await?
    } else {
        0
    };

    let admin_item = to_admin_item(&event, summary, &policy, &auto_live_set);
    let body_vec = serde_json::to_vec(&admin_item).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize created developing event summary");
        ApiError::internal("An internal server error occurred.")
    })?;

    tx.commit().await?;
    state.caches.invalidate_events_mutation();
    if retired_alerts > 0 {
        state.caches.alerts_overlay.invalidate_all();
    }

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
    let policy = lock_policy_for_share(&mut tx).await?;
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

    let auto_before: HashSet<Uuid> = list_auto_live_event_ids(&mut *tx, &policy)
        .await?
        .into_iter()
        .collect();
    let was_public = is_event_effective_public(&event, &policy, &auto_before);
    let was_strictly_approved_public = is_event_public(&event);
    let was_visible_anywhere = !event.is_force_retired
        && (event.is_approved || policy.mode == "open" || was_public);

    if let Some(approved) = payload.is_approved {
        if approved {
            event.is_approved = true;
            if event.approved_at.is_none() {
                event.approved_at = Some(now_utc);
            }
        } else {
            event.is_approved = false;
            event.approved_at = None;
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
    }

    if event.is_force_retired && matches!(event.status.as_str(), "developing" | "monitoring") {
        event.status = DevelopingEventStatus::Archived.as_str().to_owned();
    }

    if let Some(pin) = payload.is_pinned_spotlight {
        if pin && is_event_public(&event) {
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
    } else if !was_strictly_approved_public && is_event_public(&event) && event.is_pinned_spotlight {
        // Defensively clear any stale pin carried from before approval/restoration so
        // approving an old row never produces two simultaneously pinned spotlights.
        event.is_pinned_spotlight = false;
        event.pinned_at = None;
    }

    if !is_event_public(&event) {
        event.is_pinned_spotlight = false;
        event.pinned_at = None;
    }

    for (field_name, opt) in [
        ("title_en", &payload.title_en),
        ("title_bn", &payload.title_bn),
        ("situation_summary_en", &payload.situation_summary_en),
        ("situation_summary_bn", &payload.situation_summary_bn),
    ] {
        if let DoubleOption::Value(val) = opt
            && val.trim().is_empty()
        {
            return Err(ApiError::invalid_parameter(format!(
                "Field '{field_name}' cannot be blank; pass null to reset."
            )));
        }
    }

    let mut reset_llm_copy = false;
    let title_any_present = !payload.title_en.is_missing() || !payload.title_bn.is_missing();
    if title_any_present {
        let title_has_value = payload.title_en.is_value() || payload.title_bn.is_value();
        if !title_has_value {
            event.is_manual_title = false;
            reset_llm_copy = true;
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
            reset_llm_copy = true;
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
    if reset_llm_copy {
        // Backdate updated_at slightly below the newest member cluster's updated_at so the
        // worker's cluster_updated_newer check triggers LLM re-synthesis on the next tick.
        let max_cl_updated: Option<DateTime<Utc>> = sqlx::query_scalar(
            "SELECT MAX(updated_at) FROM news_clusters WHERE developing_event_id = $1",
        )
        .bind(eid)
        .fetch_one(&mut *tx)
        .await?;
        if let Some(max_ts) = max_cl_updated {
            event.updated_at = event.updated_at.min(max_ts - chrono::Duration::seconds(1));
        }
    }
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

    let auto_after_vec = list_auto_live_event_ids(&mut *tx, &policy).await?;
    let auto_after: HashSet<Uuid> = auto_after_vec.iter().copied().collect();
    let is_public_now = is_event_effective_public(&event, &policy, &auto_after);
    let mut retired_alerts = if !is_public_now {
        let refs = vec![format!("event:{}", event.id)];
        retire_incident_alerts_for_refs(&mut tx, &refs, now_utc).await?
    } else {
        0
    };

    if is_public_now {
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
    } else if was_public
        || (was_visible_anywhere
            && ((!event.is_approved && policy.mode != "open") || event.is_force_retired))
    {
        let retired_status = if matches!(event.status.as_str(), "resolved" | "archived") {
            event.status.as_str()
        } else {
            "archived"
        };
        let retired_payload = json!({
            "id": event.id.to_string(),
            "status": retired_status,
        });
        insert_outbox_event(
            &mut *tx,
            "developing_event_retired",
            event.primary_district_id.as_deref(),
            &affected_dates,
            &retired_payload,
        )
        .await?;
    }

    // In autopilot mode, emit developing_event_retired (and retire alerts) for evicted events
    // and developing_event_upserted for newly promoted backfill events in the top-N window.
    if policy.mode == "autopilot" {
        retired_alerts +=
            emit_autopilot_evictions(&mut tx, &auto_before, &auto_after, event.id, now_utc).await?;

        let promoted_auto_ids: Vec<Uuid> = auto_after_vec
            .iter()
            .filter(|id| **id != event.id && !auto_before.contains(id))
            .copied()
            .collect();
        if !promoted_auto_ids.is_empty() {
            let select_sql = format!(
                "SELECT {RETURNING_EVENT_COLUMNS} FROM developing_events WHERE id = ANY($1)"
            );
            let promoted_rows =
                sqlx::query_as::<_, DevelopingEventRow>(sqlx::AssertSqlSafe(select_sql))
                    .bind(&promoted_auto_ids)
                    .fetch_all(&mut *tx)
                    .await?;
            let promoted_summaries = build_developing_event_summaries(
                &mut tx,
                &state.settings.news_portal_base_url,
                &promoted_rows,
            )
            .await?;
            let offset = bst();
            for (p_ev, p_sum) in promoted_rows.iter().zip(promoted_summaries) {
                let p_dates = vec![
                    p_ev.last_development_at
                        .with_timezone(&offset)
                        .date_naive()
                        .format("%Y-%m-%d")
                        .to_string(),
                ];
                if let Ok(p_val) = serde_json::to_value(&p_sum) {
                    insert_outbox_event(
                        &mut *tx,
                        "developing_event_upserted",
                        p_ev.primary_district_id.as_deref(),
                        &p_dates,
                        &p_val,
                    )
                    .await?;
                }
            }
        }
    }

    let admin_item = to_admin_item(&event, summary, &policy, &auto_after);
    let body_vec = serde_json::to_vec(&admin_item).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize patched developing event summary");
        ApiError::internal("An internal server error occurred.")
    })?;

    tx.commit().await?;
    state.caches.invalidate_events_mutation();
    if retired_alerts > 0 {
        state.caches.alerts_overlay.invalidate_all();
    }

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

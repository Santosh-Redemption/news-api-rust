use std::path::Path;
use std::sync::OnceLock;
use std::time::Duration;

use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use news_api::config::Settings;
use news_api::db::listener::spawn_outbox_listener;
use news_api::db::pool::{create_listener_pool, create_pool};
use news_api::models::map_contract::{
    DevelopingEventDetail, DevelopingEventListResponse, LocationPrecision,
};
use news_api::models::portal_api::ClusterTraceResponse;
use news_api::{AppState, build_app};
use reqwest::Client;
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Serialize tests in this binary that insert into or assert on `realtime_outbox`
/// so concurrent `alert_expired` rows cannot cross-contaminate SSE replay assertions.
fn outbox_test_mutex() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

fn test_settings(admin_api_key: Option<&str>) -> Settings {
    let mut settings = Settings {
        admin_api_key: admin_api_key.unwrap_or_default().to_owned(),
        ..Default::default()
    };
    if let Ok(url) = std::env::var("DATABASE_URL")
        && !url.trim().is_empty()
    {
        settings.database_url = url;
    }
    settings
}

async fn spawn_test_server(admin_api_key: Option<&str>) -> (String, PgPool) {
    let settings = test_settings(admin_api_key);
    let pool = create_pool(&settings)
        .await
        .expect("local ParadeDB must be running on localhost:5433");
    let app = build_app(AppState::new(pool.clone(), settings));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), pool)
}

async fn spawn_test_server_with_listener() -> (String, PgPool, AppState, CancellationToken, JoinHandle<()>)
{
    let settings = test_settings(None);
    let pool = create_pool(&settings)
        .await
        .expect("local ParadeDB must be running on localhost:5433");
    let listener_pool = create_listener_pool(&settings).expect("listener pool");
    let shutdown = CancellationToken::new();
    let state = AppState::with_shutdown(pool.clone(), settings, shutdown.clone());
    let listener_handle = spawn_outbox_listener(
        pool.clone(),
        listener_pool,
        state.caches.clone(),
        state.sse_hub.clone(),
        shutdown.clone(),
    );
    let app = build_app(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().unwrap();
    let server_shutdown = shutdown.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                server_shutdown.cancelled().await;
            })
            .await;
    });
    (
        format!("http://{addr}"),
        pool,
        state,
        shutdown,
        listener_handle,
    )
}

struct ClusterFixture<'a> {
    id: Uuid,
    district_id: Option<&'a str>,
    location_precision: &'a str,
    content_type: &'a str,
    event_time: DateTime<Utc>,
    developing_event_id: Option<Uuid>,
    lon_lat: Option<(f64, f64)>,
    fact_attributions: &'a Value,
}

async fn insert_cluster(pool: &PgPool, fx: &ClusterFixture<'_>) {
    let (lon, lat) = match fx.lon_lat {
        Some((x, y)) => (Some(x), Some(y)),
        None => (None, None),
    };
    sqlx::query(
        r#"
        INSERT INTO news_clusters (
            id,
            developing_event_id,
            district_id,
            location_precision,
            geom,
            category,
            content_type,
            is_travel_alert,
            event_time,
            event_time_confidence,
            published_time,
            headline_en,
            headline_bn,
            summary_en,
            summary_bn,
            corroboration_index,
            coverage_breakdown,
            fact_attributions,
            is_seeded_mock
        )
        VALUES (
            $1, $2, $3, $4,
            CASE WHEN $5::double precision IS NOT NULL AND $6::double precision IS NOT NULL
                THEN ST_SetSRID(ST_MakePoint($5, $6), 4326)
                ELSE NULL
            END,
            'civic', $7, FALSE, $8, 'high', $8,
            'Cutover Test Headline', 'কাটওভার পরীক্ষার শিরোনাম',
            'Cutover test summary.', 'কাটওভার পরীক্ষার সারাংশ।',
            50.00,
            '{"international_count":0,"national_count":1,"local_count":0,"unique_original_count":1,"syndicated_duplicate_count":0}'::jsonb,
            $9, FALSE
        )
        "#,
    )
    .bind(fx.id)
    .bind(fx.developing_event_id)
    .bind(fx.district_id)
    .bind(fx.location_precision)
    .bind(lon)
    .bind(lat)
    .bind(fx.content_type)
    .bind(fx.event_time)
    .bind(fx.fact_attributions)
    .execute(pool)
    .await
    .expect("insert fixture news_cluster");
}

#[tokio::test]
async fn opinion_excluded_from_pins_and_national_banner() {
    let (base, pool) = spawn_test_server(None).await;
    let loc_opinion_id = Uuid::new_v4();
    let nat_opinion_id = Uuid::new_v4();
    let loc_time = DateTime::parse_from_rfc3339("2026-12-10T06:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let nat_time = DateTime::parse_from_rfc3339("2026-12-10T07:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let empty_fa = json!([]);
    let pool_task = pool.clone();

    let outcome = tokio::spawn(async move {
        insert_cluster(
            &pool_task,
            &ClusterFixture {
                id: loc_opinion_id,
                district_id: Some("BD3026"),
                location_precision: "District-wide",
                content_type: "opinion",
                event_time: loc_time,
                developing_event_id: None,
                lon_lat: Some((90.4125, 23.8103)),
                fact_attributions: &empty_fa,
            },
        )
        .await;
        insert_cluster(
            &pool_task,
            &ClusterFixture {
                id: nat_opinion_id,
                district_id: None,
                location_precision: "National",
                content_type: "opinion",
                event_time: nat_time,
                developing_event_id: None,
                lon_lat: None,
                fact_attributions: &empty_fa,
            },
        )
        .await;

        let client = Client::new();

        // Day-slice pins must exclude opinion clusters.
        let pins_resp = client
            .get(format!(
                "{base}/api/v1/pins?overlay=news&mode=day_slice&date=2026-12-10"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(pins_resp.status(), StatusCode::OK);
        let pins_json: Value = pins_resp.json().await.unwrap();
        let feature_ids: Vec<&str> = pins_json["features"]
            .as_array()
            .expect("features array")
            .iter()
            .filter_map(|f| f["id"].as_str())
            .collect();
        assert!(
            !feature_ids.contains(&loc_opinion_id.to_string().as_str()),
            "localized opinion cluster must be excluded from day_slice pins"
        );
        assert!(
            !feature_ids.contains(&nat_opinion_id.to_string().as_str()),
            "national opinion cluster must be excluded from day_slice pins"
        );

        // Pin detail endpoint must 404 with CLUSTER_NOT_FOUND for opinion cluster.
        let detail_resp = client
            .get(format!("{base}/api/v1/pins/news/{loc_opinion_id}"))
            .send()
            .await
            .unwrap();
        assert_eq!(detail_resp.status(), StatusCode::NOT_FOUND);
        let detail_json: Value = detail_resp.json().await.unwrap();
        assert_eq!(detail_json["error"]["code"], "CLUSTER_NOT_FOUND");

        // Default National banner excludes opinion cluster.
        let banner_resp = client
            .get(format!(
                "{base}/api/v1/news/clusters?precision=National&date=2026-12-10"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(banner_resp.status(), StatusCode::OK);
        let banner_json: Value = banner_resp.json().await.unwrap();
        let banner_ids: Vec<&str> = banner_json["items"]
            .as_array()
            .expect("items array")
            .iter()
            .filter_map(|item| item["id"].as_str())
            .collect();
        assert!(
            !banner_ids.contains(&nat_opinion_id.to_string().as_str()),
            "national opinion cluster must be excluded when content_type is omitted"
        );

        // Explicit content_type=opinion includes the national opinion cluster.
        let op_resp = client
            .get(format!(
                "{base}/api/v1/news/clusters?precision=National&date=2026-12-10&content_type=opinion"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(op_resp.status(), StatusCode::OK);
        let op_json: Value = op_resp.json().await.unwrap();
        let op_ids: Vec<&str> = op_json["items"]
            .as_array()
            .expect("items array")
            .iter()
            .filter_map(|item| item["id"].as_str())
            .collect();
        assert!(
            op_ids.contains(&nat_opinion_id.to_string().as_str()),
            "national opinion cluster must be included when content_type=opinion"
        );
    })
    .await;

    let _ = sqlx::query("DELETE FROM news_clusters WHERE id = ANY($1)")
        .bind(vec![loc_opinion_id, nat_opinion_id])
        .execute(&pool)
        .await;

    outcome.expect("opinion_excluded_from_pins_and_national_banner failed");
}

#[tokio::test]
async fn admin_force_retire_expires_incident_alert_and_emits_outbox() {
    let _guard = outbox_test_mutex().lock().await;
    let secret = "cutover-test-force-retire-secret";
    let (base, pool) = spawn_test_server(Some(secret)).await;

    let ev_id = Uuid::new_v4();
    let cluster_id = Uuid::new_v4();
    let alert_id = Uuid::new_v4();
    let now = Utc::now();
    let external_id = format!("event:{ev_id}");
    let pool_assert = pool.clone();

    let outcome = tokio::spawn(async move {
        sqlx::query(
            r#"
            INSERT INTO developing_events (
                id, status, sensitivity_tier, primary_category,
                title_en, title_bn, situation_summary_en, situation_summary_bn,
                primary_district_id, started_at, last_development_at, is_approved, approved_at
            )
            VALUES (
                $1, 'developing', 'trending', 'civic',
                'Cutover Force Retire Event', 'কাটওভার ইভেন্ট',
                'Summary EN', 'সারাংশ বাংলা',
                'BD3026', $2, $2, TRUE, $2
            )
            "#,
        )
        .bind(ev_id)
        .bind(now)
        .execute(&pool_assert)
        .await
        .expect("insert fixture developing_event");

        let empty_fa = json!([]);
        insert_cluster(
            &pool_assert,
            &ClusterFixture {
                id: cluster_id,
                district_id: None,
                location_precision: "National",
                content_type: "news",
                event_time: now,
                developing_event_id: Some(ev_id),
                lon_lat: None,
                fact_attributions: &empty_fa,
            },
        )
        .await;

        sqlx::query(
            r#"
            INSERT INTO alerts (
                id, source_id, external_id, alert_category, severity, urgency, certainty,
                is_high_priority, headline_en, headline_bn, summary_en, summary_bn,
                location_precision, issued_at, is_active
            )
            VALUES (
                $1, 'news-incident-alerts', $2, 'multi_hazard', 'severe', 'immediate', 'observed',
                TRUE, 'Incident Alert EN', 'সতর্কতা বাংলা', 'Alert summary EN', 'সতর্কতা সারাংশ',
                'National', $3, TRUE
            )
            "#,
        )
        .bind(alert_id)
        .bind(&external_id)
        .bind(now)
        .execute(&pool_assert)
        .await
        .expect("insert fixture alert");

        let client = Client::new();
        let resp = client
            .patch(format!("{base}/api/v1/admin/news/events/{ev_id}"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({ "is_force_retired": true }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["status"], "archived");

        let is_active: bool =
            sqlx::query_scalar("SELECT is_active FROM alerts WHERE id = $1")
                .bind(alert_id)
                .fetch_one(&pool_assert)
                .await
                .unwrap();
        assert!(!is_active, "linked incident alert must be deactivated");

        let outbox_count: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)
            FROM realtime_outbox
            WHERE event_type = 'alert_expired'
              AND payload->>'id' = $1
            "#,
        )
        .bind(alert_id.to_string())
        .fetch_one(&pool_assert)
        .await
        .unwrap();
        assert_eq!(
            outbox_count, 1,
            "expected exactly one alert_expired outbox row for retired alert"
        );
    })
    .await;

    let _ = sqlx::query("DELETE FROM realtime_outbox WHERE payload->>'id' = ANY($1)")
        .bind(vec![alert_id.to_string(), ev_id.to_string()])
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM alerts WHERE id = $1")
        .bind(alert_id)
        .execute(&pool)
        .await;
    let _ = sqlx::query(
        "UPDATE developing_events SET root_cluster_id = NULL, latest_cluster_id = NULL WHERE id = $1",
    )
    .bind(ev_id)
    .execute(&pool)
    .await;
    let _ = sqlx::query("DELETE FROM news_clusters WHERE id = $1")
        .bind(cluster_id)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM developing_events WHERE id = $1")
        .bind(ev_id)
        .execute(&pool)
        .await;

    outcome.expect("admin_force_retire_expires_incident_alert_and_emits_outbox failed");
}

#[tokio::test]
async fn sse_last_event_id_replay_channel_isolation_and_live_push() {
    let _guard = outbox_test_mutex().lock().await;
    let (base, pool, state, shutdown, listener_handle) = spawn_test_server_with_listener().await;
    let mut inserted_seqs: Vec<i64> = Vec::new();
    let mut probe_rx = state.sse_hub.subscribe();

    let outcome = {
        let pool_inner = pool.clone();
        let mut seqs_inner = Vec::new();
        let res = tokio::spawn(async move {
            // Confirm background PgListener is connected and receiving NOTIFY news_events
            // before capturing the replay baseline `max_seq`.
            let warmup_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                let probe_seq: i64 = sqlx::query_scalar(
                    r#"
                    INSERT INTO realtime_outbox (event_type, district_id, affected_dates, payload)
                    VALUES ('cluster_removed', NULL, '{}'::text[], $1)
                    RETURNING seq
                    "#,
                )
                .bind(json!({ "probe": true }))
                .fetch_one(&pool_inner)
                .await
                .unwrap();
                seqs_inner.push(probe_seq);

                if tokio::time::timeout(Duration::from_millis(100), async {
                    loop {
                        match probe_rx.recv().await {
                            Ok(ev) if ev.seq == probe_seq => return true,
                            Ok(_) => continue,
                            Err(_) => return false,
                        }
                    }
                })
                .await
                .unwrap_or(false)
                {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < warmup_deadline,
                    "background PgListener did not become ready within 5s"
                );
            }

            let max_seq: i64 =
                sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0)::bigint FROM realtime_outbox")
                    .fetch_one(&pool_inner)
                    .await
                    .unwrap();

            let seq_low: i64 = sqlx::query_scalar(
                r#"
                INSERT INTO realtime_outbox (event_type, district_id, affected_dates, payload)
                VALUES ('alert_upserted', NULL, '{}'::text[], $1)
                RETURNING seq
                "#,
            )
            .bind(json!({ "id": "cutover-sse-low", "is_high_priority": false }))
            .fetch_one(&pool_inner)
            .await
            .unwrap();
            seqs_inner.push(seq_low);

            let seq_high: i64 = sqlx::query_scalar(
                r#"
                INSERT INTO realtime_outbox (event_type, district_id, affected_dates, payload)
                VALUES ('alert_upserted', NULL, '{}'::text[], $1)
                RETURNING seq
                "#,
            )
            .bind(json!({ "id": "cutover-sse-high", "is_high_priority": true }))
            .fetch_one(&pool_inner)
            .await
            .unwrap();
            seqs_inner.push(seq_high);

            let client = Client::new();
            let mut sse_resp = client
                .get(format!("{base}/api/v1/events/stream?channels=alerts:high"))
                .header("Last-Event-ID", format!("{max_seq}-0"))
                .send()
                .await
                .unwrap();
            assert_eq!(sse_resp.status(), StatusCode::OK);

            let mut buf = String::new();
            let high_marker = format!("id: {seq_high}\n");
            let replay_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            while tokio::time::Instant::now() < replay_deadline && !buf.contains(&high_marker) {
                match tokio::time::timeout(Duration::from_millis(500), sse_resp.chunk()).await {
                    Ok(Ok(Some(chunk))) => buf.push_str(&String::from_utf8_lossy(&chunk)),
                    _ => break,
                }
            }
            assert!(
                buf.starts_with(": connected\n\n"),
                "stream must start with ': connected\\n\\n', got: {buf:?}"
            );
            assert!(
                buf.contains(&high_marker),
                "expected replayed seq_high ({seq_high}), got: {buf:?}"
            );

            // Insert a live high-priority alert row (trigger emits NOTIFY news_events).
            let seq_live: i64 = sqlx::query_scalar(
                r#"
                INSERT INTO realtime_outbox (event_type, district_id, affected_dates, payload)
                VALUES ('alert_upserted', NULL, '{}'::text[], $1)
                RETURNING seq
                "#,
            )
            .bind(json!({ "id": "cutover-sse-live", "is_high_priority": true }))
            .fetch_one(&pool_inner)
            .await
            .unwrap();
            seqs_inner.push(seq_live);

            let live_marker = format!("id: {seq_live}\n");
            let live_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            while tokio::time::Instant::now() < live_deadline && !buf.contains(&live_marker) {
                match tokio::time::timeout(Duration::from_millis(500), sse_resp.chunk()).await {
                    Ok(Ok(Some(chunk))) => buf.push_str(&String::from_utf8_lossy(&chunk)),
                    _ => break,
                }
            }

            let frames: Vec<&str> = buf
                .split("\n\n")
                .filter(|f| !f.is_empty() && !f.starts_with(':'))
                .collect();
            let low_marker = format!("id: {seq_low}\n");
            assert_eq!(
                frames.iter().filter(|f| f.starts_with(&low_marker)).count(),
                0,
                "alerts:high stream must not emit low-priority alert {seq_low}; frames: {frames:?}"
            );
            assert_eq!(
                frames.iter().filter(|f| f.starts_with(&high_marker)).count(),
                1,
                "replayed seq_high ({seq_high}) must not be duplicated; frames: {frames:?}"
            );
            assert_eq!(
                frames.iter().filter(|f| f.starts_with(&live_marker)).count(),
                1,
                "expected single live push frame for seq_live ({seq_live}); frames: {frames:?}"
            );

            seqs_inner
        })
        .await;
        if let Ok(seqs) = &res {
            inserted_seqs.extend(seqs.iter().copied());
        }
        res
    };

    shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(2), listener_handle).await;

    // Clean up exact inserted outbox rows; also sweep synthetic probe/test IDs in case of mid-test panic.
    if !inserted_seqs.is_empty() {
        let _ = sqlx::query("DELETE FROM realtime_outbox WHERE seq = ANY($1)")
            .bind(&inserted_seqs)
            .execute(&pool)
            .await;
    }
    let _ = sqlx::query(
        r#"
        DELETE FROM realtime_outbox
        WHERE payload->>'probe' = 'true'
           OR payload->>'id' IN ('cutover-sse-low', 'cutover-sse-high', 'cutover-sse-live')
        "#,
    )
    .execute(&pool)
    .await;

    outcome.expect("sse_last_event_id_replay_channel_isolation_and_live_push failed");
}

#[tokio::test]
async fn cluster_merge_redirect_and_trace_verbatim_bangla_quotes() {
    let (base, pool) = spawn_test_server(None).await;
    let surv_id = Uuid::new_v4();
    let merged_id = Uuid::new_v4();
    let article_id = Uuid::new_v4();
    let quote = "২৪ ঘণ্টায় ৫ জন আহত";
    let event_time = DateTime::parse_from_rfc3339("2026-12-10T04:15:30Z")
        .unwrap()
        .with_timezone(&Utc);
    let fact_attributions = json!([
        {
            "claim_en": "Five injured in 24 hours",
            "claim_bn": "২৪ ঘণ্টায় ৫ জন আহত",
            "outlet_ids": ["prothom_alo"],
            "evidence": [
                {
                    "article_id": article_id.to_string(),
                    "outlet_id": "prothom_alo",
                    "outlet_name_en": "Prothom Alo",
                    "outlet_name_bn": "প্রথম আলো",
                    "outlet_scope": "national",
                    "verbatim_quote": quote,
                    "article_url": "https://example.com/cutover-article",
                    "published_time": "2026-12-10T04:15:30Z"
                }
            ]
        }
    ]);

    let pool_task = pool.clone();
    let outcome = tokio::spawn(async move {
        insert_cluster(
            &pool_task,
            &ClusterFixture {
                id: surv_id,
                district_id: Some("BD3026"),
                location_precision: "District-wide",
                content_type: "news",
                event_time,
                developing_event_id: None,
                lon_lat: Some((90.4125, 23.8103)),
                fact_attributions: &fact_attributions,
            },
        )
        .await;

        sqlx::query(
            "INSERT INTO cluster_merges (absorbed_cluster_id, survivor_cluster_id) VALUES ($1, $2)",
        )
        .bind(merged_id)
        .bind(surv_id)
        .execute(&pool_task)
        .await
        .expect("insert fixture cluster_merges");

        let client = Client::new();

        // Pin detail follows merge redirect and strips evidence arrays.
        let pin_resp = client
            .get(format!("{base}/api/v1/pins/news/{merged_id}"))
            .send()
            .await
            .unwrap();
        assert_eq!(pin_resp.status(), StatusCode::OK);
        let pin_json: Value = pin_resp.json().await.unwrap();
        assert_eq!(pin_json["id"], surv_id.to_string());
        let fa_list = pin_json["fact_attributions"]
            .as_array()
            .expect("fact_attributions array");
        assert_eq!(fa_list.len(), 1);
        assert!(
            fa_list[0].get("evidence").is_none(),
            "public pin detail must strip evidence key from fact_attributions"
        );

        // Trace endpoint follows merge redirect and preserves verbatim Bangla quotes + BST time.
        let trace_resp = client
            .get(format!("{base}/api/v1/news/clusters/{merged_id}/trace"))
            .send()
            .await
            .unwrap();
        assert_eq!(trace_resp.status(), StatusCode::OK);
        let trace: ClusterTraceResponse = trace_resp.json().await.unwrap();
        assert_eq!(trace.cluster.id, surv_id.to_string());
        assert_eq!(trace.fact_attributions_detailed.len(), 1);
        assert_eq!(trace.fact_attributions_detailed[0].evidence.len(), 1);
        let ev = &trace.fact_attributions_detailed[0].evidence[0];
        assert_eq!(ev.verbatim_quote, quote);
        assert_eq!(ev.published_time, "2026-12-10T10:15:30+06:00");
    })
    .await;

    let _ = sqlx::query("DELETE FROM cluster_merges WHERE absorbed_cluster_id = $1")
        .bind(merged_id)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM news_clusters WHERE id = $1")
        .bind(surv_id)
        .execute(&pool)
        .await;

    outcome.expect("cluster_merge_redirect_and_trace_verbatim_bangla_quotes failed");
}

#[test]
fn developing_events_mock_contract_json_parity() {
    let mocks_dir =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../master_plan/contracts/news_map/mocks");
    let list_path = mocks_dir.join("developing_events_list.json");
    let detail_path = mocks_dir.join("developing_event_detail.json");

    if !list_path.exists() || !detail_path.exists() {
        eprintln!(
            "Skipping developing_events_mock_contract_json_parity: mock files not found at {}",
            mocks_dir.display()
        );
        return;
    }

    let list_raw = std::fs::read_to_string(&list_path).expect("read developing_events_list.json");
    let detail_raw =
        std::fs::read_to_string(&detail_path).expect("read developing_event_detail.json");

    let list: DevelopingEventListResponse =
        serde_json::from_str(&list_raw).expect("deserialize DevelopingEventListResponse");
    let detail: DevelopingEventDetail =
        serde_json::from_str(&detail_raw).expect("deserialize DevelopingEventDetail");

    assert_eq!(list.timezone, "Asia/Dhaka");
    let spotlight = list
        .spotlight_event
        .as_ref()
        .expect("spotlight_event must be Some");
    assert_eq!(spotlight.id, detail.summary.id);
    assert!(
        detail.developments.iter().any(|step| {
            step.cluster.location_precision == LocationPrecision::National
                && step.cluster.coordinates.is_none()
        }),
        "expected at least one National step with coordinates == None"
    );
}

#[tokio::test]
async fn approval_gate_hides_unapproved_and_force_retired_and_drives_admin_lifecycle() {
    let _guard = outbox_test_mutex().lock().await;
    let secret = "cutover-approval-gate-secret";
    let (base_no_auth, pool) = spawn_test_server(None).await;
    let (base, _) = spawn_test_server(Some(secret)).await;
    let client = Client::new();

    // Admin list fail-closed auth checks
    let disabled_resp = client
        .get(format!("{base_no_auth}/api/v1/admin/news/events"))
        .send()
        .await
        .unwrap();
    assert_eq!(disabled_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        disabled_resp.headers().get("cache-control").and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let disabled_body: Value = disabled_resp.json().await.unwrap();
    assert_eq!(disabled_body["error"]["code"], "ADMIN_DISABLED");

    let unauth_resp = client
        .get(format!("{base}/api/v1/admin/news/events"))
        .header("Authorization", "Bearer bad-key")
        .send()
        .await
        .unwrap();
    assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        unauth_resp.headers().get("cache-control").and_then(|v| v.to_str().ok()),
        Some("no-store")
    );

    let ev_id = Uuid::new_v4();
    let cluster_id = Uuid::new_v4();
    let alert_id = Uuid::new_v4();
    let now = Utc::now();
    let ext_id = format!("event:{ev_id}");
    let unique_title = format!("Approval Gate Event {}", ev_id.simple());
    let max_seq_before: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0) FROM realtime_outbox")
        .fetch_one(&pool)
        .await
        .unwrap();

    let pool_t = pool.clone();
    let title_t = unique_title.clone();
    let outcome = tokio::spawn(async move {
        // Seed an unapproved developing event + cluster + incident alert
        sqlx::query(
            r#"
            INSERT INTO developing_events (
                id, status, sensitivity_tier, primary_category,
                title_en, title_bn, situation_summary_en, situation_summary_bn,
                primary_district_id, started_at, last_development_at, is_approved
            )
            VALUES (
                $1, 'developing', 'crisis', 'civic',
                $2, 'অনুমোদন পরীক্ষা', 'Summary EN', 'সারাংশ বাংলা',
                'BD3026', $3, $3, FALSE
            )
            "#,
        )
        .bind(ev_id)
        .bind(&title_t)
        .bind(now)
        .execute(&pool_t)
        .await
        .expect("insert unapproved developing_event");

        let empty_fa = json!([]);
        insert_cluster(
            &pool_t,
            &ClusterFixture {
                id: cluster_id,
                district_id: None,
                location_precision: "National",
                content_type: "news",
                event_time: now,
                developing_event_id: Some(ev_id),
                lon_lat: None,
                fact_attributions: &empty_fa,
            },
        )
        .await;

        sqlx::query(
            r#"
            INSERT INTO alerts (
                id, source_id, external_id, alert_category, severity, urgency, certainty,
                is_high_priority, headline_en, headline_bn, summary_en, summary_bn,
                location_precision, issued_at, is_active
            )
            VALUES (
                $1, 'news-incident-alerts', $2, 'multi_hazard', 'severe', 'immediate', 'observed',
                TRUE, 'Alert EN', 'সতর্কতা', 'Alert summary EN', 'সতর্কতা সারাংশ',
                'National', $3, TRUE
            )
            "#,
        )
        .bind(alert_id)
        .bind(&ext_id)
        .bind(now)
        .execute(&pool_t)
        .await
        .expect("insert alert");

        let id_str = ev_id.to_string();

        // 1. Unapproved event is hidden from all public endpoints
        let list_val: Value = client
            .get(format!("{base}/api/v1/news/events?include_recent=true&limit=50"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(!list_val.to_string().contains(&id_str));

        let detail_resp = client
            .get(format!("{base}/api/v1/news/events/{ev_id}"))
            .send()
            .await
            .unwrap();
        assert_eq!(detail_resp.status(), StatusCode::NOT_FOUND);

        let dev_only: Value = client
            .get(format!("{base}/api/v1/news/clusters?developing_only=true&limit=50"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(!dev_only.to_string().contains(&cluster_id.to_string()));

        // 2. Admin list returns pending event + no-store + counts
        let admin_list_resp = client
            .get(format!("{base}/api/v1/admin/news/events?review_state=pending&q={}", ev_id.simple()))
            .header("Authorization", format!("Bearer {secret}"))
            .send()
            .await
            .unwrap();
        assert_eq!(admin_list_resp.status(), StatusCode::OK);
        assert_eq!(
            admin_list_resp.headers().get("cache-control").and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
        let admin_list: Value = admin_list_resp.json().await.unwrap();
        assert!(admin_list["counts"]["pending"].as_i64().unwrap() >= 1);
        assert_eq!(admin_list["items"].as_array().unwrap().len(), 1);
        assert_eq!(admin_list["items"][0]["id"], id_str);
        assert_eq!(admin_list["items"][0]["is_approved"], false);

        // 3. Patching unapproved event without approving emits zero public outbox rows
        let silent_patch = client
            .patch(format!("{base}/api/v1/admin/news/events/{ev_id}"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({ "title_en": format!("{title_t} Updated") }))
            .send()
            .await
            .unwrap();
        assert_eq!(silent_patch.status(), StatusCode::OK);
        let silent_outbox: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM realtime_outbox WHERE seq > $1 AND event_type LIKE 'developing_event_%'",
        )
        .bind(max_seq_before)
        .fetch_one(&pool_t)
        .await
        .unwrap();
        assert_eq!(silent_outbox, 0);

        // 4. Approve + pin makes it public and emits developing_event_upserted
        let approve_resp = client
            .patch(format!("{base}/api/v1/admin/news/events/{ev_id}"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({ "is_approved": true, "is_pinned_spotlight": true }))
            .send()
            .await
            .unwrap();
        assert_eq!(approve_resp.status(), StatusCode::OK);
        let approved_body: Value = approve_resp.json().await.unwrap();
        assert_eq!(approved_body["is_approved"], true);
        assert_eq!(approved_body["is_pinned_spotlight"], true);
        assert!(approved_body["approved_at"].is_string());

        let pub_detail = client
            .get(format!("{base}/api/v1/news/events/{ev_id}"))
            .send()
            .await
            .unwrap();
        assert_eq!(pub_detail.status(), StatusCode::OK);

        let upserted_cnt: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM realtime_outbox WHERE seq > $1 AND event_type = 'developing_event_upserted' AND payload->>'id' = $2",
        )
        .bind(max_seq_before)
        .bind(&id_str)
        .fetch_one(&pool_t)
        .await
        .unwrap();
        assert_eq!(upserted_cnt, 1);

        // 5. Unapprove hides event, unpins it, retires linked alert, emits developing_event_retired
        let unapprove_resp = client
            .patch(format!("{base}/api/v1/admin/news/events/{ev_id}"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({ "is_approved": false }))
            .send()
            .await
            .unwrap();
        assert_eq!(unapprove_resp.status(), StatusCode::OK);
        let unapproved_body: Value = unapprove_resp.json().await.unwrap();
        assert_eq!(unapproved_body["is_approved"], false);
        assert_eq!(unapproved_body["is_pinned_spotlight"], false);

        let alert_active: bool = sqlx::query_scalar("SELECT is_active FROM alerts WHERE id = $1")
            .bind(alert_id)
            .fetch_one(&pool_t)
            .await
            .unwrap();
        assert!(!alert_active);

        let retired_cnt: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM realtime_outbox WHERE seq > $1 AND event_type = 'developing_event_retired' AND payload->>'id' = $2",
        )
        .bind(max_seq_before)
        .bind(&id_str)
        .fetch_one(&pool_t)
        .await
        .unwrap();
        assert_eq!(retired_cnt, 1);

        // 6. Approve then force-retire -> hidden from BOTH active and include_recent=true
        let _ = client
            .patch(format!("{base}/api/v1/admin/news/events/{ev_id}"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({ "is_approved": true, "is_force_retired": true }))
            .send()
            .await
            .unwrap();

        let after_retire: Value = client
            .get(format!("{base}/api/v1/news/events?include_recent=true&limit=50"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(!after_retire.to_string().contains(&id_str));

        // 8. PATCH rejects whitespace-only title and keeps status='archived' when force-retired
        let blank_patch = client
            .patch(format!("{base}/api/v1/admin/news/events/{ev_id}"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({ "title_en": "   " }))
            .send()
            .await
            .unwrap();
        assert_eq!(blank_patch.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            blank_patch.headers().get("cache-control").and_then(|v| v.to_str().ok()),
            Some("no-store")
        );

        let inv_patch: Value = client
            .patch(format!("{base}/api/v1/admin/news/events/{ev_id}"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({ "status": "developing" }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(inv_patch["is_force_retired"], true);
        assert_eq!(inv_patch["status"], "archived");

        // 9. GET admin list filters (review_state=retired, tier, ILIKE wildcard escaping)
        let retired_list: Value = client
            .get(format!(
                "{base}/api/v1/admin/news/events?review_state=retired&tier=crisis&q={}",
                ev_id.simple()
            ))
            .header("Authorization", format!("Bearer {secret}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(retired_list["items"].as_array().unwrap().len(), 1);
        assert_eq!(retired_list["items"][0]["id"], id_str);

        let wildcard_miss: Value = client
            .get(format!(
                "{base}/api/v1/admin/news/events?review_state=all&q=%25_\\\\"
            ))
            .header("Authorization", format!("Bearer {secret}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(wildcard_miss["items"].as_array().unwrap().len(), 0);

        // 10. Pin hydration & cluster trace/thread hide unapproved sibling cluster
        let sibling_cl_id = Uuid::new_v4();
        let empty_fa2 = json!([]);
        insert_cluster(
            &pool_t,
            &ClusterFixture {
                id: sibling_cl_id,
                district_id: Some("BD3026"),
                location_precision: "District-wide",
                content_type: "news",
                event_time: now,
                developing_event_id: Some(ev_id),
                lon_lat: Some((90.4125, 23.8103)),
                fact_attributions: &empty_fa2,
            },
        )
        .await;

        let pin_hidden: Value = client
            .get(format!("{base}/api/v1/pins/news/{sibling_cl_id}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(pin_hidden.get("developing_event_id").is_none());

        let trace_hidden: Value = client
            .get(format!("{base}/api/v1/news/clusters/{sibling_cl_id}/trace"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(trace_hidden["developing_event"].is_null());
        assert!(!trace_hidden["thread_clusters"].to_string().contains(&cluster_id.to_string()));

        // RRF search & facets with developing_only=true exclude unapproved/force-retired event
        let rrf_hidden: Value = client
            .get(format!(
                "{base}/api/v1/news/clusters?q=Cutover&developing_only=true&limit=50"
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(!rrf_hidden.to_string().contains(&sibling_cl_id.to_string()));

        let facets_hidden: Value = client
            .get(format!("{base}/api/v1/news/facets?developing_only=true"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(facets_hidden.is_object());

        // Restore + approve -> pin hydration and trace now show developing_event
        let _ = client
            .patch(format!("{base}/api/v1/admin/news/events/{ev_id}"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({ "is_force_retired": false, "status": "developing", "is_approved": true }))
            .send()
            .await
            .unwrap();

        let pin_visible: Value = client
            .get(format!("{base}/api/v1/pins/news/{sibling_cl_id}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(pin_visible["developing_event_id"], id_str);

        let trace_visible: Value = client
            .get(format!("{base}/api/v1/news/clusters/{sibling_cl_id}/trace"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(trace_visible["developing_event"]["id"], id_str);
        assert!(trace_visible["thread_clusters"].to_string().contains(&cluster_id.to_string()));

        // 11. POST with is_approved=false, is_pinned_spotlight=true creates unapproved unpinned event silently
        let post_cl_id = Uuid::new_v4();
        let empty_fa3 = json!([]);
        insert_cluster(
            &pool_t,
            &ClusterFixture {
                id: post_cl_id,
                district_id: None,
                location_precision: "National",
                content_type: "news",
                event_time: now,
                developing_event_id: None,
                lon_lat: None,
                fact_attributions: &empty_fa3,
            },
        )
        .await;
        let max_seq_post: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0) FROM realtime_outbox")
            .fetch_one(&pool_t)
            .await
            .unwrap();
        let post_resp = client
            .post(format!("{base}/api/v1/admin/news/events"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({
                "cluster_ids": [post_cl_id],
                "sensitivity_tier": "trending",
                "is_approved": false,
                "is_pinned_spotlight": true,
                "title_en": "Draft Created Unapproved"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(post_resp.status(), StatusCode::CREATED);
        let post_body: Value = post_resp.json().await.unwrap();
        let post_ev_id: Uuid = post_body["id"].as_str().unwrap().parse().unwrap();
        assert_eq!(post_body["is_approved"], false);
        assert_eq!(post_body["is_pinned_spotlight"], false);

        let post_outbox: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM realtime_outbox WHERE seq > $1 AND event_type LIKE 'developing_event_%'",
        )
        .bind(max_seq_post)
        .fetch_one(&pool_t)
        .await
        .unwrap();
        assert_eq!(post_outbox, 0);

        let _ = sqlx::query("UPDATE news_clusters SET developing_event_id = NULL WHERE id = $1")
            .bind(post_cl_id)
            .execute(&pool_t)
            .await;
        let _ = sqlx::query("DELETE FROM news_clusters WHERE id = ANY($1)")
            .bind(vec![sibling_cl_id, post_cl_id])
            .execute(&pool_t)
            .await;
        let _ = sqlx::query("DELETE FROM developing_events WHERE id = $1")
            .bind(post_ev_id)
            .execute(&pool_t)
            .await;
    })
    .await;

    let _ = sqlx::query("DELETE FROM realtime_outbox WHERE seq > $1")
        .bind(max_seq_before)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM alerts WHERE id = $1")
        .bind(alert_id)
        .execute(&pool)
        .await;
    let _ = sqlx::query(
        "UPDATE developing_events SET root_cluster_id = NULL, latest_cluster_id = NULL WHERE id = $1",
    )
    .bind(ev_id)
    .execute(&pool)
    .await;
    let _ = sqlx::query("DELETE FROM news_clusters WHERE id = $1")
        .bind(cluster_id)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM developing_events WHERE id = $1")
        .bind(ev_id)
        .execute(&pool)
        .await;

    outcome.expect("approval_gate_hides_unapproved_and_force_retired_and_drives_admin_lifecycle failed");
}

#[tokio::test]
async fn publishing_policy_manual_autopilot_open_roundtrip_and_preview() {
    let _guard = outbox_test_mutex().lock().await;
    let secret = "cutover-policy-secret";
    let (base, pool) = spawn_test_server(Some(secret)).await;
    let client = Client::new();
    let now = Utc::now();

    let ev_approved = Uuid::new_v4();
    let ev_crisis_hi = Uuid::new_v4();
    let ev_crisis_runner_up = Uuid::new_v4();
    let ev_trend = Uuid::new_v4();
    let ev_retired = Uuid::new_v4();
    let cl_crisis_hi = Uuid::new_v4();
    let cl_trend = Uuid::new_v4();
    let alert_crisis_hi = Uuid::new_v4();
    let alert_runner_up = Uuid::new_v4();
    let all_evs = vec![
        ev_approved,
        ev_crisis_hi,
        ev_crisis_runner_up,
        ev_trend,
        ev_retired,
    ];
    let all_clusters = vec![cl_crisis_hi, cl_trend];
    let all_alerts = vec![alert_crisis_hi, alert_runner_up];
    let fixture_articles: Vec<Uuid> = (0..4).map(|_| Uuid::new_v4()).collect();
    let fixture_articles_cleanup = fixture_articles.clone();
    let max_seq_before: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0) FROM realtime_outbox")
        .fetch_one(&pool)
        .await
        .unwrap();

    let pool_t = pool.clone();
    let outcome = tokio::spawn(async move {
        for (id, tier, corr, srcs, score, approved, force_retired, status) in [
            (ev_approved, "trending", 50.0_f64, 2, 100.0_f64, true, false, "developing"),
            (ev_crisis_hi, "crisis", 88.0_f64, 6, 99999.0_f64, false, false, "developing"),
            (ev_crisis_runner_up, "crisis", 84.0_f64, 5, 500.0_f64, false, false, "monitoring"),
            (ev_trend, "trending", 92.0_f64, 7, 99998.0_f64, false, false, "developing"),
            (ev_retired, "crisis", 95.0_f64, 9, 99999.5_f64, false, true, "archived"),
        ] {
            sqlx::query(
                r#"
                INSERT INTO developing_events (
                    id, status, sensitivity_tier, primary_category,
                    title_en, title_bn, situation_summary_en, situation_summary_bn,
                    primary_district_id, started_at, last_development_at,
                    max_corroboration_index, unique_original_sources_count, spotlight_score,
                    is_approved, is_force_retired
                )
                VALUES (
                    $1, $8, $2, 'civic',
                    $9, 'নীতি পরীক্ষা', 'Summary EN', 'সারাংশ বাংলা',
                    'BD3026', $3, $3, $4, $5, $6, $7, $10
                )
                "#,
            )
            .bind(id)
            .bind(tier)
            .bind(now)
            .bind(rust_decimal::Decimal::from_f64_retain(corr).unwrap())
            .bind(srcs)
            .bind(rust_decimal::Decimal::from_f64_retain(score).unwrap())
            .bind(approved)
            .bind(status)
            .bind(format!("Policy Test {id}"))
            .bind(force_retired)
            .execute(&pool_t)
            .await
            .expect("insert policy fixture event");
        }

        let empty_fa = json!([]);
        insert_cluster(
            &pool_t,
            &ClusterFixture {
                id: cl_crisis_hi,
                district_id: Some("BD3026"),
                location_precision: "District-wide",
                content_type: "news",
                event_time: now,
                developing_event_id: Some(ev_crisis_hi),
                lon_lat: Some((90.4125, 23.8103)),
                fact_attributions: &empty_fa,
            },
        )
        .await;
        sqlx::query("UPDATE news_clusters SET corroboration_index = 88.00 WHERE id = $1")
            .bind(cl_crisis_hi)
            .execute(&pool_t)
            .await
            .expect("set cl_crisis_hi corroboration_index");
        let outlet_ids: Vec<String> =
            sqlx::query_scalar("SELECT id FROM outlets ORDER BY id ASC LIMIT 4")
                .fetch_all(&pool_t)
                .await
                .expect("fetch 4 outlets");
        assert_eq!(outlet_ids.len(), 4, "need at least 4 seeded outlets");
        for (aid, oid) in fixture_articles.iter().zip(outlet_ids.iter()) {
            sqlx::query(
                r#"
                INSERT INTO news_articles (
                    id, outlet_id, url, title, title_norm, body, body_norm,
                    language, published_time, minhash_sig, cluster_id, is_wire_duplicate
                )
                VALUES (
                    $1, $2, $3, 'Policy Fixture', 'policy fixture', 'Body text', 'body text',
                    'en', $4, $5, $6, FALSE
                )
                "#,
            )
            .bind(aid)
            .bind(oid)
            .bind(format!("https://example.test/policy-fixture/{aid}"))
            .bind(now)
            .bind(vec![0u8; 8])
            .bind(cl_crisis_hi)
            .execute(&pool_t)
            .await
            .expect("insert fixture news_article");
        }
        insert_cluster(
            &pool_t,
            &ClusterFixture {
                id: cl_trend,
                district_id: Some("BD3026"),
                location_precision: "District-wide",
                content_type: "news",
                event_time: now,
                developing_event_id: Some(ev_trend),
                lon_lat: Some((90.4125, 23.8103)),
                fact_attributions: &empty_fa,
            },
        )
        .await;

        for (alert_id, ev_id) in [
            (alert_crisis_hi, ev_crisis_hi),
            (alert_runner_up, ev_crisis_runner_up),
        ] {
            sqlx::query(
                r#"
                INSERT INTO alerts (
                    id, source_id, external_id, alert_category, severity, urgency, certainty,
                    is_high_priority, headline_en, headline_bn, summary_en, summary_bn,
                    location_precision, issued_at, is_active
                )
                VALUES (
                    $1, 'news-incident-alerts', $2, 'multi_hazard', 'severe', 'immediate', 'observed',
                    TRUE, 'Policy Alert EN', 'নীতি সতর্কতা', 'Summary EN', 'সারাংশ',
                    'National', $3, TRUE
                )
                "#,
            )
            .bind(alert_id)
            .bind(format!("event:{ev_id}"))
            .bind(now)
            .execute(&pool_t)
            .await
            .expect("insert policy alert");
        }

        // 1. Default GET policy
        let get_pol: Value = client
            .get(format!("{base}/api/v1/admin/news/events/policy"))
            .header("Authorization", format!("Bearer {secret}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(get_pol["policy"]["mode"], "manual");

        // 2. Auth and validation errors on PATCH /policy
        let wrong_key = client
            .patch(format!("{base}/api/v1/admin/news/events/policy"))
            .header("Authorization", "Bearer wrong-key")
            .json(&json!({ "mode": "open" }))
            .send()
            .await
            .unwrap();
        assert_eq!(wrong_key.status(), StatusCode::UNAUTHORIZED);

        for invalid_body in [
            json!({ "mode": "bogus" }),
            json!({ "min_corroboration": 101 }),
            json!({ "min_corroboration": -1 }),
            json!({ "min_sources": 0 }),
            json!({ "max_auto_live": 51 }),
        ] {
            let bad = client
                .patch(format!("{base}/api/v1/admin/news/events/policy"))
                .header("Authorization", format!("Bearer {secret}"))
                .json(&invalid_body)
                .send()
                .await
                .unwrap();
            assert_eq!(bad.status(), StatusCode::BAD_REQUEST, "expected 400 for {invalid_body}");
        }

        // 3. Preview autopilot (crisis only, cap 1) does NOT persist
        let preview_resp = client
            .post(format!("{base}/api/v1/admin/news/events/policy/preview"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({
                "mode": "autopilot",
                "allow_crisis": true,
                "allow_trending": false,
                "min_corroboration": 75,
                "min_sources": 4,
                "max_auto_live": 1
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(preview_resp.status(), StatusCode::OK);
        let preview_body: Value = preview_resp.json().await.unwrap();
        assert_eq!(preview_body["preview"]["auto_live"], 1);

        let still_manual: String =
            sqlx::query_scalar("SELECT mode FROM developing_event_policy WHERE id = 1")
                .fetch_one(&pool_t)
                .await
                .unwrap();
        assert_eq!(still_manual, "manual");

        // 4. Apply autopilot (cap 1) -> ev_crisis_hi live across list/detail/pin/clusters/facets/trace
        let patch_auto: Value = client
            .patch(format!("{base}/api/v1/admin/news/events/policy"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({
                "mode": "autopilot",
                "allow_crisis": true,
                "allow_trending": false,
                "min_corroboration": 75,
                "min_sources": 4,
                "max_auto_live": 1
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(patch_auto["policy"]["mode"], "autopilot");

        let pub_list_auto: Value = client
            .get(format!("{base}/api/v1/news/events?limit=50"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let auto_str = pub_list_auto.to_string();
        assert!(auto_str.contains(&ev_approved.to_string()));
        assert!(auto_str.contains(&ev_crisis_hi.to_string()));
        assert!(!auto_str.contains(&ev_crisis_runner_up.to_string()));
        assert!(!auto_str.contains(&ev_trend.to_string()));
        assert!(!auto_str.contains(&ev_retired.to_string()));

        assert_eq!(
            client
                .get(format!("{base}/api/v1/news/events/{ev_crisis_hi}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            client
                .get(format!("{base}/api/v1/news/events/{ev_trend}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );

        let pin_auto: Value = client
            .get(format!("{base}/api/v1/pins/news/{cl_crisis_hi}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(pin_auto["developing_event_id"], ev_crisis_hi.to_string());

        let clusters_auto: Value = client
            .get(format!("{base}/api/v1/news/clusters?developing_only=true&limit=50"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let clusters_auto_str = clusters_auto.to_string();
        assert!(clusters_auto_str.contains(&cl_crisis_hi.to_string()));
        assert!(!clusters_auto_str.contains(&cl_trend.to_string()));

        let facets_auto: Value = client
            .get(format!("{base}/api/v1/news/facets?developing_only=true"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let facets_auto_total = facets_auto["total_count"].as_i64().unwrap();
        assert!(facets_auto_total >= 1);

        let trace_hi_auto: Value = client
            .get(format!("{base}/api/v1/news/clusters/{cl_crisis_hi}/trace"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(trace_hi_auto["developing_event"]["id"], ev_crisis_hi.to_string());

        let trace_trend_auto: Value = client
            .get(format!("{base}/api/v1/news/clusters/{cl_trend}/trace"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(trace_trend_auto["developing_event"].is_null());

        let admin_live_auto: Value = client
            .get(format!("{base}/api/v1/admin/news/events?review_state=live&limit=50"))
            .header("Authorization", format!("Bearer {secret}"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(admin_live_auto["counts"]["auto_live"], 1);
        let auto_item = admin_live_auto["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["id"] == ev_crisis_hi.to_string())
            .expect("auto-live crisis event must appear in Live tab");
        assert_eq!(auto_item["is_effective_live"], true);
        assert_eq!(auto_item["live_reason"], "autopilot");
        assert_eq!(auto_item["is_approved"], false);

        // 5. Autopilot backfill + eviction via PATCH /{event_id}
        let max_seq_bf: i64 =
            sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0) FROM realtime_outbox")
                .fetch_one(&pool_t)
                .await
                .unwrap();
        let retire_hi = client
            .patch(format!("{base}/api/v1/admin/news/events/{ev_crisis_hi}"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({ "is_force_retired": true }))
            .send()
            .await
            .unwrap();
        assert_eq!(retire_hi.status(), StatusCode::OK);

        let backfill_cnt: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM realtime_outbox WHERE seq > $1 AND event_type = 'developing_event_upserted' AND payload->>'id' = $2",
        )
        .bind(max_seq_bf)
        .bind(ev_crisis_runner_up.to_string())
        .fetch_one(&pool_t)
        .await
        .unwrap();
        assert!(backfill_cnt >= 1, "backfill must emit developing_event_upserted for runner-up");

        let hi_alert_after_retire: bool =
            sqlx::query_scalar("SELECT is_active FROM alerts WHERE id = $1")
                .bind(alert_crisis_hi)
                .fetch_one(&pool_t)
                .await
                .unwrap();
        assert!(!hi_alert_after_retire);

        // Restore ev_crisis_hi as unapproved (recomputed developing+crisis score > 500.0) -> evicts runner-up
        sqlx::query("UPDATE alerts SET is_active = TRUE WHERE id = $1")
            .bind(alert_runner_up)
            .execute(&pool_t)
            .await
            .unwrap();
        let max_seq_ev: i64 =
            sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0) FROM realtime_outbox")
                .fetch_one(&pool_t)
                .await
                .unwrap();
        let restore_hi = client
            .patch(format!("{base}/api/v1/admin/news/events/{ev_crisis_hi}"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({
                "is_force_retired": false,
                "status": "developing",
                "is_approved": false
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(restore_hi.status(), StatusCode::OK);

        let evicted_cnt: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM realtime_outbox WHERE seq > $1 AND event_type = 'developing_event_retired' AND payload->>'id' = $2",
        )
        .bind(max_seq_ev)
        .bind(ev_crisis_runner_up.to_string())
        .fetch_one(&pool_t)
        .await
        .unwrap();
        assert!(evicted_cnt >= 1, "eviction must emit developing_event_retired for runner-up");

        let runner_alert_after_evict: bool =
            sqlx::query_scalar("SELECT is_active FROM alerts WHERE id = $1")
                .bind(alert_runner_up)
                .fetch_one(&pool_t)
                .await
                .unwrap();
        assert!(!runner_alert_after_evict, "eviction must retire active event alert");

        // 6. Open mode -> ev_trend appears across detail/list/clusters/facets/trace; ev_retired stays hidden
        let _ = client
            .patch(format!("{base}/api/v1/admin/news/events/policy"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({ "mode": "open" }))
            .send()
            .await
            .unwrap();

        let pub_list_open: Value = client
            .get(format!("{base}/api/v1/news/events?limit=50"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let open_str = pub_list_open.to_string();
        assert!(open_str.contains(&ev_approved.to_string()));
        assert!(open_str.contains(&ev_crisis_hi.to_string()));
        assert!(open_str.contains(&ev_trend.to_string()));
        assert!(!open_str.contains(&ev_retired.to_string()));

        assert_eq!(
            client
                .get(format!("{base}/api/v1/news/events/{ev_trend}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        let clusters_open: Value = client
            .get(format!("{base}/api/v1/news/clusters?developing_only=true&limit=50"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(clusters_open.to_string().contains(&cl_trend.to_string()));

        let facets_open: Value = client
            .get(format!("{base}/api/v1/news/facets?developing_only=true"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let facets_open_total = facets_open["total_count"].as_i64().unwrap();
        assert!(facets_open_total > facets_auto_total);

        let trace_trend_open: Value = client
            .get(format!("{base}/api/v1/news/clusters/{cl_trend}/trace"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(trace_trend_open["developing_event"]["id"], ev_trend.to_string());

        // 7. Back to manual -> retires active alert and emits developing_event_retired for ev_crisis_hi
        sqlx::query("UPDATE alerts SET is_active = TRUE WHERE id = $1")
            .bind(alert_crisis_hi)
            .execute(&pool_t)
            .await
            .unwrap();
        let _ = client
            .patch(format!("{base}/api/v1/admin/news/events/policy"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({ "mode": "manual" }))
            .send()
            .await
            .unwrap();

        let hi_alert_after_manual: bool =
            sqlx::query_scalar("SELECT is_active FROM alerts WHERE id = $1")
                .bind(alert_crisis_hi)
                .fetch_one(&pool_t)
                .await
                .unwrap();
        assert!(!hi_alert_after_manual, "PATCH /policy to manual must retire active event alert");

        let pub_list_manual: Value = client
            .get(format!("{base}/api/v1/news/events?limit=50"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let manual_str = pub_list_manual.to_string();
        assert!(manual_str.contains(&ev_approved.to_string()));
        assert!(!manual_str.contains(&ev_crisis_hi.to_string()));
        assert!(!manual_str.contains(&ev_trend.to_string()));

        let retired_cnt: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM realtime_outbox WHERE seq > $1 AND event_type = 'developing_event_retired' AND payload->>'id' = $2",
        )
        .bind(max_seq_before)
        .bind(ev_crisis_hi.to_string())
        .fetch_one(&pool_t)
        .await
        .unwrap();
        assert!(retired_cnt >= 1);
    })
    .await;

    let _ = sqlx::query(
        "UPDATE developing_event_policy \
         SET mode='manual', allow_crisis=TRUE, allow_trending=FALSE, \
             min_corroboration=75.00, min_sources=4, max_auto_live=5 \
         WHERE id = 1",
    )
    .execute(&pool)
    .await;
    let _ = sqlx::query("DELETE FROM alerts WHERE id = ANY($1)")
        .bind(&all_alerts)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM realtime_outbox WHERE seq > $1")
        .bind(max_seq_before)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM news_articles WHERE id = ANY($1)")
        .bind(&fixture_articles_cleanup)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM news_clusters WHERE id = ANY($1)")
        .bind(&all_clusters)
        .execute(&pool)
        .await;
    let _ = sqlx::query("DELETE FROM developing_events WHERE id = ANY($1)")
        .bind(&all_evs)
        .execute(&pool)
        .await;

    outcome.expect("publishing_policy_manual_autopilot_open_roundtrip_and_preview failed");
}

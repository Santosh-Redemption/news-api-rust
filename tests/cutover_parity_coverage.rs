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
                primary_district_id, started_at, last_development_at
            )
            VALUES (
                $1, 'developing', 'trending', 'civic',
                'Cutover Force Retire Event', 'কাটওভার ইভেন্ট',
                'Summary EN', 'সারাংশ বাংলা',
                'BD3026', $2, $2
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

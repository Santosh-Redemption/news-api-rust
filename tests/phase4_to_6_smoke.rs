use std::time::Duration;

use axum::http::StatusCode;
use news_api::config::Settings;
use news_api::db::pool::create_pool;
use news_api::{AppState, build_app};
use reqwest::Client;
use serde_json::{Value, json};
use sqlx::{PgPool, Row};
use tokio::net::TcpListener;
use uuid::Uuid;

fn url_with_query(base: &str, path: &str, params: &[(&str, &str)]) -> String {
    url::Url::parse_with_params(&format!("{base}{path}"), params)
        .expect("build url")
        .to_string()
}

async fn spawn_test_server(admin_api_key: Option<&str>) -> (String, PgPool) {
    let settings = Settings {
        admin_api_key: admin_api_key.unwrap_or_default().to_owned(),
        ..Default::default()
    };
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

#[tokio::test]
async fn search_endpoint_en_bn_punctuation_geo_and_claims() {
    let (base, _pool) = spawn_test_server(None).await;
    let client = Client::new();

    // English search + X-Query-Time + include_claims=false omits fact_attributions
    let resp = client
        .get(format!(
            "{base}/api/v1/news/search?q=Dhaka&from=2026-11-20&to=2026-11-26&include_claims=false"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.headers().get("x-query-time").is_some(),
        "X-Query-Time header required"
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["query"]["from"], "2026-11-20");
    assert_eq!(body["query"]["to"], "2026-11-26");
    assert!(body["items"].is_array());
    for item in body["items"].as_array().unwrap() {
        assert!(
            item.get("fact_attributions").is_none(),
            "fact_attributions must be omitted when include_claims=false"
        );
    }

    // Bangla search
    let bn_resp = client
        .get(url_with_query(
            &base,
            "/api/v1/news/search",
            &[
                ("q", "ঢাকা"),
                ("from", "2026-11-20"),
                ("to", "2026-11-26"),
                ("include_claims", "true"),
            ],
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(bn_resp.status(), StatusCode::OK);
    assert!(bn_resp.headers().get("x-query-time").is_some());
    let bn_body: Value = bn_resp.json().await.unwrap();
    assert!(bn_body["items"].is_array());
    for item in bn_body["items"].as_array().unwrap() {
        assert!(
            item.get("fact_attributions").is_some(),
            "fact_attributions must be present when include_claims=true"
        );
    }

    // Punctuation-only query must degrade cleanly via SAVEPOINT (200, not 500)
    let punct_resp = client
        .get(url_with_query(
            &base,
            "/api/v1/news/search",
            &[("q", "!!!???"), ("from", "2026-11-20"), ("to", "2026-11-26")],
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(punct_resp.status(), StatusCode::OK);
    let punct_body: Value = punct_resp.json().await.unwrap();
    assert!(punct_body["items"].is_array());

    // Unknown district_id -> 400 INVALID_PARAMETER with details: {field, reason}
    let bad_geo = client
        .get(format!(
            "{base}/api/v1/news/search?q=Dhaka&district_id=BD9999&from=2026-11-20&to=2026-11-26"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_geo.status(), StatusCode::BAD_REQUEST);
    let bad_geo_json: Value = bad_geo.json().await.unwrap();
    assert_eq!(bad_geo_json["error"]["code"], "INVALID_PARAMETER");
    assert_eq!(bad_geo_json["error"]["details"]["field"], "district_id");
    assert!(bad_geo_json["error"]["details"]["reason"].is_string());
}

#[tokio::test]
async fn clusters_trace_facets_and_filter_options_smoke() {
    let (base, pool) = spawn_test_server(None).await;
    let client = Client::new();

    // GET /api/v1/news/clusters with filter + limit=2 pagination
    let clusters_resp = client
        .get(format!(
            "{base}/api/v1/news/clusters?content_type=news&limit=2"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(clusters_resp.status(), StatusCode::OK);
    assert!(clusters_resp.headers().contains_key("etag"));
    let clusters_json: Value = clusters_resp.json().await.unwrap();
    let items = clusters_json["items"].as_array().expect("items array");
    assert!(!items.is_empty(), "expected at least one cluster in DB");

    if let Some(cursor) = clusters_json["next_cursor"].as_str() {
        let page2 = client
            .get(url_with_query(
                &base,
                "/api/v1/news/clusters",
                &[("content_type", "news"), ("limit", "2"), ("cursor", cursor)],
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(page2.status(), StatusCode::OK);
        let page2_json: Value = page2.json().await.unwrap();
        assert!(page2_json["items"].is_array());
    }

    // Invalid cursor -> 400 INVALID_CURSOR
    let bad_cursor = client
        .get(format!("{base}/api/v1/news/clusters?cursor=not-a-valid-cursor"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_cursor.status(), StatusCode::BAD_REQUEST);
    let bad_cursor_json: Value = bad_cursor.json().await.unwrap();
    assert_eq!(bad_cursor_json["error"]["code"], "INVALID_CURSOR");

    // GET /api/v1/news/clusters/{id}/trace using an actual DB cluster
    let sample_id: Uuid = sqlx::query("SELECT id FROM news_clusters LIMIT 1")
        .fetch_one(&pool)
        .await
        .unwrap()
        .get("id");
    let trace_resp = client
        .get(format!("{base}/api/v1/news/clusters/{sample_id}/trace"))
        .send()
        .await
        .unwrap();
    assert_eq!(trace_resp.status(), StatusCode::OK);
    assert!(trace_resp.headers().contains_key("etag"));
    let trace_json: Value = trace_resp.json().await.unwrap();
    assert_eq!(trace_json["cluster"]["id"], sample_id.to_string());
    assert!(trace_json["thread_clusters"].is_array());

    // GET /api/v1/news/facets
    let facets_resp = client
        .get(format!("{base}/api/v1/news/facets"))
        .send()
        .await
        .unwrap();
    assert_eq!(facets_resp.status(), StatusCode::OK);
    assert!(facets_resp.headers().contains_key("etag"));
    let facets_json: Value = facets_resp.json().await.unwrap();
    assert!(facets_json["total_count"].is_i64() || facets_json["total_count"].is_u64());
    assert!(facets_json["categories"].is_array());

    // GET /api/v1/news/filter-options
    let opts_resp = client
        .get(format!("{base}/api/v1/news/filter-options"))
        .send()
        .await
        .unwrap();
    assert_eq!(opts_resp.status(), StatusCode::OK);
    assert!(opts_resp.headers().contains_key("etag"));
    let opts_json: Value = opts_resp.json().await.unwrap();
    assert!(opts_json["outlets"].is_array());
    assert!(opts_json["upazilas"].is_array());
}

#[tokio::test]
async fn events_admin_auth_lifecycle_and_cleanup() {
    let client = Client::new();

    // 1. Public GET /api/v1/news/events + 503 when ADMIN_API_KEY unset
    let (base_no_auth, pool) = spawn_test_server(None).await;
    let ev_resp = client
        .get(format!("{base_no_auth}/api/v1/news/events"))
        .send()
        .await
        .unwrap();
    assert_eq!(ev_resp.status(), StatusCode::OK);
    assert!(ev_resp.headers().contains_key("etag"));
    let ev_json: Value = ev_resp.json().await.unwrap();
    assert!(ev_json["other_active_events"].is_array());
    assert!(ev_json["recent_events"].is_array());

    let disabled_resp = client
        .post(format!("{base_no_auth}/api/v1/admin/news/events"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(disabled_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let disabled_json: Value = disabled_resp.json().await.unwrap();
    assert_eq!(disabled_json["error"]["code"], "ADMIN_DISABLED");

    // 2. Configured ADMIN_API_KEY -> 401 on wrong key, 201 create, 200 patch, guaranteed cleanup
    let secret = "smoke-test-admin-secret-key";
    let (base_auth, _pool2) = spawn_test_server(Some(secret)).await;

    let unauth_resp = client
        .post(format!("{base_auth}/api/v1/admin/news/events"))
        .header("Authorization", "Bearer wrong-key")
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);
    let unauth_json: Value = unauth_resp.json().await.unwrap();
    assert_eq!(unauth_json["error"]["code"], "UNAUTHORIZED");

    // Pick 1 existing cluster not currently linked to any developing event
    let cluster_row = sqlx::query(
        r#"
        SELECT id FROM news_clusters
        WHERE developing_event_id IS NULL
          AND is_seeded_mock IS FALSE
          AND NOT EXISTS (
              SELECT 1 FROM cluster_merges cm WHERE cm.absorbed_cluster_id = news_clusters.id
          )
        LIMIT 1
        "#,
    )
    .fetch_one(&pool)
    .await
    .expect("need an unlinked cluster for admin smoke test");
    let cluster_id: Uuid = cluster_row.get("id");

    let max_seq_before: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0) FROM realtime_outbox")
        .fetch_one(&pool)
        .await
        .unwrap();

    let create_resp = client
        .post(format!("{base_auth}/api/v1/admin/news/events"))
        .header("Authorization", format!("Bearer {secret}"))
        .json(&json!({
            "cluster_ids": [cluster_id],
            "sensitivity_tier": "trending",
            "is_pinned_spotlight": false,
            "title_en": "Smoke Test Developing Event"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::CREATED);
    let created: Value = create_resp.json().await.unwrap();
    let event_id: Uuid = created["id"]
        .as_str()
        .expect("id")
        .parse()
        .expect("valid uuid");
    assert_eq!(created["title_en"], "Smoke Test Developing Event");

    let pool_cleanup = pool.clone();
    let outcome = tokio::spawn(async move {
        // Patch manual title to null and archive event
        let patch_resp = client
            .patch(format!("{base_auth}/api/v1/admin/news/events/{event_id}"))
            .header("Authorization", format!("Bearer {secret}"))
            .json(&json!({
                "title_en": null,
                "status": "archived"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(patch_resp.status(), StatusCode::OK);
        let patched: Value = patch_resp.json().await.unwrap();
        assert_eq!(patched["status"], "archived");
        assert!(patched["is_manual_title"].as_bool() == Some(false) || patched.get("is_manual_title").is_none());

        // Public detail returns 200 for the created/retired event
        let detail_resp = client
            .get(format!("{base_auth}/api/v1/news/events/{event_id}"))
            .send()
            .await
            .unwrap();
        assert_eq!(detail_resp.status(), StatusCode::OK);

        // SSE Last-Event-ID replay picks up the outbox rows created above
        let mut sse_resp = client
            .get(format!("{base_auth}/api/v1/events/stream?channels=events:developing"))
            .header("Last-Event-ID", max_seq_before.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(sse_resp.status(), StatusCode::OK);
        let ct = sse_resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(ct.starts_with("text/event-stream"), "got content-type: {ct}");

        let mut buf = String::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < deadline && !buf.contains(&event_id.to_string()) {
            match tokio::time::timeout(Duration::from_millis(500), sse_resp.chunk()).await {
                Ok(Ok(Some(chunk))) => buf.push_str(&String::from_utf8_lossy(&chunk)),
                _ => break,
            }
        }
        assert!(buf.starts_with(": connected\n\n"), "expected ': connected' preamble, got: {buf:?}");
        assert!(buf.contains(&event_id.to_string()), "expected replayed event {event_id} in SSE stream, got: {buf:?}");
    })
    .await;

    // Guaranteed cleanup so shared ParadeDB stays spotless
    let _ = sqlx::query("DELETE FROM realtime_outbox WHERE seq > $1")
        .bind(max_seq_before)
        .execute(&pool_cleanup)
        .await;
    let _ = sqlx::query("UPDATE news_clusters SET developing_event_id = NULL WHERE developing_event_id = $1")
        .bind(event_id)
        .execute(&pool_cleanup)
        .await;
    let _ = sqlx::query("DELETE FROM developing_events WHERE id = $1")
        .bind(event_id)
        .execute(&pool_cleanup)
        .await;

    outcome.expect("events_admin_auth_lifecycle_and_cleanup failed");
}

#[tokio::test]
async fn sse_rejects_invalid_channel() {
    let (base, _pool) = spawn_test_server(None).await;
    let client = Client::new();
    let resp = client
        .get(format!("{base}/api/v1/events/stream?channels=bogus:chan"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["code"], "INVALID_PARAMETER");
}

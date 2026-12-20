use std::path::PathBuf;

use axum::http::StatusCode;
use news_api::config::Settings;
use news_api::db::pool::create_pool;
use news_api::{AppState, build_app};
use reqwest::Client;
use serde_json::Value;
use sqlx::{PgPool, Row};
use tokio::net::TcpListener;
use uuid::Uuid;

fn mock_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../master_plan/contracts/news_map/mocks")
        .join(name)
}

async fn spawn_test_server() -> (String, PgPool) {
    let settings = Settings::default();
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

async fn isolate_mock_dates(pool: &PgPool) -> Vec<Uuid> {
    let rows = sqlx::query(
        r#"
        SELECT id FROM news_clusters
        WHERE is_seeded_mock IS FALSE
          AND content_type = 'news'
          AND (
            (event_time >= '2026-11-25 16:00:00+00'
             AND event_time < '2026-11-26 18:00:00+00')
            OR (event_time >= '2025-12-31 16:00:00+00'
                AND event_time < '2026-01-01 18:00:00+00')
          )
        "#,
    )
    .fetch_all(pool)
    .await
    .expect("select live clusters on mock dates");

    let ids: Vec<Uuid> = rows.into_iter().map(|r| r.get("id")).collect();
    if !ids.is_empty() {
        sqlx::query("UPDATE news_clusters SET content_type = 'analysis' WHERE id = ANY($1)")
            .bind(&ids)
            .execute(pool)
            .await
            .expect("temporarily isolate mock dates");
    }
    ids
}

async fn restore_mock_dates(pool: &PgPool, ids: &[Uuid]) {
    if !ids.is_empty() {
        let _ = sqlx::query("UPDATE news_clusters SET content_type = 'news' WHERE id = ANY($1)")
            .bind(ids)
            .execute(pool)
            .await;
    }
}

#[tokio::test]
async fn health_and_cors_headers() {
    let (base, _pool) = spawn_test_server().await;
    let client = Client::new();

    let resp = client
        .get(format!("{base}/health"))
        .header("Origin", "http://localhost:3000")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get("access-control-allow-origin")
            .and_then(|v| v.to_str().ok()),
        Some("http://localhost:3000")
    );
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body, serde_json::json!({"status": "ok"}));
}

#[tokio::test]
async fn pins_day_slice_mock_parity_and_304() {
    let (base, pool) = spawn_test_server().await;
    let hidden = isolate_mock_dates(&pool).await;

    let result = async move {
        let client = Client::new();
        let mock_file = mock_path("news_day_slice.geojson.json");
        let expected: Value =
            serde_json::from_slice(&std::fs::read(&mock_file).expect("read mock file")).unwrap();

        let resp = client
            .get(format!(
                "{base}/api/v1/pins?overlay=news&date=2026-11-26&mode=day_slice"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let etag = resp
            .headers()
            .get("etag")
            .expect("ETag header")
            .to_str()
            .unwrap()
            .to_owned();
        let cc = resp
            .headers()
            .get("cache-control")
            .expect("Cache-Control header")
            .to_str()
            .unwrap()
            .to_owned();
        assert_eq!(cc, "public, max-age=30, stale-while-revalidate=60");
        let actual: Value = resp.json().await.unwrap();
        assert_eq!(actual, expected);

        // Conditional GET -> 304 Not Modified
        let resp_304 = client
            .get(format!(
                "{base}/api/v1/pins?overlay=news&date=2026-11-26&mode=day_slice"
            ))
            .header("If-None-Match", format!("W/{etag}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp_304.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(resp_304.headers().get("etag").unwrap().to_str().unwrap(), etag);

        // travel_alerts_only filter
        let travel: Value = client
            .get(format!(
                "{base}/api/v1/pins?overlay=news&date=2026-11-26&mode=day_slice&travel_alerts_only=true"
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let ids: Vec<&str> = travel["features"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["id"].as_str().unwrap())
            .collect();
        assert_eq!(
            ids,
            vec![
                "c1a7e8f0-4b2d-4c9a-9f1e-000000000005",
                "c1a7e8f0-4b2d-4c9a-9f1e-000000000003",
                "c1a7e8f0-4b2d-4c9a-9f1e-000000000001",
                "c1a7e8f0-4b2d-4c9a-9f1e-000000000002",
            ]
        );

        // district_id filter
        let dist: Value = client
            .get(format!(
                "{base}/api/v1/pins?overlay=news&date=2026-11-26&mode=day_slice&district_id=BD3093"
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(dist["features"].as_array().unwrap().len(), 1);
        assert_eq!(dist["features"][0]["id"], "c1a7e8f0-4b2d-4c9a-9f1e-000000000001");

        // empty day
        let empty: Value = client
            .get(format!(
                "{base}/api/v1/pins?overlay=news&date=2026-01-01&mode=day_slice"
            ))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(empty["features"], serde_json::json!([]));
    };

    let outcome = tokio::spawn(result).await;
    restore_mock_dates(&pool, &hidden).await;
    outcome.expect("pins_day_slice_mock_parity failed");
}

#[tokio::test]
async fn pins_detail_and_alerts_endpoints_and_errors() {
    let (base, _pool) = spawn_test_server().await;
    let client = Client::new();

    // Invalid UUIDs -> 400 INVALID_ID
    let bad_pin = client
        .get(format!("{base}/api/v1/pins/news/not-a-uuid"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_pin.status(), StatusCode::BAD_REQUEST);
    let bad_pin_json: Value = bad_pin.json().await.unwrap();
    assert_eq!(bad_pin_json["error"]["code"], "INVALID_ID");

    let bad_alert = client
        .get(format!("{base}/api/v1/alerts/not-a-uuid"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_alert.status(), StatusCode::BAD_REQUEST);
    let bad_alert_json: Value = bad_alert.json().await.unwrap();
    assert_eq!(bad_alert_json["error"]["code"], "INVALID_ID");

    // Missing UUIDs -> 404
    let miss_pin = client
        .get(format!(
            "{base}/api/v1/pins/news/00000000-0000-0000-0000-000000000000"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(miss_pin.status(), StatusCode::NOT_FOUND);
    let miss_pin_json: Value = miss_pin.json().await.unwrap();
    assert_eq!(miss_pin_json["error"]["code"], "CLUSTER_NOT_FOUND");

    let miss_alert = client
        .get(format!(
            "{base}/api/v1/alerts/00000000-0000-0000-0000-000000000000"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(miss_alert.status(), StatusCode::NOT_FOUND);
    let miss_alert_json: Value = miss_alert.json().await.unwrap();
    assert_eq!(miss_alert_json["error"]["code"], "ALERT_NOT_FOUND");

    // Invalid overlay / mode / alert category / limit
    let bad_overlay = client
        .get(format!("{base}/api/v1/pins?overlay=invalid"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_overlay.status(), StatusCode::BAD_REQUEST);
    let bad_overlay_json: Value = bad_overlay.json().await.unwrap();
    assert_eq!(bad_overlay_json["error"]["code"], "INVALID_PARAMETER");

    let bad_cat = client
        .get(format!("{base}/api/v1/alerts?category=volcano"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_cat.status(), StatusCode::BAD_REQUEST);
    let bad_cat_json: Value = bad_cat.json().await.unwrap();
    assert_eq!(bad_cat_json["error"]["code"], "INVALID_PARAMETER");

    // Alerts overlay & list return 200 valid envelopes with ETag
    let overlay_resp = client
        .get(format!("{base}/api/v1/pins?overlay=alerts&mode=day_slice"))
        .send()
        .await
        .unwrap();
    assert_eq!(overlay_resp.status(), StatusCode::OK);
    assert!(overlay_resp.headers().contains_key("etag"));
    let overlay_json: Value = overlay_resp.json().await.unwrap();
    assert_eq!(overlay_json["type"], "FeatureCollection");
    assert_eq!(overlay_json["metadata"]["overlay"], "alerts");

    let list_resp = client
        .get(format!("{base}/api/v1/alerts?limit=10"))
        .send()
        .await
        .unwrap();
    assert_eq!(list_resp.status(), StatusCode::OK);
    assert!(list_resp.headers().contains_key("etag"));
    let list_json: Value = list_resp.json().await.unwrap();
    assert_eq!(list_json["timezone"], "Asia/Dhaka");
    assert!(list_json["items"].is_array());
}

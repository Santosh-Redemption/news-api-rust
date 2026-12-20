pub mod bangla;
pub mod cache;
pub mod config;
pub mod db;
pub mod error;
pub mod etag;
pub mod models;
pub mod routes;
pub mod search;
pub mod sse;
pub mod time;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::http::{HeaderName, HeaderValue, Method, StatusCode};
use axum::routing::get;
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use tower_http::cors::{AllowHeaders, AllowOrigin, CorsLayer};
use tower_http::trace::TraceLayer;

use crate::cache::AppCaches;
use crate::config::Settings;
use crate::error::ApiError;
use crate::sse::SseHub;

/// Shared application state injected into Axum handlers.
#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub settings: Arc<Settings>,
    pub caches: Arc<AppCaches>,
    pub sse_hub: Arc<SseHub>,
    pub shutdown: CancellationToken,
}

impl AppState {
    pub fn new(pool: PgPool, settings: Settings) -> Self {
        Self::with_shutdown(pool, settings, CancellationToken::new())
    }

    pub fn with_shutdown(pool: PgPool, settings: Settings, shutdown: CancellationToken) -> Self {
        Self {
            pool,
            settings: Arc::new(settings),
            caches: Arc::new(AppCaches::new()),
            sse_hub: Arc::new(SseHub::new()),
            shutdown,
        }
    }
}

/// Build the configured Axum router with CORS, tracing, routes, and JSON fallback errors.
pub fn build_app(state: AppState) -> Router {
    let raw_origins = state.settings.cors_origins_list();
    let allow_origin = if raw_origins.iter().any(|o| o == "*") {
        AllowOrigin::mirror_request()
    } else {
        let origins: Vec<HeaderValue> = raw_origins
            .into_iter()
            .filter_map(|origin| HeaderValue::from_str(&origin).ok())
            .collect();
        AllowOrigin::list(origins)
    };

    let cors = CorsLayer::new()
        .allow_origin(allow_origin)
        .allow_credentials(true)
        .allow_methods([Method::GET, Method::POST, Method::PATCH, Method::OPTIONS])
        .allow_headers(AllowHeaders::mirror_request())
        .expose_headers([
            HeaderName::from_static("etag"),
            HeaderName::from_static("x-query-time"),
        ])
        .max_age(Duration::from_secs(600));

    Router::new()
        .route("/health", get(routes::health::health_check))
        .merge(routes::pins::router())
        .merge(routes::alerts::router())
        .merge(routes::events::router())
        .merge(routes::admin_events::router())
        .merge(routes::stream::router())
        .merge(routes::search::router())
        .merge(routes::clusters::router())
        .merge(routes::filters_meta::router())
        .fallback(not_found_handler)
        .method_not_allowed_fallback(method_not_allowed_handler)
        .layer(cors)
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn not_found_handler() -> ApiError {
    ApiError::cluster_not_found("Not Found")
}

async fn method_not_allowed_handler() -> ApiError {
    ApiError::new(
        StatusCode::METHOD_NOT_ALLOWED,
        "HTTP_ERROR",
        "Method Not Allowed",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use serde_json::Value;
    use tower::ServiceExt;

    fn test_app(cors_origins: &str, admin_api_key: &str) -> Router {
        let settings = Settings {
            cors_origins: cors_origins.to_owned(),
            admin_api_key: admin_api_key.to_owned(),
            ..Settings::default()
        };
        let pool = db::pool::create_pool_lazy(&settings).expect("lazy pool");
        build_app(AppState::new(pool, settings))
    }

    #[tokio::test]
    async fn wildcard_cors_mirrors_origin_without_panic() {
        let app = test_app("*", "");
        let req = Request::builder()
            .uri("/health")
            .header("Origin", "https://example.org")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get("access-control-allow-origin")
                .and_then(|v| v.to_str().ok()),
            Some("https://example.org")
        );
        assert_eq!(
            resp.headers()
                .get("access-control-allow-credentials")
                .and_then(|v| v.to_str().ok()),
            Some("true")
        );
    }

    #[tokio::test]
    async fn options_preflight_sets_max_age_600() {
        let app = test_app("http://localhost:3000", "");
        let req = Request::builder()
            .method(Method::OPTIONS)
            .uri("/api/v1/pins")
            .header("Origin", "http://localhost:3000")
            .header("Access-Control-Request-Method", "GET")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(
            resp.headers()
                .get("access-control-max-age")
                .and_then(|v| v.to_str().ok()),
            Some("600")
        );
    }

    #[tokio::test]
    async fn method_not_allowed_returns_json_envelope() {
        let app = test_app("http://localhost:3000", "");
        let req = Request::builder()
            .method(Method::POST)
            .uri("/health")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let val: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(val["error"]["code"], "HTTP_ERROR");
        assert_eq!(val["error"]["message"], "Method Not Allowed");
    }

    #[tokio::test]
    async fn invalid_utf8_path_param_returns_json_invalid_id() {
        let app = test_app("http://localhost:3000", "");
        let req = Request::builder()
            .uri("/api/v1/pins/news/%FF")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let val: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(val["error"]["code"], "INVALID_ID");
    }

    #[tokio::test]
    async fn admin_auth_runs_before_invalid_path_and_oversized_body() {
        let app = test_app("http://localhost:3000", "secret-key");

        let bad_path_req = Request::builder()
            .method(Method::PATCH)
            .uri("/api/v1/admin/news/events/%FF")
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(bad_path_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let val: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(val["error"]["code"], "UNAUTHORIZED");

        let big_body = vec![b'a'; 3 * 1024 * 1024];
        let big_req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/admin/news/events")
            .header("Content-Type", "application/json")
            .body(Body::from(big_body))
            .unwrap();
        let resp = app.oneshot(big_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let val: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(val["error"]["code"], "UNAUTHORIZED");
    }
}

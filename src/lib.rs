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

use axum::Router;
use axum::http::{HeaderName, HeaderValue, Method};
use axum::routing::get;
use sqlx::PgPool;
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
}

impl AppState {
    pub fn new(pool: PgPool, settings: Settings) -> Self {
        Self {
            pool,
            settings: Arc::new(settings),
            caches: Arc::new(AppCaches::new()),
            sse_hub: Arc::new(SseHub::new()),
        }
    }
}

/// Build the configured Axum router with CORS, tracing, routes, and JSON fallback errors.
pub fn build_app(state: AppState) -> Router {
    let origins: Vec<HeaderValue> = state
        .settings
        .cors_origins_list()
        .into_iter()
        .filter_map(|origin| HeaderValue::from_str(&origin).ok())
        .collect();

    let cors = CorsLayer::new()
        .allow_origin(AllowOrigin::list(origins))
        .allow_credentials(true)
        .allow_methods([Method::GET, Method::POST, Method::PATCH, Method::OPTIONS])
        .allow_headers(AllowHeaders::mirror_request())
        .expose_headers([
            HeaderName::from_static("etag"),
            HeaderName::from_static("x-query-time"),
        ]);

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
        .layer(cors)
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn not_found_handler() -> ApiError {
    ApiError::cluster_not_found("Not Found")
}

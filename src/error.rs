use axum::Json;
use axum::extract::rejection::{BytesRejection, JsonRejection, PathRejection, QueryRejection};
use axum::extract::{FromRequest, FromRequestParts, Path, Query, Request};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

/// Wire error detail matching Python `ApiErrorDetail`.
#[derive(Debug, Clone, Serialize)]
pub struct ApiErrorDetail {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

/// Wire error envelope matching Python `ApiErrorResponse`.
#[derive(Debug, Clone, Serialize)]
pub struct ApiErrorResponse {
    pub error: ApiErrorDetail,
}

/// Structured application error converted into `ApiErrorResponse` JSON.
#[derive(Debug, Clone)]
pub struct ApiError {
    pub status: StatusCode,
    pub code: String,
    pub message: String,
    pub details: Option<Value>,
}

impl ApiError {
    pub fn new(status: StatusCode, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            status,
            code: code.into(),
            message: message.into(),
            details: None,
        }
    }

    pub fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }

    pub fn invalid_date(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "INVALID_DATE", message)
    }

    pub fn invalid_id(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "INVALID_ID", message)
    }

    pub fn invalid_parameter(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "INVALID_PARAMETER", message)
    }

    pub fn invalid_cursor(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "INVALID_CURSOR", message)
    }

    pub fn cluster_not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "CLUSTER_NOT_FOUND", message)
    }

    pub fn alert_not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "ALERT_NOT_FOUND", message)
    }

    pub fn event_not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "EVENT_NOT_FOUND", message)
    }

    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "UNAUTHORIZED", message)
    }

    pub fn admin_disabled(message: impl Into<String>) -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, "ADMIN_DISABLED", message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", message)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = ApiErrorResponse {
            error: ApiErrorDetail {
                code: self.code,
                message: self.message,
                details: self.details,
            },
        };
        (self.status, Json(body)).into_response()
    }
}

impl From<sqlx::Error> for ApiError {
    fn from(err: sqlx::Error) -> Self {
        tracing::error!(error = %err, "Database error in API handler");
        Self::internal("An internal server error occurred.")
    }
}

fn extract_backtick_field(msg: &str) -> Option<&str> {
    let start = msg.find('`')?;
    let rest = &msg[start + 1..];
    let end = rest.find('`')?;
    Some(&rest[..end])
}

fn classify_rejection_message(msg: &str) -> ApiError {
    let lower = msg.to_ascii_lowercase();
    if (lower.contains("missing field") || lower.contains("failed to deserialize"))
        && let Some(field) = extract_backtick_field(msg)
    {
        if field == "date" || (lower.contains("missing field") && matches!(field, "from" | "to")) {
            return ApiError::invalid_date("Invalid date parameter. Expected YYYY-MM-DD.");
        }
        if matches!(
            field,
            "cluster_id"
                | "alert_id"
                | "event_id"
                | "cluster_ids"
                | "attach_cluster_ids"
                | "detach_cluster_ids"
        ) {
            return ApiError::invalid_id("Invalid UUID identifier.");
        }
    }
    ApiError::invalid_parameter("Request parameter validation failed.")
        .with_details(serde_json::json!({ "errors": [{ "msg": msg }] }))
}

impl From<QueryRejection> for ApiError {
    fn from(rejection: QueryRejection) -> Self {
        classify_rejection_message(&rejection.body_text())
    }
}

impl From<PathRejection> for ApiError {
    fn from(_rejection: PathRejection) -> Self {
        ApiError::invalid_id("Invalid UUID identifier.")
    }
}

impl From<JsonRejection> for ApiError {
    fn from(rejection: JsonRejection) -> Self {
        classify_rejection_message(&rejection.body_text())
    }
}

impl From<BytesRejection> for ApiError {
    fn from(rejection: BytesRejection) -> Self {
        if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
            return ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "PAYLOAD_TOO_LARGE",
                rejection.body_text(),
            );
        }
        ApiError::invalid_parameter("Request body could not be read.")
            .with_details(serde_json::json!({ "errors": [{ "msg": rejection.body_text() }] }))
    }
}

/// Wrapper around `axum::extract::Query` returning `ApiErrorResponse` JSON on rejection.
#[derive(Debug, Clone, Copy, Default)]
pub struct AppQuery<T>(pub T);

impl<T, S> FromRequestParts<S> for AppQuery<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        Query::<T>::from_request_parts(parts, state)
            .await
            .map(|Query(inner)| AppQuery(inner))
            .map_err(ApiError::from)
    }
}

/// Wrapper around `axum::extract::Path` returning `ApiErrorResponse` JSON on rejection.
#[derive(Debug, Clone, Copy, Default)]
pub struct AppPath<T>(pub T);

impl<T, S> FromRequestParts<S> for AppPath<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        Path::<T>::from_request_parts(parts, state)
            .await
            .map(|Path(inner)| AppPath(inner))
            .map_err(ApiError::from)
    }
}

/// Wrapper around `axum::body::Bytes` returning `ApiErrorResponse` JSON on rejection.
#[derive(Debug, Clone, Default)]
pub struct AppBytes(pub Bytes);

impl<S> FromRequest<S> for AppBytes
where
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        Bytes::from_request(req, state)
            .await
            .map(AppBytes)
            .map_err(ApiError::from)
    }
}

/// Wrapper around `axum::Json` returning `ApiErrorResponse` JSON on rejection.
#[derive(Debug, Clone, Copy, Default)]
pub struct AppJson<T>(pub T);

impl<T, S> FromRequest<S> for AppJson<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        Json::<T>::from_request(req, state)
            .await
            .map(|Json(inner)| AppJson(inner))
            .map_err(ApiError::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    #[tokio::test]
    async fn error_response_omits_null_details() {
        let resp = ApiError::cluster_not_found("No news cluster found.").into_response();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let val: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(val["error"]["code"], "CLUSTER_NOT_FOUND");
        assert!(val["error"].get("details").is_none());
    }

    #[tokio::test]
    async fn error_response_includes_details_when_set() {
        let resp = ApiError::invalid_parameter("bad")
            .with_details(serde_json::json!({"field": "q", "reason": "blank"}))
            .into_response();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let val: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(val["error"]["details"]["field"], "q");
        assert_eq!(val["error"]["details"]["reason"], "blank");
    }

    #[test]
    fn rejection_classifier_maps_date_and_id() {
        assert_eq!(
            classify_rejection_message("Failed to deserialize query string: missing field `date`")
                .code,
            "INVALID_DATE"
        );
        assert_eq!(
            classify_rejection_message(
                "Failed to deserialize query string: missing field `cluster_id`"
            )
            .code,
            "INVALID_ID"
        );
        assert_eq!(
            classify_rejection_message(
                "Failed to deserialize query string: missing field `overlay`"
            )
            .code,
            "INVALID_PARAMETER"
        );
        assert_eq!(
            classify_rejection_message(
                "Failed to deserialize query string: limit: invalid digit found in string"
            )
            .code,
            "INVALID_PARAMETER"
        );
        assert_eq!(
            classify_rejection_message(
                "Failed to deserialize query string: provided string was not `true` or `false`"
            )
            .code,
            "INVALID_PARAMETER"
        );
        assert_eq!(
            classify_rejection_message(
                "Failed to deserialize query string: duplicate field `district_id`"
            )
            .code,
            "INVALID_PARAMETER"
        );
    }
}

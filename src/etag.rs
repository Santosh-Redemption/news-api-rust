use axum::body::Body;
use axum::http::header::{CONTENT_TYPE, ETAG, IF_NONE_MATCH};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::Response;
use bytes::Bytes;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::error::ApiError;

/// Compute a quoted strong SHA-256 ETag from serialized JSON bytes.
pub fn compute_etag(body: &[u8]) -> String {
    let digest = Sha256::digest(body);
    format!("\"{}\"", hex::encode(digest))
}

fn normalize_tag(tag: &str) -> &str {
    let mut s = tag.trim();
    if let Some(rest) = s.strip_prefix("W/") {
        s = rest.trim();
    }
    if s.len() >= 2 && s.starts_with('"') && s.ends_with('"') {
        s = &s[1..s.len() - 1];
    }
    s
}

/// Check whether an `If-None-Match` header matches the computed ETag.
pub fn etag_matches(if_none_match: Option<&str>, etag: &str) -> bool {
    let Some(header_val) = if_none_match else {
        return false;
    };
    if header_val.is_empty() {
        return false;
    }
    let target = normalize_tag(etag);
    for candidate in header_val.split(',') {
        let norm = normalize_tag(candidate);
        if norm == "*" || norm == target {
            return true;
        }
    }
    false
}

/// Build a `304 Not Modified` or `200` (or `status`) UTF-8 JSON response with SHA-256 ETag.
pub fn etag_response_from_bytes(
    body: Bytes,
    request_headers: &HeaderMap,
    etag: Option<&str>,
    status: StatusCode,
    extra_headers: &[(&str, &str)],
) -> Response {
    let computed;
    let resolved_etag = match etag {
        Some(tag) => tag,
        None => {
            computed = compute_etag(&body);
            &computed
        }
    };

    let is_not_modified = request_headers
        .get_all(IF_NONE_MATCH)
        .iter()
        .any(|v| etag_matches(v.to_str().ok(), resolved_etag));

    let mut builder = if is_not_modified {
        Response::builder().status(StatusCode::NOT_MODIFIED)
    } else {
        Response::builder()
            .status(status)
            .header(CONTENT_TYPE, "application/json; charset=utf-8")
    };

    if let Ok(etag_val) = HeaderValue::from_str(resolved_etag) {
        builder = builder.header(ETAG, etag_val);
    }
    for (name, val) in extra_headers {
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(val),
        ) {
            builder = builder.header(hn, hv);
        }
    }

    if is_not_modified {
        builder.body(Body::empty()).expect("valid 304 response")
    } else {
        builder.body(Body::from(body)).expect("valid JSON response")
    }
}

/// Serialize a value to compact UTF-8 JSON bytes and return an ETag-enabled response.
pub fn build_etag_json_response<T: Serialize>(
    model: &T,
    request_headers: &HeaderMap,
    status: StatusCode,
    extra_headers: &[(&str, &str)],
) -> Result<Response, ApiError> {
    let body = serde_json::to_vec(model).map_err(|err| {
        tracing::error!(error = %err, "Failed to serialize JSON response");
        ApiError::internal("An internal server error occurred.")
    })?;
    Ok(etag_response_from_bytes(
        Bytes::from(body),
        request_headers,
        None,
        status,
        extra_headers,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn etag_matching_handles_weak_multi_and_wildcard() {
        let tag = compute_etag(br#"{"status":"ok"}"#);
        assert!(tag.starts_with('"') && tag.ends_with('"'));
        assert_eq!(tag.len(), 66);

        assert!(etag_matches(Some(&tag), &tag));
        assert!(etag_matches(Some(&format!("W/{tag}")), &tag));
        assert!(etag_matches(Some(&format!("\"other\", W/{tag}")), &tag));
        assert!(etag_matches(Some("*"), &tag));
        assert!(!etag_matches(Some("\"mismatch\""), &tag));
        assert!(!etag_matches(None, &tag));
    }

    #[test]
    fn returns_304_when_if_none_match_matches() {
        let body = Bytes::from_static(br#"{"status":"ok"}"#);
        let tag = compute_etag(&body);
        let mut headers = HeaderMap::new();
        headers.insert(IF_NONE_MATCH, HeaderValue::from_str(&tag).unwrap());

        let resp = etag_response_from_bytes(
            body,
            &headers,
            Some(&tag),
            StatusCode::OK,
            &[("Cache-Control", "public, max-age=30")],
        );
        assert_eq!(resp.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(resp.headers().get(ETAG).unwrap(), &tag);
        assert_eq!(
            resp.headers().get("cache-control").unwrap(),
            "public, max-age=30"
        );
    }

    #[test]
    fn returns_304_when_second_if_none_match_header_matches() {
        let body = Bytes::from_static(br#"{"status":"ok"}"#);
        let tag = compute_etag(&body);
        let mut headers = HeaderMap::new();
        headers.append(IF_NONE_MATCH, HeaderValue::from_static("\"stale-etag\""));
        headers.append(IF_NONE_MATCH, HeaderValue::from_str(&tag).unwrap());

        let resp = etag_response_from_bytes(
            body,
            &headers,
            Some(&tag),
            StatusCode::OK,
            &[("Cache-Control", "public, max-age=30")],
        );
        assert_eq!(resp.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(resp.headers().get(ETAG).unwrap(), &tag);
    }
}

use std::collections::HashSet;
use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::Response;
use axum::routing::get;
use bytes::Bytes;
use serde::Deserialize;
use tokio::sync::{broadcast, mpsc};

use crate::AppState;
use crate::db::repo::OutboxRow;
use crate::error::{ApiError, AppQuery};
use crate::sse::{format_sse_frame, matches_channel, parse_channels, parse_last_event_id};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(25);
const STREAM_CHANNEL_CAPACITY: usize = 256;

const CONNECTED_FRAME: &[u8] = b": connected\n\n";
const HEARTBEAT_FRAME: &[u8] = b": heartbeat\n\n";

const REPLAY_OUTBOX_SQL: &str = r#"
SELECT seq, event_type, district_id, affected_dates, payload
FROM realtime_outbox
WHERE seq > $1
ORDER BY seq ASC
"#;

#[derive(Debug, Deserialize)]
struct StreamQuery {
    #[serde(default = "default_channels")]
    channels: String,
}

fn default_channels() -> String {
    "news:breaking".to_string()
}

/// Minimal `http_body::Body` adapter over an `mpsc::Receiver<Bytes>` for exact SSE wire framing.
struct SseBody(mpsc::Receiver<Bytes>);

impl http_body::Body for SseBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        self.0
            .poll_recv(cx)
            .map(|opt| opt.map(|chunk| Ok(http_body::Frame::data(chunk))))
    }
}

/// Mount the Server-Sent Events endpoint on an Axum router.
pub fn router() -> Router<AppState> {
    Router::new().route("/api/v1/events/stream", get(stream_events))
}

async fn stream_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    AppQuery(query): AppQuery<StreamQuery>,
) -> Result<Response, ApiError> {
    let subs = parse_channels(&query.channels)?;
    let last_event_id = headers
        .get("last-event-id")
        .and_then(|val| val.to_str().ok());
    let last_seq = parse_last_event_id(last_event_id);

    // Subscribe BEFORE replaying from Postgres so no events are lost in the gap.
    let mut event_rx = state.sse_hub.subscribe();
    let pool = state.pool.clone();
    let (tx, rx) = mpsc::channel::<Bytes>(STREAM_CHANNEL_CAPACITY);

    tokio::spawn(async move {
        if tx.send(Bytes::from_static(CONNECTED_FRAME)).await.is_err() {
            return;
        }

        let mut seen_seqs: HashSet<i64> = HashSet::new();

        if let Some(since_seq) = last_seq {
            let rows = match sqlx::query_as::<_, OutboxRow>(REPLAY_OUTBOX_SQL)
                .bind(since_seq)
                .fetch_all(&pool)
                .await
            {
                Ok(rows) => rows,
                Err(err) => {
                    tracing::warn!(
                        since_seq,
                        error = %err,
                        "Failed to replay realtime_outbox for SSE client"
                    );
                    return;
                }
            };

            for row in rows {
                if seen_seqs.contains(&row.seq) {
                    continue;
                }
                let payload_json = match serde_json::to_string(&row.payload) {
                    Ok(json) => json,
                    Err(err) => {
                        tracing::warn!(
                            seq = row.seq,
                            error = %err,
                            "Failed to serialize replayed outbox payload; emitting empty object"
                        );
                        "{}".to_string()
                    }
                };
                if matches_channel(
                    &row.event_type,
                    row.district_id.as_deref(),
                    &payload_json,
                    &subs,
                ) {
                    seen_seqs.insert(row.seq);
                    let frame = format_sse_frame(row.seq, &row.event_type, &payload_json);
                    if tx.send(Bytes::from(frame)).await.is_err() {
                        return;
                    }
                }
            }
        }

        loop {
            match tokio::time::timeout(HEARTBEAT_INTERVAL, event_rx.recv()).await {
                Err(_) => {
                    if tx.send(Bytes::from_static(HEARTBEAT_FRAME)).await.is_err() {
                        break;
                    }
                }
                Ok(Ok(event)) => {
                    if seen_seqs.contains(&event.seq) {
                        continue;
                    }
                    if matches_channel(
                        &event.event_type,
                        event.district_id.as_deref(),
                        &event.payload_json,
                        &subs,
                    ) {
                        seen_seqs.insert(event.seq);
                        let frame =
                            format_sse_frame(event.seq, &event.event_type, &event.payload_json);
                        if tx.send(Bytes::from(frame)).await.is_err() {
                            break;
                        }
                    }
                }
                Ok(Err(broadcast::error::RecvError::Lagged(skipped))) => {
                    tracing::warn!(skipped, "SSE client lagged behind broadcast hub");
                }
                Ok(Err(broadcast::error::RecvError::Closed)) => break,
            }
        }
    });

    let response = Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream; charset=utf-8"),
        )
        .header(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"))
        .header(header::CONNECTION, HeaderValue::from_static("keep-alive"))
        .header(
            HeaderName::from_static("x-accel-buffering"),
            HeaderValue::from_static("no"),
        )
        .body(Body::new(SseBody(rx)))
        .map_err(|err| {
            tracing::error!(error = %err, "Failed to build SSE HTTP response");
            ApiError::internal("An internal server error occurred.")
        })?;

    Ok(response)
}

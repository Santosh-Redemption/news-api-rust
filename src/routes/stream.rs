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
    let shutdown = state.shutdown.clone();
    let (tx, rx) = mpsc::channel::<Bytes>(STREAM_CHANNEL_CAPACITY);

    tokio::spawn(async move {
        if shutdown.is_cancelled() || tx.send(Bytes::from_static(CONNECTED_FRAME)).await.is_err() {
            return;
        }

        let mut last_sent_seq: i64 = 0;

        if let Some(since_seq) = last_seq {
            let rows = tokio::select! {
                () = shutdown.cancelled() => return,
                () = tx.closed() => return,
                res = sqlx::query_as::<_, OutboxRow>(REPLAY_OUTBOX_SQL)
                    .bind(since_seq)
                    .fetch_all(&pool) => {
                    match res {
                        Ok(rows) => rows,
                        Err(err) => {
                            tracing::warn!(
                                since_seq,
                                error = %err,
                                "Failed to replay realtime_outbox for SSE client"
                            );
                            return;
                        }
                    }
                }
            };

            for row in rows {
                if shutdown.is_cancelled() || tx.is_closed() {
                    return;
                }
                if row.seq <= last_sent_seq {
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
                    last_sent_seq = row.seq;
                    let frame = format_sse_frame(row.seq, &row.event_type, &payload_json);
                    if tx.send(Bytes::from(frame)).await.is_err() {
                        return;
                    }
                }
            }
        }

        let mut next_heartbeat = tokio::time::Instant::now() + HEARTBEAT_INTERVAL;

        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                () = tx.closed() => break,
                () = tokio::time::sleep_until(next_heartbeat) => {
                    if tx.send(Bytes::from_static(HEARTBEAT_FRAME)).await.is_err() {
                        break;
                    }
                    next_heartbeat = tokio::time::Instant::now() + HEARTBEAT_INTERVAL;
                }
                recv = event_rx.recv() => match recv {
                    Ok(event) => {
                        if event.seq <= last_sent_seq {
                            continue;
                        }
                        if matches_channel(
                            &event.event_type,
                            event.district_id.as_deref(),
                            &event.payload_json,
                            &subs,
                        ) {
                            last_sent_seq = event.seq;
                            let frame =
                                format_sse_frame(event.seq, &event.event_type, &event.payload_json);
                            if tx.send(Bytes::from(frame)).await.is_err() {
                                break;
                            }
                            next_heartbeat = tokio::time::Instant::now() + HEARTBEAT_INTERVAL;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        tracing::warn!(skipped, "SSE client lagged behind broadcast hub");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Settings;
    use crate::db::pool::create_pool_lazy;
    use crate::sse::SseOutboxEvent;
    use http_body_util::BodyExt;
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn sse_stream_terminates_on_shutdown_cancellation() {
        let settings = Settings::default();
        let pool = create_pool_lazy(&settings).unwrap();
        let shutdown = CancellationToken::new();
        let state = AppState::with_shutdown(pool, settings, shutdown.clone());
        let resp = stream_events(
            State(state),
            HeaderMap::new(),
            AppQuery(StreamQuery {
                channels: "news:breaking".to_string(),
            }),
        )
        .await
        .unwrap();

        let mut body = resp.into_body();
        let first = tokio::time::timeout(Duration::from_secs(1), body.frame())
            .await
            .expect("connected frame")
            .expect("some frame")
            .expect("ok frame")
            .into_data()
            .unwrap();
        assert_eq!(first, Bytes::from_static(CONNECTED_FRAME));

        shutdown.cancel();
        let ended = tokio::time::timeout(Duration::from_secs(1), body.frame())
            .await
            .expect("stream must end promptly on shutdown");
        assert!(ended.is_none());
    }

    #[tokio::test]
    async fn sse_stream_exits_promptly_on_disconnect_and_dedups_by_seq() {
        let settings = Settings::default();
        let pool = create_pool_lazy(&settings).unwrap();
        let state = AppState::new(pool, settings);
        let hub = state.sse_hub.clone();

        let resp = stream_events(
            State(state),
            HeaderMap::new(),
            AppQuery(StreamQuery {
                channels: "news:breaking".to_string(),
            }),
        )
        .await
        .unwrap();
        let mut body = resp.into_body();
        let _connected = body.frame().await.unwrap().unwrap().into_data().unwrap();

        hub.publish(SseOutboxEvent {
            seq: 10,
            event_type: "cluster_upserted".to_string(),
            district_id: None,
            affected_dates: vec![],
            payload_json: "{}".to_string(),
        });
        hub.publish(SseOutboxEvent {
            seq: 10,
            event_type: "cluster_upserted".to_string(),
            district_id: None,
            affected_dates: vec![],
            payload_json: "{}".to_string(),
        });
        hub.publish(SseOutboxEvent {
            seq: 11,
            event_type: "cluster_upserted".to_string(),
            district_id: None,
            affected_dates: vec![],
            payload_json: "{}".to_string(),
        });

        let f1 = tokio::time::timeout(Duration::from_secs(1), body.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        let f2 = tokio::time::timeout(Duration::from_secs(1), body.frame())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert!(String::from_utf8_lossy(&f1).starts_with("id: 10\n"));
        assert!(String::from_utf8_lossy(&f2).starts_with("id: 11\n"));

        assert_eq!(hub.receiver_count(), 1);
        drop(body);
        // Yield briefly and verify the spawned task dropped its broadcast receiver immediately.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(hub.receiver_count(), 0);
    }
}

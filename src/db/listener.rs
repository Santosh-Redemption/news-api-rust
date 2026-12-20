use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::PgListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::cache::AppCaches;
use crate::db::repo::OutboxRow;
use crate::sse::{SseHub, SseOutboxEvent};

const NEWS_EVENTS_CHANNEL: &str = "news_events";
const RECONNECT_DELAY: Duration = Duration::from_secs(1);

const MAX_SEQ_SQL: &str = "SELECT COALESCE(MAX(seq), 0)::bigint FROM realtime_outbox";
const DRAIN_OUTBOX_SQL: &str = r#"
SELECT seq, event_type, district_id, affected_dates, payload
FROM realtime_outbox
WHERE seq > $1
ORDER BY seq ASC
"#;

/// Spawn the background PostgreSQL `LISTEN news_events` outbox drain loop.
///
/// On each notification (and immediately after reconnect), rows with `seq > last_seq`
/// are drained in ascending order, caches are invalidated, and events are published
/// to `sse_hub`. Terminates promptly when `shutdown` is cancelled.
pub fn spawn_outbox_listener(
    pool: PgPool,
    caches: Arc<AppCaches>,
    sse_hub: Arc<SseHub>,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut last_seq: i64 = 0;

        loop {
            if shutdown.is_cancelled() {
                break;
            }

            match listen_once(&pool, &caches, &sse_hub, &shutdown, &mut last_seq).await {
                Ok(()) => break,
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "Postgres LISTEN loop interrupted; reconnecting..."
                    );
                    tokio::select! {
                        () = shutdown.cancelled() => break,
                        () = tokio::time::sleep(RECONNECT_DELAY) => {}
                    }
                }
            }
        }
    })
}

async fn listen_once(
    pool: &PgPool,
    caches: &AppCaches,
    sse_hub: &SseHub,
    shutdown: &CancellationToken,
    last_seq: &mut i64,
) -> Result<(), sqlx::Error> {
    if *last_seq == 0 {
        let max_seq = sqlx::query_scalar::<_, i64>(MAX_SEQ_SQL)
            .fetch_one(pool)
            .await?;
        *last_seq = max_seq;
    }

    let mut listener = PgListener::connect_with(pool).await?;
    listener.listen(NEWS_EVENTS_CHANNEL).await?;

    // Drain once after subscribing to catch rows inserted during initial connect or reconnect.
    drain_outbox(pool, caches, sse_hub, last_seq).await?;

    loop {
        tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            res = listener.recv() => {
                let _notification = res?;
            }
        }

        drain_outbox(pool, caches, sse_hub, last_seq).await?;
    }
}

async fn drain_outbox(
    pool: &PgPool,
    caches: &AppCaches,
    sse_hub: &SseHub,
    last_seq: &mut i64,
) -> Result<(), sqlx::Error> {
    let rows = sqlx::query_as::<_, OutboxRow>(DRAIN_OUTBOX_SQL)
        .bind(*last_seq)
        .fetch_all(pool)
        .await?;

    for row in rows {
        caches.invalidate_for_outbox_event(&row.event_type, &row.affected_dates);
        let payload_json = match serde_json::to_string(&row.payload) {
            Ok(json) => json,
            Err(err) => {
                tracing::warn!(
                    seq = row.seq,
                    error = %err,
                    "Failed to serialize outbox payload; emitting empty object"
                );
                "{}".to_string()
            }
        };
        sse_hub.publish(SseOutboxEvent {
            seq: row.seq,
            event_type: row.event_type,
            district_id: row.district_id,
            affected_dates: row.affected_dates,
            payload_json,
        });
        *last_seq = row.seq;
    }

    Ok(())
}

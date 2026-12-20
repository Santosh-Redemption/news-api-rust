use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

use crate::config::Settings;

/// Pool tuning mirroring `News/backend/app/db/session.py`.
/// Azure closes idle TCP connections silently after ~240s; recycle below that threshold.
pub const DB_MAX_CONNECTIONS: u32 = 8;
pub const DB_MIN_CONNECTIONS: u32 = 1;
pub const DB_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(15);
pub const DB_IDLE_TIMEOUT: Duration = Duration::from_secs(180);
pub const DB_MAX_LIFETIME: Duration = Duration::from_secs(180);

/// Create the shared PostgreSQL connection pool.
pub async fn create_pool(settings: &Settings) -> Result<PgPool, String> {
    let connect_options = settings.pg_connect_options()?;
    PgPoolOptions::new()
        .max_connections(DB_MAX_CONNECTIONS)
        .min_connections(DB_MIN_CONNECTIONS)
        .acquire_timeout(DB_ACQUIRE_TIMEOUT)
        .idle_timeout(Some(DB_IDLE_TIMEOUT))
        .max_lifetime(Some(DB_MAX_LIFETIME))
        .test_before_acquire(true)
        .connect_with(connect_options)
        .await
        .map_err(|e| format!("Failed to connect to PostgreSQL: {e}"))
}

/// Create a lazy PostgreSQL pool (used on startup fallback and by tests without connecting immediately).
pub fn create_pool_lazy(settings: &Settings) -> Result<PgPool, String> {
    let connect_options = settings.pg_connect_options()?;
    Ok(PgPoolOptions::new()
        .max_connections(DB_MAX_CONNECTIONS)
        .min_connections(0)
        .acquire_timeout(DB_ACQUIRE_TIMEOUT)
        .idle_timeout(Some(DB_IDLE_TIMEOUT))
        .max_lifetime(Some(DB_MAX_LIFETIME))
        .test_before_acquire(true)
        .connect_lazy_with(connect_options))
}

/// Create a dedicated lazy 1-connection pool for `PgListener` so it never steals from the HTTP pool.
pub fn create_listener_pool(settings: &Settings) -> Result<PgPool, String> {
    let connect_options = settings.pg_connect_options()?;
    Ok(PgPoolOptions::new()
        .max_connections(1)
        .min_connections(0)
        .acquire_timeout(DB_ACQUIRE_TIMEOUT)
        .test_before_acquire(true)
        .connect_lazy_with(connect_options))
}

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::ExitCode;
use std::time::Duration;

use news_api::config::Settings;
use news_api::db::listener::spawn_outbox_listener;
use news_api::db::pool::{create_listener_pool, create_pool, create_pool_lazy};
use news_api::{AppState, build_app};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> ExitCode {
    if std::env::args().any(|arg| arg == "--healthcheck") {
        let port = std::env::var("PORT")
            .ok()
            .and_then(|v| v.trim().parse::<u16>().ok())
            .unwrap_or(8000);
        return if run_healthcheck(port) {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let settings = match Settings::from_env() {
        Ok(s) => s,
        Err(err) => {
            tracing::error!(error = %err, "Failed to load configuration");
            return ExitCode::FAILURE;
        }
    };

    let pool = match create_pool(&settings).await {
        Ok(p) => p,
        Err(err) => {
            tracing::warn!(
                error = %err,
                "Initial PostgreSQL connection failed; starting with lazy pool"
            );
            match create_pool_lazy(&settings) {
                Ok(p) => p,
                Err(e) => {
                    tracing::error!(error = %e, "Invalid PostgreSQL configuration");
                    return ExitCode::FAILURE;
                }
            }
        }
    };

    let listener_pool = match create_listener_pool(&settings) {
        Ok(p) => p,
        Err(err) => {
            tracing::error!(error = %err, "Failed to initialize PostgreSQL listener pool");
            return ExitCode::FAILURE;
        }
    };

    let bind_addr: SocketAddr = match format!("{}:{}", settings.host, settings.port).parse() {
        Ok(addr) => addr,
        Err(err) => {
            tracing::error!(error = %err, "Invalid HOST/PORT bind address");
            return ExitCode::FAILURE;
        }
    };

    let shutdown_token = CancellationToken::new();
    let listener = match TcpListener::bind(bind_addr).await {
        Ok(l) => l,
        Err(err) => {
            tracing::error!(error = %err, addr = %bind_addr, "Failed to bind TCP listener");
            return ExitCode::FAILURE;
        }
    };

    let state = AppState::with_shutdown(pool.clone(), settings, shutdown_token.clone());
    let listener_handle = spawn_outbox_listener(
        state.pool.clone(),
        listener_pool.clone(),
        state.caches.clone(),
        state.sse_hub.clone(),
        shutdown_token.clone(),
    );

    let app = build_app(state);
    tracing::info!(addr = %bind_addr, "news_api-rust listening");

    let serve_result = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(shutdown_token.clone()))
        .await;

    shutdown_token.cancel();
    let _ = listener_handle.await;
    listener_pool.close().await;
    pool.close().await;

    if let Err(err) = serve_result {
        tracing::error!(error = %err, "HTTP server exited with error");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}

async fn shutdown_signal(token: CancellationToken) {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {
            tracing::info!("Received SIGINT, shutting down");
            token.cancel();
        }
        () = terminate => {
            tracing::info!("Received SIGTERM, shutting down");
            token.cancel();
        }
        () = token.cancelled() => {}
    }
}

fn run_healthcheck(port: u16) -> bool {
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let timeout = Duration::from_secs(5);
    let mut stream = match TcpStream::connect_timeout(&addr, timeout) {
        Ok(s) => s,
        Err(_) => return false,
    };
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));
    let req = format!("GET /health HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n");
    if stream.write_all(req.as_bytes()).is_err() {
        return false;
    }
    let mut buf = [0u8; 256];
    let n = match stream.read(&mut buf) {
        Ok(n) if n > 0 => n,
        _ => return false,
    };
    let head = std::str::from_utf8(&buf[..n]).unwrap_or("");
    head.starts_with("HTTP/1.1 200") || head.starts_with("HTTP/1.0 200")
}

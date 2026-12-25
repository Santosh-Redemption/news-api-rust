use std::env;
use std::str::FromStr;

use sqlx::postgres::{PgConnectOptions, PgSslMode};
use url::Url;

/// Runtime configuration loaded from environment variables or `.env`.
#[derive(Debug, Clone)]
pub struct Settings {
    pub database_url: String,
    pub cors_origins: String,
    pub map_base_url: String,
    pub news_portal_base_url: String,
    pub admin_api_key: String,
    pub host: String,
    pub port: u16,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            database_url: "postgresql://postgres:postgres@localhost:5433/postgres".to_owned(),
            cors_origins: "http://localhost:3000,http://localhost:3001".to_owned(),
            map_base_url: "http://localhost:3000".to_owned(),
            news_portal_base_url: "https://news.aparajeyo.com".to_owned(),
            admin_api_key: String::new(),
            host: "0.0.0.0".to_owned(),
            port: 8000,
        }
    }
}

impl Settings {
    /// Load settings from `.env` (if present) and process environment variables.
    pub fn from_env() -> Result<Self, String> {
        let _ = dotenvy::dotenv();
        let defaults = Self::default();

        let port = match env::var("PORT") {
            Ok(raw) if !raw.trim().is_empty() => raw
                .trim()
                .parse::<u16>()
                .map_err(|e| format!("Invalid PORT '{raw}': {e}"))?,
            _ => defaults.port,
        };

        Ok(Self {
            database_url: env::var("DATABASE_URL")
                .ok()
                .filter(|v| !v.trim().is_empty())
                .unwrap_or(defaults.database_url),
            cors_origins: env::var("CORS_ORIGINS")
                .ok()
                .filter(|v| !v.trim().is_empty())
                .unwrap_or(defaults.cors_origins),
            map_base_url: env::var("MAP_BASE_URL")
                .ok()
                .filter(|v| !v.trim().is_empty())
                .unwrap_or(defaults.map_base_url),
            news_portal_base_url: env::var("NEWS_PORTAL_BASE_URL")
                .ok()
                .filter(|v| !v.trim().is_empty())
                .unwrap_or(defaults.news_portal_base_url),
            admin_api_key: admin_api_key_from_opt(env::var("ADMIN_API_KEY").ok().as_deref()),
            host: env::var("HOST")
                .ok()
                .filter(|v| !v.trim().is_empty())
                .unwrap_or(defaults.host),
            port,
        })
    }

    /// Parse comma-separated CORS origins, trimming whitespace and dropping blanks.
    pub fn cors_origins_list(&self) -> Vec<String> {
        self.cors_origins
            .split(',')
            .map(str::trim)
            .filter(|origin| !origin.is_empty())
            .map(ToOwned::to_owned)
            .collect()
    }

    /// Build SQLx `PgConnectOptions` from `self.database_url`.
    pub fn pg_connect_options(&self) -> Result<PgConnectOptions, String> {
        parse_pg_connect_options(&self.database_url)
    }
}

/// Trim `ADMIN_API_KEY` so whitespace-only values fail closed as disabled (`503 ADMIN_DISABLED`).
pub fn admin_api_key_from_opt(raw: Option<&str>) -> String {
    raw.map(str::trim).unwrap_or_default().to_owned()
}

/// Normalize Python/asyncpg Postgres DSNs and map `?ssl=` / `?sslmode=` to `PgSslMode`.
pub fn parse_pg_connect_options(raw_url: &str) -> Result<PgConnectOptions, String> {
    let trimmed = raw_url.trim();
    let normalized = if let Some(rest) = trimmed.strip_prefix("postgresql+asyncpg://") {
        format!("postgresql://{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("postgres://") {
        format!("postgresql://{rest}")
    } else {
        trimmed.to_owned()
    };

    let mut parsed =
        Url::parse(&normalized).map_err(|e| format!("Invalid DATABASE_URL: {e}"))?;

    let mut ssl_override: Option<PgSslMode> = None;
    let mut kept_pairs: Vec<(String, String)> = Vec::new();
    for (k, v) in parsed.query_pairs() {
        let key = k.to_ascii_lowercase();
        if key == "ssl" || key == "sslmode" {
            ssl_override = Some(parse_ssl_mode(&v)?);
        } else {
            kept_pairs.push((k.into_owned(), v.into_owned()));
        }
    }

    if kept_pairs.is_empty() {
        parsed.set_query(None);
    } else {
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in &kept_pairs {
            serializer.append_pair(k, v);
        }
        parsed.set_query(Some(&serializer.finish()));
    }

    let mut opts = PgConnectOptions::from_str(parsed.as_str())
        .map_err(|e| format!("Invalid PostgreSQL connect options: {e}"))?;

    if let Some(mode) = ssl_override {
        opts = opts.ssl_mode(mode);
    }

    opts = opts.options([
        ("idle_in_transaction_session_timeout", "60s"),
        ("statement_timeout", "180000"),
    ]);
    Ok(opts)
}

fn parse_ssl_mode(raw: &str) -> Result<PgSslMode, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "disable" | "false" | "0" => Ok(PgSslMode::Disable),
        "allow" => Ok(PgSslMode::Allow),
        "prefer" => Ok(PgSslMode::Prefer),
        "require" | "true" | "1" => Ok(PgSslMode::Require),
        "verify-ca" => Ok(PgSslMode::VerifyCa),
        "verify-full" => Ok(PgSslMode::VerifyFull),
        other => Err(format!("Unsupported ssl/sslmode value '{other}'")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_asyncpg_with_ssl_require() {
        let opts = parse_pg_connect_options(
            "postgresql+asyncpg://postgres:secret@10.10.1.4:5432/postgres?ssl=require",
        )
        .expect("should parse");
        assert_eq!(opts.get_host(), "10.10.1.4");
        assert_eq!(opts.get_port(), 5432);
        assert_eq!(opts.get_username(), "postgres");
        assert_eq!(opts.get_database(), Some("postgres"));
        assert!(matches!(opts.get_ssl_mode(), PgSslMode::Require));
    }

    #[test]
    fn normalizes_postgres_scheme_and_sslmode_verify_full() {
        let opts = parse_pg_connect_options(
            "postgres://user:pass@db.example.com:6543/news?sslmode=verify-full&application_name=api",
        )
        .expect("should parse");
        assert_eq!(opts.get_host(), "db.example.com");
        assert_eq!(opts.get_port(), 6543);
        assert!(matches!(opts.get_ssl_mode(), PgSslMode::VerifyFull));
    }

    #[test]
    fn supports_ssl_disable_and_default() {
        let disabled = parse_pg_connect_options(
            "postgresql://postgres:postgres@localhost:5433/postgres?ssl=disable",
        )
        .expect("should parse");
        assert!(matches!(disabled.get_ssl_mode(), PgSslMode::Disable));

        let default_opts =
            parse_pg_connect_options("postgresql://postgres:postgres@localhost:5433/postgres")
                .expect("should parse");
        assert_eq!(default_opts.get_port(), 5433);
    }

    #[test]
    fn parses_cors_origins_trimmed() {
        let settings = Settings {
            cors_origins: " https://a.example , , https://b.example ".to_owned(),
            ..Settings::default()
        };
        assert_eq!(
            settings.cors_origins_list(),
            vec!["https://a.example".to_owned(), "https://b.example".to_owned()]
        );
    }

    #[test]
    fn trims_admin_api_key_value() {
        assert_eq!(admin_api_key_from_opt(None), "");
        assert_eq!(admin_api_key_from_opt(Some("   \t\n ")), "");
        assert_eq!(admin_api_key_from_opt(Some("  secret-123  ")), "secret-123");
    }
}

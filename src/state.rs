//! Process-wide configuration (environment variables, all with defaults) and
//! the state every handler shares.

use std::{
    env,
    path::PathBuf,
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use crate::db::Db;

#[derive(Clone, Debug)]
pub struct Config {
    pub bind: String,
    pub port: u16,
    pub data_dir: PathBuf,
    /// How long a forwarded request waits for a quick answer before the
    /// client gets a taskId instead.
    pub direct_wait: Duration,
    /// Upper bound for the whole upstream exchange of one task.
    pub upstream_timeout: Duration,
    pub retention_days: i64,
    /// Largest request body accepted from a client (413 above that).
    pub max_request_body: usize,
    /// Request bodies up to this size are kept with the record.
    pub max_request_body_save: usize,
    /// Text-like responses up to this size live in SQLite, bigger ones spill
    /// to disk like downloads.
    pub max_db_body: usize,
}

impl Config {
    pub fn from_env() -> Result<Config, String> {
        Ok(Config {
            bind: env_str("ASYNC_HTTP_BIND", "0.0.0.0"),
            port: env_parse("ASYNC_HTTP_PORT", 1831)?,
            data_dir: env_path("ASYNC_HTTP_DATA_DIR", "./data"),
            direct_wait: Duration::from_millis(env_parse("ASYNC_HTTP_DIRECT_WAIT_MS", 5000)?),
            upstream_timeout: Duration::from_secs(env_parse("ASYNC_HTTP_UPSTREAM_TIMEOUT_SECS", 600)?),
            retention_days: env_parse("ASYNC_HTTP_RETENTION_DAYS", 7)?,
            max_request_body: mb(env_parse("ASYNC_HTTP_MAX_REQUEST_BODY_MB", 32)?),
            max_db_body: mb(env_parse("ASYNC_HTTP_MAX_DB_BODY_MB", 4)?),
            max_request_body_save: mb(1),
        })
    }

    pub fn db_path(&self) -> PathBuf {
        self.data_dir.join("async.db")
    }

    pub fn files_dir(&self) -> PathBuf {
        self.data_dir.join("files")
    }

    pub fn retention(&self) -> Duration {
        Duration::from_secs(self.retention_days as u64 * 86_400)
    }
}

fn mb(n: u64) -> usize {
    (n * 1024 * 1024) as usize
}

fn env_str(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_path(key: &str, default: &str) -> PathBuf {
    env::var_os(key)
        .map(PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| PathBuf::from(default))
}

fn env_parse<T>(key: &str, default: T) -> Result<T, String>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    match env::var(key) {
        Ok(v) if !v.trim().is_empty() => v.trim().parse::<T>().map_err(|e| format!("{key}: {e}")),
        _ => Ok(default),
    }
}

pub struct AppState {
    pub cfg: Config,
    pub db: Db,
    pub client: reqwest::Client,
}

pub type App = Arc<AppState>;

/// No proxy from the environment (this *is* the proxy), no redirects (a 3xx
/// is the upstream's answer and goes to the client unchanged), a short
/// connect timeout so an unreachable host fails instead of hanging.
pub fn build_client() -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .no_proxy()
        .build()
}

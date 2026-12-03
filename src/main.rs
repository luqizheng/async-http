//! async-http: turn any HTTP request into an async task.
//!
//! Requests carrying an `ASYNC_HOST` header are forwarded to that host. When
//! the upstream answers within a few seconds the client gets that answer
//! straight away; otherwise it gets a taskId to poll via `getStatus` /
//! `getResult`. Every forwarding is recorded in SQLite for seven days and can
//! be browsed on the root page.

mod admin;
mod db;
mod proxy;
mod result;
mod state;
mod util;

use std::{sync::Arc, time::{Duration, SystemTime}};

use axum::{routing::get, Router};
use chrono::{SecondsFormat, Utc};
use tracing_subscriber::EnvFilter;

use crate::state::{App, AppState};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .init();

    let cfg = match state::Config::from_env() {
        Ok(cfg) => cfg,
        Err(e) => {
            eprintln!("configuration error: {e}");
            std::process::exit(2);
        }
    };
    if let Err(e) = tokio::fs::create_dir_all(cfg.files_dir()).await {
        eprintln!("cannot create data directory {}: {e}", cfg.files_dir().display());
        std::process::exit(1);
    }
    let db = match db::Db::open(&cfg.db_path()) {
        Ok(db) => db,
        Err(e) => {
            eprintln!("cannot open database {}: {e}", cfg.db_path().display());
            std::process::exit(1);
        }
    };
    let client = match state::build_client() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("cannot build http client: {e}");
            std::process::exit(1);
        }
    };
    let app: App = Arc::new(AppState { cfg, db, client });

    // Whatever the previous process had in flight can no longer finish.
    match app
        .db
        .fail_pending("server restarted before the task finished")
        .await
    {
        Ok(n) if n > 0 => tracing::warn!(count = n, "marked interrupted tasks as failed"),
        Err(e) => tracing::error!(error = %e, "could not mark interrupted tasks"),
        _ => {}
    }
    if let Err(e) = purge_expired(&app).await {
        tracing::error!(error = %e, "could not purge expired records");
    }

    let router = Router::new()
        .route("/", get(admin::index))
        .route("/getStatus/{task_id}", get(result::get_status))
        .route("/getResult/{task_id}", get(result::get_result))
        .route("/api/records", get(admin::list_records))
        .route("/api/records/{task_id}", get(admin::record_detail))
        .route("/api/records/{task_id}/body", get(admin::record_body))
        .fallback(proxy::proxy)
        .with_state(Arc::clone(&app));

    let housekeeping = tokio::spawn(cleanup_loop(Arc::clone(&app)));

    let listener = match tokio::net::TcpListener::bind((app.cfg.bind.as_str(), app.cfg.port)).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("cannot listen on {}:{}: {e}", app.cfg.bind, app.cfg.port);
            std::process::exit(1);
        }
    };
    tracing::info!(
        bind = %app.cfg.bind,
        port = app.cfg.port,
        data_dir = %app.cfg.data_dir.display(),
        direct_wait_ms = app.cfg.direct_wait.as_millis() as u64,
        retention_days = app.cfg.retention_days,
        "async-http listening"
    );
    if let Err(e) = axum::serve(listener, router).await {
        tracing::error!(error = %e, "server stopped");
    }
    housekeeping.abort();
}

/// Hourly sweep; the first purge already ran at startup.
async fn cleanup_loop(app: App) {
    let mut tick = tokio::time::interval(Duration::from_secs(3600));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.tick().await;
    loop {
        tick.tick().await;
        if let Err(e) = purge_expired(&app).await {
            tracing::error!(error = %e, "could not purge expired records");
        }
    }
}

/// Drop records older than the retention window together with their files.
async fn purge_expired(app: &App) -> Result<usize, String> {
    let cutoff = (Utc::now() - chrono::Duration::days(app.cfg.retention_days))
        .to_rfc3339_opts(SecondsFormat::Secs, true);
    let (removed, files) = app
        .db
        .purge_before(&cutoff)
        .await
        .map_err(|e| e.to_string())?;
    for rel in &files {
        let _ = tokio::fs::remove_file(app.cfg.data_dir.join(rel)).await;
    }
    let swept = sweep_orphan_files(app).await;
    if removed > 0 || swept > 0 {
        tracing::info!(removed, swept, "purged expired records");
    }
    Ok(removed)
}

/// Files whose record never got written (crash mid-download) are swept by age.
async fn sweep_orphan_files(app: &App) -> usize {
    let cutoff = SystemTime::now()
        .checked_sub(app.cfg.retention())
        .unwrap_or(SystemTime::UNIX_EPOCH);
    let mut swept = 0;
    let Ok(mut entries) = tokio::fs::read_dir(app.cfg.files_dir()).await else {
        return 0;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let Ok(modified) = entry.metadata().await.and_then(|m| m.modified()) else {
            continue;
        };
        if modified < cutoff && tokio::fs::remove_file(entry.path()).await.is_ok() {
            swept += 1;
        }
    }
    swept
}

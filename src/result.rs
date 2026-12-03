//! `getStatus` / `getResult` – the two endpoints clients poll after receiving
//! a taskId.

use axum::{
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

use crate::{
    db::{self, STATE_FAILED, STATE_PENDING},
    proxy::{replay, ReplayBody},
    state::App,
    util,
};

/// `true` once the task is finished (successfully or not), `false` while it
/// is still running.
pub async fn get_status(Path(task_id): Path<String>, State(app): State<App>) -> Response {
    match app.db.get_task(&task_id).await {
        Ok(Some(t)) => Json(t.state != STATE_PENDING).into_response(),
        Ok(None) => util::error_response(StatusCode::NOT_FOUND, "task not found"),
        Err(e) => {
            tracing::error!(task_id = %task_id, error = %e, "database error");
            util::error_response(StatusCode::INTERNAL_SERVER_ERROR, "database error")
        }
    }
}

/// The stored upstream response: status, headers and body exactly as received.
pub async fn get_result(Path(task_id): Path<String>, State(app): State<App>) -> Response {
    let task = match app.db.get_task(&task_id).await {
        Ok(Some(t)) => t,
        Ok(None) => return util::error_response(StatusCode::NOT_FOUND, "task not found"),
        Err(e) => {
            tracing::error!(task_id = %task_id, error = %e, "database error");
            return util::error_response(StatusCode::INTERNAL_SERVER_ERROR, "database error");
        }
    };

    match task.state.as_str() {
        STATE_PENDING => (
            StatusCode::ACCEPTED,
            Json(json!({ "taskId": task.task_id, "status": "pending" })),
        )
            .into_response(),
        STATE_FAILED => failed_response(&task),
        _ => done_response(&app, task).await,
    }
}

fn failed_response(task: &db::Task) -> Response {
    (
        StatusCode::BAD_GATEWAY,
        Json(json!({
            "taskId": task.task_id,
            "status": "failed",
            "upstreamStatus": task.status_code,
            "error": task.error.as_deref().unwrap_or("upstream request failed"),
        })),
    )
        .into_response()
}

async fn done_response(app: &App, task: db::Task) -> Response {
    let status = task
        .status_code
        .and_then(|c| u16::try_from(c).ok())
        .and_then(|c| StatusCode::from_u16(c).ok())
        .unwrap_or(StatusCode::BAD_GATEWAY);
    let pairs = serde_json::from_str::<Vec<(String, String)>>(
        &task.response_headers.clone().unwrap_or_default(),
    )
    .unwrap_or_default();
    let headers = util::headers_from_pairs(&pairs);

    let body = if task.is_file {
        match task.file_path {
            Some(rel) => ReplayBody::File(
                app.cfg.data_dir.join(rel),
                task.response_size.unwrap_or(0).max(0) as u64,
            ),
            None => ReplayBody::Empty,
        }
    } else {
        match task.response_body {
            Some(b) if !b.is_empty() => ReplayBody::Bytes(Bytes::from(b)),
            _ => ReplayBody::Empty,
        }
    };

    replay(status, &headers, body).await
}

//! The forwarding handler: record the task, run the upstream request in the
//! background and answer every submission with the same
//! `{taskId, status, time}` envelope so clients only parse one shape.

use std::{
    fmt,
    io,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::Instant,
};

use axum::{
    body::{Body, Bytes},
    extract::{Request, State},
    http::{request::Parts, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use chrono::Local;
use futures_util::{Stream, StreamExt};
use http_body_util::BodyExt;
use serde_json::json;
use tokio::{io::AsyncWriteExt, sync::oneshot};
use tokio_util::io::ReaderStream;

use crate::{
    db::{NewTask, Outcome, StoredBody},
    state::App,
    util,
};

const ASYNC_HOST_HEADER: &str = "ASYNC_HOST";

/// What the submit response reports about a task.
enum SubmitState {
    /// The upstream answered within the wait window (any status code).
    Done(Option<i64>),
    /// Still running; the client should poll `getStatus`.
    Pending,
    /// Terminal failure, e.g. the upstream could not be reached.
    Failed(String),
}

impl SubmitState {
    fn name(&self) -> &'static str {
        match self {
            SubmitState::Done(_) => "done",
            SubmitState::Pending => "pending",
            SubmitState::Failed(_) => "failed",
        }
    }
}

/// Every forwarded request is answered with the same envelope so clients and
/// SDKs only have to understand one shape:
/// `{"taskId":…,"status":"done|pending|failed","time":…}`, plus
/// `upstreamStatus` when done and `error` when failed. The HTTP status is
/// always 200 – only client errors (missing header, oversized body) fail the
/// submission itself.
fn submitted_response(task_id: &str, state: SubmitState) -> Response {
    let mut envelope = json!({
        "taskId": task_id,
        "status": state.name(),
        "time": util::task_time(Local::now()),
    });
    let obj = envelope.as_object_mut().expect("envelope is a JSON object");
    match state {
        SubmitState::Done(upstream_status) => {
            obj.insert("upstreamStatus".into(), upstream_status.into());
        }
        SubmitState::Pending => {}
        SubmitState::Failed(error) => {
            obj.insert("error".into(), json!(error));
        }
    }
    (StatusCode::OK, Json(envelope)).into_response()
}

/// A stored upstream body, ready to be sent to a client.
pub enum ReplayBody {
    Bytes(Bytes),
    File(PathBuf, u64),
    Empty,
}

pub async fn proxy(State(app): State<App>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let path_and_query = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());

    let Some(upstream_host) = parts
        .headers
        .get(ASYNC_HOST_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|h| !h.is_empty())
    else {
        return util::error_response(StatusCode::BAD_REQUEST, "missing ASYNC_HOST header");
    };
    let Some(upstream_url) = build_upstream_url(upstream_host, &path_and_query) else {
        return util::error_response(StatusCode::BAD_REQUEST, "invalid ASYNC_HOST header");
    };

    let body = match read_body(body, app.cfg.max_request_body).await {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let Some(request) = build_request(&app, &parts, body.clone(), &upstream_url) else {
        return util::error_response(StatusCode::BAD_REQUEST, "invalid ASYNC_HOST header");
    };

    let task_id = uuid::Uuid::new_v4().to_string();
    let new_task = NewTask {
        task_id: task_id.clone(),
        method: parts.method.to_string(),
        path: path_and_query,
        upstream_host: upstream_host.to_string(),
        upstream_url,
        request_headers: serde_json::to_string(&util::header_pairs(&parts.headers))
            .unwrap_or_else(|_| "[]".to_string()),
        request_body: (body.len() <= app.cfg.max_request_body_save).then(|| body.to_vec()),
        request_body_size: body.len() as i64,
        created_at: util::utc_now(),
    };
    if let Err(e) = app.db.insert_task(new_task).await {
        tracing::error!(task_id = %task_id, error = %e, "could not record the task");
        return util::error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "could not record the task",
        );
    }

    // The upstream exchange outlives this handler on purpose: when the client
    // gets a taskId instead of an answer, the worker still stores the result.
    let started = Instant::now();
    let (tx, rx) = oneshot::channel::<Forwarded>();
    let worker = Arc::clone(&app);
    let worker_task_id = task_id.clone();
    tokio::spawn(async move {
        let result = forward(Arc::clone(&worker), request, &worker_task_id, started).await;
        if let Err(e) = worker.db.finish_task(&worker_task_id, result.outcome()).await {
            tracing::error!(task_id = %worker_task_id, error = %e, "could not store the result");
        }
        let _ = tx.send(result);
    });

    match tokio::time::timeout(app.cfg.direct_wait, rx).await {
        Ok(Ok(result)) => {
            let state = result.submitted_state();
            tracing::info!(
                task_id = %task_id,
                state = state.name(),
                ms = result.duration_ms,
                "task finished within the wait window"
            );
            let _ = app.db.mark_direct_return(&task_id).await;
            submitted_response(&task_id, state)
        }
        Ok(Err(_dropped)) => {
            submitted_response(&task_id, SubmitState::Failed("forwarding task failed".into()))
        }
        Err(_elapsed) => {
            tracing::info!(task_id = %task_id, "still running, taskId returned");
            submitted_response(&task_id, SubmitState::Pending)
        }
    }
}

/// `192.168.2.10:6666` + `/query?page=1` → `http://192.168.2.10:6666/query?page=1`.
/// A host that already carries a scheme keeps it.
fn build_upstream_url(host: &str, path_and_query: &str) -> Option<String> {
    let prefix = |n: usize| host.get(..n).map(|p| p.to_ascii_lowercase());
    let (scheme, rest) = match prefix(8) {
        Some(p) if p == "https://" => ("https", &host[8..]),
        _ => match prefix(7) {
            Some(p) if p == "http://" => ("http", &host[7..]),
            _ => ("http", host),
        },
    };
    let authority = rest.trim_end_matches('/');
    if authority.is_empty() || authority.contains(['/', '?', '#', '@', ' ', '\\']) {
        return None;
    }
    if !path_and_query.starts_with('/') {
        return None;
    }
    Some(format!("{scheme}://{authority}{path_and_query}"))
}

/// Same method, same path, every client header except hop-by-hop ones.
fn build_request(
    app: &App,
    parts: &Parts,
    body: Bytes,
    upstream_url: &str,
) -> Option<reqwest::Request> {
    let url = reqwest::Url::parse(upstream_url).ok()?;
    let mut builder = app
        .client
        .request(parts.method.clone(), url)
        .headers(util::without_hop_by_hop(&parts.headers));
    if !body.is_empty() {
        builder = builder.body(body.to_vec());
    }
    builder.build().ok()
}

async fn read_body(body: Body, limit: usize) -> Result<Bytes, Response> {
    let collected = http_body_util::Limited::new(body, limit)
        .collect()
        .await
        .map_err(|e| {
            let too_large = e.is::<http_body_util::LengthLimitError>();
            let status = if too_large {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            tracing::warn!(error = %e, "could not read the request body");
            util::error_response(
                status,
                if too_large {
                    "request body too large"
                } else {
                    "could not read the request body"
                },
            )
        })?;
    Ok(collected.to_bytes())
}

/// What the upstream exchange produced, for the direct reply and the record.
struct Forwarded {
    ok: bool,
    status: Option<StatusCode>,
    headers: HeaderMap,
    body: ReplayBody,
    /// Path relative to the data directory once the body went to disk.
    file_path: Option<String>,
    file_name: Option<String>,
    content_type: Option<String>,
    error: Option<String>,
    duration_ms: i64,
}

impl Forwarded {
    fn failed(error: String, started: Instant) -> Self {
        Forwarded {
            ok: false,
            status: None,
            headers: HeaderMap::new(),
            body: ReplayBody::Empty,
            file_path: None,
            file_name: None,
            content_type: None,
            error: Some(error),
            duration_ms: elapsed_ms(started),
        }
    }

    fn outcome(&self) -> Outcome {
        let body = match &self.body {
            ReplayBody::Bytes(b) => StoredBody::Inline(b.to_vec()),
            ReplayBody::File(_, size) => StoredBody::File {
                path: self.file_path.clone().unwrap_or_default(),
                name: self.file_name.clone(),
                size: *size as i64,
            },
            ReplayBody::Empty => StoredBody::Empty,
        };
        Outcome {
            ok: self.ok,
            status_code: self.status.map(|s| s.as_u16() as i64),
            response_headers: (!self.headers.is_empty())
                .then(|| serde_json::to_string(&util::header_pairs(&self.headers)).unwrap_or_else(|_| "[]".into())),
            body,
            content_type: self.content_type.clone(),
            error: self.error.clone(),
            finished_at: util::utc_now(),
            duration_ms: self.duration_ms,
        }
    }

    /// State for the submit response envelope.
    fn submitted_state(&self) -> SubmitState {
        if self.ok {
            SubmitState::Done(self.status.map(|s| i64::from(s.as_u16())))
        } else {
            SubmitState::Failed(
                self.error
                    .clone()
                    .unwrap_or_else(|| "upstream request failed".into()),
            )
        }
    }
}

/// Rebuild the upstream response: same status, same headers minus hop-by-hop
/// ones, the raw bytes exactly as they came in.
pub async fn replay(status: StatusCode, headers: &HeaderMap, body: ReplayBody) -> Response {
    let mut out_headers = util::without_hop_by_hop(headers);
    let body = match body {
        ReplayBody::Bytes(b) => Body::from(b),
        ReplayBody::Empty => Body::empty(),
        ReplayBody::File(path, size) => {
            out_headers.insert("content-length", HeaderValue::from(size));
            match tokio::fs::File::open(&path).await {
                Ok(file) => Body::from_stream(ReaderStream::new(file)),
                Err(_) => {
                    return util::error_response(
                        StatusCode::NOT_FOUND,
                        "stored response file is missing",
                    )
                }
            }
        }
    };
    let mut resp = Response::builder()
        .status(status)
        .body(body)
        .unwrap_or_else(|_| {
            util::error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not build response",
            )
        });
    // hyper fills in content-length for in-memory bodies when it is absent.
    *resp.headers_mut() = out_headers;
    resp
}

async fn forward(app: App, request: reqwest::Request, task_id: &str, started: Instant) -> Forwarded {
    let attempt = perform(Arc::clone(&app), request, task_id, started);
    match tokio::time::timeout(app.cfg.upstream_timeout, attempt).await {
        Ok(Ok(result)) => result,
        Ok(Err(e)) => {
            tracing::warn!(task_id, error = %e, "upstream request failed");
            discard_partial_file(&app, task_id).await;
            Forwarded::failed(e.to_string(), started)
        }
        Err(_) => {
            discard_partial_file(&app, task_id).await;
            Forwarded::failed(
                format!(
                    "upstream did not answer within {} s",
                    app.cfg.upstream_timeout.as_secs()
                ),
                started,
            )
        }
    }
}

async fn perform(
    app: App,
    request: reqwest::Request,
    task_id: &str,
    started: Instant,
) -> Result<Forwarded, ForwardError> {
    let response = app.client.execute(request).await?;
    let status = response.status();
    let headers = response.headers().clone();
    let content_type = header_text(&headers, "content-type");
    let file_name = util::disposition_filename(&headers);

    let stored = store_body(&app, response, task_id).await;
    let (body, _) = match stored {
        Ok(stored) => stored,
        Err(e) => {
            discard_partial_file(&app, task_id).await;
            return Err(e);
        }
    };
    let file_path = matches!(body, ReplayBody::File(..)).then(|| format!("files/{task_id}"));

    Ok(Forwarded {
        ok: true,
        status: Some(status),
        headers,
        body,
        file_path,
        file_name,
        content_type,
        error: None,
        duration_ms: elapsed_ms(started),
    })
}

/// Pull the upstream body: downloads go straight to disk, text-like responses
/// are buffered for SQLite and spill to disk once they exceed `max_db_body`.
/// Returns the body and its size in bytes.
async fn store_body(
    app: &App,
    response: reqwest::Response,
    task_id: &str,
) -> Result<(ReplayBody, i64), ForwardError> {
    let download = util::is_download(response.headers());
    let mut stream = Box::pin(response.bytes_stream());
    let path = app.cfg.files_dir().join(task_id);

    if download {
        let size = copy_to_file(&mut stream, &[], &path).await?;
        return Ok((ReplayBody::File(path, size), size as i64));
    }

    let mut buf = Vec::new();
    while let Some(chunk) = stream.as_mut().next().await {
        let chunk = chunk.map_err(ForwardError::Http)?;
        if buf.len() + chunk.len() > app.cfg.max_db_body {
            // The chunk that tipped it over belongs to the file as well.
            buf.extend_from_slice(&chunk);
            let size = copy_to_file(&mut stream, &buf, &path).await?;
            return Ok((ReplayBody::File(path, size), size as i64));
        }
        buf.extend_from_slice(&chunk);
    }
    let size = buf.len() as i64;
    Ok((ReplayBody::Bytes(Bytes::from(buf)), size))
}

async fn copy_to_file<S>(stream: &mut Pin<Box<S>>, prefix: &[u8], path: &Path) -> io::Result<u64>
where
    S: Stream<Item = reqwest::Result<Bytes>>,
{
    let mut file = tokio::fs::File::create(path).await?;
    let mut written = prefix.len() as u64;
    file.write_all(prefix).await?;
    while let Some(chunk) = stream.as_mut().next().await {
        let chunk = chunk.map_err(io::Error::other)?;
        file.write_all(&chunk).await?;
        written += chunk.len() as u64;
    }
    Ok(written)
}

/// A failed or interrupted exchange may have left a partial file behind.
async fn discard_partial_file(app: &App, task_id: &str) {
    let _ = tokio::fs::remove_file(app.cfg.files_dir().join(task_id)).await;
}

fn header_text(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

fn elapsed_ms(started: Instant) -> i64 {
    started.elapsed().as_millis() as i64
}

enum ForwardError {
    Http(reqwest::Error),
    Io(io::Error),
}

impl fmt::Display for ForwardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ForwardError::Http(e) => write!(f, "upstream request failed: {e}"),
            ForwardError::Io(e) => write!(f, "could not store the upstream response: {e}"),
        }
    }
}

impl From<reqwest::Error> for ForwardError {
    fn from(e: reqwest::Error) -> Self {
        ForwardError::Http(e)
    }
}

impl From<io::Error> for ForwardError {
    fn from(e: io::Error) -> Self {
        ForwardError::Io(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upstream_url_from_bare_host() {
        assert_eq!(
            build_upstream_url("192.168.2.10:6666", "/query?pageIndex=1&pageSize=100"),
            Some("http://192.168.2.10:6666/query?pageIndex=1&pageSize=100".to_string())
        );
        assert_eq!(
            build_upstream_url("192.168.2.10:6666/", "/"),
            Some("http://192.168.2.10:6666/".to_string())
        );
    }

    #[test]
    fn upstream_url_keeps_explicit_scheme() {
        assert_eq!(
            build_upstream_url("HTTPS://example.com", "/a"),
            Some("https://example.com/a".to_string())
        );
        assert_eq!(
            build_upstream_url("http://[::1]:8080", "/a?b=1"),
            Some("http://[::1]:8080/a?b=1".to_string())
        );
    }

    #[test]
    fn upstream_url_rejects_garbage() {
        assert_eq!(build_upstream_url("", "/"), None);
        assert_eq!(build_upstream_url("host/path", "/"), None);
        assert_eq!(build_upstream_url("user@host", "/"), None);
        assert_eq!(build_upstream_url("host", "no-slash"), None);
    }

    #[tokio::test]
    async fn envelope_reports_done_pending_and_failed() {
        let read = |resp: Response| async move {
            let bytes = http_body_util::BodyExt::collect(resp.into_body())
                .await
                .unwrap()
                .to_bytes();
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()
        };

        let resp = submitted_response("t1", SubmitState::Done(Some(404)));
        assert_eq!(resp.status(), StatusCode::OK);
        let done = read(resp).await;
        assert_eq!(done["taskId"], "t1");
        assert_eq!(done["status"], "done");
        assert_eq!(done["upstreamStatus"], 404);
        assert_eq!(done["time"].as_str().unwrap().len(), 17);

        let pending = read(submitted_response("t2", SubmitState::Pending)).await;
        assert_eq!(pending["taskId"], "t2");
        assert_eq!(pending["status"], "pending");
        assert!(pending.get("upstreamStatus").is_none());
        assert!(pending.get("error").is_none());

        let failed = read(submitted_response(
            "t3",
            SubmitState::Failed("connection refused".into()),
        ))
        .await;
        assert_eq!(failed["taskId"], "t3");
        assert_eq!(failed["status"], "failed");
        assert_eq!(failed["error"], "connection refused");
    }
}

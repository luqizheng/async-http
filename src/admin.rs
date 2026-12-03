//! The records page (no login) and the JSON API behind it.

use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderValue, StatusCode},
    response::{Html, IntoResponse, Response},
    Json,
};
use chrono::{Local, NaiveDate, SecondsFormat, TimeZone};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_util::io::ReaderStream;

use crate::{db, state::App};

const INDEX_HTML: &str = include_str!("../static/index.html");
/// Longest prefix of a stored body the detail view hands to the browser.
const PREVIEW_LIMIT: usize = 64 * 1024;

const NOSNIFF: &str = "x-content-type-options";
const SANDBOX: &str = "content-security-policy";

pub async fn index() -> Response {
    Html(INDEX_HTML).into_response()
}

#[derive(Debug)]
pub(crate) struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}

impl From<rusqlite::Error> for ApiError {
    fn from(e: rusqlite::Error) -> Self {
        tracing::error!(error = %e, "database error");
        ApiError(StatusCode::INTERNAL_SERVER_ERROR, "database error".into())
    }
}

fn bad_request(msg: &str) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, msg.to_string())
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ListParams {
    pub page: Option<i64>,
    pub size: Option<i64>,
    pub state: Option<String>,
    pub status: Option<i64>,
    pub q: Option<String>,
    /// `YYYY-MM-DD` (local time), inclusive.
    pub from: Option<String>,
    /// `YYYY-MM-DD` (local time), inclusive.
    pub to: Option<String>,
}

/// Local midnight of a `YYYY-MM-DD` day shifted by `add_days`, as RFC3339 UTC.
fn day_bound(date: &str, add_days: i64) -> Result<String, ApiError> {
    let day = NaiveDate::parse_from_str(date.trim(), "%Y-%m-%d")
        .map_err(|_| bad_request("from/to must be YYYY-MM-DD"))?
        + chrono::Duration::days(add_days);
    let midnight = day.and_hms_opt(0, 0, 0).expect("midnight is a valid time");
    let bound = Local
        .from_local_datetime(&midnight)
        .earliest()
        .ok_or_else(|| bad_request("unresolvable local date"))?;
    Ok(bound
        .with_timezone(&chrono::Utc)
        .to_rfc3339_opts(SecondsFormat::Secs, true))
}

/// `GET /api/records?page&size&state&status&q&from&to`
pub async fn list_records(
    Query(p): Query<ListParams>,
    State(app): State<App>,
) -> Result<Response, ApiError> {
    let page = p.page.unwrap_or(1).max(1);
    let size = p.size.unwrap_or(50).clamp(1, 500);
    let filter = db::ListFilter {
        state: p
            .state
            .filter(|s| matches!(s.as_str(), "pending" | "done" | "failed")),
        status: p.status,
        q: p.q.filter(|q| !q.trim().is_empty()),
        from: p.from.map(|d| day_bound(&d, 0)).transpose()?,
        // inclusive end date → exclusive start of the next day
        to: p.to.map(|d| day_bound(&d, 1)).transpose()?,
        limit: size,
        offset: (page - 1) * size,
    };
    let (total, items) = app.db.list_tasks(&filter).await?;
    Ok(Json(json!({ "total": total, "page": page, "size": size, "items": items })).into_response())
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BodyPreview {
    text: String,
    truncated: bool,
    binary: bool,
    size: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Detail {
    task_id: String,
    state: String,
    method: String,
    path: String,
    upstream_host: String,
    upstream_url: String,
    request_headers: Vec<(String, String)>,
    request_body: Option<BodyPreview>,
    status_code: Option<i64>,
    response_headers: Vec<(String, String)>,
    response_body: Option<BodyPreview>,
    is_file: bool,
    file_name: Option<String>,
    content_type: Option<String>,
    response_size: Option<i64>,
    error: Option<String>,
    direct_return: bool,
    created_at: String,
    finished_at: Option<String>,
    duration_ms: Option<i64>,
    body_url: String,
    request_body_url: String,
}

/// `GET /api/records/{taskId}`
pub async fn record_detail(
    Path(task_id): Path<String>,
    State(app): State<App>,
) -> Result<Response, ApiError> {
    let t = app
        .db
        .get_task(&task_id)
        .await?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "task not found".into()))?;
    let pairs = |s: String| serde_json::from_str::<Vec<(String, String)>>(&s).unwrap_or_default();
    let detail = Detail {
        request_headers: pairs(t.request_headers),
        request_body: preview(t.request_body.as_deref(), t.request_body_size),
        response_headers: pairs(t.response_headers.unwrap_or_default()),
        response_body: preview(t.response_body.as_deref(), t.response_size.unwrap_or(0)),
        body_url: format!("/api/records/{}/body?kind=response", t.task_id),
        request_body_url: format!("/api/records/{}/body?kind=request", t.task_id),
        task_id: t.task_id,
        state: t.state,
        method: t.method,
        path: t.path,
        upstream_host: t.upstream_host,
        upstream_url: t.upstream_url,
        status_code: t.status_code,
        is_file: t.is_file,
        file_name: t.file_name,
        content_type: t.content_type,
        response_size: t.response_size,
        error: t.error,
        direct_return: t.direct_return,
        created_at: t.created_at,
        finished_at: t.finished_at,
        duration_ms: t.duration_ms,
    };
    Ok(Json(detail).into_response())
}

/// Text bodies are shown as (possibly truncated) text; anything with NUL bytes
/// near the start counts as binary and is only offered for download.
fn preview(bytes: Option<&[u8]>, total: i64) -> Option<BodyPreview> {
    let bytes = bytes?;
    let binary = bytes.iter().take(8192).any(|&b| b == 0);
    let cut = PREVIEW_LIMIT.min(bytes.len());
    Some(BodyPreview {
        text: if binary {
            String::new()
        } else {
            String::from_utf8_lossy(&bytes[..cut]).into_owned()
        },
        truncated: bytes.len() > cut,
        binary,
        size: total,
    })
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct BodyParams {
    /// `response` (default) or `request`.
    pub kind: Option<String>,
    /// `1` → send as an attachment.
    pub download: Option<String>,
}

/// `GET /api/records/{taskId}/body?kind=response|request&download=1`
///
/// Bodies are upstream content of unknown provenance, so they are never served
/// as something a browser would execute: text arrives as `text/plain`, only
/// images keep their own content type, everything else is an opaque download.
pub async fn record_body(
    Path(task_id): Path<String>,
    Query(p): Query<BodyParams>,
    State(app): State<App>,
) -> Result<Response, ApiError> {
    let t = app
        .db
        .get_task(&task_id)
        .await?
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "task not found".into()))?;
    let download = p.download.as_deref() == Some("1");

    if p.kind.as_deref() == Some("request") {
        let name = download.then(|| format!("{}-request.txt", t.task_id));
        return Ok(serve_bytes(
            t.request_body.unwrap_or_default(),
            "text/plain; charset=utf-8",
            name.as_deref(),
        ));
    }

    let name = t.file_name.unwrap_or_else(|| format!("{}.bin", t.task_id));
    if !t.is_file {
        // Inline bodies are text-like by construction (see proxy::store_body).
        let name = download.then_some(name);
        return Ok(serve_bytes(
            t.response_body.unwrap_or_default(),
            "text/plain; charset=utf-8",
            name.as_deref(),
        ));
    }

    let rel = t
        .file_path
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "no stored file".into()))?;
    let file = tokio::fs::File::open(app.cfg.data_dir.join(rel))
        .await
        .map_err(|_| ApiError(StatusCode::NOT_FOUND, "stored response file is missing".into()))?;

    let recorded = t.content_type.as_deref().unwrap_or("");
    let content_type = if recorded.starts_with("image/") {
        recorded
    } else {
        "application/octet-stream"
    };
    let mut builder = Response::builder()
        .header("content-type", content_type)
        .header(NOSNIFF, "nosniff")
        .header(SANDBOX, "sandbox");
    if download {
        builder = builder.header("content-disposition", attachment(&name)?);
    }
    if let Some(n) = t.response_size {
        builder = builder.header("content-length", n);
    }
    Ok(builder
        .body(Body::from_stream(ReaderStream::new(file)))
        .unwrap_or_else(|_| {
            ApiError(StatusCode::INTERNAL_SERVER_ERROR, "could not build response".into())
                .into_response()
        }))
}

fn serve_bytes(bytes: Vec<u8>, content_type: &str, download_name: Option<&str>) -> Response {
    let mut builder = Response::builder()
        .header("content-type", content_type)
        .header(NOSNIFF, "nosniff")
        .header(SANDBOX, "sandbox");
    if let Some(name) = download_name {
        match attachment(name) {
            Ok(v) => builder = builder.header("content-disposition", v),
            Err(e) => return e.into_response(),
        }
    }
    builder
        .body(Body::from(bytes))
        .unwrap_or_else(|_| {
            ApiError(StatusCode::INTERNAL_SERVER_ERROR, "could not build response".into())
                .into_response()
        })
}

/// `attachment; filename="..."` with an RFC 5987 `filename*` twin so non-ASCII
/// names survive. The quoted fallback only keeps plain ASCII.
fn attachment(name: &str) -> Result<HeaderValue, ApiError> {
    // attr-char from RFC 5987 §3.2.1: everything else in `filename*` is percent-encoded.
    const ATTR_CHAR: &[u8] = b"!#$&+-.^_`|~";
    let ascii: String = name
        .chars()
        .map(|c| match c {
            '\\' | '"' => '_',
            c if c.is_ascii_graphic() => c,
            _ => '_',
        })
        .collect();
    let encoded: String = name
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || ATTR_CHAR.contains(&b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect();
    HeaderValue::from_str(&format!(
        "attachment; filename=\"{ascii}\"; filename*=UTF-8''{encoded}"
    ))
    .map_err(|_| bad_request("unusable file name"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn day_bounds_are_local_midnights_in_utc() {
        let from = day_bound("2026-12-03", 0).unwrap();
        let to = day_bound("2026-12-03", 1).unwrap();
        assert_eq!(from.len(), 20);
        assert!(from < to);
        assert_eq!(
            day_bound("2026-12-03", 1).unwrap(),
            day_bound("2026-12-04", 0).unwrap()
        );
        assert!(day_bound("2026-13-40", 0).is_err());
        assert!(day_bound("yesterday", 0).is_err());
    }

    #[test]
    fn preview_truncates_and_flags_binary() {
        // comfortably longer than the preview limit
        let text = "abc".repeat(PREVIEW_LIMIT / 3 + 1);
        let p = preview(Some(text.as_bytes()), text.len() as i64).unwrap();
        assert!(p.truncated);
        assert!(!p.binary);
        assert_eq!(p.text.len(), PREVIEW_LIMIT);
        assert_eq!(p.text, text[..PREVIEW_LIMIT]);
        assert_eq!(p.size, text.len() as i64);

        let p = preview(Some(&[0u8, 1, 2]), 3).unwrap();
        assert!(p.binary);
        assert!(p.text.is_empty());
        assert!(!p.truncated);

        let p = preview(Some("短".as_bytes()), 3).unwrap();
        assert!(!p.truncated);
        assert_eq!(p.text, "短");

        assert!(preview(None, 0).is_none());
    }

    #[test]
    fn attachment_quotes_ascii_and_encodes_unicode() {
        let v = attachment("报表.xlsx").unwrap();
        let s = v.to_str().unwrap();
        assert_eq!(
            s,
            "attachment; filename=\"__.xlsx\"; filename*=UTF-8''%E6%8A%A5%E8%A1%A8.xlsx"
        );

        let s = attachment("a\"b\\c.txt").unwrap();
        assert_eq!(
            s.to_str().unwrap(),
            "attachment; filename=\"a_b_c.txt\"; filename*=UTF-8''a%22b%5Cc.txt"
        );
    }
}

//! Pure helpers shared by the handlers: header filtering, file detection and
//! the time formats used in the API and the database.

use axum::{
    http::{HeaderMap, HeaderName, HeaderValue},
    response::{IntoResponse, Response},
    Json,
};
use chrono::{DateTime, Local, SecondsFormat, Utc};
use serde_json::json;

/// Headers that belong to a single connection hop and are never copied to the
/// next one. `host` and `content-length` are listed because both HTTP stacks
/// set them from the real URL / body, `expect` because the body is already in
/// hand by the time a request is forwarded.
const NEVER_COPY: &[&str] = &[
    "host",
    "connection",
    "keep-alive",
    "expect",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "proxy-authenticate",
    "proxy-authorization",
    "content-length",
];

/// Copy every header except hop-by-hop ones. Header names listed in
/// `Connection` are dropped as well (RFC 9110 §7.6.1). `ASYNC_HOST` is kept on
/// purpose: upstream services are meant to see it.
pub fn without_hop_by_hop(headers: &HeaderMap) -> HeaderMap {
    let dropped: Vec<String> = headers
        .get_all("connection")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(|t| t.trim().to_ascii_lowercase())
        .collect();

    let mut out = HeaderMap::new();
    for (name, value) in headers {
        let lower = name.as_str().to_ascii_lowercase();
        if NEVER_COPY.contains(&lower.as_str())
            || lower.starts_with("proxy-")
            || dropped.contains(&lower)
        {
            continue;
        }
        out.append(name.clone(), value.clone());
    }
    out
}

/// `[["name", "value"], ...]` – an array of pairs keeps duplicate headers
/// (several `Set-Cookie` lines) and their order intact.
pub fn header_pairs(headers: &HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|(k, v)| {
            (
                k.to_string(),
                String::from_utf8_lossy(v.as_bytes()).into_owned(),
            )
        })
        .collect()
}

/// Inverse of [`header_pairs`]; pairs that are no valid headers any more are skipped.
pub fn headers_from_pairs(pairs: &[(String, String)]) -> HeaderMap {
    let mut out = HeaderMap::new();
    for (k, v) in pairs {
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            out.append(name, value);
        }
    }
    out
}

/// True when the response is clearly a download. Header-only on purpose so big
/// bodies can be streamed straight to disk without buffering them first.
pub fn is_download(headers: &HeaderMap) -> bool {
    if let Some(cd) = headers
        .get("content-disposition")
        .and_then(|v| v.to_str().ok())
    {
        let kind = cd.split(';').next().unwrap_or("").trim();
        if kind.eq_ignore_ascii_case("attachment") {
            return true;
        }
    }
    let ct = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    !is_text_content_type(ct)
}

fn is_text_content_type(ct: &str) -> bool {
    let mime = ct.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
    mime.is_empty()
        || mime.starts_with("text/")
        || mime.ends_with("+json")
        || mime.ends_with("+xml")
        || matches!(
            mime.as_str(),
            "application/json"
                | "application/xml"
                | "application/xml-dtd"
                | "application/javascript"
                | "application/x-www-form-urlencoded"
                | "application/x-ndjson"
        )
}

/// `filename=` (plain or quoted) or RFC 5987 `filename*=UTF-8''...` from a
/// `Content-Disposition` header.
pub fn disposition_filename(headers: &HeaderMap) -> Option<String> {
    let cd = headers
        .get("content-disposition")?
        .to_str()
        .ok()?;
    for part in cd.split(';').skip(1).map(str::trim) {
        let Some((key, value)) = part.split_once('=') else {
            continue;
        };
        let value = value.trim().trim_matches('"');
        let key = key.trim();
        if key.eq_ignore_ascii_case("filename*") {
            // charset'lang'percent-encoded
            let value = value.splitn(3, '\'').nth(2).unwrap_or(value);
            if let Some(s) = percent_decode_utf8(value) {
                return Some(s);
            }
        } else if key.eq_ignore_ascii_case("filename") && !value.is_empty() {
            return Some(value.to_string());
        }
    }
    None
}

fn percent_decode_utf8(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(b) = u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 3]).ok()?, 16) {
                out.push(b);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).ok()
}

/// Fixed-width UTC form so plain string comparison orders rows by time.
pub fn utc_now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true)
}

/// `20260904T14:04:11` – what clients get back together with a taskId.
pub fn task_time(t: DateTime<Local>) -> String {
    t.format("%Y%m%dT%H:%M:%S").to_string()
}

pub fn error_response(status: axum::http::StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn drops_hop_by_hop_headers_but_keeps_async_host() {
        let mut h = HeaderMap::new();
        h.insert("host", HeaderValue::from_static("192.168.40.1:1831"));
        h.insert("connection", HeaderValue::from_static("keep-alive, X-Custom-Hop"));
        h.insert("x-custom-hop", HeaderValue::from_static("1"));
        h.insert("content-length", HeaderValue::from_static("12"));
        h.insert("proxy-authorization", HeaderValue::from_static("Basic x"));
        h.insert("ASYNC_HOST", HeaderValue::from_static("192.168.2.10:6666"));
        h.insert("x-token", HeaderValue::from_static("abc"));

        let out = without_hop_by_hop(&h);
        assert!(out.get("host").is_none());
        assert!(out.get("connection").is_none());
        assert!(out.get("x-custom-hop").is_none());
        assert!(out.get("content-length").is_none());
        assert!(out.get("proxy-authorization").is_none());
        assert_eq!(out.get("async_host").unwrap(), "192.168.2.10:6666");
        assert_eq!(out.get("x-token").unwrap(), "abc");
        assert_eq!(out.len(), 2);
    }

    #[test]
    fn detects_downloads_from_headers() {
        let ct = |v: &str| {
            let mut h = HeaderMap::new();
            h.insert("content-type", HeaderValue::from_str(v).unwrap());
            h
        };
        assert!(is_download(&ct("application/octet-stream")));
        assert!(is_download(&ct("application/pdf")));
        assert!(is_download(&ct("image/png")));
        assert!(!is_download(&ct("application/json; charset=utf-8")));
        assert!(!is_download(&ct("text/html")));
        assert!(!is_download(&ct("application/problem+json")));
        assert!(!is_download(&HeaderMap::new()));

        let mut h = ct("text/plain");
        h.insert(
            "content-disposition",
            HeaderValue::from_static("attachment; filename=\"a.txt\""),
        );
        assert!(is_download(&h));
    }

    #[test]
    fn parses_filename_from_disposition() {
        let mut h = HeaderMap::new();
        h.insert(
            "content-disposition",
            HeaderValue::from_static("attachment; filename=\"report.pdf\""),
        );
        assert_eq!(disposition_filename(&h).as_deref(), Some("report.pdf"));

        let mut h = HeaderMap::new();
        h.insert(
            "content-disposition",
            HeaderValue::from_static("attachment; filename*=UTF-8''%E6%8A%A5%E8%A1%A8.xlsx"),
        );
        assert_eq!(disposition_filename(&h).as_deref(), Some("报表.xlsx"));

        assert_eq!(disposition_filename(&HeaderMap::new()), None);
    }

    #[test]
    fn header_pairs_round_trip_keeps_duplicates() {
        let mut h = HeaderMap::new();
        h.append("set-cookie", HeaderValue::from_static("a=1"));
        h.append("set-cookie", HeaderValue::from_static("b=2"));
        h.insert("x-one", HeaderValue::from_static("1"));

        let pairs = header_pairs(&h);
        assert_eq!(pairs.len(), 3);
        let back = headers_from_pairs(&pairs);
        assert_eq!(back.get_all("set-cookie").iter().count(), 2);
        assert_eq!(back.get("x-one").unwrap(), "1");
    }

    #[test]
    fn task_time_matches_spec_format() {
        let t = Local.with_ymd_and_hms(2026, 9, 4, 14, 4, 11).unwrap();
        assert_eq!(task_time(t), "20260904T14:04:11");
    }

    #[test]
    fn utc_now_is_fixed_width_and_sortable() {
        let a = utc_now();
        assert_eq!(a.len(), 20);
        assert!(a.ends_with('Z'));
        assert!("2026-01-01T00:00:00Z" < a.as_str());
    }
}

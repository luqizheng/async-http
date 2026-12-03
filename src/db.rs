//! SQLite persistence for forwarding records. rusqlite is synchronous, so
//! every async method hops to the blocking pool with the connection mutex in
//! tow; the plain `fn`s below are the actual statements and are what the tests
//! exercise directly.

use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;

use crate::util;

pub const STATE_PENDING: &str = "pending";
pub const STATE_DONE: &str = "done";
pub const STATE_FAILED: &str = "failed";

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS tasks (
    task_id          TEXT PRIMARY KEY,
    state            TEXT NOT NULL,
    method           TEXT NOT NULL,
    path             TEXT NOT NULL,
    upstream_host    TEXT NOT NULL,
    upstream_url     TEXT NOT NULL,
    request_headers  TEXT NOT NULL,
    request_body     BLOB,
    request_body_size INTEGER NOT NULL DEFAULT 0,
    status_code      INTEGER,
    response_headers TEXT,
    response_body    BLOB,
    is_file          INTEGER NOT NULL DEFAULT 0,
    file_path        TEXT,
    file_name        TEXT,
    content_type     TEXT,
    response_size    INTEGER,
    error            TEXT,
    direct_return    INTEGER NOT NULL DEFAULT 0,
    created_at       TEXT NOT NULL,
    finished_at      TEXT,
    duration_ms      INTEGER
);
CREATE INDEX IF NOT EXISTS idx_tasks_created_at ON tasks (created_at);
CREATE INDEX IF NOT EXISTS idx_tasks_state ON tasks (state);
"#;

const TASK_COLS: &str = "task_id, state, method, path, upstream_host, upstream_url, request_headers, \
     request_body, request_body_size, status_code, response_headers, response_body, is_file, \
     file_path, file_name, content_type, response_size, error, direct_return, created_at, \
     finished_at, duration_ms";

const SUMMARY_COLS: &str = "task_id, state, method, path, upstream_host, status_code, is_file, \
     content_type, response_size, direct_return, error, created_at, finished_at, duration_ms";

/// What is known about a forwarded request when it is registered.
pub struct NewTask {
    pub task_id: String,
    pub method: String,
    pub path: String,
    pub upstream_host: String,
    pub upstream_url: String,
    pub request_headers: String,
    pub request_body: Option<Vec<u8>>,
    pub request_body_size: i64,
    pub created_at: String,
}

/// Where the upstream body ended up.
pub enum StoredBody {
    /// Small text-like body, kept in SQLite.
    Inline(Vec<u8>),
    /// Anything download-like, kept on disk under the data directory.
    File {
        /// Path relative to the data directory.
        path: String,
        name: Option<String>,
        size: i64,
    },
    Empty,
}

/// Final state of a forwarded request.
pub struct Outcome {
    pub ok: bool,
    pub status_code: Option<i64>,
    pub response_headers: Option<String>,
    pub body: StoredBody,
    pub content_type: Option<String>,
    pub error: Option<String>,
    pub finished_at: String,
    pub duration_ms: i64,
}

/// One row of the `tasks` table.
pub struct Task {
    pub task_id: String,
    pub state: String,
    pub method: String,
    pub path: String,
    pub upstream_host: String,
    pub upstream_url: String,
    pub request_headers: String,
    pub request_body: Option<Vec<u8>>,
    pub request_body_size: i64,
    pub status_code: Option<i64>,
    pub response_headers: Option<String>,
    pub response_body: Option<Vec<u8>>,
    pub is_file: bool,
    pub file_path: Option<String>,
    pub file_name: Option<String>,
    pub content_type: Option<String>,
    pub response_size: Option<i64>,
    pub error: Option<String>,
    pub direct_return: bool,
    pub created_at: String,
    pub finished_at: Option<String>,
    pub duration_ms: Option<i64>,
}

/// Row shape served by the records page.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskSummary {
    pub task_id: String,
    pub state: String,
    pub method: String,
    pub path: String,
    pub upstream_host: String,
    pub status_code: Option<i64>,
    pub is_file: bool,
    pub content_type: Option<String>,
    pub response_size: Option<i64>,
    pub direct_return: bool,
    pub error: Option<String>,
    pub created_at: String,
    pub finished_at: Option<String>,
    pub duration_ms: Option<i64>,
}

/// Filters for [`Db::list_tasks`]. `from` / `to` are RFC3339 UTC bounds on
/// `created_at` (inclusive / exclusive).
#[derive(Clone)]
pub struct ListFilter {
    pub state: Option<String>,
    pub status: Option<i64>,
    pub q: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub limit: i64,
    pub offset: i64,
}

const LIST_WHERE: &str = "(?1 IS NULL OR state = ?1) \
     AND (?2 IS NULL OR status_code = ?2) \
     AND (?3 IS NULL OR task_id LIKE ?3 ESCAPE '\\' OR path LIKE ?3 ESCAPE '\\' OR upstream_host LIKE ?3 ESCAPE '\\') \
     AND (?4 IS NULL OR created_at >= ?4) \
     AND (?5 IS NULL OR created_at < ?5)";

#[derive(Clone)]
pub struct Db {
    conn: Arc<Mutex<Connection>>,
}

impl Db {
    pub fn open(path: &Path) -> rusqlite::Result<Self> {
        let conn = Connection::open(path)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        Self::from_connection(conn)
    }

    #[cfg(test)]
    fn open_in_memory() -> rusqlite::Result<Self> {
        Self::from_connection(Connection::open_in_memory()?)
    }

    fn from_connection(conn: Connection) -> rusqlite::Result<Self> {
        conn.execute_batch(SCHEMA)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Run a statement on the calling thread (tests only).
    #[cfg(test)]
    pub(crate) fn with<T>(
        &self,
        f: impl FnOnce(&mut Connection) -> rusqlite::Result<T>,
    ) -> rusqlite::Result<T> {
        let mut guard = self.conn.lock().unwrap_or_else(|e| e.into_inner());
        f(&mut guard)
    }

    async fn run<T, F>(&self, f: F) -> rusqlite::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let mut guard = conn.lock().unwrap_or_else(|e| e.into_inner());
            f(&mut guard)
        })
        .await
        .unwrap_or_else(|e| Err(rusqlite::Error::ToSqlConversionFailure(Box::new(e))))
    }

    pub async fn insert_task(&self, task: NewTask) -> rusqlite::Result<()> {
        self.run(move |c| insert_task(c, &task)).await
    }

    pub async fn finish_task(&self, task_id: &str, outcome: Outcome) -> rusqlite::Result<()> {
        let task_id = task_id.to_string();
        self.run(move |c| finish_task(c, &task_id, &outcome)).await
    }

    pub async fn mark_direct_return(&self, task_id: &str) -> rusqlite::Result<()> {
        let task_id = task_id.to_string();
        self.run(move |c| {
            c.execute(
                "UPDATE tasks SET direct_return = 1 WHERE task_id = ?1",
                [&task_id],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn get_task(&self, task_id: &str) -> rusqlite::Result<Option<Task>> {
        let task_id = task_id.to_string();
        self.run(move |c| get_task(c, &task_id)).await
    }

    /// Tasks that were still running when the previous process went away.
    pub async fn fail_pending(&self, reason: &str) -> rusqlite::Result<usize> {
        let reason = reason.to_string();
        let now = util::utc_now();
        self.run(move |c| fail_pending(c, &reason, &now)).await
    }

    /// Delete every record created before `cutoff` (RFC3339 UTC). Returns the
    /// number of rows removed together with the stored files they referenced.
    pub async fn purge_before(&self, cutoff: &str) -> rusqlite::Result<(usize, Vec<String>)> {
        let cutoff = cutoff.to_string();
        self.run(move |c| purge_before(c, &cutoff)).await
    }

    pub async fn list_tasks(
        &self,
        filter: &ListFilter,
    ) -> rusqlite::Result<(i64, Vec<TaskSummary>)> {
        let filter = filter.clone();
        self.run(move |c| list_tasks(c, &filter)).await
    }
}

fn insert_task(c: &mut Connection, t: &NewTask) -> rusqlite::Result<()> {
    c.execute(
        "INSERT INTO tasks (task_id, state, method, path, upstream_host, upstream_url,
                            request_headers, request_body, request_body_size, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            t.task_id,
            STATE_PENDING,
            t.method,
            t.path,
            t.upstream_host,
            t.upstream_url,
            t.request_headers,
            t.request_body,
            t.request_body_size,
            t.created_at
        ],
    )?;
    Ok(())
}

fn finish_task(c: &mut Connection, task_id: &str, o: &Outcome) -> rusqlite::Result<()> {
    let (is_file, file_path, file_name, response_body, size) = match &o.body {
        StoredBody::Inline(b) => (0, None, None, Some(b.clone()), Some(b.len() as i64)),
        StoredBody::File { path, name, size } => (1, Some(path.clone()), name.clone(), None, Some(*size)),
        StoredBody::Empty => (0, None, None, None, Some(0)),
    };
    let state = if o.ok { STATE_DONE } else { STATE_FAILED };
    c.execute(
        "UPDATE tasks SET state = ?1, status_code = ?2, response_headers = ?3, response_body = ?4,
                            is_file = ?5, file_path = ?6, file_name = ?7, content_type = ?8,
                            response_size = ?9, error = ?10, finished_at = ?11, duration_ms = ?12
         WHERE task_id = ?13",
        params![
            state,
            o.status_code,
            o.response_headers,
            response_body,
            is_file,
            file_path,
            file_name,
            o.content_type,
            size,
            o.error,
            o.finished_at,
            o.duration_ms,
            task_id
        ],
    )?;
    Ok(())
}

fn task_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Task> {
    Ok(Task {
        task_id: r.get("task_id")?,
        state: r.get("state")?,
        method: r.get("method")?,
        path: r.get("path")?,
        upstream_host: r.get("upstream_host")?,
        upstream_url: r.get("upstream_url")?,
        request_headers: r.get("request_headers")?,
        request_body: r.get("request_body")?,
        request_body_size: r.get("request_body_size")?,
        status_code: r.get("status_code")?,
        response_headers: r.get("response_headers")?,
        response_body: r.get("response_body")?,
        is_file: r.get::<_, i64>("is_file")? != 0,
        file_path: r.get("file_path")?,
        file_name: r.get("file_name")?,
        content_type: r.get("content_type")?,
        response_size: r.get("response_size")?,
        error: r.get("error")?,
        direct_return: r.get::<_, i64>("direct_return")? != 0,
        created_at: r.get("created_at")?,
        finished_at: r.get("finished_at")?,
        duration_ms: r.get("duration_ms")?,
    })
}

fn summary_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<TaskSummary> {
    Ok(TaskSummary {
        task_id: r.get(0)?,
        state: r.get(1)?,
        method: r.get(2)?,
        path: r.get(3)?,
        upstream_host: r.get(4)?,
        status_code: r.get(5)?,
        is_file: r.get::<_, i64>(6)? != 0,
        content_type: r.get(7)?,
        response_size: r.get(8)?,
        direct_return: r.get::<_, i64>(9)? != 0,
        error: r.get(10)?,
        created_at: r.get(11)?,
        finished_at: r.get(12)?,
        duration_ms: r.get(13)?,
    })
}

fn get_task(c: &mut Connection, task_id: &str) -> rusqlite::Result<Option<Task>> {
    c.query_row(
        &format!("SELECT {TASK_COLS} FROM tasks WHERE task_id = ?1"),
        [task_id],
        task_from_row,
    )
    .optional()
}

fn fail_pending(c: &mut Connection, reason: &str, now: &str) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE tasks SET state = ?1, error = ?2, finished_at = ?3 WHERE state = ?4",
        params![STATE_FAILED, reason, now, STATE_PENDING],
    )
}

fn purge_before(c: &mut Connection, cutoff: &str) -> rusqlite::Result<(usize, Vec<String>)> {
    let files = {
        let mut stmt = c.prepare(
            "SELECT file_path FROM tasks
             WHERE created_at < ?1 AND is_file = 1 AND file_path IS NOT NULL",
        )?;
        let paths = stmt.query_map([cutoff], |r| r.get::<_, String>(0))?;
        paths.collect::<Result<Vec<_>, _>>()?
    };
    let removed = c.execute("DELETE FROM tasks WHERE created_at < ?1", [cutoff])?;
    Ok((removed, files))
}

fn list_tasks(c: &mut Connection, f: &ListFilter) -> rusqlite::Result<(i64, Vec<TaskSummary>)> {
    let like = f.q.as_ref().map(|q| {
        let escaped = q
            .trim()
            .replace('\\', "\\\\")
            .replace('%', "\\%")
            .replace('_', "\\_");
        format!("%{escaped}%")
    });

    let total: i64 = c.query_row(
        &format!("SELECT COUNT(*) FROM tasks WHERE {LIST_WHERE}"),
        params![f.state, f.status, like, f.from, f.to],
        |r| r.get(0),
    )?;

    let mut stmt = c.prepare(&format!(
        "SELECT {SUMMARY_COLS} FROM tasks WHERE {LIST_WHERE}
         ORDER BY created_at DESC, rowid DESC LIMIT ?6 OFFSET ?7"
    ))?;
    let rows = stmt.query_map(
        params![f.state, f.status, like, f.from, f.to, f.limit, f.offset],
        summary_from_row,
    )?;
    let items = rows.collect::<Result<Vec<_>, _>>()?;
    Ok((total, items))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mem() -> Db {
        Db::open_in_memory().unwrap()
    }

    fn new_task(id: &str, created_at: &str) -> NewTask {
        NewTask {
            task_id: id.to_string(),
            method: "GET".to_string(),
            path: format!("/query?id={id}"),
            upstream_host: "192.168.2.10:6666".to_string(),
            upstream_url: format!("http://192.168.2.10:6666/query?id={id}"),
            request_headers: "[[\"ASYNC_HOST\",\"192.168.2.10:6666\"]]".to_string(),
            request_body: None,
            request_body_size: 0,
            created_at: created_at.to_string(),
        }
    }

    fn outcome(ok: bool, body: StoredBody) -> Outcome {
        Outcome {
            ok,
            status_code: Some(200),
            response_headers: Some("[[\"content-type\",\"application/json\"]]".to_string()),
            body,
            content_type: Some("application/json".to_string()),
            error: None,
            finished_at: "2026-12-03T10:00:02Z".to_string(),
            duration_ms: 1500,
        }
    }

    #[test]
    fn insert_then_fetch() {
        let db = mem();
        db.with(|c| insert_task(c, &new_task("a", "2026-12-01T00:00:00Z")))
            .unwrap();

        let t = db.with(|c| get_task(c, "a")).unwrap().unwrap();
        assert_eq!(t.state, STATE_PENDING);
        assert_eq!(t.method, "GET");
        assert_eq!(t.path, "/query?id=a");
        assert!(db.with(|c| get_task(c, "zz")).unwrap().is_none());
    }

    #[test]
    fn finish_stores_inline_body_or_file_meta() {
        let db = mem();
        db.with(|c| insert_task(c, &new_task("a", "2026-12-01T00:00:00Z")))
            .unwrap();
        db.with(|c| insert_task(c, &new_task("b", "2026-12-01T00:00:01Z")))
            .unwrap();

        db.with(|c| {
            finish_task(
                c,
                "a",
                &outcome(true, StoredBody::Inline(b"{\"ok\":true}".to_vec())),
            )
        })
        .unwrap();
        db.with(|c| {
            finish_task(
                c,
                "b",
                &outcome(
                    true,
                    StoredBody::File {
                        path: "files/b".to_string(),
                        name: Some("报表.xlsx".to_string()),
                        size: 4096,
                    },
                ),
            )
        })
        .unwrap();

        let a = db.with(|c| get_task(c, "a")).unwrap().unwrap();
        assert_eq!(a.state, STATE_DONE);
        assert_eq!(a.status_code, Some(200));
        assert!(!a.is_file);
        assert_eq!(a.response_body.as_deref(), Some(&b"{\"ok\":true}"[..]));
        assert_eq!(a.response_size, Some(11));

        let b = db.with(|c| get_task(c, "b")).unwrap().unwrap();
        assert!(b.is_file);
        assert_eq!(b.file_path.as_deref(), Some("files/b"));
        assert_eq!(b.file_name.as_deref(), Some("报表.xlsx"));
        assert!(b.response_body.is_none());
        assert_eq!(b.duration_ms, Some(1500));
    }

    #[test]
    fn failed_outcome_keeps_error() {
        let db = mem();
        db.with(|c| insert_task(c, &new_task("a", "2026-12-01T00:00:00Z")))
            .unwrap();
        let mut o = outcome(false, StoredBody::Empty);
        o.status_code = None;
        o.error = Some("connection refused".to_string());
        db.with(|c| finish_task(c, "a", &o)).unwrap();

        let t = db.with(|c| get_task(c, "a")).unwrap().unwrap();
        assert_eq!(t.state, STATE_FAILED);
        assert_eq!(t.error.as_deref(), Some("connection refused"));
        assert_eq!(t.status_code, None);
    }

    #[test]
    fn purge_only_removes_rows_before_cutoff() {
        let db = mem();
        db.with(|c| insert_task(c, &new_task("old", "2026-11-20T00:00:00Z")))
            .unwrap();
        db.with(|c| insert_task(c, &new_task("new", "2026-12-02T00:00:00Z")))
            .unwrap();
        db.with(|c| {
            finish_task(
                c,
                "old",
                &outcome(
                    true,
                    StoredBody::File {
                        path: "files/old".to_string(),
                        name: None,
                        size: 3,
                    },
                ),
            )
        })
        .unwrap();

        let (removed, files) = db
            .with(|c| purge_before(c, "2026-11-26T00:00:00Z"))
            .unwrap();
        assert_eq!(removed, 1);
        assert_eq!(files, vec!["files/old".to_string()]);
        assert!(db.with(|c| get_task(c, "old")).unwrap().is_none());
        assert!(db.with(|c| get_task(c, "new")).unwrap().is_some());
    }

    #[test]
    fn fail_pending_only_touches_pending_rows() {
        let db = mem();
        db.with(|c| insert_task(c, &new_task("p", "2026-12-01T00:00:00Z")))
            .unwrap();
        db.with(|c| insert_task(c, &new_task("d", "2026-12-01T00:00:01Z")))
            .unwrap();
        db.with(|c| {
            finish_task(c, "d", &outcome(true, StoredBody::Empty))
        })
        .unwrap();

        let n = db
            .with(|c| fail_pending(c, "server restarted", "2026-12-01T01:00:00Z"))
            .unwrap();
        assert_eq!(n, 1);
        let p = db.with(|c| get_task(c, "p")).unwrap().unwrap();
        assert_eq!(p.state, STATE_FAILED);
        assert_eq!(p.error.as_deref(), Some("server restarted"));
        let d = db.with(|c| get_task(c, "d")).unwrap().unwrap();
        assert_eq!(d.state, STATE_DONE);
    }

    /// `filter` with every constraint relaxed, plus the caller's `q`.
    fn filter(q: Option<&str>) -> ListFilter {
        ListFilter {
            state: None,
            status: None,
            q: q.map(str::to_string),
            from: None,
            to: None,
            limit: 10,
            offset: 0,
        }
    }

    #[test]
    fn list_filters_orders_and_paginates() {
        let db = mem();
        for (i, id) in ["a", "b", "c"].iter().enumerate() {
            db.with(|c| insert_task(c, &new_task(id, &format!("2026-12-01T00:00:0{i}Z"))))
                .unwrap();
        }
        db.with(|c| {
            finish_task(c, "b", &outcome(true, StoredBody::Empty))
        })
        .unwrap();

        let (total, items) = db.with(|c| list_tasks(c, &filter(None))).unwrap();
        assert_eq!(total, 3);
        assert_eq!(items[0].task_id, "c");
        assert_eq!(items[2].task_id, "a");
        assert_eq!(items[1].status_code, Some(200));
        assert_eq!(items[1].state, STATE_DONE);

        let mut page = filter(None);
        page.limit = 2;
        page.offset = 2;
        let (total, items) = db.with(|c| list_tasks(c, &page)).unwrap();
        assert_eq!(total, 3);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].task_id, "a");

        let mut f = filter(None);
        f.state = Some(STATE_DONE.to_string());
        let (total, items) = db.with(|c| list_tasks(c, &f)).unwrap();
        assert_eq!(total, 1);
        assert_eq!(items[0].task_id, "b");

        f = filter(Some("id=c"));
        let (total, items) = db.with(|c| list_tasks(c, &f)).unwrap();
        assert_eq!(total, 1);
        assert_eq!(items[0].task_id, "c");

        // `%` and `_` are literal inside the keyword, not LIKE wildcards.
        f = filter(Some("%"));
        let (total, _) = db.with(|c| list_tasks(c, &f)).unwrap();
        assert_eq!(total, 0);
        f = filter(Some("query?id"));
        let (total, _) = db.with(|c| list_tasks(c, &f)).unwrap();
        assert_eq!(total, 3);

        f = filter(None);
        f.status = Some(200);
        let (total, _) = db.with(|c| list_tasks(c, &f)).unwrap();
        assert_eq!(total, 1);

        f = filter(None);
        f.from = Some("2026-12-01T00:00:01Z".to_string());
        let (total, _) = db.with(|c| list_tasks(c, &f)).unwrap();
        assert_eq!(total, 2);
        f.to = Some("2026-12-01T00:00:02Z".to_string());
        let (total, _) = db.with(|c| list_tasks(c, &f)).unwrap();
        assert_eq!(total, 1);
    }
}

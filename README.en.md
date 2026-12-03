# async-http

[English](README.en.md) | 简体中文

A reverse proxy that turns any HTTP request into an async task (written in Rust; it builds into a single standalone executable).

Clients send their request to this service with an `ASYNC_HOST` header, the service forwards it unchanged to that upstream and **always replies with the same envelope**:

```json
{"taskId":"<uuid>","status":"done|pending|failed","time":"20261203T18:31:26"}
```

- **done**: the upstream answered within the wait window (5 seconds by default), 4xx/5xx included; the result is ready, so you can call `getResult/{taskId}` right away;
- **pending**: no answer within the window; check progress later with `getStatus/{taskId}` and fetch the result once the task has finished;
- **failed**: the task failed (e.g. the upstream was unreachable); `getResult` returns 502 with the error details.

Every forwarded request is recorded in SQLite (kept for 7 days) and file-type responses are stored on disk; all of it can be browsed on the web page. The Java SDK and Docker deployment are described below.

## Quick start

```bash
cargo run --release
# listens on 0.0.0.0:1831 by default, data directory ./data
```

With Docker:

```bash
docker compose up -d --build       # port 1831, data in the named volume async-data
```

## API

### 1. Forward any request

Any method (GET / POST / PUT / DELETE / PATCH / HEAD / OPTIONS) and any path is forwarded as long as the request carries an `ASYNC_HOST` header:

```bash
curl -H "ASYNC_HOST: 192.168.2.10:6666" \
     "http://192.168.40.1:1831/query?pageIndex=1&pageSize=100"
# → {"status":"done","taskId":"…","time":"20261203T18:44:09","upstreamStatus":200}
```

- Upstream URL = `http://{ASYNC_HOST}{original path and query string}`; if `ASYNC_HOST` already carries an `http://` / `https://` prefix, it is used as is.
- All client request headers are forwarded, **including `ASYNC_HOST`**; only hop-by-hop headers are dropped (`Host`, `Connection`, `Content-Length`, `Transfer-Encoding`, etc.).
- The submit response is always an HTTP 200 envelope; anything other than 200 only happens on client errors: missing/invalid `ASYNC_HOST` → 400, request body too large → 413.

Client-side handling (JavaScript example):

```js
const res = await fetch("http://192.168.40.1:1831/query?pageIndex=1&pageSize=100", {
  headers: { ASYNC_HOST: "192.168.2.10:6666" },
});
const envelope = await res.json();           // {taskId, status, time}

if (envelope.status === "done") {
  // The result is ready - fetch it right away
  const upstream = await fetch(`http://…:1831/getResult/${envelope.taskId}`);
} else if (envelope.status === "pending") {
  // Still running: poll getStatus, and fetch getResult once it returns true
  const timer = setInterval(async () => {
    const finished = await (await fetch(`http://…:1831/getStatus/${envelope.taskId}`)).json();
    if (finished) {
      clearInterval(timer);
      const upstream = await fetch(`http://…:1831/getResult/${envelope.taskId}`);
    }
  }, 1000);
} else {
  // failed: getResult returns 502 + error details
}
```

### 2. Check whether a task has finished

```
GET /getStatus/{taskId}      →  true / false
```

`true` means the task has finished (successfully or not); `false` means it is still running; an unknown taskId returns `404`.

### 3. Get the result

```
GET /getResult/{taskId}
```

- Finished: returns the **upstream's** status code + headers + body (unchanged); file-type responses are streamed from disk.
- Still running: `202` + `{"taskId":…,"status":"pending"}`.
- Failed: `502` + `{"taskId":…,"status":"failed","error":…}`.
- Not found: `404`.

## Java SDK

`sdk-java/` is a client with zero third-party dependencies (it only uses the JDK's own `java.net.HttpURLConnection`, Java 8+). Build it with Maven, or simply copy `src/main/java` into your project.

```java
import com.async.*;

AsyncClient client = AsyncClient.builder("http://192.168.40.1:1831").build();

// Submit: returns the same envelope
SubmitResult submitted = client.submitPostJson("192.168.2.10:6666", "/query?page=1", "{\"a\":1}");

if (submitted.isDone()) {
    // The result is ready - fetch it directly
    AsyncResponse resp = client.getResult(submitted.getTaskId()).orElseThrow();
} else if (submitted.isPending()) {
    // Poll and wait (getStatus once a second); returns the result once the task has finished
    AsyncResponse resp = client.awaitResult(submitted.getTaskId());
} else {
    // submitted.isFailed(): getResult returns 502 + the error
}

// Or do it in one step (submit + wait are handled internally):
AsyncResponse resp = client.execute(
        AsyncRequest.get("192.168.2.10:6666", "/query?page=1").header("X-Token", "abc").build());
```

- `AsyncResponse` exposes the upstream's `statusCode()` / `headers()` / `bodyAsString()` / `bodyAsBytes()` / `saveTo(path)` / `isSuccessful()`.
- `SubmitResult` exposes `getTaskId()` / `getStatus()` / `getUpstreamStatus()` / `getError()` and `isDone()` / `isPending()` / `isFailed()`.
- Defaults: 30 s submit timeout, 1 s poll interval, 10 minute wait limit - all adjustable on the Builder.

Build (requires Maven):

```bash
cd sdk-java && mvn package
```

## Admin page

Open `http://192.168.40.1:1831/` in a browser (no login required) to see every forwarded request: time, method, path, upstream, state, status code, size, duration and whether it finished immediately. Filter by state / status code / keyword / date; click a row to inspect the request headers, request body, response headers and response body; files can be downloaded directly.

Data API (used by the page; can also be called directly):

```
GET /api/records?page=1&size=50&state=done&status=200&q=keyword&from=2026-12-01&to=2026-12-03
GET /api/records/{taskId}
GET /api/records/{taskId}/body?kind=response|request&download=1
```

## Configuration (environment variables, all with defaults)

| Variable | Default | Description |
|---|---|---|
| `ASYNC_HTTP_BIND` | `0.0.0.0` | Listen address |
| `ASYNC_HTTP_PORT` | `1831` | Listen port |
| `ASYNC_HTTP_DATA_DIR` | `./data` | Data directory (`async.db` + `files/`) |
| `ASYNC_HTTP_DIRECT_WAIT_MS` | `5000` | How long a submission waits for the upstream to answer directly |
| `ASYNC_HTTP_UPSTREAM_TIMEOUT_SECS` | `600` | Overall timeout for a single upstream request |
| `ASYNC_HTTP_RETENTION_DAYS` | `7` | Days to keep records |
| `ASYNC_HTTP_MAX_REQUEST_BODY_MB` | `32` | Maximum client request body size (413 when exceeded) |
| `ASYNC_HTTP_MAX_DB_BODY_MB` | `4` | Maximum size for text responses stored in the database; larger ones are written to disk |

Log level is set with `RUST_LOG` (default `info`).

## Docker deployment

```bash
docker compose up -d --build       # build + start (data in the named volume async-data)
docker compose logs -f             # follow the logs
docker compose down                # stop (the volume is kept)
```

Full `docker-compose.yml` example (with all environment variables and their defaults):

```yaml
services:
  async-http:
    build: .
    image: async-http:latest
    container_name: async-http
    ports:
      - "1831:1831"
    volumes:
      - async-data:/data
    restart: unless-stopped
    environment:
      ASYNC_HTTP_BIND: "0.0.0.0"              # listen address
      ASYNC_HTTP_PORT: "1831"                 # listen port
      ASYNC_HTTP_DATA_DIR: "/data"            # data directory (async.db + files/)
      ASYNC_HTTP_DIRECT_WAIT_MS: "5000"       # how long a submission waits for a direct upstream answer (ms)
      ASYNC_HTTP_UPSTREAM_TIMEOUT_SECS: "600" # overall timeout for a single upstream request (seconds)
      ASYNC_HTTP_RETENTION_DAYS: "7"          # days to keep records
      ASYNC_HTTP_MAX_REQUEST_BODY_MB: "32"    # maximum client request body size (MB, 413 when exceeded)
      ASYNC_HTTP_MAX_DB_BODY_MB: "4"          # maximum size for text responses stored in the database (MB, larger ones go to disk)
      RUST_LOG: "info"                        # log level (error/warn/info/debug/trace)

volumes:
  async-data:
```

Without compose:

```bash
docker build -t async-http .
docker run -d --name async-http -p 1831:1831 -v async-data:/data async-http
```

- Inside the container the service runs as a non-root user and writes its data to `/data` (`async.db` + `files/`).
- Override the defaults with `-e ASYNC_HTTP_…=…`.
- When forwarding from a container to a service on the host, use `host.docker.internal:<port>` as `ASYNC_HOST`.

## Storage

- SQLite: `{DATA_DIR}/async.db`, table `tasks`, one row per forwarded request.
- Files: `{DATA_DIR}/files/{taskId}`. A response is treated as a file when any of the following applies: it carries `Content-Disposition: attachment`; its `Content-Type` is not text-like (anything other than `text/*`, JSON, XML, `+json` / `+xml`, etc.); its body exceeds the database body limit.
- Records past the retention period, together with their files, are purged once at startup and then once an hour.
- On restart, tasks the previous process had not finished are marked as failed (they are not re-sent, so non-idempotent requests are never executed twice).

## Local testing

```bash
python tools/mock_upstream.py 9999          # mock upstream
ASYNC_HTTP_DATA_DIR=./target/test-data cargo run

curl -H "ASYNC_HOST: 127.0.0.1:9999" http://127.0.0.1:1831/fast       # → done envelope
curl -H "ASYNC_HOST: 127.0.0.1:9999" http://127.0.0.1:1831/slow       # → pending envelope
curl -H "ASYNC_HOST: 127.0.0.1:9999" http://127.0.0.1:1831/notfound   # → done + upstreamStatus 404
```

Unit tests: `cargo test`. Java SDK smoke test: start the service and the mock upstream first, then run

```bash
javac -encoding UTF-8 --release 8 -d target/sdk-classes sdk-java/src/main/java/com/async/*.java
javac -encoding UTF-8 -cp target/sdk-classes -d target/sdk-smoke tools/SdkSmoke.java
java -cp "target/sdk-classes;target/sdk-smoke" SdkSmoke
```

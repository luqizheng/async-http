# async-http

[English](README.en.md) | 简体中文

把任意 HTTP 请求转成异步任务的反向代理（Rust，编译出来是一个独立的可执行文件）。

客户端把请求发给本服务并在头部带上 `ASYNC_HOST`，本服务原样转发到该上游，并**一律返回统一信封**：

```json
{"taskId":"<uuid>","status":"done|pending|failed","time":"20261203T183126"}
```

- **done**：等待窗口内（默认 5 秒）上游已经响应（含 4xx/5xx），结果已就绪，直接调 `getResult/{taskId}` 即可；
- **pending**：窗口内没有响应，稍后用 `getStatus/{taskId}` 查进度，结束后取结果；
- **failed**：已失败（如上游连不上），`getResult` 会返回 502 和错误详情。

每一次转发都记录到 SQLite（保留 7 天），文件类响应存到磁盘，可在网页上查看。Java SDK 与 Docker 部署见下文。

## 快速开始

```bash
cargo run --release
# 默认监听 0.0.0.0:1831，数据目录 ./data
```

Docker 方式：

```bash
docker compose up -d --build       # 1831 端口，数据在命名卷 async-data 里
```

## 接口

### 1. 转发任意请求

任何方法（GET / POST / PUT / DELETE / PATCH / HEAD / OPTIONS）、任何路径，只要带上 `ASYNC_HOST` 头就会被转发：

```bash
curl -H "ASYNC_HOST: 192.168.2.10:6666" \
     "http://192.168.40.1:1831/query?pageIndex=1&pageSize=100"
# → {"status":"done","taskId":"…","time":"20261203T18:44:09","upstreamStatus":200}
```

- 上游地址 = `http://{ASYNC_HOST}{原始路径和查询串}`；`ASYNC_HOST` 自带 `http://` / `https://` 前缀时按原样使用。
- 客户端的请求头全部转发，**包括 `ASYNC_HOST`**；只去掉逐跳头（`Host`、`Connection`、`Content-Length`、`Transfer-Encoding` 等）。
- 提交响应一律是 HTTP 200 信封；非 200 只发生在客户端错误上：缺/非法 `ASYNC_HOST` → 400，请求体超限 → 413。

客户端处理逻辑（JavaScript 示例）：

```js
const res = await fetch("http://192.168.40.1:1831/query?pageIndex=1&pageSize=100", {
  headers: { ASYNC_HOST: "192.168.2.10:6666" },
});
const envelope = await res.json();           // {taskId, status, time}

if (envelope.status === "done") {
  // 结果已就绪，马上取
  const upstream = await fetch(`http://…:1831/getResult/${envelope.taskId}`);
} else if (envelope.status === "pending") {
  // 还在执行：轮询 getStatus，结束（true）后取 getResult
  const timer = setInterval(async () => {
    const finished = await (await fetch(`http://…:1831/getStatus/${envelope.taskId}`)).json();
    if (finished) {
      clearInterval(timer);
      const upstream = await fetch(`http://…:1831/getResult/${envelope.taskId}`);
    }
  }, 1000);
} else {
  // failed：getResult 返回 502 + 错误详情
}
```

### 2. 查询是否结束

```
GET /getStatus/{taskId}      →  true / false
```

`true` 表示任务已结束（无论成功失败）；`false` 表示还在进行；taskId 不存在返回 `404`。

### 3. 获取结果

```
GET /getResult/{taskId}
```

- 已完成：返回**上游的**状态码 + 响应头 + 响应体（原样）；文件类响应从磁盘流式读取。
- 进行中：`202` + `{"taskId":…,"status":"pending"}`。
- 失败：`502` + `{"taskId":…,"status":"failed","error":…}`。
- 不存在：`404`。

## Java SDK

`sdk-java/` 是零第三方依赖的客户端（只用 JDK 自带的 `java.net.HttpURLConnection`，Java 8+），Maven 打包或直接把 `src/main/java` 拷进项目均可。

```java
import com.async.*;

AsyncClient client = AsyncClient.builder("http://192.168.40.1:1831").build();

// 提交：返回统一信封
SubmitResult submitted = client.submitPostJson("192.168.2.10:6666", "/query?page=1", "{\"a\":1}");

if (submitted.isDone()) {
    // 结果已就绪，直接取
    AsyncResponse resp = client.getResult(submitted.getTaskId()).orElseThrow();
} else if (submitted.isPending()) {
    // 轮询等待（每秒查一次 getStatus），结束后返回结果
    AsyncResponse resp = client.awaitResult(submitted.getTaskId());
} else {
    // submitted.isFailed()：getResult 会给出 502 + 错误
}

// 或者一步到位（内部自动提交 + 等待）：
AsyncResponse resp = client.execute(
        AsyncRequest.get("192.168.2.10:6666", "/query?page=1").header("X-Token", "abc").build());
```

- `AsyncResponse` 提供上游的 `statusCode()` / `headers()` / `bodyAsString()` / `bodyAsBytes()` / `saveTo(path)` / `isSuccessful()`。
- `SubmitResult` 提供 `getTaskId()` / `getStatus()` / `getUpstreamStatus()` / `getError()` 与 `isDone()` / `isPending()` / `isFailed()`。
- 默认参数：提交超时 30 秒、轮询间隔 1 秒、等待上限 10 分钟，均可在 Builder 上调整。

构建（需要 Maven）：

```bash
cd sdk-java && mvn package
```

## 管理页面

浏览器打开 `http://192.168.40.1:1831/`（无需登录）查看全部转发记录：时间、方法、路径、上游、状态、状态码、大小、耗时、是否即时完成；支持按状态 / 状态码 / 关键字 / 日期筛选，点一行查看请求头、请求体、响应头、响应体，文件可直接下载。

数据接口（页面在用，也可直接调用）：

```
GET /api/records?page=1&size=50&state=done&status=200&q=keyword&from=2026-12-01&to=2026-12-03
GET /api/records/{taskId}
GET /api/records/{taskId}/body?kind=response|request&download=1
```

## 配置（环境变量，都有默认值）

| 变量 | 默认 | 说明 |
|---|---|---|
| `ASYNC_HTTP_BIND` | `0.0.0.0` | 监听地址 |
| `ASYNC_HTTP_PORT` | `1831` | 监听端口 |
| `ASYNC_HTTP_DATA_DIR` | `./data` | 数据目录（`async.db` + `files/`） |
| `ASYNC_HTTP_DIRECT_WAIT_MS` | `5000` | 提交时等待上游直接响应的时间 |
| `ASYNC_HTTP_UPSTREAM_TIMEOUT_SECS` | `600` | 单个上游请求的总超时 |
| `ASYNC_HTTP_RETENTION_DAYS` | `7` | 记录保留天数 |
| `ASYNC_HTTP_MAX_REQUEST_BODY_MB` | `32` | 客户端请求体上限（超出返回 413） |
| `ASYNC_HTTP_MAX_DB_BODY_MB` | `4` | 文本类响应入库上限，超过则落盘 |

日志级别用 `RUST_LOG`（默认 `info`）。

## Docker 部署

```bash
docker compose up -d --build       # 构建 + 启动（数据在命名卷 async-data）
docker compose logs -f             # 看日志
docker compose down                # 停止（卷保留）
```

`docker-compose.yml` 完整示例（含全量环境变量与默认值）：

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
      ASYNC_HTTP_BIND: "0.0.0.0"             # 监听地址
      ASYNC_HTTP_PORT: "1831"                # 监听端口
      ASYNC_HTTP_DATA_DIR: "/data"           # 数据目录（async.db + files/）
      ASYNC_HTTP_DIRECT_WAIT_MS: "5000"      # 提交时等待上游直接响应的时间（毫秒）
      ASYNC_HTTP_UPSTREAM_TIMEOUT_SECS: "600" # 单个上游请求的总超时（秒）
      ASYNC_HTTP_RETENTION_DAYS: "7"         # 记录保留天数
      ASYNC_HTTP_MAX_REQUEST_BODY_MB: "32"   # 客户端请求体上限（MB，超出返回 413）
      ASYNC_HTTP_MAX_DB_BODY_MB: "4"         # 文本类响应入库上限（MB，超过则落盘）
      RUST_LOG: "info"                       # 日志级别（error/warn/info/debug/trace）

volumes:
  async-data:
```

不用 compose 时：

```bash
docker build -t async-http .
docker run -d --name async-http -p 1831:1831 -v async-data:/data async-http
```

- 容器内以非 root 用户运行，数据写在 `/data`（`async.db` + `files/`）。
- 配置通过 `-e ASYNC_HTTP_…=…` 覆盖默认值。
- 容器里转发到宿主机上的服务时，`ASYNC_HOST` 用 `host.docker.internal:端口`。

## 存储

- SQLite：`{DATA_DIR}/async.db`，表 `tasks`，每条转发一行。
- 文件：`{DATA_DIR}/files/{taskId}`。满足任一条件即视为文件：带 `Content-Disposition: attachment`；`Content-Type` 不是文本类（非 `text/*`、JSON、XML、`+json` / `+xml` 等）；响应体超过入库上限。
- 启动时和之后每小时清理一次超过保留期的记录及其文件。
- 服务重启时，上一个进程没跑完的任务会被标记为失败（不会重发，避免非幂等请求重复执行）。

## 本地验证

```bash
python tools/mock_upstream.py 9999          # 假上游
ASYNC_HTTP_DATA_DIR=./target/test-data cargo run

curl -H "ASYNC_HOST: 127.0.0.1:9999" http://127.0.0.1:1831/fast       # → done 信封
curl -H "ASYNC_HOST: 127.0.0.1:9999" http://127.0.0.1:1831/slow       # → pending 信封
curl -H "ASYNC_HOST: 127.0.0.1:9999" http://127.0.0.1:1831/notfound   # → done + upstreamStatus 404
```

单元测试：`cargo test`。Java SDK 冒烟：先起服务与假上游，然后

```bash
javac -encoding UTF-8 --release 8 -d target/sdk-classes sdk-java/src/main/java/com/async/*.java
javac -encoding UTF-8 -cp target/sdk-classes -d target/sdk-smoke tools/SdkSmoke.java
java -cp "target/sdk-classes;target/sdk-smoke" SdkSmoke
```

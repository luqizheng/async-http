"""A tiny upstream server for exercising async-http locally.

    python tools/mock_upstream.py [port]        # default 9999

Routes
    /fast             200, JSON, answers immediately
    /text             200, text/plain with non-ASCII text
    /slow?seconds=8   sleeps first, then 200
    /notfound         404
    /error            500
    /file?kb=256      application/octet-stream (kb kilobytes) + Content-Disposition: attachment
    /big?mb=5         text/plain larger than the default SQLite body limit
    /sha256           200, hex digest + length of the received body
    anything else     echoes method, path, headers and body back as JSON
"""

import hashlib
import json
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        sys.stderr.write("[mock-upstream] %s\n" % (fmt % args))

    def _send(self, code, body=b"", content_type="application/json", extra=None):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("X-Mock-Upstream", "yes")
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _handle(self):
        url = urlparse(self.path)
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""

        if url.path == "/fast":
            self._send(200, json.dumps({"rows": [{"id": i} for i in range(3)]}).encode())
        elif url.path == "/text":
            self._send(200, "hello 世界\n".encode("utf-8"), "text/plain; charset=utf-8")
        elif url.path == "/slow":
            seconds = query.get("seconds", 8)
            time.sleep(float(seconds))
            self._send(200, json.dumps({"slept": seconds}).encode())
        elif url.path == "/notfound":
            self._send(404, json.dumps({"message": "no such resource"}).encode())
        elif url.path == "/error":
            self._send(500, json.dumps({"message": "boom"}).encode())
        elif url.path == "/file":
            self._send(
                200,
                bytes(range(256)) * (4 * int(query.get("kb", 256))),
                "application/octet-stream",
                {"Content-Disposition": "attachment; filename=\"demo.bin\""},
            )
        elif url.path == "/big":
            self._send(
                200,
                b"0123456789abcdef" * 65536 * int(query.get("mb", 5)),
                "text/plain; charset=utf-8",
            )
        elif url.path == "/sha256":
            self._send(
                200,
                json.dumps({"sha256": hashlib.sha256(body).hexdigest(), "len": len(body)}).encode(),
            )
        else:
            payload = {
                "method": self.command,
                "path": self.path,
                "headers": dict(self.headers.items()),
                "body": body.decode("utf-8", "replace"),
                "body_len": len(body),
            }
            self._send(200, json.dumps(payload, ensure_ascii=False).encode("utf-8"))

    do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = do_HEAD = do_OPTIONS = _handle


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 9999
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"mock upstream listening on http://127.0.0.1:{port}", flush=True)
    server.serve_forever()

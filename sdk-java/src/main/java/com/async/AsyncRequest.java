package com.async;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One forwarded request: method, target host (sent as the {@code ASYNC_HOST}
 * header), path with query string, optional headers and body.
 *
 * <pre>
 * AsyncRequest request = AsyncRequest.method("POST")
 *         .asyncHost("192.168.2.10:6666")
 *         .path("/api/orders?page=1")
 *         .header("Content-Type", "application/json")
 *         .body("{\"name\":\"demo\"}")
 *         .build();
 * </pre>
 */
public final class AsyncRequest {

    private static final byte[] NO_BODY = new byte[0];

    private final String method;
    private final String asyncHost;
    private final String path;
    private final Map<String, String> headers;
    private final byte[] body;

    private AsyncRequest(Builder builder) {
        this.method = requireNonBlank(builder.method, "method");
        this.asyncHost = requireNonBlank(builder.asyncHost, "asyncHost");
        this.path = requireNonBlank(builder.path, "path");
        if (!this.path.startsWith("/")) {
            throw new IllegalArgumentException("path must start with '/': " + this.path);
        }
        this.headers = Collections.unmodifiableMap(new LinkedHashMap<>(builder.headers));
        this.body = builder.body == null ? NO_BODY : builder.body.clone();
    }

    /** Starts a builder for an arbitrary HTTP method. */
    public static Builder method(String method) {
        return new Builder().method(method);
    }

    /** A GET to {@code http://asyncHost}{@code path}. */
    public static AsyncRequest get(String asyncHost, String path) {
        return method("GET").asyncHost(asyncHost).path(path).build();
    }

    /** A POST with a raw body. */
    public static AsyncRequest post(String asyncHost, String path, byte[] body) {
        return method("POST").asyncHost(asyncHost).path(path).body(body).build();
    }

    /** A POST with a UTF-8 JSON body and {@code Content-Type: application/json}. */
    public static AsyncRequest postJson(String asyncHost, String path, String json) {
        return method("POST")
                .asyncHost(asyncHost)
                .path(path)
                .header("Content-Type", "application/json")
                .body(json)
                .build();
    }

    public String method() {
        return method;
    }

    /** Value of the {@code ASYNC_HOST} header, e.g. {@code 192.168.2.10:6666}. */
    public String asyncHost() {
        return asyncHost;
    }

    /** Path with query string, starting at {@code /}. */
    public String path() {
        return path;
    }

    /** Extra headers sent along with the request. */
    public Map<String, String> headers() {
        return headers;
    }

    public byte[] body() {
        return body.clone();
    }

    private static String requireNonBlank(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    public static final class Builder {
        private String method;
        private String asyncHost;
        private String path = "/";
        private final Map<String, String> headers = new LinkedHashMap<>();
        private byte[] body;

        public Builder method(String method) {
            this.method = method;
            return this;
        }

        public Builder asyncHost(String asyncHost) {
            this.asyncHost = asyncHost;
            return this;
        }

        public Builder path(String path) {
            this.path = path;
            return this;
        }

        public Builder header(String name, String value) {
            this.headers.put(name, value);
            return this;
        }

        public Builder headers(Map<String, String> headers) {
            this.headers.putAll(headers);
            return this;
        }

        public Builder body(byte[] body) {
            this.body = body;
            return this;
        }

        /** UTF-8 encodes {@code body}. */
        public Builder body(String body) {
            this.body = body.getBytes(StandardCharsets.UTF_8);
            return this;
        }

        public AsyncRequest build() {
            return new AsyncRequest(this);
        }
    }
}

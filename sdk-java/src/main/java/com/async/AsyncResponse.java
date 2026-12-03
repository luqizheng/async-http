package com.async;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** The upstream response, replayed exactly as the upstream sent it. */
public final class AsyncResponse {

    private final int statusCode;
    private final Map<String, List<String>> headers;
    private final byte[] body;

    AsyncResponse(int statusCode, Map<String, List<String>> headers, byte[] body) {
        this.statusCode = statusCode;
        this.headers = Collections.unmodifiableMap(headers);
        this.body = body.clone();
    }

    public int statusCode() {
        return statusCode;
    }

    /** Upstream response headers; keys keep their original case, values may repeat. */
    public Map<String, List<String>> headers() {
        return headers;
    }

    /** First value of a header (case-insensitive), or empty when absent. */
    public Optional<String> header(String name) {
        for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(name) && !entry.getValue().isEmpty()) {
                return Optional.of(entry.getValue().get(0));
            }
        }
        return Optional.empty();
    }

    /** {@code true} for 2xx status codes. */
    public boolean isSuccessful() {
        return statusCode >= 200 && statusCode < 300;
    }

    public byte[] bodyAsBytes() {
        return body.clone();
    }

    /** Body decoded as UTF-8. */
    public String bodyAsString() {
        return bodyAsString(StandardCharsets.UTF_8);
    }

    public String bodyAsString(Charset charset) {
        return new String(body, charset);
    }

    /** Writes the raw body to {@code path}, creating parent directories first. */
    public void saveTo(Path path) throws IOException {
        Path absolute = path.toAbsolutePath();
        if (absolute.getParent() != null) {
            Files.createDirectories(absolute.getParent());
        }
        Files.write(absolute, body);
    }

    @Override
    public String toString() {
        return "AsyncResponse{status=" + statusCode + ", bytes=" + body.length + "}";
    }
}

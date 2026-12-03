package com.async;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;

/**
 * Client for an async-http service.
 *
 * <p>Submit a forwarded request, then either fetch the result right away when
 * the answer is already done, or wait for it otherwise:</p>
 *
 * <pre>
 * AsyncClient client = AsyncClient.builder("http://192.168.40.1:1831").build();
 *
 * SubmitResult submitted = client.submitPostJson("192.168.2.10:6666", "/query?page=1", "{…}");
 * if (submitted.isPending()) {
 *     // do something else; poll client.isFinished(taskId) if you like
 * }
 * AsyncResponse response = client.awaitResult(submitted.getTaskId());
 * </pre>
 *
 * <p>or use {@link #execute(AsyncRequest)} when a synchronous style is
 * enough. Instances are immutable and safe to share across threads.</p>
 */
public final class AsyncClient {

    /** Header that tells the service where to forward the request. */
    public static final String ASYNC_HOST = "ASYNC_HOST";

    private final HttpClient http;
    private final URI baseUri;
    private final Duration submitTimeout;
    private final Duration pollInterval;
    private final Duration awaitTimeout;

    private AsyncClient(Builder builder) {
        String base = builder.baseUri.trim();
        while (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        this.baseUri = URI.create(base);
        this.http = HttpClient.newBuilder()
                .connectTimeout(builder.connectTimeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        this.submitTimeout = builder.submitTimeout;
        this.pollInterval = builder.pollInterval;
        this.awaitTimeout = builder.awaitTimeout;
    }

    /** Starts building a client for the service at {@code baseUri}. */
    public static Builder builder(String baseUri) {
        return new Builder().baseUri(baseUri);
    }

    public static final class Builder {
        private String baseUri;
        private Duration connectTimeout = Duration.ofSeconds(10);
        private Duration submitTimeout = Duration.ofSeconds(30);
        private Duration pollInterval = Duration.ofSeconds(1);
        private Duration awaitTimeout = Duration.ofMinutes(10);

        public Builder baseUri(String baseUri) {
            this.baseUri = baseUri;
            return this;
        }

        public Builder connectTimeout(Duration connectTimeout) {
            this.connectTimeout = connectTimeout;
            return this;
        }

        /**
         * How long a submission may take. Must exceed the service's wait
         * window, because the submission answers only once the window closed.
         */
        public Builder submitTimeout(Duration submitTimeout) {
            this.submitTimeout = submitTimeout;
            return this;
        }

        public Builder pollInterval(Duration pollInterval) {
            this.pollInterval = pollInterval;
            return this;
        }

        /** Default limit for {@link AsyncClient#awaitResult(String)}. */
        public Builder awaitTimeout(Duration awaitTimeout) {
            this.awaitTimeout = awaitTimeout;
            return this;
        }

        public AsyncClient build() {
            if (baseUri == null || baseUri.trim().isEmpty()) {
                throw new IllegalArgumentException("baseUri must not be blank");
            }
            return new AsyncClient(this);
        }
    }

    // ------------------------------------------------------------- submit

    /**
     * Forwards {@code request} through the service. Always returns a
     * {@link SubmitResult}; check {@link SubmitResult#isDone()},
     * {@link SubmitResult#isPending()} or {@link SubmitResult#isFailed()} to
     * decide what to do next.
     *
     * @throws AsyncException on transport errors or a non-200 answer
     *                         (missing/invalid {@code ASYNC_HOST}, oversized body, …)
     */
    public SubmitResult submit(AsyncRequest request) {
        HttpRequest.Builder builder = HttpRequest.newBuilder(url(request.path()))
                .timeout(submitTimeout)
                .header(ASYNC_HOST, request.asyncHost())
                .method(request.method(), bodyPublisher(request));
        request.headers().forEach(builder::header);
        HttpResponse<String> response = send(builder.build(), HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw apiError("submission rejected", response);
        }
        return SubmitResult.fromJson(response.statusCode(), response.body());
    }

    /** GET convenience for {@link #submit(AsyncRequest)}. */
    public SubmitResult submitGet(String asyncHost, String path) {
        return submit(AsyncRequest.get(asyncHost, path));
    }

    /** GET convenience with extra headers. */
    public SubmitResult submitGet(String asyncHost, String path, Map<String, String> headers) {
        return submit(AsyncRequest.method("GET").asyncHost(asyncHost).path(path).headers(headers).build());
    }

    /** POST convenience with a UTF-8 JSON body. */
    public SubmitResult submitPostJson(String asyncHost, String path, String json) {
        return submit(AsyncRequest.postJson(asyncHost, path, json));
    }

    /** POST convenience with a raw body. */
    public SubmitResult submitPost(String asyncHost, String path, byte[] body) {
        return submit(AsyncRequest.post(asyncHost, path, body));
    }

    // ------------------------------------------------------- status & result

    /**
     * {@code true} once the task finished — successfully or not.
     *
     * @throws AsyncException when the task does not exist (status 404)
     */
    public boolean isFinished(String taskId) {
        HttpResponse<String> response = send(
                HttpRequest.newBuilder(url("/getStatus/" + taskId)).timeout(submitTimeout).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() == 404) {
            throw new AsyncException("task not found: " + taskId, 404);
        }
        if (response.statusCode() != 200) {
            throw apiError("status check failed", response);
        }
        return Boolean.parseBoolean(response.body().trim());
    }

    /**
     * The stored upstream response; empty while the task is still running. A
     * failed task yields the service's 502 response with an error JSON body.
     *
     * @throws AsyncException when the task does not exist (status 404)
     */
    public Optional<AsyncResponse> getResult(String taskId) {
        HttpResponse<byte[]> response = send(
                HttpRequest.newBuilder(url("/getResult/" + taskId)).timeout(submitTimeout).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray());
        if (response.statusCode() == 202) {
            return Optional.empty();
        }
        if (response.statusCode() == 404) {
            throw new AsyncException("task not found: " + taskId, 404);
        }
        return Optional.of(new AsyncResponse(response.statusCode(), response.headers().map(), response.body()));
    }

    /**
     * Polls {@code getStatus} until the task finished, then returns its
     * result. Uses the client's default {@code awaitTimeout}.
     *
     * @throws AsyncException when the wait budget runs out or the wait is
     *                         interrupted
     */
    public AsyncResponse awaitResult(String taskId) {
        return awaitResult(taskId, awaitTimeout);
    }

    public AsyncResponse awaitResult(String taskId, Duration timeout) {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        while (true) {
            Optional<AsyncResponse> result = getResult(taskId);
            if (result.isPresent()) {
                return result.get();
            }
            if (System.nanoTime() + pollInterval.toNanos() > deadlineNanos) {
                throw new AsyncException(
                        "timed out waiting for task " + taskId + " after " + timeout.getSeconds() + " s");
            }
            try {
                Thread.sleep(pollInterval.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AsyncException("interrupted while waiting for task " + taskId, e);
            }
        }
    }

    /**
     * Submits and waits for the result — the synchronous style, executed by
     * the async machinery. Uses the client's default {@code awaitTimeout}.
     */
    public AsyncResponse execute(AsyncRequest request) {
        return awaitResult(submit(request).getTaskId());
    }

    /** Like {@link #execute(AsyncRequest)}, with an explicit wait budget. */
    public AsyncResponse execute(AsyncRequest request, Duration timeout) {
        return awaitResult(submit(request).getTaskId(), timeout);
    }

    // ------------------------------------------------------------ internals

    private HttpRequest.BodyPublisher bodyPublisher(AsyncRequest request) {
        byte[] body = request.body();
        return body.length == 0
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofByteArray(body);
    }

    private URI url(String pathAndQuery) {
        return baseUri.resolve(pathAndQuery);
    }

    private <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler) {
        try {
            return http.send(request, handler);
        } catch (IOException e) {
            throw new AsyncException("cannot reach " + baseUri + ": " + e, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AsyncException("interrupted while calling " + baseUri, e);
        }
    }

    private AsyncException apiError(String what, HttpResponse<String> response) {
        String body = response.body() == null ? "" : response.body().trim();
        String suffix = " (HTTP " + response.statusCode() + ")";
        try {
            Object error = SimpleJson.parseObject(body).get("error");
            if (error instanceof String && !((String) error).isEmpty()) {
                return new AsyncException(what + ": " + error + suffix, response.statusCode());
            }
        } catch (RuntimeException ignored) {
            // not the service's error shape; fall through to the raw body
        }
        if (body.isEmpty()) {
            return new AsyncException(what + suffix, response.statusCode());
        }
        return new AsyncException(what + ": " + body + suffix, response.statusCode());
    }
}

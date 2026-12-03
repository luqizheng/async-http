package com.async;

import java.util.Map;

/**
 * The answer to a submission. Every forwarded request returns the same
 * envelope, so callers only branch on the status:
 *
 * <pre>
 * {"taskId":"…","status":"done|pending|failed","time":"20261203T18:31:26",
 *  "upstreamStatus":200,   // present when done
 *  "error":"…"}            // present when failed
 * </pre>
 */
public final class SubmitResult {

    private final String taskId;
    private final String status;
    private final String time;
    private final Long upstreamStatus;
    private final String error;

    static SubmitResult fromJson(int httpStatus, String body) {
        Map<String, Object> envelope;
        try {
            envelope = SimpleJson.parseObject(body);
        } catch (RuntimeException e) {
            throw new AsyncException(
                    "unexpected submit response (HTTP " + httpStatus + "): " + body, httpStatus, e);
        }
        Object taskId = envelope.get("taskId");
        Object status = envelope.get("status");
        if (!(taskId instanceof String) || !(status instanceof String)) {
            throw new AsyncException(
                    "submit response without taskId/status (HTTP " + httpStatus + "): " + body, httpStatus);
        }
        Object time = envelope.get("time");
        Object upstream = envelope.get("upstreamStatus");
        Object error = envelope.get("error");
        return new SubmitResult(
                (String) taskId,
                (String) status,
                time instanceof String ? (String) time : null,
                upstream instanceof Number ? ((Number) upstream).longValue() : null,
                error instanceof String ? (String) error : null);
    }

    SubmitResult(String taskId, String status, String time, Long upstreamStatus, String error) {
        this.taskId = taskId;
        this.status = status;
        this.time = time;
        this.upstreamStatus = upstreamStatus;
        this.error = error;
    }

    public String getTaskId() {
        return taskId;
    }

    /** {@code done}, {@code pending} or {@code failed}. */
    public String getStatus() {
        return status;
    }

    /** Local time at the service, formatted {@code yyyyMMdd'T'HH:mm:ss}. */
    public String getTime() {
        return time;
    }

    /** Upstream HTTP status when {@link #isDone()}, {@code null} otherwise. */
    public Long getUpstreamStatus() {
        return upstreamStatus;
    }

    /** Error description when {@link #isFailed()}, {@code null} otherwise. */
    public String getError() {
        return error;
    }

    /** The result is ready; call {@link AsyncClient#getResult(String)} right away. */
    public boolean isDone() {
        return "done".equals(status);
    }

    /** Still running; poll {@link AsyncClient#isFinished(String)} before fetching. */
    public boolean isPending() {
        return "pending".equals(status);
    }

    /** Terminal failure; {@link AsyncClient#getResult(String)} reports the details. */
    public boolean isFailed() {
        return "failed".equals(status);
    }

    @Override
    public String toString() {
        return "SubmitResult{taskId=" + taskId + ", status=" + status
                + (upstreamStatus != null ? ", upstreamStatus=" + upstreamStatus : "")
                + (error != null ? ", error=" + error : "")
                + "}";
    }
}

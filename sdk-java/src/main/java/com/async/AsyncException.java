package com.async;

/** Signals a failed interaction with an async-http service. */
public class AsyncException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final int statusCode;

    public AsyncException(String message) {
        this(message, 0, null);
    }

    public AsyncException(String message, int statusCode) {
        this(message, statusCode, null);
    }

    public AsyncException(String message, Throwable cause) {
        this(message, 0, cause);
    }

    public AsyncException(String message, int statusCode, Throwable cause) {
        super(message, cause);
        this.statusCode = statusCode;
    }

    /**
     * HTTP status the service answered with, or {@code 0} when the service
     * could not be reached at all.
     */
    public int statusCode() {
        return statusCode;
    }
}

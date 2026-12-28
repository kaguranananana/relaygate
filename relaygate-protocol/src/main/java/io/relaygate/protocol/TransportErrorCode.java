package io.relaygate.protocol;

/**
 * Standardized transport-layer error codes sent back in {@link WSFrameType#ERROR} frames.
 */
public enum TransportErrorCode {
    UNAUTHORIZED("unauthorized"),
    FORBIDDEN("forbidden"),
    INVALID_FRAME("invalid_frame"),
    INVALID_CHANNEL("invalid_channel"),
    CURSOR_EXPIRED("cursor_expired"),
    RATE_LIMITED("rate_limited"),
    INTERNAL_ERROR("internal_error");

    private final String code;

    TransportErrorCode(String code) {
        this.code = code;
    }

    public String code() {
        return code;
    }
}

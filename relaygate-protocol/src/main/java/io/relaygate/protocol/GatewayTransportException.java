package io.relaygate.protocol;

/**
 * Checked/unchecked transport exception mapped directly to an outbound {@link WSFrameType#ERROR} frame.
 */
public class GatewayTransportException extends RuntimeException {

    private final TransportErrorCode errorCode;
    private final String channel;

    public GatewayTransportException(TransportErrorCode errorCode, String message) {
        this(errorCode, message, null, null);
    }

    public GatewayTransportException(TransportErrorCode errorCode, String message, String channel) {
        this(errorCode, message, channel, null);
    }

    public GatewayTransportException(TransportErrorCode errorCode, String message, String channel, Throwable cause) {
        super(message, cause);
        this.errorCode = errorCode;
        this.channel = channel;
    }

    public TransportErrorCode errorCode() {
        return errorCode;
    }

    public String channel() {
        return channel;
    }

    public static GatewayTransportException unauthorized(String message) {
        return new GatewayTransportException(TransportErrorCode.UNAUTHORIZED, message);
    }

    public static GatewayTransportException forbidden(String message, String channel) {
        return new GatewayTransportException(TransportErrorCode.FORBIDDEN, message, channel);
    }

    public static GatewayTransportException invalidFrame(String message) {
        return new GatewayTransportException(TransportErrorCode.INVALID_FRAME, message);
    }

    public static GatewayTransportException invalidChannel(String message) {
        return new GatewayTransportException(TransportErrorCode.INVALID_CHANNEL, message);
    }

    public static GatewayTransportException cursorExpired(String channel, long lastSeq, long earliestSeq) {
        return new GatewayTransportException(
                TransportErrorCode.CURSOR_EXPIRED,
                "cursor expired: lastSeq=" + lastSeq + " < earliestSeq=" + earliestSeq,
                channel);
    }

    public static GatewayTransportException internal(String message, Throwable cause) {
        return new GatewayTransportException(TransportErrorCode.INTERNAL_ERROR, message, null, cause);
    }
}

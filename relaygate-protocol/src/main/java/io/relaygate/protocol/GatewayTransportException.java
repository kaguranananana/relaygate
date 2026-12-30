package io.relaygate.protocol;

/** Transport exception mapped directly to an outbound {@link WSFrameType#ERROR} frame. */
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

    public TransportErrorCode errorCode() { return errorCode; }
    public String channel() { return channel; }

    public static GatewayTransportException unauthorized(String msg) { return new GatewayTransportException(TransportErrorCode.UNAUTHORIZED, msg); }
    public static GatewayTransportException forbidden(String msg, String ch) { return new GatewayTransportException(TransportErrorCode.FORBIDDEN, msg, ch); }
    public static GatewayTransportException invalidFrame(String msg) { return new GatewayTransportException(TransportErrorCode.INVALID_FRAME, msg); }
    public static GatewayTransportException invalidChannel(String msg) { return new GatewayTransportException(TransportErrorCode.INVALID_CHANNEL, msg); }
    public static GatewayTransportException internal(String msg, Throwable cause) { return new GatewayTransportException(TransportErrorCode.INTERNAL_ERROR, msg, null, cause); }
    public static GatewayTransportException cursorExpired(String ch, long lastSeq, long earliestSeq) {
        return new GatewayTransportException(TransportErrorCode.CURSOR_EXPIRED,
                "cursor expired: lastSeq=" + lastSeq + " < earliestSeq=" + earliestSeq, ch);
    }
}

package io.relaygate.daemon.desktop;

/**
 * Structured exception carrying a stable machine-readable error code for H5 / callers.
 */
public class DesktopBridgeException extends RuntimeException {

    private final String code;

    public DesktopBridgeException(String code, String message) {
        super(message);
        this.code = code;
    }

    public DesktopBridgeException(String code, String message, Throwable cause) {
        super(message, cause);
        this.code = code;
    }

    public String code() {
        return code;
    }
}

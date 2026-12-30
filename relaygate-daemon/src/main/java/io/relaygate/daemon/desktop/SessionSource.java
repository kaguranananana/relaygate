package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.annotation.JsonValue;

import java.util.Locale;

/**
 * Supported native desktop coding-agent session sources.
 */
public enum SessionSource {
    CODEX_DESKTOP("codex_desktop", "codex-"),
    ANTIGRAVITY_DESKTOP("antigravity_desktop", "agy-");

    private final String wireName;
    private final String sessionPrefix;

    SessionSource(String wireName, String sessionPrefix) {
        this.wireName = wireName;
        this.sessionPrefix = sessionPrefix;
    }

    @JsonValue
    public String wireName() {
        return wireName;
    }

    public String sessionPrefix() {
        return sessionPrefix;
    }

    public static SessionSource fromWire(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new DesktopBridgeException("invalid_request", "missing desktop session source");
        }
        String normalized = raw.trim().toLowerCase(Locale.ROOT);
        for (SessionSource source : values()) {
            if (source.wireName.equals(normalized) || source.name().equalsIgnoreCase(normalized)) {
                return source;
            }
        }
        throw new DesktopBridgeException("invalid_request", "unsupported desktop session source: " + raw);
    }
}

package io.relaygate.daemon.desktop;

import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.ChannelNamespace;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Stable 1:1 local binding between a native desktop session and a RelayGate session ID.
 *
 * <p>{@code displayTitle} is strictly for UI display and MUST NEVER be used for routing.</p>
 */
public record SessionBinding(
        String relaygateSessionId,
        SessionSource source,
        String nativeSessionId,
        String projectRoot,
        String displayTitle,
        Set<String> capabilities,
        long createdAtMs,
        long lastActivityAtMs
) {
    public ChannelName sessionChannel() {
        return ChannelName.of(ChannelNamespace.SESSION, relaygateSessionId);
    }

    public SessionBinding withUpdatedMetadata(String newDisplayTitle, Set<String> newCapabilities, long nowMs) {
        String title = (newDisplayTitle == null || newDisplayTitle.isBlank()) ? this.displayTitle : newDisplayTitle.trim();
        Set<String> caps = (newCapabilities == null || newCapabilities.isEmpty()) ? this.capabilities : Set.copyOf(newCapabilities);
        return new SessionBinding(
                this.relaygateSessionId,
                this.source,
                this.nativeSessionId,
                this.projectRoot,
                title,
                caps,
                this.createdAtMs,
                Math.max(this.lastActivityAtMs, nowMs)
        );
    }

    public Map<String, Object> toWireMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("relaygateSessionId", relaygateSessionId);
        m.put("sessionChannel", sessionChannel().value());
        m.put("source", source.wireName());
        m.put("nativeSessionId", nativeSessionId);
        m.put("projectRoot", projectRoot);
        m.put("displayTitle", displayTitle);
        m.put("capabilities", capabilities.stream().sorted().toList());
        m.put("createdAtMs", createdAtMs);
        m.put("lastActivityAtMs", lastActivityAtMs);
        return m;
    }

    public static List<String> defaultCapabilities(SessionSource source) {
        return switch (source) {
            case CODEX_DESKTOP -> List.of("read_history", "followup_queue", "reconcile");
            case ANTIGRAVITY_DESKTOP -> List.of("read_history", "followup_sidecar", "reconcile");
        };
    }
}

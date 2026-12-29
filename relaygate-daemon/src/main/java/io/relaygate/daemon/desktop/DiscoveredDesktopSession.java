package io.relaygate.daemon.desktop;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Discovery entry returned to H5 for authorized native desktop sessions.
 */
public record DiscoveredDesktopSession(
        SessionSource source,
        String nativeSessionId,
        String projectRoot,
        String displayTitle,
        String status,
        long updatedAtMs,
        List<String> capabilities,
        boolean alreadyBound,
        String relaygateSessionId
) {
    public Map<String, Object> toWireMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("source", source.wireName());
        m.put("nativeSessionId", nativeSessionId);
        m.put("projectRoot", projectRoot);
        m.put("displayTitle", displayTitle);
        m.put("status", status);
        m.put("updatedAtMs", updatedAtMs);
        m.put("capabilities", capabilities);
        m.put("alreadyBound", alreadyBound);
        if (relaygateSessionId != null) {
            m.put("relaygateSessionId", relaygateSessionId);
        }
        return m;
    }
}

package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;
import io.relaygate.protocol.ChannelName;

import java.nio.charset.StandardCharsets;
import java.util.*;

/** Shared package-private helpers eliminating duplication across desktop bridges and router. */
final class DesktopBridgeSupport {

    private DesktopBridgeSupport() {}

    static String firstNonBlank(String... values) {
        for (String v : values) {
            if (v != null && !v.isBlank()) return v.trim();
        }
        return null;
    }

    static long extractTs(JsonNode n, long fallback, String... keys) {
        if (n != null) {
            for (String k : keys) {
                JsonNode f = n.get(k);
                if (f != null && f.isNumber()) {
                    long v = f.asLong();
                    return v < 10_000_000_000L ? v * 1_000L : v;
                }
            }
        }
        return fallback;
    }

    static void sleepQuietly(long millis) {
        try { Thread.sleep(millis); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    static void emitStatus(DesktopSessionBridge.DesktopEventSink sink, ChannelName ch, CommandRecord rec, boolean duplicate) {
        sink.emit(ch, "cmd-" + rec.clientRequestId() + "-" + rec.state().name().toLowerCase(Locale.ROOT)
                        + (duplicate ? "-dup-" : "-") + System.nanoTime(),
                rec.toStatusPayload(duplicate),
                Map.of("kind", "command_status", "source", rec.source().wireName(),
                        "clientRequestId", rec.clientRequestId(), "state", rec.state().name(), "duplicate", duplicate));
    }

    static void emitTurnCompletedOnce(CommandExecutionTracker tracker, DesktopSessionBridge.DesktopEventSink sink,
                                      ChannelName ch, SessionBinding binding, String turnId, String clientRequestId,
                                      String status, String summary) {
        String keyId = clientRequestId != null ? clientRequestId : turnId;
        if (!tracker.claimCompletionNotification(binding.relaygateSessionId(), turnId, keyId)) return;
        String dedupKey = tracker.dedupKey(binding.relaygateSessionId(), turnId, keyId);
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "turn_completed");
        payload.put("sessionChannel", ch.value());
        payload.put("relaygateSessionId", binding.relaygateSessionId());
        payload.put("source", binding.source().wireName());
        payload.put("nativeSessionId", binding.nativeSessionId());
        payload.put("turnId", turnId == null ? keyId : turnId);
        if (clientRequestId != null) payload.put("clientRequestId", clientRequestId);
        payload.put("status", status);
        if (summary != null && !summary.isBlank()) payload.put("summary", DesktopContentSanitizer.sanitizeText(summary, 500));
        payload.put("dedupKey", dedupKey);
        payload.put("completedAtMs", System.currentTimeMillis());
        Map<String, Object> meta = new LinkedHashMap<>();
        meta.put("kind", "turn_completed");
        meta.put("source", binding.source().wireName());
        if (clientRequestId != null) meta.put("clientRequestId", clientRequestId);
        meta.put("dedupKey", dedupKey);
        sink.emit(ch, "tcd-" + UUID.nameUUIDFromBytes(dedupKey.getBytes(StandardCharsets.UTF_8)), payload, meta);
    }

    static void emitTurnCompletedOnce(CommandExecutionTracker tracker, DesktopSessionBridge.DesktopEventSink sink,
                                      ChannelName ch, CommandRecord rec, String turnId, String status, String summary) {
        String dedupKey = tracker.dedupKey(rec.relaygateSessionId(), turnId, rec.clientRequestId());
        if (!tracker.claimCompletionNotification(rec.relaygateSessionId(), turnId, rec.clientRequestId())) return;
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "turn_completed");
        payload.put("sessionChannel", ch.value());
        payload.put("relaygateSessionId", rec.relaygateSessionId());
        payload.put("source", rec.source().wireName());
        payload.put("nativeSessionId", rec.nativeSessionId());
        payload.put("turnId", turnId == null ? rec.clientRequestId() : turnId);
        payload.put("clientRequestId", rec.clientRequestId());
        payload.put("status", status);
        if (summary != null && !summary.isBlank()) payload.put("summary", DesktopContentSanitizer.sanitizeText(summary, 500));
        payload.put("dedupKey", dedupKey);
        payload.put("completedAtMs", System.currentTimeMillis());
        sink.emit(ch, "tcd-" + UUID.nameUUIDFromBytes(dedupKey.getBytes(StandardCharsets.UTF_8)), payload,
                Map.of("kind", "turn_completed", "source", rec.source().wireName(),
                        "clientRequestId", rec.clientRequestId(), "dedupKey", dedupKey));
    }
}

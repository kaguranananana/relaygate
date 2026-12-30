package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;

/** Persistent 1:1 binding store mapping {@code (source, nativeSessionId) <-> relaygateSessionId}. */
public final class SessionBindingStore {

    private final Path filePath;
    private final ObjectMapper mapper;
    private final ProjectAuthorization projectAuth;
    private final Map<String, SessionBinding> byRelaygateId = new LinkedHashMap<>();
    private final Map<String, String> relaygateIdByNativeKey = new LinkedHashMap<>();

    public SessionBindingStore(Path stateDir, ObjectMapper mapper, ProjectAuthorization projectAuth) {
        this.filePath = stateDir.resolve("bindings.json");
        this.mapper = mapper;
        this.projectAuth = projectAuth;
        loadFromDisk();
    }

    public ProjectAuthorization projectAuthorization() { return projectAuth; }
    public Path filePath() { return filePath; }

    public synchronized SessionBinding bind(SessionSource source, String nativeSessionId, String projectRoot,
                                            String displayTitle, Set<String> capabilities) {
        if (source == null) throw new DesktopBridgeException("invalid_request", "source is required");
        if (nativeSessionId == null || nativeSessionId.isBlank()) throw new DesktopBridgeException("invalid_request", "nativeSessionId is required");
        String cleanNativeId = nativeSessionId.trim();
        String authorizedRoot = projectAuth.requireAuthorized(projectRoot);
        long now = System.currentTimeMillis();
        String nativeKey = nativeKey(source, cleanNativeId);
        Set<String> caps = (capabilities == null || capabilities.isEmpty())
                ? new LinkedHashSet<>(SessionBinding.defaultCapabilities(source)) : new LinkedHashSet<>(capabilities);
        String existingId = relaygateIdByNativeKey.get(nativeKey);
        if (existingId != null) {
            SessionBinding updated = byRelaygateId.get(existingId).withUpdatedMetadata(displayTitle, caps, now);
            byRelaygateId.put(existingId, updated);
            persistToDisk();
            return updated;
        }
        String rgId = computeStableSessionId(source, cleanNativeId);
        String title = (displayTitle == null || displayTitle.isBlank()) ? cleanNativeId : displayTitle.trim();
        SessionBinding created = new SessionBinding(rgId, source, cleanNativeId, authorizedRoot, title, Set.copyOf(caps), now, now);
        byRelaygateId.put(rgId, created);
        relaygateIdByNativeKey.put(nativeKey, rgId);
        persistToDisk();
        return created;
    }

    public synchronized Optional<SessionBinding> findByRelaygateSessionId(String id) {
        return (id == null || id.isBlank()) ? Optional.empty() : Optional.ofNullable(byRelaygateId.get(stripPrefix(id.trim())));
    }

    public synchronized Optional<SessionBinding> findByNative(SessionSource source, String nativeId) {
        if (source == null || nativeId == null || nativeId.isBlank()) return Optional.empty();
        String id = relaygateIdByNativeKey.get(nativeKey(source, nativeId.trim()));
        return id == null ? Optional.empty() : Optional.ofNullable(byRelaygateId.get(id));
    }

    public synchronized SessionBinding requireBinding(String sessionIdOrChannel) {
        SessionBinding binding = findByRelaygateSessionId(sessionIdOrChannel)
                .orElseThrow(() -> new DesktopBridgeException("unknown_session_binding", "no desktop session binding found for: " + sessionIdOrChannel));
        if (!projectAuth.isAuthorized(binding.projectRoot())) {
            throw new DesktopBridgeException("unauthorized_project", "bound session projectRoot is no longer authorized: " + binding.projectRoot());
        }
        return binding;
    }

    public synchronized void touchActivity(String relaygateSessionId, long timestampMs) {
        SessionBinding existing = byRelaygateId.get(stripPrefix(relaygateSessionId));
        if (existing != null && timestampMs > existing.lastActivityAtMs()) {
            byRelaygateId.put(existing.relaygateSessionId(), existing.withUpdatedMetadata(null, null, timestampMs));
            persistToDisk();
        }
    }

    public synchronized List<SessionBinding> listAll() { return List.copyOf(byRelaygateId.values()); }

    public static String computeStableSessionId(SessionSource source, String nativeSessionId) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest((source.wireName() + ":" + nativeSessionId.trim()).getBytes(StandardCharsets.UTF_8));
            return source.sessionPrefix() + HexFormat.of().formatHex(digest).substring(0, 12);
        } catch (Exception e) { throw new IllegalStateException("SHA-256 unavailable", e); }
    }

    private static String nativeKey(SessionSource s, String id) { return s.wireName() + "::" + id; }
    private static String stripPrefix(String v) { return v.startsWith("session:") ? v.substring(8) : v; }

    private void loadFromDisk() {
        if (!Files.exists(filePath)) return;
        try {
            JsonNode items = mapper.readTree(Files.readString(filePath, StandardCharsets.UTF_8)).path("bindings");
            if (!items.isArray()) return;
            for (JsonNode n : items) {
                try {
                    String rgId = n.path("relaygateSessionId").asText("");
                    SessionSource src = SessionSource.fromWire(n.path("source").asText(""));
                    String nativeId = n.path("nativeSessionId").asText("");
                    if (rgId.isBlank() || nativeId.isBlank()) continue;
                    Set<String> caps = new LinkedHashSet<>();
                    if (n.path("capabilities").isArray()) n.path("capabilities").forEach(c -> { if (c.isTextual() && !c.asText().isBlank()) caps.add(c.asText()); });
                    if (caps.isEmpty()) caps.addAll(SessionBinding.defaultCapabilities(src));
                    long created = n.path("createdAtMs").asLong(0L);
                    SessionBinding b = new SessionBinding(rgId, src, nativeId, n.path("projectRoot").asText(""),
                            n.path("displayTitle").asText(nativeId), Set.copyOf(caps), created, n.path("lastActivityAtMs").asLong(created));
                    byRelaygateId.put(rgId, b);
                    relaygateIdByNativeKey.put(nativeKey(src, nativeId), rgId);
                } catch (Exception ignored) {}
            }
        } catch (IOException e) {
            System.err.println("[daemon-desktop] failed to load bindings from " + filePath + ": " + e.getMessage());
        }
    }

    private void persistToDisk() {
        writeAtomically(filePath, Map.of("version", 1, "bindings", byRelaygateId.values().stream().map(SessionBinding::toWireMap).toList()), mapper);
    }

    static void writeAtomically(Path target, Object payload, ObjectMapper mapper) {
        try {
            Files.createDirectories(target.getParent());
            Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
            Files.writeString(tmp, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(payload), StandardCharsets.UTF_8);
            try { Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING); }
            catch (AtomicMoveNotSupportedException e) { Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING); }
        } catch (IOException e) { throw new IllegalStateException("failed to persist state file: " + target, e); }
    }
}

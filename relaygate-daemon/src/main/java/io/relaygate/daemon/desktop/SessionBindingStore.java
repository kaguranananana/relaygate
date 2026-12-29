package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Persistent local 1:1 binding store mapping {@code (source, nativeSessionId) <-> relaygateSessionId}.
 *
 * <p>Stores bindings under {@code <stateDir>/bindings.json}. Strictly enforces
 * {@link ProjectAuthorization} on bind and provides NO lookup by display title.</p>
 */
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

    public ProjectAuthorization projectAuthorization() {
        return projectAuth;
    }

    public Path filePath() {
        return filePath;
    }

    public synchronized SessionBinding bind(SessionSource source,
                                            String nativeSessionId,
                                            String projectRoot,
                                            String displayTitle,
                                            Set<String> capabilities) {
        if (source == null) {
            throw new DesktopBridgeException("invalid_request", "source is required");
        }
        if (nativeSessionId == null || nativeSessionId.isBlank()) {
            throw new DesktopBridgeException("invalid_request", "nativeSessionId is required");
        }
        String cleanNativeId = nativeSessionId.trim();
        String authorizedRoot = projectAuth.requireAuthorized(projectRoot);
        long now = System.currentTimeMillis();
        String nativeKey = nativeKey(source, cleanNativeId);
        String existingId = relaygateIdByNativeKey.get(nativeKey);
        Set<String> resolvedCaps = (capabilities == null || capabilities.isEmpty())
                ? new LinkedHashSet<>(SessionBinding.defaultCapabilities(source))
                : new LinkedHashSet<>(capabilities);

        if (existingId != null) {
            SessionBinding current = byRelaygateId.get(existingId);
            SessionBinding updated = current.withUpdatedMetadata(displayTitle, resolvedCaps, now);
            byRelaygateId.put(existingId, updated);
            persistToDisk();
            return updated;
        }

        String relaygateSessionId = computeStableSessionId(source, cleanNativeId);
        String title = (displayTitle == null || displayTitle.isBlank()) ? cleanNativeId : displayTitle.trim();
        SessionBinding created = new SessionBinding(
                relaygateSessionId,
                source,
                cleanNativeId,
                authorizedRoot,
                title,
                Set.copyOf(resolvedCaps),
                now,
                now
        );
        byRelaygateId.put(relaygateSessionId, created);
        relaygateIdByNativeKey.put(nativeKey, relaygateSessionId);
        persistToDisk();
        return created;
    }

    public synchronized Optional<SessionBinding> findByRelaygateSessionId(String relaygateSessionId) {
        if (relaygateSessionId == null || relaygateSessionId.isBlank()) {
            return Optional.empty();
        }
        String clean = stripSessionPrefix(relaygateSessionId.trim());
        SessionBinding binding = byRelaygateId.get(clean);
        if (binding == null) {
            return Optional.empty();
        }
        return Optional.of(binding);
    }

    public synchronized Optional<SessionBinding> findByNative(SessionSource source, String nativeSessionId) {
        if (source == null || nativeSessionId == null || nativeSessionId.isBlank()) {
            return Optional.empty();
        }
        String id = relaygateIdByNativeKey.get(nativeKey(source, nativeSessionId.trim()));
        return id == null ? Optional.empty() : Optional.ofNullable(byRelaygateId.get(id));
    }

    public synchronized SessionBinding requireBinding(String sessionIdOrChannel) {
        SessionBinding binding = findByRelaygateSessionId(sessionIdOrChannel)
                .orElseThrow(() -> new DesktopBridgeException("unknown_session_binding",
                        "no desktop session binding found for: " + sessionIdOrChannel));
        if (!projectAuth.isAuthorized(binding.projectRoot())) {
            throw new DesktopBridgeException("unauthorized_project",
                    "bound session projectRoot is no longer authorized: " + binding.projectRoot());
        }
        return binding;
    }

    public synchronized void touchActivity(String relaygateSessionId, long timestampMs) {
        String clean = stripSessionPrefix(relaygateSessionId);
        SessionBinding existing = byRelaygateId.get(clean);
        if (existing != null && timestampMs > existing.lastActivityAtMs()) {
            byRelaygateId.put(clean, existing.withUpdatedMetadata(null, null, timestampMs));
            persistToDisk();
        }
    }

    public synchronized List<SessionBinding> listAll() {
        return List.copyOf(byRelaygateId.values());
    }

    public static String computeStableSessionId(SessionSource source, String nativeSessionId) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest((source.wireName() + ":" + nativeSessionId.trim()).getBytes(StandardCharsets.UTF_8));
            return source.sessionPrefix() + HexFormat.of().formatHex(digest).substring(0, 12);
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static String nativeKey(SessionSource source, String nativeSessionId) {
        return source.wireName() + "::" + nativeSessionId;
    }

    private static String stripSessionPrefix(String value) {
        return value.startsWith("session:") ? value.substring("session:".length()) : value;
    }

    private void loadFromDisk() {
        if (!Files.exists(filePath)) {
            return;
        }
        try {
            JsonNode root = mapper.readTree(Files.readString(filePath, StandardCharsets.UTF_8));
            JsonNode items = root.path("bindings");
            if (!items.isArray()) {
                return;
            }
            for (JsonNode n : items) {
                try {
                    String relaygateId = n.path("relaygateSessionId").asText("");
                    SessionSource source = SessionSource.fromWire(n.path("source").asText(""));
                    String nativeId = n.path("nativeSessionId").asText("");
                    String projectRoot = n.path("projectRoot").asText("");
                    String title = n.path("displayTitle").asText(nativeId);
                    long createdAt = n.path("createdAtMs").asLong(0L);
                    long lastActivityAt = n.path("lastActivityAtMs").asLong(createdAt);
                    Set<String> caps = new LinkedHashSet<>();
                    JsonNode capsNode = n.path("capabilities");
                    if (capsNode.isArray()) {
                        for (JsonNode c : capsNode) {
                            if (c.isTextual() && !c.asText().isBlank()) {
                                caps.add(c.asText());
                            }
                        }
                    }
                    if (caps.isEmpty()) {
                        caps.addAll(SessionBinding.defaultCapabilities(source));
                    }
                    if (relaygateId.isBlank() || nativeId.isBlank()) {
                        continue;
                    }
                    SessionBinding binding = new SessionBinding(
                            relaygateId, source, nativeId, projectRoot, title,
                            Set.copyOf(caps), createdAt, lastActivityAt);
                    byRelaygateId.put(relaygateId, binding);
                    relaygateIdByNativeKey.put(nativeKey(source, nativeId), relaygateId);
                } catch (Exception ignored) {
                }
            }
        } catch (IOException e) {
            System.err.println("[daemon-desktop] failed to load bindings from " + filePath + ": " + e.getMessage());
        }
    }

    private void persistToDisk() {
        List<Map<String, Object>> serialized = new ArrayList<>();
        for (SessionBinding b : byRelaygateId.values()) {
            serialized.add(b.toWireMap());
        }
        Map<String, Object> root = Map.of("version", 1, "bindings", serialized);
        writeAtomically(filePath, root, mapper);
    }

    static void writeAtomically(Path target, Object payload, ObjectMapper mapper) {
        try {
            Files.createDirectories(target.getParent());
            Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
            String json = mapper.writerWithDefaultPrettyPrinter().writeValueAsString(payload);
            Files.writeString(tmp, json, StandardCharsets.UTF_8);
            try {
                Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new IllegalStateException("failed to persist state file: " + target, e);
        }
    }
}

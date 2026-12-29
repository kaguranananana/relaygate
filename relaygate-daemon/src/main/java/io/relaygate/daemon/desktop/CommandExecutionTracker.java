package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Persistent reliable command execution tracker and notification deduplicator.
 *
 * <p>Keyed by {@code (relaygateSessionId, clientRequestId)} and persisted atomically under
 * {@code <stateDir>/commands.json} and {@code <stateDir>/notified_turns.json} so Daemon restarts
 * retain in-flight/uncertain commands and never re-enqueue or double-notify.</p>
 */
public final class CommandExecutionTracker {

    public record BeginResult(CommandRecord record, boolean duplicate) {
    }

    private final Path commandsFile;
    private final Path notifiedFile;
    private final ObjectMapper mapper;
    private final Map<String, CommandRecord> records = new LinkedHashMap<>();
    private final Set<String> notifiedTurnKeys = new LinkedHashSet<>();

    public CommandExecutionTracker(Path stateDir, ObjectMapper mapper) {
        this.commandsFile = stateDir.resolve("commands.json");
        this.notifiedFile = stateDir.resolve("notified_turns.json");
        this.mapper = mapper;
        loadCommands();
        loadNotifiedTurns();
    }

    public synchronized BeginResult beginOrGet(SessionBinding binding,
                                               String clientRequestId,
                                               String promptText,
                                               int baselineTurnCount,
                                               List<String> baselineTurnIds) {
        if (clientRequestId == null || clientRequestId.isBlank()) {
            throw new DesktopBridgeException("missing_client_request_id",
                    "clientRequestId is mandatory for desktop session follow-ups");
        }
        String cleanReqId = clientRequestId.trim();
        String key = recordKey(binding.relaygateSessionId(), cleanReqId);
        CommandRecord existing = records.get(key);
        if (existing != null) {
            return new BeginResult(existing, true);
        }
        long now = System.currentTimeMillis();
        CommandRecord created = new CommandRecord(
                binding.relaygateSessionId(),
                cleanReqId,
                binding.source(),
                binding.nativeSessionId(),
                promptText == null ? "" : promptText,
                CommandState.RECEIVED,
                null,
                null,
                Math.max(0, baselineTurnCount),
                baselineTurnIds == null ? List.of() : List.copyOf(baselineTurnIds),
                null,
                null,
                null,
                List.of(),
                now,
                now,
                null,
                false,
                1
        );
        records.put(key, created);
        persistCommands();
        return new BeginResult(created, false);
    }

    public synchronized Optional<CommandRecord> find(String relaygateSessionId, String clientRequestId) {
        if (relaygateSessionId == null || clientRequestId == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(records.get(recordKey(relaygateSessionId, clientRequestId.trim())));
    }

    public synchronized CommandRecord markQueued(String relaygateSessionId, String clientRequestId, String nativeReceiptId) {
        CommandRecord existing = requireExisting(relaygateSessionId, clientRequestId);
        if (existing.state().isTerminal() || existing.state() == CommandState.RUNNING) {
            return existing;
        }
        long now = System.currentTimeMillis();
        CommandRecord updated = new CommandRecord(
                existing.relaygateSessionId(),
                existing.clientRequestId(),
                existing.source(),
                existing.nativeSessionId(),
                existing.promptText(),
                CommandState.QUEUED,
                (nativeReceiptId != null && !nativeReceiptId.isBlank()) ? nativeReceiptId : existing.nativeReceiptId(),
                existing.nativeTurnId(),
                existing.baselineTurnCount(),
                existing.baselineTurnIds(),
                null,
                null,
                existing.assistantSummary(),
                existing.toolCategories(),
                existing.createdAtMs(),
                now,
                null,
                existing.completionNotified(),
                existing.attemptCount()
        );
        records.put(updated.key(), updated);
        persistCommands();
        return updated;
    }

    public synchronized CommandRecord markRunning(String relaygateSessionId,
                                                String clientRequestId,
                                                String nativeTurnId,
                                                List<String> toolCategories) {
        CommandRecord existing = requireExisting(relaygateSessionId, clientRequestId);
        if (existing.state().isTerminal()) {
            return existing;
        }
        long now = System.currentTimeMillis();
        CommandRecord updated = new CommandRecord(
                existing.relaygateSessionId(),
                existing.clientRequestId(),
                existing.source(),
                existing.nativeSessionId(),
                existing.promptText(),
                CommandState.RUNNING,
                existing.nativeReceiptId(),
                nonBlankOr(nativeTurnId, existing.nativeTurnId()),
                existing.baselineTurnCount(),
                existing.baselineTurnIds(),
                null,
                null,
                existing.assistantSummary(),
                (toolCategories != null && !toolCategories.isEmpty()) ? List.copyOf(toolCategories) : existing.toolCategories(),
                existing.createdAtMs(),
                now,
                null,
                existing.completionNotified(),
                existing.attemptCount()
        );
        records.put(updated.key(), updated);
        persistCommands();
        return updated;
    }

    public synchronized CommandRecord markCompleted(String relaygateSessionId,
                                                  String clientRequestId,
                                                  String nativeTurnId,
                                                  String assistantSummary,
                                                  List<String> toolCategories) {
        CommandRecord existing = requireExisting(relaygateSessionId, clientRequestId);
        if (existing.state() == CommandState.COMPLETED) {
            return existing;
        }
        long now = System.currentTimeMillis();
        String sanitizedSummary = assistantSummary == null ? null : DesktopContentSanitizer.sanitizeText(assistantSummary);
        CommandRecord updated = new CommandRecord(
                existing.relaygateSessionId(),
                existing.clientRequestId(),
                existing.source(),
                existing.nativeSessionId(),
                existing.promptText(),
                CommandState.COMPLETED,
                existing.nativeReceiptId(),
                nonBlankOr(nativeTurnId, existing.nativeTurnId()),
                existing.baselineTurnCount(),
                existing.baselineTurnIds(),
                null,
                null,
                nonBlankOr(sanitizedSummary, existing.assistantSummary()),
                (toolCategories != null && !toolCategories.isEmpty()) ? List.copyOf(toolCategories) : existing.toolCategories(),
                existing.createdAtMs(),
                now,
                now,
                existing.completionNotified(),
                existing.attemptCount()
        );
        records.put(updated.key(), updated);
        persistCommands();
        return updated;
    }

    public synchronized CommandRecord markFailed(String relaygateSessionId,
                                               String clientRequestId,
                                               String errorCode,
                                               String errorMessage) {
        CommandRecord existing = requireExisting(relaygateSessionId, clientRequestId);
        if (existing.state().isTerminal()) {
            return existing;
        }
        long now = System.currentTimeMillis();
        CommandRecord updated = new CommandRecord(
                existing.relaygateSessionId(),
                existing.clientRequestId(),
                existing.source(),
                existing.nativeSessionId(),
                existing.promptText(),
                CommandState.FAILED,
                existing.nativeReceiptId(),
                existing.nativeTurnId(),
                existing.baselineTurnCount(),
                existing.baselineTurnIds(),
                errorCode,
                DesktopContentSanitizer.sanitizeText(errorMessage, 500),
                existing.assistantSummary(),
                existing.toolCategories(),
                existing.createdAtMs(),
                now,
                now,
                existing.completionNotified(),
                existing.attemptCount()
        );
        records.put(updated.key(), updated);
        persistCommands();
        return updated;
    }

    public synchronized CommandRecord markUncertain(String relaygateSessionId,
                                                  String clientRequestId,
                                                  String errorCode,
                                                  String errorMessage) {
        CommandRecord existing = requireExisting(relaygateSessionId, clientRequestId);
        if (existing.state().isTerminal()) {
            return existing;
        }
        long now = System.currentTimeMillis();
        CommandRecord updated = new CommandRecord(
                existing.relaygateSessionId(),
                existing.clientRequestId(),
                existing.source(),
                existing.nativeSessionId(),
                existing.promptText(),
                CommandState.UNCERTAIN,
                existing.nativeReceiptId(),
                existing.nativeTurnId(),
                existing.baselineTurnCount(),
                existing.baselineTurnIds(),
                errorCode,
                DesktopContentSanitizer.sanitizeText(errorMessage, 500),
                existing.assistantSummary(),
                existing.toolCategories(),
                existing.createdAtMs(),
                now,
                null,
                existing.completionNotified(),
                existing.attemptCount()
        );
        records.put(updated.key(), updated);
        persistCommands();
        return updated;
    }

    /**
     * Persisted atomic dedup check keyed by {@code (relaygateSessionId, turnIdOrClientRequestId)}.
     * Returns {@code true} at most once across restarts.
     */
    public synchronized boolean claimCompletionNotification(String relaygateSessionId,
                                                            String turnId,
                                                            String clientRequestId) {
        String suffix = (turnId != null && !turnId.isBlank()) ? turnId.trim() : clientRequestId;
        if (suffix == null || suffix.isBlank()) {
            return false;
        }
        String dedupKey = recordKey(relaygateSessionId, suffix);
        if (notifiedTurnKeys.contains(dedupKey)) {
            return false;
        }
        notifiedTurnKeys.add(dedupKey);
        if (clientRequestId != null && !clientRequestId.isBlank()) {
            CommandRecord existing = records.get(recordKey(relaygateSessionId, clientRequestId.trim()));
            if (existing != null && !existing.completionNotified()) {
                CommandRecord updated = new CommandRecord(
                        existing.relaygateSessionId(), existing.clientRequestId(), existing.source(),
                        existing.nativeSessionId(), existing.promptText(), existing.state(),
                        existing.nativeReceiptId(), existing.nativeTurnId(), existing.baselineTurnCount(),
                        existing.baselineTurnIds(), existing.lastErrorCode(), existing.lastErrorMessage(),
                        existing.assistantSummary(), existing.toolCategories(), existing.createdAtMs(),
                        existing.updatedAtMs(), existing.completedAtMs(), true, existing.attemptCount()
                );
                records.put(updated.key(), updated);
                persistCommands();
            }
        }
        persistNotifiedTurns();
        return true;
    }

    public synchronized String dedupKey(String relaygateSessionId, String turnId, String clientRequestId) {
        String suffix = (turnId != null && !turnId.isBlank()) ? turnId.trim() : clientRequestId;
        return recordKey(relaygateSessionId, suffix);
    }

    public synchronized List<CommandRecord> listPendingForSession(String relaygateSessionId) {
        List<CommandRecord> out = new ArrayList<>();
        for (CommandRecord r : records.values()) {
            if (r.relaygateSessionId().equals(relaygateSessionId) && r.state().needsReconciliation()) {
                out.add(r);
            }
        }
        return out;
    }

    public synchronized List<CommandRecord> listAllPending() {
        List<CommandRecord> out = new ArrayList<>();
        for (CommandRecord r : records.values()) {
            if (r.state().needsReconciliation()) {
                out.add(r);
            }
        }
        return out;
    }

    private CommandRecord requireExisting(String relaygateSessionId, String clientRequestId) {
        CommandRecord existing = records.get(recordKey(relaygateSessionId, clientRequestId));
        if (existing == null) {
            throw new IllegalStateException("command record not found for " + relaygateSessionId + "::" + clientRequestId);
        }
        return existing;
    }

    private static String recordKey(String relaygateSessionId, String id) {
        return relaygateSessionId + "::" + id;
    }

    private static String nonBlankOr(String candidate, String fallback) {
        return (candidate != null && !candidate.isBlank()) ? candidate : fallback;
    }

    private void loadCommands() {
        if (!Files.exists(commandsFile)) {
            return;
        }
        try {
            JsonNode root = mapper.readTree(Files.readString(commandsFile, StandardCharsets.UTF_8));
            JsonNode list = root.path("commands");
            if (!list.isArray()) {
                return;
            }
            for (JsonNode n : list) {
                try {
                    String sessionId = n.path("relaygateSessionId").asText("");
                    String reqId = n.path("clientRequestId").asText("");
                    if (sessionId.isBlank() || reqId.isBlank()) {
                        continue;
                    }
                    SessionSource source = SessionSource.fromWire(n.path("source").asText(""));
                    CommandState state = CommandState.valueOf(n.path("state").asText("UNCERTAIN"));
                    List<String> baselineIds = readStringList(n.path("baselineTurnIds"));
                    List<String> toolCats = readStringList(n.path("toolCategories"));
                    Long completedAt = n.hasNonNull("completedAtMs") ? n.get("completedAtMs").asLong() : null;
                    CommandRecord record = new CommandRecord(
                            sessionId,
                            reqId,
                            source,
                            n.path("nativeSessionId").asText(""),
                            n.path("promptText").asText(""),
                            state,
                            n.path("nativeReceiptId").asText(null),
                            n.path("nativeTurnId").asText(null),
                            n.path("baselineTurnCount").asInt(0),
                            baselineIds,
                            n.path("lastErrorCode").asText(null),
                            n.path("lastErrorMessage").asText(null),
                            n.path("assistantSummary").asText(null),
                            toolCats,
                            n.path("createdAtMs").asLong(0L),
                            n.path("updatedAtMs").asLong(0L),
                            completedAt,
                            n.path("completionNotified").asBoolean(false),
                            n.path("attemptCount").asInt(1)
                    );
                    records.put(record.key(), record);
                } catch (Exception ignored) {
                }
            }
        } catch (IOException e) {
            System.err.println("[daemon-desktop] failed to load commands from " + commandsFile + ": " + e.getMessage());
        }
    }

    private void loadNotifiedTurns() {
        if (!Files.exists(notifiedFile)) {
            return;
        }
        try {
            JsonNode root = mapper.readTree(Files.readString(notifiedFile, StandardCharsets.UTF_8));
            JsonNode keys = root.path("notifiedKeys");
            if (keys.isArray()) {
                for (JsonNode k : keys) {
                    if (k.isTextual() && !k.asText().isBlank()) {
                        notifiedTurnKeys.add(k.asText());
                    }
                }
            }
        } catch (IOException e) {
            System.err.println("[daemon-desktop] failed to load notified turns from " + notifiedFile + ": " + e.getMessage());
        }
    }

    private void persistCommands() {
        List<Map<String, Object>> list = new ArrayList<>();
        for (CommandRecord r : records.values()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("relaygateSessionId", r.relaygateSessionId());
            m.put("clientRequestId", r.clientRequestId());
            m.put("source", r.source().wireName());
            m.put("nativeSessionId", r.nativeSessionId());
            m.put("promptText", r.promptText());
            m.put("state", r.state().name());
            m.put("nativeReceiptId", r.nativeReceiptId());
            m.put("nativeTurnId", r.nativeTurnId());
            m.put("baselineTurnCount", r.baselineTurnCount());
            m.put("baselineTurnIds", r.baselineTurnIds());
            m.put("lastErrorCode", r.lastErrorCode());
            m.put("lastErrorMessage", r.lastErrorMessage());
            m.put("assistantSummary", r.assistantSummary());
            m.put("toolCategories", r.toolCategories());
            m.put("createdAtMs", r.createdAtMs());
            m.put("updatedAtMs", r.updatedAtMs());
            m.put("completedAtMs", r.completedAtMs());
            m.put("completionNotified", r.completionNotified());
            m.put("attemptCount", r.attemptCount());
            list.add(m);
        }
        SessionBindingStore.writeAtomically(commandsFile, Map.of("version", 1, "commands", list), mapper);
    }

    private void persistNotifiedTurns() {
        SessionBindingStore.writeAtomically(
                notifiedFile,
                Map.of("version", 1, "notifiedKeys", List.copyOf(notifiedTurnKeys)),
                mapper
        );
    }

    private static List<String> readStringList(JsonNode node) {
        if (node == null || !node.isArray()) {
            return List.of();
        }
        List<String> out = new ArrayList<>();
        for (JsonNode item : node) {
            if (item.isTextual()) {
                out.add(item.asText());
            }
        }
        return List.copyOf(out);
    }
}

package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

/** Persistent reliable command execution tracker and notification deduplicator under {@code <stateDir>}. */
public final class CommandExecutionTracker {

    public record BeginResult(CommandRecord record, boolean duplicate) {}

    private final Path commandsFile, notifiedFile;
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

    public synchronized BeginResult beginOrGet(SessionBinding binding, String clientRequestId, String promptText,
                                               int baselineTurnCount, List<String> baselineTurnIds) {
        if (clientRequestId == null || clientRequestId.isBlank()) {
            throw new DesktopBridgeException("missing_client_request_id", "clientRequestId is mandatory for desktop session follow-ups");
        }
        String reqId = clientRequestId.trim();
        String key = recordKey(binding.relaygateSessionId(), reqId);
        CommandRecord existing = records.get(key);
        if (existing != null) return new BeginResult(existing, true);
        long now = System.currentTimeMillis();
        CommandRecord created = new CommandRecord(binding.relaygateSessionId(), reqId, binding.source(),
                binding.nativeSessionId(), promptText == null ? "" : promptText, CommandState.RECEIVED,
                null, null, Math.max(0, baselineTurnCount), baselineTurnIds == null ? List.of() : List.copyOf(baselineTurnIds),
                null, null, null, List.of(), now, now, null, false, 1);
        records.put(key, created);
        persistCommands();
        return new BeginResult(created, false);
    }

    public synchronized Optional<CommandRecord> find(String sessionId, String clientRequestId) {
        return (sessionId == null || clientRequestId == null)
                ? Optional.empty() : Optional.ofNullable(records.get(recordKey(sessionId, clientRequestId.trim())));
    }

    public synchronized CommandRecord markQueued(String sessionId, String reqId, String receiptId) {
        CommandRecord cur = requireExisting(sessionId, reqId);
        if (cur.state().isTerminal() || cur.state() == CommandState.RUNNING) return cur;
        return save(cur.withTransition(CommandState.QUEUED, nonBlankOr(receiptId, cur.nativeReceiptId()),
                cur.nativeTurnId(), null, null, cur.assistantSummary(), cur.toolCategories(), null));
    }

    public synchronized CommandRecord markRunning(String sessionId, String reqId, String turnId, List<String> tools) {
        CommandRecord cur = requireExisting(sessionId, reqId);
        if (cur.state().isTerminal()) return cur;
        return save(cur.withTransition(CommandState.RUNNING, cur.nativeReceiptId(), nonBlankOr(turnId, cur.nativeTurnId()),
                null, null, cur.assistantSummary(), (tools != null && !tools.isEmpty()) ? List.copyOf(tools) : cur.toolCategories(), null));
    }

    public synchronized CommandRecord markCompleted(String sessionId, String reqId, String turnId, String summary, List<String> tools) {
        CommandRecord cur = requireExisting(sessionId, reqId);
        if (cur.state() == CommandState.COMPLETED) return cur;
        String clean = summary == null ? null : DesktopContentSanitizer.sanitizeText(summary);
        return save(cur.withTransition(CommandState.COMPLETED, cur.nativeReceiptId(), nonBlankOr(turnId, cur.nativeTurnId()),
                null, null, nonBlankOr(clean, cur.assistantSummary()),
                (tools != null && !tools.isEmpty()) ? List.copyOf(tools) : cur.toolCategories(), System.currentTimeMillis()));
    }

    public synchronized CommandRecord markFailed(String sessionId, String reqId, String errorCode, String errorMessage) {
        CommandRecord cur = requireExisting(sessionId, reqId);
        if (cur.state().isTerminal()) return cur;
        return save(cur.withTransition(CommandState.FAILED, cur.nativeReceiptId(), cur.nativeTurnId(),
                errorCode, DesktopContentSanitizer.sanitizeText(errorMessage, 500),
                cur.assistantSummary(), cur.toolCategories(), System.currentTimeMillis()));
    }

    public synchronized CommandRecord markUncertain(String sessionId, String reqId, String errorCode, String errorMessage) {
        CommandRecord cur = requireExisting(sessionId, reqId);
        if (cur.state().isTerminal()) return cur;
        return save(cur.withTransition(CommandState.UNCERTAIN, cur.nativeReceiptId(), cur.nativeTurnId(),
                errorCode, DesktopContentSanitizer.sanitizeText(errorMessage, 500),
                cur.assistantSummary(), cur.toolCategories(), null));
    }

    public synchronized boolean claimCompletionNotification(String sessionId, String turnId, String clientRequestId) {
        String suffix = nonBlankOr(turnId, clientRequestId);
        if (suffix == null || suffix.isBlank()) return false;
        String dedupKey = recordKey(sessionId, suffix.trim());
        if (!notifiedTurnKeys.add(dedupKey)) return false;
        if (clientRequestId != null && !clientRequestId.isBlank()) {
            CommandRecord cur = records.get(recordKey(sessionId, clientRequestId.trim()));
            if (cur != null && !cur.completionNotified()) save(cur.withCompletionNotified());
        }
        SessionBindingStore.writeAtomically(notifiedFile, Map.of("version", 1, "notifiedKeys", List.copyOf(notifiedTurnKeys)), mapper);
        return true;
    }

    public synchronized String dedupKey(String sessionId, String turnId, String reqId) {
        String s = nonBlankOr(turnId, reqId);
        return recordKey(sessionId, s == null ? null : s.trim());
    }

    public synchronized List<CommandRecord> listPendingForSession(String sessionId) {
        return records.values().stream().filter(r -> r.relaygateSessionId().equals(sessionId) && r.state().needsReconciliation()).toList();
    }

    public synchronized List<CommandRecord> listAllPending() {
        return records.values().stream().filter(r -> r.state().needsReconciliation()).toList();
    }

    private CommandRecord save(CommandRecord rec) { records.put(rec.key(), rec); persistCommands(); return rec; }
    private CommandRecord requireExisting(String sessionId, String reqId) {
        CommandRecord existing = records.get(recordKey(sessionId, reqId));
        if (existing == null) throw new IllegalStateException("command record not found for " + sessionId + "::" + reqId);
        return existing;
    }
    private static String recordKey(String sessionId, String id) { return sessionId + "::" + id; }
    private static String nonBlankOr(String candidate, String fallback) { return (candidate != null && !candidate.isBlank()) ? candidate.trim() : fallback; }

    private void loadCommands() {
        if (!Files.exists(commandsFile)) return;
        try {
            JsonNode list = mapper.readTree(Files.readString(commandsFile, StandardCharsets.UTF_8)).path("commands");
            if (!list.isArray()) return;
            for (JsonNode n : list) {
                try {
                    String sid = n.path("relaygateSessionId").asText(""), rid = n.path("clientRequestId").asText("");
                    if (sid.isBlank() || rid.isBlank()) continue;
                    CommandRecord rec = new CommandRecord(sid, rid, SessionSource.fromWire(n.path("source").asText("")),
                            n.path("nativeSessionId").asText(""), n.path("promptText").asText(""),
                            CommandState.valueOf(n.path("state").asText("UNCERTAIN")),
                            n.path("nativeReceiptId").asText(null), n.path("nativeTurnId").asText(null),
                            n.path("baselineTurnCount").asInt(0), readStringList(n.path("baselineTurnIds")),
                            n.path("lastErrorCode").asText(null), n.path("lastErrorMessage").asText(null),
                            n.path("assistantSummary").asText(null), readStringList(n.path("toolCategories")),
                            n.path("createdAtMs").asLong(0L), n.path("updatedAtMs").asLong(0L),
                            n.hasNonNull("completedAtMs") ? n.get("completedAtMs").asLong() : null,
                            n.path("completionNotified").asBoolean(false), n.path("attemptCount").asInt(1));
                    records.put(rec.key(), rec);
                } catch (Exception ignored) {}
            }
        } catch (IOException e) {
            System.err.println("[daemon-desktop] failed to load commands from " + commandsFile + ": " + e.getMessage());
        }
    }

    private void loadNotifiedTurns() {
        if (!Files.exists(notifiedFile)) return;
        try {
            JsonNode keys = mapper.readTree(Files.readString(notifiedFile, StandardCharsets.UTF_8)).path("notifiedKeys");
            if (keys.isArray()) keys.forEach(k -> { if (k.isTextual() && !k.asText().isBlank()) notifiedTurnKeys.add(k.asText()); });
        } catch (IOException e) {
            System.err.println("[daemon-desktop] failed to load notified turns from " + notifiedFile + ": " + e.getMessage());
        }
    }

    private void persistCommands() {
        SessionBindingStore.writeAtomically(commandsFile, Map.of("version", 1, "commands", List.copyOf(records.values())), mapper);
    }

    private static List<String> readStringList(JsonNode node) {
        if (node == null || !node.isArray()) return List.of();
        List<String> out = new ArrayList<>();
        node.forEach(i -> { if (i.isTextual()) out.add(i.asText()); });
        return List.copyOf(out);
    }
}

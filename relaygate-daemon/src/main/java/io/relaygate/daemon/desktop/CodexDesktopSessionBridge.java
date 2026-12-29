package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;
import io.relaygate.protocol.ChannelName;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Native Codex desktop session bridge verified in {@code docs/DESKTOP_OBSERVATION.md}:
 * independent {@code codex app-server --stdio} with {@code experimentalApi=true} using
 * {@code thread/list}, {@code thread/read(includeTurns=true)}, {@code thread/queue/add},
 * and {@code thread/queue/list}.
 */
public final class CodexDesktopSessionBridge implements DesktopSessionBridge {

    private final CodexDesktopTransport transport;
    private final long pollIntervalMs;
    private final long interruptedGraceMs;
    private final long queueDrainGraceMs;
    private final long maxPollDurationMs;
    private final boolean fullTransparency;

    public CodexDesktopSessionBridge(CodexDesktopTransport transport) {
        this(transport, 1_500L, 15_000L, 10_000L, 180_000L, false);
    }

    public CodexDesktopSessionBridge(CodexDesktopTransport transport,
                                     long pollIntervalMs,
                                     long interruptedGraceMs,
                                     long queueDrainGraceMs,
                                     long maxPollDurationMs) {
        this(transport, pollIntervalMs, interruptedGraceMs, queueDrainGraceMs, maxPollDurationMs, false);
    }

    public CodexDesktopSessionBridge(CodexDesktopTransport transport,
                                     long pollIntervalMs,
                                     long interruptedGraceMs,
                                     long queueDrainGraceMs,
                                     long maxPollDurationMs,
                                     boolean fullTransparency) {
        this.transport = transport;
        this.pollIntervalMs = Math.max(20L, pollIntervalMs);
        this.interruptedGraceMs = Math.max(100L, interruptedGraceMs);
        this.queueDrainGraceMs = Math.max(100L, queueDrainGraceMs);
        this.maxPollDurationMs = Math.max(500L, maxPollDurationMs);
        this.fullTransparency = fullTransparency;
    }

    @Override
    public SessionSource source() {
        return SessionSource.CODEX_DESKTOP;
    }

    @Override
    public List<DiscoveredDesktopSession> discover(ProjectAuthorization auth, SessionBindingStore bindingStore) {
        Map<String, DiscoveredDesktopSession> found = new LinkedHashMap<>();
        // Query without an exact cwd filter because codex app-server matches cwd strictly by equality,
        // which misses threads located in subdirectories of an authorized parent root.
        // Enforce strict recursive project-root authorization client-side via auth.isAuthorized(cwd).
        JsonNode resp = transport.listThreads(null);
        JsonNode arr = extractThreadArray(resp);
        if (arr != null) {
            for (JsonNode t : arr) {
                String threadId = firstNonBlank(t.path("id").asText(null), t.path("threadId").asText(null));
                String cwd = firstNonBlank(t.path("cwd").asText(null), t.path("projectRoot").asText(null));
                if (threadId == null || cwd == null) {
                    continue;
                }
                if (!auth.isAuthorized(cwd)) {
                    continue;
                }
                String title = DesktopContentSanitizer.sanitizeText(firstNonBlank(
                        t.path("title").asText(null),
                        t.path("name").asText(null),
                        t.path("preview").asText(null),
                        threadId), 120);
                String status = t.path("status").asText("idle");
                long updatedAt = extractTs(t);
                Optional<SessionBinding> existing = bindingStore.findByNative(SessionSource.CODEX_DESKTOP, threadId);
                found.put(threadId, new DiscoveredDesktopSession(
                        SessionSource.CODEX_DESKTOP,
                        threadId,
                        ProjectAuthorization.canonicalize(Path.of(cwd)).toString(),
                        title,
                        status,
                        updatedAt,
                        SessionBinding.defaultCapabilities(SessionSource.CODEX_DESKTOP),
                        existing.isPresent(),
                        existing.map(SessionBinding::relaygateSessionId).orElse(null)
                ));
            }
        }
        List<DiscoveredDesktopSession> result = new ArrayList<>(found.values());
        result.sort((a, b) -> Long.compare(b.updatedAtMs(), a.updatedAtMs()));
        return result;
    }

    @Override
    public DesktopContentSanitizer.SanitizedHistory readHistory(SessionBinding binding) {
        JsonNode resp = transport.readThread(binding.nativeSessionId(), true);
        JsonNode threadNode = unwrapThread(resp);
        return DesktopContentSanitizer.sanitizeCodexThread(
                threadNode, binding.nativeSessionId(), binding.displayTitle(), fullTransparency);
    }

    @Override
    public List<String> snapshotTurnIds(SessionBinding binding) {
        try {
            return readHistory(binding).turns().stream()
                    .map(DesktopContentSanitizer.SanitizedTurn::turnId)
                    .toList();
        } catch (DesktopBridgeException e) {
            throw e;
        } catch (Exception e) {
            throw new DesktopBridgeException("snapshot_failed",
                    "failed to snapshot baseline turns before enqueue: " + e.getMessage(), e);
        }
    }

    @Override
    public void sendFollowUp(SessionBinding binding,
                             CommandRecord command,
                             String senderUserId,
                             CommandExecutionTracker tracker,
                             DesktopEventSink sink) {
        ChannelName ch = binding.sessionChannel();
        String receiptId;
        try {
            receiptId = transport.queueAdd(binding.nativeSessionId(), command.clientRequestId(), command.promptText());
        } catch (DesktopBridgeException e) {
            if ("rpc_timeout".equals(e.code()) || "transport_closed".equals(e.code())) {
                // Ambiguous: request may have been accepted before pipe broke; NEVER blind-retry.
                CommandRecord unc = tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(),
                        e.code(), e.getMessage());
                emitStatus(sink, ch, unc, false);
                return;
            }
            CommandRecord failed = tracker.markFailed(binding.relaygateSessionId(), command.clientRequestId(),
                    e.code(), e.getMessage());
            emitStatus(sink, ch, failed, false);
            return;
        } catch (Exception e) {
            CommandRecord unc = tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(),
                    "native_rpc_error", e.getMessage());
            emitStatus(sink, ch, unc, false);
            return;
        }

        CommandRecord queued = tracker.markQueued(binding.relaygateSessionId(), command.clientRequestId(), receiptId);
        emitStatus(sink, ch, queued, false);

        pollUntilResolved(binding, queued, tracker, sink);
    }

    private void pollUntilResolved(SessionBinding binding,
                                   CommandRecord command,
                                   CommandExecutionTracker tracker,
                                   DesktopEventSink sink) {
        ChannelName ch = binding.sessionChannel();
        long startedAt = System.currentTimeMillis();
        Long queueDrainedAt = null;
        Long interruptedFirstSeenAt = null;
        CommandState lastEmittedState = CommandState.QUEUED;
        String lastTurnId = null;

        while (System.currentTimeMillis() - startedAt < maxPollDurationMs) {
            if (Thread.currentThread().isInterrupted()) {
                CommandRecord unc = tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(),
                        "interrupted_poll", "daemon poll interrupted before completion");
                emitStatus(sink, ch, unc, false);
                return;
            }
            sleepQuietly(pollIntervalMs);
            try {
                boolean stillQueued = isStillQueued(binding.nativeSessionId(), command.nativeReceiptId(), command.clientRequestId());
                JsonNode threadNode = unwrapThread(transport.readThread(binding.nativeSessionId(), true));
                DesktopContentSanitizer.SanitizedHistory history = DesktopContentSanitizer.sanitizeCodexThread(
                        threadNode, binding.nativeSessionId(), binding.displayTitle());

                Optional<DesktopContentSanitizer.SanitizedTurn> matched = findMatchingTurn(history, command);
                if (matched.isPresent()) {
                    DesktopContentSanitizer.SanitizedTurn turn = matched.get();
                    String status = turn.status();
                    if ("completed".equals(status) || "done".equals(status)) {
                        CommandRecord done = tracker.markCompleted(
                                binding.relaygateSessionId(),
                                command.clientRequestId(),
                                turn.turnId(),
                                turn.combinedAssistantText(),
                                turn.toolCategories());
                        emitStatus(sink, ch, done, false);
                        emitTurnCompletedOnce(tracker, sink, ch, done, turn.turnId(), "completed", turn.combinedAssistantText());
                        return;
                    }
                    if ("failed".equals(status) || "error".equals(status)) {
                        CommandRecord failed = tracker.markFailed(
                                binding.relaygateSessionId(),
                                command.clientRequestId(),
                                "native_turn_failed",
                                turn.combinedAssistantText());
                        emitStatus(sink, ch, failed, false);
                        emitTurnCompletedOnce(tracker, sink, ch, failed, turn.turnId(), "failed", turn.combinedAssistantText());
                        return;
                    }
                    if ("interrupted".equals(status) || "notloaded".equals(status)) {
                        // Independent Codex server can emit transient interrupted/notLoaded while desktop turn is running!
                        if (lastEmittedState != CommandState.RUNNING || !turn.turnId().equals(lastTurnId)) {
                            CommandRecord running = tracker.markRunning(
                                    binding.relaygateSessionId(), command.clientRequestId(), turn.turnId(), turn.toolCategories());
                            emitStatus(sink, ch, running, false);
                            lastEmittedState = CommandState.RUNNING;
                            lastTurnId = turn.turnId();
                        }
                        if (interruptedFirstSeenAt == null) {
                            interruptedFirstSeenAt = System.currentTimeMillis();
                        } else if (System.currentTimeMillis() - interruptedFirstSeenAt >= interruptedGraceMs) {
                            CommandRecord unc = tracker.markUncertain(
                                    binding.relaygateSessionId(),
                                    command.clientRequestId(),
                                    "transient_interrupted_timeout",
                                    "independent server still reports " + status + " after grace window");
                            emitStatus(sink, ch, unc, false);
                            return;
                        }
                        continue;
                    }
                    // Turn is actively running (inprogress / running / etc.)
                    interruptedFirstSeenAt = null;
                    if (lastEmittedState != CommandState.RUNNING || !turn.turnId().equals(lastTurnId)) {
                        CommandRecord running = tracker.markRunning(
                                binding.relaygateSessionId(), command.clientRequestId(), turn.turnId(), turn.toolCategories());
                        emitStatus(sink, ch, running, false);
                        lastEmittedState = CommandState.RUNNING;
                        lastTurnId = turn.turnId();
                    }
                    continue;
                }

                // No matching turn visible yet
                if (!stillQueued) {
                    if (queueDrainedAt == null) {
                        queueDrainedAt = System.currentTimeMillis();
                    } else if (System.currentTimeMillis() - queueDrainedAt >= queueDrainGraceMs) {
                        CommandRecord unc = tracker.markUncertain(
                                binding.relaygateSessionId(),
                                command.clientRequestId(),
                                "queue_drained_turn_missing",
                                "queued item drained but matching native turn was not observed");
                        emitStatus(sink, ch, unc, false);
                        return;
                    }
                } else {
                    queueDrainedAt = null;
                }
            } catch (Exception e) {
                // Transient poll failure: mark UNCERTAIN only if we hit total poll deadline; keep checking.
            }
        }

        CommandRecord unc = tracker.markUncertain(
                binding.relaygateSessionId(),
                command.clientRequestId(),
                "poll_timeout",
                "timed out waiting for native turn completion; run reconcile_command to check status");
        emitStatus(sink, ch, unc, false);
    }

    @Override
    public ReconcileOutcome reconcile(SessionBinding binding, CommandRecord command) {
        try {
            boolean stillQueued = false;
            try {
                stillQueued = isStillQueued(binding.nativeSessionId(), command.nativeReceiptId(), command.clientRequestId());
            } catch (Exception ignored) {
            }
            JsonNode threadNode = unwrapThread(transport.readThread(binding.nativeSessionId(), true));
            DesktopContentSanitizer.SanitizedHistory history = DesktopContentSanitizer.sanitizeCodexThread(
                    threadNode, binding.nativeSessionId(), binding.displayTitle());
            Optional<DesktopContentSanitizer.SanitizedTurn> matched = findMatchingTurn(history, command);
            if (matched.isPresent()) {
                DesktopContentSanitizer.SanitizedTurn turn = matched.get();
                String status = turn.status();
                if ("completed".equals(status) || "done".equals(status)) {
                    return ReconcileOutcome.of(CommandState.COMPLETED, command.nativeReceiptId(),
                            turn.turnId(), turn.combinedAssistantText(), turn.toolCategories());
                }
                if ("failed".equals(status) || "error".equals(status)) {
                    return ReconcileOutcome.error(CommandState.FAILED, command.nativeReceiptId(),
                            "native_turn_failed", turn.combinedAssistantText());
                }
                return ReconcileOutcome.of(CommandState.RUNNING, command.nativeReceiptId(),
                        turn.turnId(), null, turn.toolCategories());
            }
            if (stillQueued) {
                return ReconcileOutcome.of(CommandState.QUEUED, command.nativeReceiptId(), null, null, List.of());
            }
            return ReconcileOutcome.error(CommandState.UNCERTAIN, command.nativeReceiptId(),
                    "turn_not_observed", "no matching queue item or native turn found for clientRequestId");
        } catch (Exception e) {
            return ReconcileOutcome.error(CommandState.UNCERTAIN, command.nativeReceiptId(),
                    "reconcile_error", e.getMessage());
        }
    }

    @Override
    public boolean cancelQueued(SessionBinding binding, CommandRecord command) {
        if (binding == null || command == null || command.nativeReceiptId() == null || command.nativeReceiptId().isBlank()) {
            return false;
        }
        try {
            if (!isStillQueued(binding.nativeSessionId(), command.nativeReceiptId(), command.clientRequestId())) {
                return false;
            }
            return transport.queueDelete(binding.nativeSessionId(), command.nativeReceiptId());
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Strictly matches a turn to the given {@link CommandRecord} so concurrent desktop user messages
     * never spoof a mobile command receipt.
     */
    static Optional<DesktopContentSanitizer.SanitizedTurn> findMatchingTurn(
            DesktopContentSanitizer.SanitizedHistory history, CommandRecord command) {
        String targetReqId = command.clientRequestId();
        // Priority 1: exact clientUserMessageId / clientRequestId match (unambiguous!)
        for (DesktopContentSanitizer.SanitizedTurn turn : history.turns()) {
            if (targetReqId.equals(turn.clientRequestId())) {
                return Optional.of(turn);
            }
        }
        // Priority 2: only consider turns strictly created AFTER baseline snapshot whose user text matches prompt
        Set<String> baseline = new LinkedHashSet<>(command.baselineTurnIds());
        String expectedPrompt = command.promptText() == null ? "" : command.promptText().trim();
        if (expectedPrompt.isEmpty()) {
            return Optional.empty();
        }
        for (DesktopContentSanitizer.SanitizedTurn turn : history.turns()) {
            if (baseline.contains(turn.turnId())) {
                continue;
            }
            // If the turn carries a DIFFERENT clientRequestId, definitely not ours!
            if (turn.clientRequestId() != null && !turn.clientRequestId().isBlank()
                    && !targetReqId.equals(turn.clientRequestId())) {
                continue;
            }
            String userText = turn.combinedUserText().trim();
            if (!userText.isEmpty() && (userText.equals(expectedPrompt) || userText.contains(targetReqId))) {
                return Optional.of(turn);
            }
        }
        return Optional.empty();
    }

    private boolean isStillQueued(String threadId, String receiptId, String clientRequestId) {
        List<JsonNode> queued = transport.queueList(threadId);
        for (JsonNode item : queued) {
            String itemId = firstNonBlank(item.path("id").asText(null), item.path("queuedSubmission").path("id").asText(null));
            String itemReqId = firstNonBlank(
                    item.path("clientUserMessageId").asText(null),
                    item.path("clientRequestId").asText(null),
                    item.path("queuedSubmission").path("clientUserMessageId").asText(null));
            if ((receiptId != null && receiptId.equals(itemId))
                    || (clientRequestId != null && clientRequestId.equals(itemReqId))) {
                return true;
            }
        }
        return false;
    }

    private static void emitStatus(DesktopEventSink sink, ChannelName ch, CommandRecord rec, boolean duplicate) {
        sink.emit(ch, "cmd-" + rec.clientRequestId() + "-" + rec.state().name().toLowerCase(Locale.ROOT) + "-" + rec.updatedAtMs(),
                rec.toStatusPayload(duplicate),
                Map.of("kind", "command_status", "source", rec.source().wireName(),
                        "clientRequestId", rec.clientRequestId(), "state", rec.state().name()));
    }

    private static void emitTurnCompletedOnce(CommandExecutionTracker tracker,
                                              DesktopEventSink sink,
                                              ChannelName ch,
                                              CommandRecord rec,
                                              String turnId,
                                              String status,
                                              String summary) {
        if (!tracker.claimCompletionNotification(rec.relaygateSessionId(), turnId, rec.clientRequestId())) {
            return;
        }
        String dedupKey = tracker.dedupKey(rec.relaygateSessionId(), turnId, rec.clientRequestId());
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "turn_completed");
        payload.put("sessionChannel", ch.value());
        payload.put("relaygateSessionId", rec.relaygateSessionId());
        payload.put("source", rec.source().wireName());
        payload.put("nativeSessionId", rec.nativeSessionId());
        payload.put("turnId", turnId == null ? rec.clientRequestId() : turnId);
        payload.put("clientRequestId", rec.clientRequestId());
        payload.put("status", status);
        if (summary != null && !summary.isBlank()) {
            payload.put("summary", DesktopContentSanitizer.sanitizeText(summary, 500));
        }
        payload.put("dedupKey", dedupKey);
        payload.put("completedAtMs", System.currentTimeMillis());
        sink.emit(ch, "tcd-" + UUID.nameUUIDFromBytes(dedupKey.getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                payload,
                Map.of("kind", "turn_completed", "source", rec.source().wireName(),
                        "clientRequestId", rec.clientRequestId(), "dedupKey", dedupKey));
    }

    private static JsonNode extractThreadArray(JsonNode resp) {
        if (resp == null) {
            return null;
        }
        if (resp.isArray()) {
            return resp;
        }
        for (String key : List.of("data", "threads", "items")) {
            if (resp.has(key) && resp.get(key).isArray()) {
                return resp.get(key);
            }
        }
        return null;
    }

    private static JsonNode unwrapThread(JsonNode resp) {
        if (resp == null) {
            return null;
        }
        return resp.has("thread") ? resp.get("thread") : resp;
    }

    private static long extractTs(JsonNode n) {
        for (String k : List.of("updatedAt", "createdAt", "timestamp")) {
            if (n.has(k) && n.get(k).isNumber()) {
                long v = n.get(k).asLong();
                return v < 10_000_000_000L ? v * 1_000L : v;
            }
        }
        return System.currentTimeMillis();
    }

    private static String firstNonBlank(String... values) {
        for (String v : values) {
            if (v != null && !v.isBlank()) {
                return v.trim();
            }
        }
        return null;
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        transport.close();
    }
}

package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;
import io.relaygate.protocol.ChannelName;

import java.nio.file.Path;
import java.util.*;

import static io.relaygate.daemon.desktop.DesktopBridgeSupport.*;

/** Native Codex desktop session bridge over {@code codex app-server --stdio} ({@code experimentalApi=true}). */
public final class CodexDesktopSessionBridge implements DesktopSessionBridge {

    private final CodexDesktopTransport transport;
    private final long pollIntervalMs, interruptedGraceMs, queueDrainGraceMs, maxPollDurationMs;
    private final boolean fullTransparency;

    public CodexDesktopSessionBridge(CodexDesktopTransport transport) {
        this(transport, 1_500L, 15_000L, 10_000L, 180_000L, false);
    }

    public CodexDesktopSessionBridge(CodexDesktopTransport transport, long pollIntervalMs,
                                     long interruptedGraceMs, long queueDrainGraceMs, long maxPollDurationMs) {
        this(transport, pollIntervalMs, interruptedGraceMs, queueDrainGraceMs, maxPollDurationMs, false);
    }

    public CodexDesktopSessionBridge(CodexDesktopTransport transport, long pollIntervalMs, long interruptedGraceMs,
                                     long queueDrainGraceMs, long maxPollDurationMs, boolean fullTransparency) {
        this.transport = transport;
        this.pollIntervalMs = Math.max(20L, pollIntervalMs);
        this.interruptedGraceMs = Math.max(100L, interruptedGraceMs);
        this.queueDrainGraceMs = Math.max(100L, queueDrainGraceMs);
        this.maxPollDurationMs = Math.max(500L, maxPollDurationMs);
        this.fullTransparency = fullTransparency;
    }

    @Override public SessionSource source() { return SessionSource.CODEX_DESKTOP; }

    @Override
    public List<DiscoveredDesktopSession> discover(ProjectAuthorization auth, SessionBindingStore bindingStore) {
        Map<String, DiscoveredDesktopSession> found = new LinkedHashMap<>();
        JsonNode resp = transport.listThreads(null);
        JsonNode arr = resp == null ? null : (resp.isArray() ? resp
                : (resp.has("data") ? resp.get("data") : (resp.has("threads") ? resp.get("threads") : resp.get("items"))));
        if (arr != null && arr.isArray()) {
            for (JsonNode t : arr) {
                String threadId = firstNonBlank(t.path("id").asText(null), t.path("threadId").asText(null));
                String cwd = firstNonBlank(t.path("cwd").asText(null), t.path("projectRoot").asText(null));
                if (threadId == null || cwd == null || !auth.isAuthorized(cwd)) continue;
                String title = DesktopContentSanitizer.sanitizeText(firstNonBlank(
                        t.path("title").asText(null), t.path("name").asText(null), t.path("preview").asText(null), threadId), 120);
                Optional<SessionBinding> existing = bindingStore.findByNative(SessionSource.CODEX_DESKTOP, threadId);
                found.put(threadId, new DiscoveredDesktopSession(SessionSource.CODEX_DESKTOP, threadId,
                        ProjectAuthorization.canonicalize(Path.of(cwd)).toString(), title, t.path("status").asText("idle"),
                        extractTs(t, System.currentTimeMillis(), "updatedAt", "createdAt", "timestamp"),
                        SessionBinding.defaultCapabilities(SessionSource.CODEX_DESKTOP), existing.isPresent(),
                        existing.map(SessionBinding::relaygateSessionId).orElse(null)));
            }
        }
        List<DiscoveredDesktopSession> result = new ArrayList<>(found.values());
        result.sort((a, b) -> Long.compare(b.updatedAtMs(), a.updatedAtMs()));
        return result;
    }

    @Override
    public DesktopContentSanitizer.SanitizedHistory readHistory(SessionBinding binding) {
        JsonNode resp = transport.readThread(binding.nativeSessionId(), true);
        return DesktopContentSanitizer.sanitizeCodexThread(resp != null && resp.has("thread") ? resp.get("thread") : resp,
                binding.nativeSessionId(), binding.displayTitle(), fullTransparency);
    }

    @Override
    public List<String> snapshotTurnIds(SessionBinding binding) {
        try { return readHistory(binding).turns().stream().map(DesktopContentSanitizer.SanitizedTurn::turnId).toList(); }
        catch (DesktopBridgeException e) { throw e; }
        catch (Exception e) { throw new DesktopBridgeException("snapshot_failed", "failed to snapshot baseline turns: " + e.getMessage(), e); }
    }

    @Override
    public void sendFollowUp(SessionBinding binding, CommandRecord command, String senderUserId,
                             CommandExecutionTracker tracker, DesktopEventSink sink) {
        ChannelName ch = binding.sessionChannel();
        String receiptId;
        try {
            receiptId = transport.queueAdd(binding.nativeSessionId(), command.clientRequestId(), command.promptText());
        } catch (DesktopBridgeException e) {
            boolean ambiguous = "rpc_timeout".equals(e.code()) || "transport_closed".equals(e.code());
            CommandRecord rec = ambiguous
                    ? tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(), e.code(), e.getMessage())
                    : tracker.markFailed(binding.relaygateSessionId(), command.clientRequestId(), e.code(), e.getMessage());
            emitStatus(sink, ch, rec, false);
            return;
        } catch (Exception e) {
            emitStatus(sink, ch, tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(), "native_rpc_error", e.getMessage()), false);
            return;
        }
        CommandRecord queued = tracker.markQueued(binding.relaygateSessionId(), command.clientRequestId(), receiptId);
        emitStatus(sink, ch, queued, false);
        pollUntilResolved(binding, queued, tracker, sink);
    }

    private void pollUntilResolved(SessionBinding binding, CommandRecord command,
                                   CommandExecutionTracker tracker, DesktopEventSink sink) {
        ChannelName ch = binding.sessionChannel();
        long startedAt = System.currentTimeMillis();
        Long queueDrainedAt = null, interruptedFirstSeenAt = null;
        CommandState lastState = CommandState.QUEUED;
        String lastTurnId = null;

        while (System.currentTimeMillis() - startedAt < maxPollDurationMs) {
            if (Thread.currentThread().isInterrupted()) {
                emitStatus(sink, ch, tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(),
                        "interrupted_poll", "daemon poll interrupted before completion"), false);
                return;
            }
            sleepQuietly(pollIntervalMs);
            try {
                boolean stillQueued = isStillQueued(binding.nativeSessionId(), command.nativeReceiptId(), command.clientRequestId());
                JsonNode resp = transport.readThread(binding.nativeSessionId(), true);
                DesktopContentSanitizer.SanitizedHistory history = DesktopContentSanitizer.sanitizeCodexThread(
                        resp != null && resp.has("thread") ? resp.get("thread") : resp,
                        binding.nativeSessionId(), binding.displayTitle());
                Optional<DesktopContentSanitizer.SanitizedTurn> matched = findMatchingTurn(history, command);
                if (matched.isPresent()) {
                    DesktopContentSanitizer.SanitizedTurn turn = matched.get();
                    String st = turn.status();
                    if ("completed".equals(st) || "done".equals(st)) {
                        CommandRecord done = tracker.markCompleted(binding.relaygateSessionId(), command.clientRequestId(),
                                turn.turnId(), turn.combinedAssistantText(), turn.toolCategories());
                        emitStatus(sink, ch, done, false);
                        emitTurnCompletedOnce(tracker, sink, ch, done, turn.turnId(), "completed", turn.combinedAssistantText());
                        return;
                    }
                    if ("failed".equals(st) || "error".equals(st)) {
                        CommandRecord failed = tracker.markFailed(binding.relaygateSessionId(), command.clientRequestId(),
                                "native_turn_failed", turn.combinedAssistantText());
                        emitStatus(sink, ch, failed, false);
                        emitTurnCompletedOnce(tracker, sink, ch, failed, turn.turnId(), "failed", turn.combinedAssistantText());
                        return;
                    }
                    boolean transientStop = "interrupted".equals(st) || "notloaded".equals(st);
                    if (lastState != CommandState.RUNNING || !turn.turnId().equals(lastTurnId)) {
                        emitStatus(sink, ch, tracker.markRunning(binding.relaygateSessionId(), command.clientRequestId(), turn.turnId(), turn.toolCategories()), false);
                        lastState = CommandState.RUNNING;
                        lastTurnId = turn.turnId();
                    }
                    if (transientStop) {
                        if (interruptedFirstSeenAt == null) interruptedFirstSeenAt = System.currentTimeMillis();
                        else if (System.currentTimeMillis() - interruptedFirstSeenAt >= interruptedGraceMs) {
                            emitStatus(sink, ch, tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(),
                                    "transient_interrupted_timeout", "independent server still reports " + st + " after grace window"), false);
                            return;
                        }
                    } else interruptedFirstSeenAt = null;
                    continue;
                }
                if (!stillQueued) {
                    if (queueDrainedAt == null) queueDrainedAt = System.currentTimeMillis();
                    else if (System.currentTimeMillis() - queueDrainedAt >= queueDrainGraceMs) {
                        emitStatus(sink, ch, tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(),
                                "queue_drained_turn_missing", "queued item drained but matching native turn was not observed"), false);
                        return;
                    }
                } else queueDrainedAt = null;
            } catch (Exception ignored) {}
        }
        emitStatus(sink, ch, tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(),
                "poll_timeout", "timed out waiting for native turn completion; run reconcile_command to check status"), false);
    }

    @Override
    public ReconcileOutcome reconcile(SessionBinding binding, CommandRecord command) {
        try {
            boolean stillQueued = false;
            try { stillQueued = isStillQueued(binding.nativeSessionId(), command.nativeReceiptId(), command.clientRequestId()); }
            catch (Exception ignored) {}
            JsonNode resp = transport.readThread(binding.nativeSessionId(), true);
            DesktopContentSanitizer.SanitizedHistory history = DesktopContentSanitizer.sanitizeCodexThread(
                    resp != null && resp.has("thread") ? resp.get("thread") : resp,
                    binding.nativeSessionId(), binding.displayTitle());
            Optional<DesktopContentSanitizer.SanitizedTurn> matched = findMatchingTurn(history, command);
            if (matched.isPresent()) {
                DesktopContentSanitizer.SanitizedTurn t = matched.get();
                if ("completed".equals(t.status()) || "done".equals(t.status()))
                    return ReconcileOutcome.of(CommandState.COMPLETED, command.nativeReceiptId(), t.turnId(), t.combinedAssistantText(), t.toolCategories());
                if ("failed".equals(t.status()) || "error".equals(t.status()))
                    return ReconcileOutcome.error(CommandState.FAILED, command.nativeReceiptId(), "native_turn_failed", t.combinedAssistantText());
                return ReconcileOutcome.of(CommandState.RUNNING, command.nativeReceiptId(), t.turnId(), null, t.toolCategories());
            }
            return stillQueued
                    ? ReconcileOutcome.of(CommandState.QUEUED, command.nativeReceiptId(), null, null, List.of())
                    : ReconcileOutcome.error(CommandState.UNCERTAIN, command.nativeReceiptId(), "turn_not_observed", "no matching queue item or native turn found");
        } catch (Exception e) {
            return ReconcileOutcome.error(CommandState.UNCERTAIN, command.nativeReceiptId(), "reconcile_error", e.getMessage());
        }
    }

    @Override
    public boolean cancelQueued(SessionBinding binding, CommandRecord command) {
        if (binding == null || command == null || command.nativeReceiptId() == null || command.nativeReceiptId().isBlank()) return false;
        try {
            return isStillQueued(binding.nativeSessionId(), command.nativeReceiptId(), command.clientRequestId())
                    && transport.queueDelete(binding.nativeSessionId(), command.nativeReceiptId());
        } catch (Exception e) { return false; }
    }

    static Optional<DesktopContentSanitizer.SanitizedTurn> findMatchingTurn(DesktopContentSanitizer.SanitizedHistory history, CommandRecord command) {
        String targetReqId = command.clientRequestId();
        for (DesktopContentSanitizer.SanitizedTurn turn : history.turns()) {
            if (targetReqId.equals(turn.clientRequestId())) return Optional.of(turn);
        }
        String expectedPrompt = command.promptText() == null ? "" : command.promptText().trim();
        if (expectedPrompt.isEmpty()) return Optional.empty();
        Set<String> baseline = new LinkedHashSet<>(command.baselineTurnIds());
        for (DesktopContentSanitizer.SanitizedTurn turn : history.turns()) {
            if (baseline.contains(turn.turnId())) continue;
            if (turn.clientRequestId() != null && !turn.clientRequestId().isBlank() && !targetReqId.equals(turn.clientRequestId())) continue;
            String userText = turn.combinedUserText().trim();
            if (!userText.isEmpty() && (userText.equals(expectedPrompt) || userText.contains(targetReqId))) return Optional.of(turn);
        }
        return Optional.empty();
    }

    private boolean isStillQueued(String threadId, String receiptId, String clientRequestId) {
        for (JsonNode item : transport.queueList(threadId)) {
            String itemId = firstNonBlank(item.path("id").asText(null), item.path("queuedSubmission").path("id").asText(null));
            String itemReqId = firstNonBlank(item.path("clientUserMessageId").asText(null), item.path("clientRequestId").asText(null),
                    item.path("queuedSubmission").path("clientUserMessageId").asText(null));
            if ((receiptId != null && receiptId.equals(itemId)) || (clientRequestId != null && clientRequestId.equals(itemReqId))) return true;
        }
        return false;
    }

    @Override public void close() { transport.close(); }
}

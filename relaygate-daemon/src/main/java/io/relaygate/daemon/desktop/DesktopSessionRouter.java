package io.relaygate.daemon.desktop;

import io.relaygate.protocol.ChannelName;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Coordinates authorized desktop session discovery, persistent 1:1 binding, privacy-sanitized
 * history reads, idempotent follow-up delivery, and restart/explicit reconciliation.
 *
 * <p>Guarantees that desktop follow-ups NEVER fall back to shell execution when a binding is
 * missing, unauthorized, or its native transport/sidecar is unavailable.</p>
 */
public final class DesktopSessionRouter implements AutoCloseable {

    private final String deviceId;
    private final SessionBindingStore bindingStore;
    private final CommandExecutionTracker commandTracker;
    private final Map<SessionSource, DesktopSessionBridge> bridges;
    private final ExecutorService executor;

    public DesktopSessionRouter(String deviceId,
                                SessionBindingStore bindingStore,
                                CommandExecutionTracker commandTracker,
                                Map<SessionSource, DesktopSessionBridge> bridges) {
        this(deviceId, bindingStore, commandTracker, bridges,
                Executors.newCachedThreadPool(r -> {
                    Thread t = new Thread(r, "daemon-desktop-bridge");
                    t.setDaemon(true);
                    return t;
                }));
    }

    public DesktopSessionRouter(String deviceId,
                                SessionBindingStore bindingStore,
                                CommandExecutionTracker commandTracker,
                                Map<SessionSource, DesktopSessionBridge> bridges,
                                ExecutorService executor) {
        this.deviceId = deviceId;
        this.bindingStore = bindingStore;
        this.commandTracker = commandTracker;
        this.bridges = Map.copyOf(bridges);
        this.executor = executor;
    }

    public SessionBindingStore bindingStore() {
        return bindingStore;
    }

    public CommandExecutionTracker commandTracker() {
        return commandTracker;
    }

    public boolean isBoundSession(String sessionChannelOrId) {
        return bindingStore.findByRelaygateSessionId(sessionChannelOrId).isPresent();
    }

    public void discover(ChannelName replyChannel, String sourceFilter, DesktopSessionBridge.DesktopEventSink sink) {
        List<Map<String, Object>> sessions = new ArrayList<>();
        List<Map<String, Object>> errors = new ArrayList<>();

        List<SessionSource> targets = new ArrayList<>();
        if (sourceFilter != null && !sourceFilter.isBlank()) {
            try {
                targets.add(SessionSource.fromWire(sourceFilter));
            } catch (DesktopBridgeException e) {
                emitError(sink, replyChannel, e.code(), e.getMessage(), null);
                return;
            }
        } else {
            targets.addAll(bridges.keySet());
        }

        for (SessionSource source : targets) {
            DesktopSessionBridge bridge = bridges.get(source);
            if (bridge == null) {
                continue;
            }
            try {
                List<DiscoveredDesktopSession> found = bridge.discover(bindingStore.projectAuthorization(), bindingStore);
                for (DiscoveredDesktopSession s : found) {
                    sessions.add(s.toWireMap());
                }
            } catch (DesktopBridgeException e) {
                errors.add(Map.of("source", source.wireName(), "code", e.code(), "message", e.getMessage()));
            } catch (Exception e) {
                errors.add(Map.of("source", source.wireName(), "code", "discover_error", "message", String.valueOf(e.getMessage())));
            }
        }

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "desktop_sessions");
        payload.put("deviceId", deviceId);
        payload.put("sessions", sessions);
        if (!errors.isEmpty()) {
            payload.put("errors", errors);
        }
        sink.emit(replyChannel, "ds-" + UUID.randomUUID(), payload,
                Map.of("kind", "desktop_sessions", "count", sessions.size()));
    }

    public Optional<SessionBinding> bind(ChannelName replyChannel,
                                         String rawSource,
                                         String nativeSessionId,
                                         String projectRoot,
                                         String displayTitle,
                                         DesktopSessionBridge.DesktopEventSink sink) {
        try {
            SessionSource source = SessionSource.fromWire(rawSource);
            Set<String> caps = Set.copyOf(SessionBinding.defaultCapabilities(source));
            SessionBinding binding = bindingStore.bind(source, nativeSessionId, projectRoot, displayTitle, caps);
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("type", "binding_created");
            payload.put("deviceId", deviceId);
            payload.put("binding", binding.toWireMap());
            sink.emit(replyChannel, "bind-" + binding.relaygateSessionId(), payload,
                    Map.of("kind", "binding_created", "source", source.wireName(),
                            "relaygateSessionId", binding.relaygateSessionId()));
            return Optional.of(binding);
        } catch (DesktopBridgeException e) {
            emitError(sink, replyChannel, e.code(), e.getMessage(), null);
            return Optional.empty();
        } catch (Exception e) {
            emitError(sink, replyChannel, "invalid_request", String.valueOf(e.getMessage()), null);
            return Optional.empty();
        }
    }

    public void listBindings(ChannelName replyChannel, DesktopSessionBridge.DesktopEventSink sink) {
        List<Map<String, Object>> bindings = bindingStore.listAll().stream()
                .map(SessionBinding::toWireMap)
                .toList();
        sink.emit(replyChannel, "blist-" + UUID.randomUUID(),
                Map.of("type", "binding_list", "deviceId", deviceId, "bindings", bindings),
                Map.of("kind", "binding_list", "count", bindings.size()));
    }

    public void readHistory(ChannelName sessionChannel, DesktopSessionBridge.DesktopEventSink sink) {
        try {
            SessionBinding binding = bindingStore.requireBinding(sessionChannel.value());
            DesktopSessionBridge bridge = requireBridge(binding.source());
            DesktopContentSanitizer.SanitizedHistory history = bridge.readHistory(binding);
            sink.emit(sessionChannel, "hist-" + UUID.randomUUID(),
                    history.toWireMap(sessionChannel.value()),
                    Map.of("kind", "desktop_history", "source", binding.source().wireName(),
                            "relaygateSessionId", binding.relaygateSessionId()));
        } catch (DesktopBridgeException e) {
            emitError(sink, sessionChannel, e.code(), e.getMessage(), null);
        } catch (Exception e) {
            emitError(sink, sessionChannel, "native_rpc_error", String.valueOf(e.getMessage()), null);
        }
    }

    public void submitFollowUp(ChannelName sessionChannel,
                               String clientRequestId,
                               String content,
                               String senderUserId,
                               DesktopSessionBridge.DesktopEventSink sink) {
        SessionBinding binding;
        try {
            binding = bindingStore.requireBinding(sessionChannel.value());
        } catch (DesktopBridgeException e) {
            emitError(sink, sessionChannel, e.code(), e.getMessage(), clientRequestId);
            return;
        }
        if (clientRequestId == null || clientRequestId.isBlank()) {
            emitError(sink, sessionChannel, "missing_client_request_id",
                    "clientRequestId is required for desktop follow-ups", null);
            return;
        }
        DesktopSessionBridge bridge;
        try {
            bridge = requireBridge(binding.source());
        } catch (DesktopBridgeException e) {
            emitError(sink, sessionChannel, e.code(), e.getMessage(), clientRequestId);
            return;
        }

        // Fast-path idempotency check before touching native transport
        Optional<CommandRecord> existingOpt = commandTracker.find(binding.relaygateSessionId(), clientRequestId);
        if (existingOpt.isPresent()) {
            handleDuplicateSubmission(binding, bridge, existingOpt.get(), sink);
            return;
        }

        // Snapshot baseline turn IDs prior to enqueueing so historical/concurrent turns cannot spoof receipts.
        // Fail fast before creating a record or calling the native bridge if snapshot fails.
        List<String> baselineTurnIds;
        try {
            baselineTurnIds = bridge.snapshotTurnIds(binding);
        } catch (DesktopBridgeException e) {
            emitError(sink, binding.sessionChannel(), e.code(), e.getMessage(), clientRequestId);
            return;
        } catch (Exception e) {
            emitError(sink, binding.sessionChannel(), "snapshot_failed",
                    "failed to snapshot baseline turns before enqueue: " + e.getMessage(), clientRequestId);
            return;
        }
        CommandExecutionTracker.BeginResult begin = commandTracker.beginOrGet(
                binding, clientRequestId, content, baselineTurnIds.size(), baselineTurnIds);
        if (begin.duplicate()) {
            handleDuplicateSubmission(binding, bridge, begin.record(), sink);
            return;
        }

        CommandRecord received = begin.record();
        bindingStore.touchActivity(binding.relaygateSessionId(), received.createdAtMs());
        emitCommandStatus(sink, binding.sessionChannel(), received, false);

        executor.execute(() -> bridge.sendFollowUp(binding, received, senderUserId, commandTracker, sink));
    }

    public void reconcile(ChannelName sessionChannel,
                          String clientRequestIdOrNull,
                          DesktopSessionBridge.DesktopEventSink sink) {
        SessionBinding binding;
        try {
            binding = bindingStore.requireBinding(sessionChannel.value());
        } catch (DesktopBridgeException e) {
            emitError(sink, sessionChannel, e.code(), e.getMessage(), clientRequestIdOrNull);
            return;
        }
        DesktopSessionBridge bridge;
        try {
            bridge = requireBridge(binding.source());
        } catch (DesktopBridgeException e) {
            emitError(sink, sessionChannel, e.code(), e.getMessage(), clientRequestIdOrNull);
            return;
        }

        List<CommandRecord> targets = new ArrayList<>();
        if (clientRequestIdOrNull != null && !clientRequestIdOrNull.isBlank()) {
            Optional<CommandRecord> found = commandTracker.find(binding.relaygateSessionId(), clientRequestIdOrNull);
            if (found.isEmpty()) {
                emitError(sink, sessionChannel, "invalid_request",
                        "no tracked command found for clientRequestId=" + clientRequestIdOrNull, clientRequestIdOrNull);
                return;
            }
            targets.add(found.get());
        } else {
            targets.addAll(commandTracker.listPendingForSession(binding.relaygateSessionId()));
        }

        for (CommandRecord cmd : targets) {
            if (cmd.state().isTerminal()) {
                emitCommandStatus(sink, binding.sessionChannel(), cmd, false);
                continue;
            }
            applyReconcileOutcome(binding, bridge, cmd, sink, true);
        }
    }

    public void reconcileAllPendingOnStartup(DesktopSessionBridge.DesktopEventSink sink) {
        List<CommandRecord> pending = commandTracker.listAllPending();
        if (pending.isEmpty()) {
            return;
        }
        executor.execute(() -> {
            for (CommandRecord cmd : pending) {
                Optional<SessionBinding> bindingOpt = bindingStore.findByRelaygateSessionId(cmd.relaygateSessionId());
                if (bindingOpt.isEmpty()) {
                    continue;
                }
                SessionBinding binding = bindingOpt.get();
                if (!bindingStore.projectAuthorization().isAuthorized(binding.projectRoot())) {
                    continue;
                }
                DesktopSessionBridge bridge = bridges.get(binding.source());
                if (bridge == null) {
                    continue;
                }
                applyReconcileOutcome(binding, bridge, cmd, sink, true);
            }
        });
    }

    private void handleDuplicateSubmission(SessionBinding binding,
                                           DesktopSessionBridge bridge,
                                           CommandRecord existing,
                                           DesktopSessionBridge.DesktopEventSink sink) {
        // NEVER re-enqueue or re-execute on duplicate clientRequestId!
        emitCommandStatus(sink, binding.sessionChannel(), existing, true);
        if (existing.state().needsReconciliation()) {
            executor.execute(() -> applyReconcileOutcome(binding, bridge, existing, sink, false));
        }
    }

    private void applyReconcileOutcome(SessionBinding binding,
                                       DesktopSessionBridge bridge,
                                       CommandRecord cmd,
                                       DesktopSessionBridge.DesktopEventSink sink,
                                       boolean emitEvenIfUnchanged) {
        ReconcileOutcome outcome = bridge.reconcile(binding, cmd);
        CommandRecord updated = switch (outcome.state()) {
            case COMPLETED -> commandTracker.markCompleted(
                    binding.relaygateSessionId(), cmd.clientRequestId(),
                    outcome.nativeTurnId(), outcome.assistantText(), outcome.toolCategories());
            case FAILED -> commandTracker.markFailed(
                    binding.relaygateSessionId(), cmd.clientRequestId(),
                    outcome.errorCode() != null ? outcome.errorCode() : "native_turn_failed",
                    outcome.errorMessage());
            case RUNNING -> commandTracker.markRunning(
                    binding.relaygateSessionId(), cmd.clientRequestId(),
                    outcome.nativeTurnId(), outcome.toolCategories());
            case QUEUED -> commandTracker.markQueued(
                    binding.relaygateSessionId(), cmd.clientRequestId(), outcome.nativeReceiptId());
            case UNCERTAIN -> commandTracker.markUncertain(
                    binding.relaygateSessionId(), cmd.clientRequestId(),
                    outcome.errorCode() != null ? outcome.errorCode() : "turn_not_observed",
                    outcome.errorMessage());
            case RECEIVED -> cmd;
        };
        if (emitEvenIfUnchanged || updated.state() != cmd.state()) {
            emitCommandStatus(sink, binding.sessionChannel(), updated, false);
        }
        if (updated.state() == CommandState.COMPLETED || updated.state() == CommandState.FAILED) {
            emitTurnCompletedOnce(sink, binding.sessionChannel(), updated);
        }
    }

    private void emitTurnCompletedOnce(DesktopSessionBridge.DesktopEventSink sink, ChannelName ch, CommandRecord rec) {
        if (!commandTracker.claimCompletionNotification(rec.relaygateSessionId(), rec.nativeTurnId(), rec.clientRequestId())) {
            return;
        }
        String dedupKey = commandTracker.dedupKey(rec.relaygateSessionId(), rec.nativeTurnId(), rec.clientRequestId());
        String status = rec.state() == CommandState.COMPLETED ? "completed" : "failed";
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "turn_completed");
        payload.put("sessionChannel", ch.value());
        payload.put("relaygateSessionId", rec.relaygateSessionId());
        payload.put("source", rec.source().wireName());
        payload.put("nativeSessionId", rec.nativeSessionId());
        payload.put("turnId", rec.nativeTurnId() == null ? rec.clientRequestId() : rec.nativeTurnId());
        payload.put("clientRequestId", rec.clientRequestId());
        payload.put("status", status);
        String summary = rec.state() == CommandState.COMPLETED ? rec.assistantSummary() : rec.lastErrorMessage();
        if (summary != null && !summary.isBlank()) {
            payload.put("summary", DesktopContentSanitizer.sanitizeText(summary, 500));
        }
        payload.put("dedupKey", dedupKey);
        payload.put("completedAtMs", System.currentTimeMillis());
        sink.emit(ch, "tcd-" + UUID.nameUUIDFromBytes(dedupKey.getBytes(StandardCharsets.UTF_8)),
                payload,
                Map.of("kind", "turn_completed", "source", rec.source().wireName(),
                        "clientRequestId", rec.clientRequestId(), "dedupKey", dedupKey));
    }

    private DesktopSessionBridge requireBridge(SessionSource source) {
        DesktopSessionBridge bridge = bridges.get(source);
        if (bridge == null) {
            throw new DesktopBridgeException("unsupported_source", "no desktop bridge configured for source: " + source.wireName());
        }
        return bridge;
    }

    private static void emitCommandStatus(DesktopSessionBridge.DesktopEventSink sink,
                                          ChannelName ch,
                                          CommandRecord rec,
                                          boolean duplicate) {
        sink.emit(ch, "cmd-" + rec.clientRequestId() + "-" + rec.state().name().toLowerCase(Locale.ROOT)
                        + (duplicate ? "-dup-" : "-") + System.nanoTime(),
                rec.toStatusPayload(duplicate),
                Map.of("kind", "command_status", "source", rec.source().wireName(),
                        "clientRequestId", rec.clientRequestId(), "state", rec.state().name(),
                        "duplicate", duplicate));
    }

    private static void emitError(DesktopSessionBridge.DesktopEventSink sink,
                                  ChannelName ch,
                                  String code,
                                  String message,
                                  String clientRequestId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "desktop_error");
        payload.put("sessionChannel", ch.value());
        payload.put("code", code);
        payload.put("message", DesktopContentSanitizer.sanitizeText(message, 500));
        if (clientRequestId != null && !clientRequestId.isBlank()) {
            payload.put("clientRequestId", clientRequestId);
        }
        payload.put("preserveDraft", true);
        sink.emit(ch, "derr-" + UUID.randomUUID(), payload,
                Map.of("kind", "desktop_error", "code", code));
    }

    @Override
    public void close() {
        executor.shutdownNow();
        bridges.values().forEach(DesktopSessionBridge::close);
    }
}

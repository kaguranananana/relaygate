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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Coordinates authorized desktop session discovery, persistent 1:1 binding, privacy-sanitized
 * history reads, live desktop watching, idempotent follow-up delivery, queued cancellation,
 * and restart/explicit reconciliation.
 *
 * <p>Guarantees that desktop follow-ups NEVER fall back to shell execution when a binding is
 * missing, unauthorized, or its native transport/sidecar is unavailable.</p>
 */
public final class DesktopSessionRouter implements AutoCloseable {

    static final int DEFAULT_HISTORY_PAGE_SIZE = 20;
    private static final long DEFAULT_WATCH_INTERVAL_MILLIS = 2_500L;
    private static final long WATCH_IDLE_TTL_MILLIS = 15 * 60_000L;

    private final String deviceId;
    private final SessionBindingStore bindingStore;
    private final CommandExecutionTracker commandTracker;
    private final Map<SessionSource, DesktopSessionBridge> bridges;
    private final ExecutorService executor;
    private final long watchIntervalMillis;
    private final ScheduledExecutorService watchScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "daemon-desktop-watch");
        t.setDaemon(true);
        return t;
    });
    private final ConcurrentHashMap<String, WatchEntry> activeWatches = new ConcurrentHashMap<>();

    private static final class WatchEntry {
        final ChannelName channel;
        final SessionBinding binding;
        final DesktopSessionBridge.DesktopEventSink sink;
        final ConcurrentHashMap<String, Long> watchers = new ConcurrentHashMap<>();
        volatile String lastFingerprint;
        volatile String lastTurnId;
        volatile String lastTurnStatus;
        volatile ScheduledFuture<?> future;

        WatchEntry(ChannelName channel, SessionBinding binding, DesktopSessionBridge.DesktopEventSink sink) {
            this.channel = channel;
            this.binding = binding;
            this.sink = sink;
        }
    }

    public DesktopSessionRouter(String deviceId,
                                SessionBindingStore bindingStore,
                                CommandExecutionTracker commandTracker,
                                Map<SessionSource, DesktopSessionBridge> bridges) {
        this(deviceId, bindingStore, commandTracker, bridges,
                Executors.newCachedThreadPool(r -> {
                    Thread t = new Thread(r, "daemon-desktop-bridge");
                    t.setDaemon(true);
                    return t;
                }), DEFAULT_WATCH_INTERVAL_MILLIS);
    }

    public DesktopSessionRouter(String deviceId,
                                SessionBindingStore bindingStore,
                                CommandExecutionTracker commandTracker,
                                Map<SessionSource, DesktopSessionBridge> bridges,
                                ExecutorService executor) {
        this(deviceId, bindingStore, commandTracker, bridges, executor, DEFAULT_WATCH_INTERVAL_MILLIS);
    }

    DesktopSessionRouter(String deviceId,
                         SessionBindingStore bindingStore,
                         CommandExecutionTracker commandTracker,
                         Map<SessionSource, DesktopSessionBridge> bridges,
                         ExecutorService executor,
                         long watchIntervalMillis) {
        this.deviceId = deviceId;
        this.bindingStore = bindingStore;
        this.commandTracker = commandTracker;
        this.bridges = Map.copyOf(bridges);
        this.executor = executor;
        this.watchIntervalMillis = Math.max(20L, watchIntervalMillis);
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
        readHistory(sessionChannel, null, null, sink);
    }

    public void readHistory(ChannelName sessionChannel,
                            Integer limit,
                            Integer beforeIndex,
                            DesktopSessionBridge.DesktopEventSink sink) {
        try {
            SessionBinding binding = bindingStore.requireBinding(sessionChannel.value());
            DesktopSessionBridge bridge = requireBridge(binding.source());
            DesktopContentSanitizer.SanitizedHistory history = bridge.readHistory(binding);
            int pageSize = (limit == null || limit <= 0) ? DEFAULT_HISTORY_PAGE_SIZE : Math.min(limit, 50);
            Map<String, Object> wire = history.toWireMapPage(sessionChannel.value(), pageSize, beforeIndex, false);
            // Refresh watch fingerprint if this session is actively watched
            WatchEntry watch = activeWatches.get(sessionChannel.value());
            if (watch != null && beforeIndex == null) {
                long extended = System.currentTimeMillis() + WATCH_IDLE_TTL_MILLIS;
                watch.watchers.replaceAll((id, oldExp) -> Math.max(oldExp, extended));
                watch.lastFingerprint = computeHistoryFingerprint(history);
                if (!history.turns().isEmpty()) {
                    DesktopContentSanitizer.SanitizedTurn last = history.turns().get(history.turns().size() - 1);
                    watch.lastTurnId = last.turnId();
                    watch.lastTurnStatus = last.status();
                }
            }
            sink.emit(sessionChannel, "hist-" + UUID.randomUUID(),
                    wire,
                    Map.of("kind", "desktop_history", "source", binding.source().wireName(),
                            "relaygateSessionId", binding.relaygateSessionId()));
        } catch (DesktopBridgeException e) {
            emitError(sink, sessionChannel, e.code(), e.getMessage(), null);
        } catch (Exception e) {
            emitError(sink, sessionChannel, "native_rpc_error", String.valueOf(e.getMessage()), null);
        }
    }

    public void watchSession(ChannelName sessionChannel, DesktopSessionBridge.DesktopEventSink sink) {
        watchSession(sessionChannel, "default", sink);
    }

    public void watchSession(ChannelName sessionChannel, String watcherId, DesktopSessionBridge.DesktopEventSink sink) {
        Optional<SessionBinding> bindingOpt = bindingStore.findByRelaygateSessionId(sessionChannel.value());
        if (bindingOpt.isEmpty()) {
            return;
        }
        SessionBinding binding = bindingOpt.get();
        if (!bindingStore.projectAuthorization().isAuthorized(binding.projectRoot())) {
            return;
        }
        DesktopSessionBridge bridge = bridges.get(binding.source());
        if (bridge == null) {
            return;
        }
        String normalizedWatcher = (watcherId == null || watcherId.isBlank()) ? "default" : watcherId.trim();
        long expiresAt = System.currentTimeMillis() + WATCH_IDLE_TTL_MILLIS;
        activeWatches.compute(sessionChannel.value(), (key, existing) -> {
            if (existing != null) {
                existing.watchers.put(normalizedWatcher, expiresAt);
                return existing;
            }
            WatchEntry entry = new WatchEntry(sessionChannel, binding, sink);
            entry.watchers.put(normalizedWatcher, expiresAt);
            entry.future = watchScheduler.scheduleWithFixedDelay(
                    () -> pollWatchedSession(entry, bridge),
                    watchIntervalMillis,
                    watchIntervalMillis,
                    TimeUnit.MILLISECONDS);
            return entry;
        });
    }

    public void unwatchSession(ChannelName sessionChannel) {
        unwatchSession(sessionChannel, "default");
    }

    public void unwatchSession(ChannelName sessionChannel, String watcherId) {
        if (sessionChannel == null) {
            return;
        }
        String normalizedWatcher = (watcherId == null || watcherId.isBlank()) ? "default" : watcherId.trim();
        activeWatches.computeIfPresent(sessionChannel.value(), (key, existing) -> {
            existing.watchers.remove(normalizedWatcher);
            if (existing.watchers.isEmpty()) {
                if (existing.future != null) {
                    existing.future.cancel(false);
                }
                return null;
            }
            return existing;
        });
    }

    int activeWatcherCount(ChannelName sessionChannel) {
        WatchEntry entry = activeWatches.get(sessionChannel.value());
        return entry == null ? 0 : entry.watchers.size();
    }

    private void pollWatchedSession(WatchEntry entry, DesktopSessionBridge bridge) {
        long now = System.currentTimeMillis();
        boolean alive = activeWatches.computeIfPresent(entry.channel.value(), (key, cur) -> {
            if (cur != entry) {
                return cur;
            }
            cur.watchers.entrySet().removeIf(e -> e.getValue() < now);
            if (cur.watchers.isEmpty()) {
                if (cur.future != null) {
                    cur.future.cancel(false);
                }
                return null;
            }
            return cur;
        }) == entry;
        if (!alive) {
            return;
        }
        try {
            DesktopContentSanitizer.SanitizedHistory history = bridge.readHistory(entry.binding);
            String fp = computeHistoryFingerprint(history);
            String prevFp = entry.lastFingerprint;
            String prevStatus = entry.lastTurnStatus;
            String prevTurnId = entry.lastTurnId;

            DesktopContentSanitizer.SanitizedTurn lastTurn = history.turns().isEmpty()
                    ? null : history.turns().get(history.turns().size() - 1);
            entry.lastFingerprint = fp;
            if (lastTurn != null) {
                entry.lastTurnId = lastTurn.turnId();
                entry.lastTurnStatus = lastTurn.status();
            }

            if (prevFp == null || prevFp.equals(fp)) {
                return;
            }
            Map<String, Object> wire = history.toWireMapPage(
                    entry.channel.value(), DEFAULT_HISTORY_PAGE_SIZE, null, true);
            entry.sink.emit(entry.channel, "hist-live-" + UUID.randomUUID(),
                    wire,
                    Map.of("kind", "desktop_history", "source", entry.binding.source().wireName(),
                            "relaygateSessionId", entry.binding.relaygateSessionId(), "liveUpdate", true));

            if (lastTurn != null && isTerminalStatus(lastTurn.status())
                    && (prevStatus == null || !isTerminalStatus(prevStatus) || !lastTurn.turnId().equals(prevTurnId))) {
                emitDesktopTurnCompletedOnce(entry.sink, entry.channel, entry.binding, lastTurn);
            }
        } catch (Exception ignored) {
            // Transient watch error; retry next tick without tearing down watch.
        }
    }

    private void emitDesktopTurnCompletedOnce(DesktopSessionBridge.DesktopEventSink sink,
                                              ChannelName ch,
                                              SessionBinding binding,
                                              DesktopContentSanitizer.SanitizedTurn turn) {
        String turnKey = turn.turnId();
        if (!commandTracker.claimCompletionNotification(binding.relaygateSessionId(), turnKey, turnKey)) {
            return;
        }
        String dedupKey = commandTracker.dedupKey(binding.relaygateSessionId(), turnKey, turnKey);
        String status = ("failed".equals(turn.status()) || "error".equals(turn.status())) ? "failed" : "completed";
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "turn_completed");
        payload.put("sessionChannel", ch.value());
        payload.put("relaygateSessionId", binding.relaygateSessionId());
        payload.put("source", binding.source().wireName());
        payload.put("nativeSessionId", binding.nativeSessionId());
        payload.put("turnId", turnKey);
        payload.put("status", status);
        String summary = turn.combinedAssistantText();
        if (summary != null && !summary.isBlank()) {
            payload.put("summary", DesktopContentSanitizer.sanitizeText(summary, 500));
        }
        payload.put("dedupKey", dedupKey);
        payload.put("completedAtMs", System.currentTimeMillis());
        sink.emit(ch, "tcd-" + UUID.nameUUIDFromBytes(dedupKey.getBytes(StandardCharsets.UTF_8)),
                payload,
                Map.of("kind", "turn_completed", "source", binding.source().wireName(), "dedupKey", dedupKey));
    }

    private static boolean isTerminalStatus(String status) {
        if (status == null) {
            return false;
        }
        String s = status.toLowerCase(Locale.ROOT);
        return "completed".equals(s) || "done".equals(s) || "failed".equals(s) || "error".equals(s);
    }

    private static String computeHistoryFingerprint(DesktopContentSanitizer.SanitizedHistory history) {
        int count = history.turns().size();
        if (count == 0) {
            return "0";
        }
        DesktopContentSanitizer.SanitizedTurn last = history.turns().get(count - 1);
        int msgChars = 0;
        for (DesktopContentSanitizer.SanitizedMessage m : last.messages()) {
            if (m.text() != null) {
                msgChars += m.text().length();
            }
        }
        int stepChars = 0;
        if (last.steps() != null) {
            for (DesktopContentSanitizer.SanitizedStep st : last.steps()) {
                if (st.detail() != null) stepChars += st.detail().length();
                if (st.output() != null) stepChars += st.output().length();
            }
        }
        return count + "|" + last.turnId() + "|" + last.status() + "|"
                + last.messages().size() + "|" + msgChars + "|"
                + last.toolCategories().size() + "|"
                + (last.steps() == null ? 0 : last.steps().size()) + "|" + stepChars;
    }

    public boolean cancelPendingQueued(ChannelName sessionChannel, DesktopSessionBridge.DesktopEventSink sink) {
        Optional<SessionBinding> bindingOpt = bindingStore.findByRelaygateSessionId(sessionChannel.value());
        if (bindingOpt.isEmpty()) {
            return false;
        }
        SessionBinding binding = bindingOpt.get();
        DesktopSessionBridge bridge = bridges.get(binding.source());
        if (bridge == null) {
            return false;
        }
        List<CommandRecord> pending = commandTracker.listPendingForSession(binding.relaygateSessionId());
        for (int i = pending.size() - 1; i >= 0; i--) {
            CommandRecord cmd = pending.get(i);
            if (cmd.state() == CommandState.QUEUED && bridge.cancelQueued(binding, cmd)) {
                CommandRecord cancelled = commandTracker.markFailed(
                        binding.relaygateSessionId(),
                        cmd.clientRequestId(),
                        "cancelled_by_user",
                        "已撤回尚未执行的排队指令");
                emitCommandStatus(sink, binding.sessionChannel(), cancelled, false);
                return true;
            }
        }
        return false;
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
        for (WatchEntry entry : activeWatches.values()) {
            if (entry.future != null) {
                entry.future.cancel(false);
            }
        }
        activeWatches.clear();
        watchScheduler.shutdownNow();
        executor.shutdownNow();
        bridges.values().forEach(DesktopSessionBridge::close);
    }
}

package io.relaygate.daemon.desktop;

import io.relaygate.protocol.ChannelName;

import java.util.*;
import java.util.concurrent.*;

import static io.relaygate.daemon.desktop.DesktopBridgeSupport.*;

/** Coordinates desktop session discovery, 1:1 binding, sanitized history, live watch, follow-ups, and reconciliation. */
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
        Thread t = new Thread(r, "daemon-desktop-watch"); t.setDaemon(true); return t;
    });
    private final ConcurrentHashMap<String, WatchEntry> activeWatches = new ConcurrentHashMap<>();

    private record BoundBridge(SessionBinding binding, DesktopSessionBridge bridge) {}
    private static final class WatchEntry {
        final ChannelName channel;
        final SessionBinding binding;
        final DesktopSessionBridge.DesktopEventSink sink;
        final ConcurrentHashMap<String, Long> watchers = new ConcurrentHashMap<>();
        volatile String lastFingerprint, lastTurnId, lastTurnStatus;
        volatile ScheduledFuture<?> future;
        WatchEntry(ChannelName channel, SessionBinding binding, DesktopSessionBridge.DesktopEventSink sink) {
            this.channel = channel; this.binding = binding; this.sink = sink;
        }
    }

    public DesktopSessionRouter(String deviceId, SessionBindingStore bindingStore, CommandExecutionTracker commandTracker,
                                Map<SessionSource, DesktopSessionBridge> bridges) {
        this(deviceId, bindingStore, commandTracker, bridges, Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "daemon-desktop-bridge"); t.setDaemon(true); return t;
        }), DEFAULT_WATCH_INTERVAL_MILLIS);
    }

    public DesktopSessionRouter(String deviceId, SessionBindingStore bindingStore, CommandExecutionTracker commandTracker,
                                Map<SessionSource, DesktopSessionBridge> bridges, ExecutorService executor) {
        this(deviceId, bindingStore, commandTracker, bridges, executor, DEFAULT_WATCH_INTERVAL_MILLIS);
    }

    DesktopSessionRouter(String deviceId, SessionBindingStore bindingStore, CommandExecutionTracker commandTracker,
                         Map<SessionSource, DesktopSessionBridge> bridges, ExecutorService executor, long watchIntervalMillis) {
        this.deviceId = deviceId;
        this.bindingStore = bindingStore;
        this.commandTracker = commandTracker;
        this.bridges = Map.copyOf(bridges);
        this.executor = executor;
        this.watchIntervalMillis = Math.max(20L, watchIntervalMillis);
    }

    public SessionBindingStore bindingStore() { return bindingStore; }
    public CommandExecutionTracker commandTracker() { return commandTracker; }
    public boolean isBoundSession(String id) { return bindingStore.findByRelaygateSessionId(id).isPresent(); }

    public void discover(ChannelName replyChannel, String sourceFilter, DesktopSessionBridge.DesktopEventSink sink) {
        List<SessionSource> targets;
        if (sourceFilter != null && !sourceFilter.isBlank()) {
            try { targets = List.of(SessionSource.fromWire(sourceFilter)); }
            catch (DesktopBridgeException e) { emitError(sink, replyChannel, e.code(), e.getMessage(), null); return; }
        } else targets = List.copyOf(bridges.keySet());

        List<Map<String, Object>> sessions = new ArrayList<>(), errors = new ArrayList<>();
        for (SessionSource source : targets) {
            DesktopSessionBridge bridge = bridges.get(source);
            if (bridge == null) continue;
            try { bridge.discover(bindingStore.projectAuthorization(), bindingStore).forEach(s -> sessions.add(s.toWireMap())); }
            catch (DesktopBridgeException e) { errors.add(Map.of("source", source.wireName(), "code", e.code(), "message", e.getMessage())); }
            catch (Exception e) { errors.add(Map.of("source", source.wireName(), "code", "discover_error", "message", String.valueOf(e.getMessage()))); }
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "desktop_sessions"); payload.put("deviceId", deviceId); payload.put("sessions", sessions);
        if (!errors.isEmpty()) payload.put("errors", errors);
        sink.emit(replyChannel, "ds-" + UUID.randomUUID(), payload, Map.of("kind", "desktop_sessions", "count", sessions.size()));
    }

    public Optional<SessionBinding> bind(ChannelName replyChannel, String rawSource, String nativeSessionId,
                                         String projectRoot, String displayTitle, DesktopSessionBridge.DesktopEventSink sink) {
        try {
            SessionSource source = SessionSource.fromWire(rawSource);
            SessionBinding b = bindingStore.bind(source, nativeSessionId, projectRoot, displayTitle, Set.copyOf(SessionBinding.defaultCapabilities(source)));
            sink.emit(replyChannel, "bind-" + b.relaygateSessionId(),
                    Map.of("type", "binding_created", "deviceId", deviceId, "binding", b.toWireMap()),
                    Map.of("kind", "binding_created", "source", source.wireName(), "relaygateSessionId", b.relaygateSessionId()));
            return Optional.of(b);
        } catch (DesktopBridgeException e) { emitError(sink, replyChannel, e.code(), e.getMessage(), null); return Optional.empty(); }
        catch (Exception e) { emitError(sink, replyChannel, "invalid_request", String.valueOf(e.getMessage()), null); return Optional.empty(); }
    }

    public void listBindings(ChannelName replyChannel, DesktopSessionBridge.DesktopEventSink sink) {
        List<Map<String, Object>> bindings = bindingStore.listAll().stream().map(SessionBinding::toWireMap).toList();
        sink.emit(replyChannel, "blist-" + UUID.randomUUID(),
                Map.of("type", "binding_list", "deviceId", deviceId, "bindings", bindings),
                Map.of("kind", "binding_list", "count", bindings.size()));
    }

    public void readHistory(ChannelName sessionChannel, DesktopSessionBridge.DesktopEventSink sink) {
        readHistory(sessionChannel, null, null, sink);
    }

    public void readHistory(ChannelName sessionChannel, Integer limit, Integer beforeIndex, DesktopSessionBridge.DesktopEventSink sink) {
        try {
            BoundBridge bb = requireBoundAndBridge(sessionChannel);
            DesktopContentSanitizer.SanitizedHistory history = bb.bridge().readHistory(bb.binding());
            int pageSize = (limit == null || limit <= 0) ? DEFAULT_HISTORY_PAGE_SIZE : Math.min(limit, 50);
            WatchEntry watch = activeWatches.get(sessionChannel.value());
            if (watch != null && beforeIndex == null) {
                long extended = System.currentTimeMillis() + WATCH_IDLE_TTL_MILLIS;
                watch.watchers.replaceAll((id, oldExp) -> Math.max(oldExp, extended));
                updateWatchSnapshot(watch, history);
            }
            sink.emit(sessionChannel, "hist-" + UUID.randomUUID(),
                    history.toWireMapPage(sessionChannel.value(), pageSize, beforeIndex, false),
                    Map.of("kind", "desktop_history", "source", bb.binding().source().wireName(),
                            "relaygateSessionId", bb.binding().relaygateSessionId()));
        } catch (DesktopBridgeException e) { emitError(sink, sessionChannel, e.code(), e.getMessage(), null); }
        catch (Exception e) { emitError(sink, sessionChannel, "native_rpc_error", String.valueOf(e.getMessage()), null); }
    }

    public void watchSession(ChannelName sessionChannel, DesktopSessionBridge.DesktopEventSink sink) { watchSession(sessionChannel, "default", sink); }
    public void watchSession(ChannelName sessionChannel, String watcherId, DesktopSessionBridge.DesktopEventSink sink) {
        Optional<SessionBinding> bOpt = bindingStore.findByRelaygateSessionId(sessionChannel.value());
        if (bOpt.isEmpty() || !bindingStore.projectAuthorization().isAuthorized(bOpt.get().projectRoot())) return;
        DesktopSessionBridge bridge = bridges.get(bOpt.get().source());
        if (bridge == null) return;
        String wId = firstNonBlank(watcherId, "default");
        long expiresAt = System.currentTimeMillis() + WATCH_IDLE_TTL_MILLIS;
        activeWatches.compute(sessionChannel.value(), (k, existing) -> {
            if (existing != null) { existing.watchers.put(wId, expiresAt); return existing; }
            WatchEntry entry = new WatchEntry(sessionChannel, bOpt.get(), sink);
            entry.watchers.put(wId, expiresAt);
            entry.future = watchScheduler.scheduleWithFixedDelay(() -> pollWatchedSession(entry, bridge),
                    watchIntervalMillis, watchIntervalMillis, TimeUnit.MILLISECONDS);
            return entry;
        });
    }

    public void unwatchSession(ChannelName sessionChannel) { unwatchSession(sessionChannel, "default"); }
    public void unwatchSession(ChannelName sessionChannel, String watcherId) {
        if (sessionChannel == null) return;
        String wId = firstNonBlank(watcherId, "default");
        activeWatches.computeIfPresent(sessionChannel.value(), (k, existing) -> {
            existing.watchers.remove(wId);
            if (!existing.watchers.isEmpty()) return existing;
            if (existing.future != null) existing.future.cancel(false);
            return null;
        });
    }

    int activeWatcherCount(ChannelName ch) { WatchEntry e = activeWatches.get(ch.value()); return e == null ? 0 : e.watchers.size(); }

    private void pollWatchedSession(WatchEntry entry, DesktopSessionBridge bridge) {
        long now = System.currentTimeMillis();
        boolean alive = activeWatches.computeIfPresent(entry.channel.value(), (k, cur) -> {
            if (cur != entry) return cur;
            cur.watchers.entrySet().removeIf(e -> e.getValue() < now);
            if (!cur.watchers.isEmpty()) return cur;
            if (cur.future != null) cur.future.cancel(false);
            return null;
        }) == entry;
        if (!alive) return;
        try {
            DesktopContentSanitizer.SanitizedHistory history = bridge.readHistory(entry.binding);
            String prevFp = entry.lastFingerprint, prevStatus = entry.lastTurnStatus, prevTurnId = entry.lastTurnId;
            String fp = updateWatchSnapshot(entry, history);
            if (prevFp == null || prevFp.equals(fp)) return;
            entry.sink.emit(entry.channel, "hist-live-" + UUID.randomUUID(),
                    history.toWireMapPage(entry.channel.value(), DEFAULT_HISTORY_PAGE_SIZE, null, true),
                    Map.of("kind", "desktop_history", "source", entry.binding.source().wireName(),
                            "relaygateSessionId", entry.binding.relaygateSessionId(), "liveUpdate", true));
            DesktopContentSanitizer.SanitizedTurn last = history.turns().isEmpty() ? null : history.turns().get(history.turns().size() - 1);
            if (last != null && isTerminalStatus(last.status())
                    && (prevStatus == null || !isTerminalStatus(prevStatus) || !last.turnId().equals(prevTurnId))) {
                emitTurnCompletedOnce(commandTracker, entry.sink, entry.channel, entry.binding, last.turnId(), null,
                        ("failed".equals(last.status()) || "error".equals(last.status())) ? "failed" : "completed", last.combinedAssistantText());
            }
        } catch (Exception ignored) {}
    }

    private static String updateWatchSnapshot(WatchEntry watch, DesktopContentSanitizer.SanitizedHistory history) {
        String fp = fingerprint(history);
        watch.lastFingerprint = fp;
        if (!history.turns().isEmpty()) {
            DesktopContentSanitizer.SanitizedTurn last = history.turns().get(history.turns().size() - 1);
            watch.lastTurnId = last.turnId();
            watch.lastTurnStatus = last.status();
        }
        return fp;
    }

    private static boolean isTerminalStatus(String status) {
        return status != null && Set.of("completed", "done", "failed", "error").contains(status.toLowerCase(Locale.ROOT));
    }

    private static String fingerprint(DesktopContentSanitizer.SanitizedHistory history) {
        int count = history.turns().size();
        if (count == 0) return "0";
        DesktopContentSanitizer.SanitizedTurn last = history.turns().get(count - 1);
        int msgChars = last.messages().stream().mapToInt(m -> m.text() == null ? 0 : m.text().length()).sum();
        int stepChars = last.steps() == null ? 0 : last.steps().stream()
                .mapToInt(st -> (st.detail() == null ? 0 : st.detail().length()) + (st.output() == null ? 0 : st.output().length())).sum();
        return count + "|" + last.turnId() + "|" + last.status() + "|" + last.messages().size() + "|" + msgChars
                + "|" + last.toolCategories().size() + "|" + (last.steps() == null ? 0 : last.steps().size()) + "|" + stepChars;
    }

    public boolean cancelPendingQueued(ChannelName sessionChannel, DesktopSessionBridge.DesktopEventSink sink) {
        Optional<SessionBinding> bOpt = bindingStore.findByRelaygateSessionId(sessionChannel.value());
        if (bOpt.isEmpty()) return false;
        SessionBinding b = bOpt.get();
        DesktopSessionBridge bridge = bridges.get(b.source());
        if (bridge == null) return false;
        List<CommandRecord> pending = commandTracker.listPendingForSession(b.relaygateSessionId());
        for (int i = pending.size() - 1; i >= 0; i--) {
            CommandRecord cmd = pending.get(i);
            if (cmd.state() == CommandState.QUEUED && bridge.cancelQueued(b, cmd)) {
                emitStatus(sink, b.sessionChannel(), commandTracker.markFailed(
                        b.relaygateSessionId(), cmd.clientRequestId(), "cancelled_by_user", "已撤回尚未执行的排队指令"), false);
                return true;
            }
        }
        return false;
    }

    public void submitFollowUp(ChannelName sessionChannel, String clientRequestId, String content,
                               String senderUserId, DesktopSessionBridge.DesktopEventSink sink) {
        BoundBridge bb;
        try { bb = requireBoundAndBridge(sessionChannel); }
        catch (DesktopBridgeException e) { emitError(sink, sessionChannel, e.code(), e.getMessage(), clientRequestId); return; }
        if (clientRequestId == null || clientRequestId.isBlank()) {
            emitError(sink, sessionChannel, "missing_client_request_id", "clientRequestId is required for desktop follow-ups", null);
            return;
        }
        Optional<CommandRecord> existing = commandTracker.find(bb.binding().relaygateSessionId(), clientRequestId);
        if (existing.isPresent()) { handleDuplicate(bb, existing.get(), sink); return; }
        List<String> baselineIds;
        try { baselineIds = bb.bridge().snapshotTurnIds(bb.binding()); }
        catch (DesktopBridgeException e) { emitError(sink, bb.binding().sessionChannel(), e.code(), e.getMessage(), clientRequestId); return; }
        catch (Exception e) { emitError(sink, bb.binding().sessionChannel(), "snapshot_failed", "failed to snapshot baseline turns: " + e.getMessage(), clientRequestId); return; }
        CommandExecutionTracker.BeginResult begin = commandTracker.beginOrGet(bb.binding(), clientRequestId, content, baselineIds.size(), baselineIds);
        if (begin.duplicate()) { handleDuplicate(bb, begin.record(), sink); return; }
        CommandRecord received = begin.record();
        bindingStore.touchActivity(bb.binding().relaygateSessionId(), received.createdAtMs());
        emitStatus(sink, bb.binding().sessionChannel(), received, false);
        executor.execute(() -> bb.bridge().sendFollowUp(bb.binding(), received, senderUserId, commandTracker, sink));
    }

    public void reconcile(ChannelName sessionChannel, String reqIdOrNull, DesktopSessionBridge.DesktopEventSink sink) {
        BoundBridge bb;
        try { bb = requireBoundAndBridge(sessionChannel); }
        catch (DesktopBridgeException e) { emitError(sink, sessionChannel, e.code(), e.getMessage(), reqIdOrNull); return; }
        List<CommandRecord> targets;
        if (reqIdOrNull != null && !reqIdOrNull.isBlank()) {
            Optional<CommandRecord> found = commandTracker.find(bb.binding().relaygateSessionId(), reqIdOrNull);
            if (found.isEmpty()) { emitError(sink, sessionChannel, "invalid_request", "no tracked command for clientRequestId=" + reqIdOrNull, reqIdOrNull); return; }
            targets = List.of(found.get());
        } else targets = commandTracker.listPendingForSession(bb.binding().relaygateSessionId());
        for (CommandRecord cmd : targets) {
            if (cmd.state().isTerminal()) emitStatus(sink, bb.binding().sessionChannel(), cmd, false);
            else applyReconcile(bb, cmd, sink, true);
        }
    }

    public void reconcileAllPendingOnStartup(DesktopSessionBridge.DesktopEventSink sink) {
        List<CommandRecord> pending = commandTracker.listAllPending();
        if (pending.isEmpty()) return;
        executor.execute(() -> {
            for (CommandRecord cmd : pending) {
                bindingStore.findByRelaygateSessionId(cmd.relaygateSessionId())
                        .filter(b -> bindingStore.projectAuthorization().isAuthorized(b.projectRoot()))
                        .ifPresent(b -> {
                            DesktopSessionBridge br = bridges.get(b.source());
                            if (br != null) applyReconcile(new BoundBridge(b, br), cmd, sink, true);
                        });
            }
        });
    }

    private void handleDuplicate(BoundBridge bb, CommandRecord existing, DesktopSessionBridge.DesktopEventSink sink) {
        emitStatus(sink, bb.binding().sessionChannel(), existing, true);
        if (existing.state().needsReconciliation()) executor.execute(() -> applyReconcile(bb, existing, sink, false));
    }

    private void applyReconcile(BoundBridge bb, CommandRecord cmd, DesktopSessionBridge.DesktopEventSink sink, boolean alwaysEmit) {
        SessionBinding b = bb.binding();
        ReconcileOutcome o = bb.bridge().reconcile(b, cmd);
        CommandRecord updated = switch (o.state()) {
            case COMPLETED -> commandTracker.markCompleted(b.relaygateSessionId(), cmd.clientRequestId(), o.nativeTurnId(), o.assistantText(), o.toolCategories());
            case FAILED -> commandTracker.markFailed(b.relaygateSessionId(), cmd.clientRequestId(), o.errorCode() != null ? o.errorCode() : "native_turn_failed", o.errorMessage());
            case RUNNING -> commandTracker.markRunning(b.relaygateSessionId(), cmd.clientRequestId(), o.nativeTurnId(), o.toolCategories());
            case QUEUED -> commandTracker.markQueued(b.relaygateSessionId(), cmd.clientRequestId(), o.nativeReceiptId());
            case UNCERTAIN -> commandTracker.markUncertain(b.relaygateSessionId(), cmd.clientRequestId(), o.errorCode() != null ? o.errorCode() : "turn_not_observed", o.errorMessage());
            case RECEIVED -> cmd;
        };
        if (alwaysEmit || updated.state() != cmd.state()) emitStatus(sink, b.sessionChannel(), updated, false);
        if (updated.state() == CommandState.COMPLETED || updated.state() == CommandState.FAILED) {
            emitTurnCompletedOnce(commandTracker, sink, b.sessionChannel(), updated, updated.nativeTurnId(),
                    updated.state() == CommandState.COMPLETED ? "completed" : "failed",
                    updated.state() == CommandState.COMPLETED ? updated.assistantSummary() : updated.lastErrorMessage());
        }
    }

    private BoundBridge requireBoundAndBridge(ChannelName ch) {
        SessionBinding b = bindingStore.requireBinding(ch.value());
        DesktopSessionBridge bridge = bridges.get(b.source());
        if (bridge == null) throw new DesktopBridgeException("unsupported_source", "no desktop bridge configured for source: " + b.source().wireName());
        return new BoundBridge(b, bridge);
    }

    private static void emitError(DesktopSessionBridge.DesktopEventSink sink, ChannelName ch, String code, String msg, String reqId) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "desktop_error"); payload.put("sessionChannel", ch.value());
        payload.put("code", code); payload.put("message", DesktopContentSanitizer.sanitizeText(msg, 500));
        if (reqId != null && !reqId.isBlank()) payload.put("clientRequestId", reqId);
        payload.put("preserveDraft", true);
        sink.emit(ch, "derr-" + UUID.randomUUID(), payload, Map.of("kind", "desktop_error", "code", code));
    }

    @Override
    public void close() {
        activeWatches.values().forEach(e -> { if (e.future != null) e.future.cancel(false); });
        activeWatches.clear();
        watchScheduler.shutdownNow();
        executor.shutdownNow();
        bridges.values().forEach(DesktopSessionBridge::close);
    }
}

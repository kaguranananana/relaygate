package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.protocol.ChannelName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SessionBindingAndRouterTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @TempDir
    Path tempDir;

    record Emitted(ChannelName channel, String eventId, Map<String, Object> payload, Map<String, Object> meta) {
    }

    @Test
    void persistsBindingsDistinguishesDuplicateTitlesAndEnforcesWhitelist() throws Exception {
        Path allowed = Files.createDirectories(tempDir.resolve("allowed-project"));
        Path forbidden = Files.createDirectories(tempDir.resolve("forbidden-project"));
        Path stateDir = tempDir.resolve("state");

        ProjectAuthorization auth = new ProjectAuthorization(List.of(allowed));
        SessionBindingStore store = new SessionBindingStore(stateDir, mapper, auth);

        // Two distinct native sessions with IDENTICAL display titles must get distinct stable IDs
        SessionBinding b1 = store.bind(SessionSource.CODEX_DESKTOP, "thread-aaa", allowed.toString(), "Refactor", Set.of());
        SessionBinding b2 = store.bind(SessionSource.CODEX_DESKTOP, "thread-bbb", allowed.toString(), "Refactor", Set.of());
        assertNotEquals(b1.relaygateSessionId(), b2.relaygateSessionId());
        assertEquals(b1.relaygateSessionId(), store.bind(SessionSource.CODEX_DESKTOP, "thread-aaa", allowed.toString(), "Renamed", Set.of()).relaygateSessionId());

        // Unauthorized project path must be rejected
        DesktopBridgeException ex = assertThrows(DesktopBridgeException.class,
                () -> store.bind(SessionSource.CODEX_DESKTOP, "thread-evil", forbidden.toString(), "Evil", Set.of()));
        assertEquals("unauthorized_project", ex.code());

        // Reload from disk preserves exact 1:1 mappings
        SessionBindingStore reloaded = new SessionBindingStore(stateDir, mapper, auth);
        assertEquals("thread-aaa", reloaded.requireBinding(b1.sessionChannel().value()).nativeSessionId());
        assertEquals("thread-bbb", reloaded.requireBinding(b2.relaygateSessionId()).nativeSessionId());
        assertEquals("Renamed", reloaded.requireBinding(b1.relaygateSessionId()).displayTitle());
    }

    @Test
    void rejectsUnknownBindingWithoutShellFallbackAndEnforcesIdempotencyAndRestartReconciliation() throws Exception {
        Path allowed = Files.createDirectories(tempDir.resolve("proj"));
        Path stateDir = tempDir.resolve("state");
        ProjectAuthorization auth = new ProjectAuthorization(List.of(allowed));
        SessionBindingStore store = new SessionBindingStore(stateDir, mapper, auth);
        SessionBinding binding = store.bind(SessionSource.CODEX_DESKTOP, "thread-1", allowed.toString(), "Main Task", Set.of());
        CommandExecutionTracker tracker = new CommandExecutionTracker(stateDir, mapper);

        AtomicInteger enqueueCalls = new AtomicInteger(0);
        AtomicInteger reconcileCalls = new AtomicInteger(0);
        java.util.concurrent.atomic.AtomicBoolean nativeTurnDone = new java.util.concurrent.atomic.AtomicBoolean(false);
        CountDownLatch firstSendStarted = new CountDownLatch(1);
        List<Emitted> events = new CopyOnWriteArrayList<>();

        DesktopSessionBridge fakeBridge = new DesktopSessionBridge() {
            @Override
            public SessionSource source() {
                return SessionSource.CODEX_DESKTOP;
            }

            @Override
            public List<DiscoveredDesktopSession> discover(ProjectAuthorization a, SessionBindingStore s) {
                return List.of();
            }

            @Override
            public DesktopContentSanitizer.SanitizedHistory readHistory(SessionBinding b) {
                return new DesktopContentSanitizer.SanitizedHistory(b.source(), b.nativeSessionId(), b.displayTitle(), List.of());
            }

            @Override
            public void sendFollowUp(SessionBinding b, CommandRecord cmd, String user, CommandExecutionTracker t, DesktopEventSink sink) {
                enqueueCalls.incrementAndGet();
                CommandRecord queued = t.markQueued(b.relaygateSessionId(), cmd.clientRequestId(), "q-123");
                sink.emit(b.sessionChannel(), "ev-q-" + cmd.clientRequestId(), queued.toStatusPayload(false), Map.of());
                firstSendStarted.countDown();
            }

            @Override
            public ReconcileOutcome reconcile(SessionBinding b, CommandRecord cmd) {
                reconcileCalls.incrementAndGet();
                if (!nativeTurnDone.get()) {
                    return ReconcileOutcome.of(CommandState.QUEUED, cmd.nativeReceiptId(), null, null, List.of());
                }
                return ReconcileOutcome.of(CommandState.COMPLETED, cmd.nativeReceiptId(), "turn-99", "RG71-QUEUE", List.of("command"));
            }
        };

        ExecutorService directExec = Executors.newSingleThreadExecutor();
        try (DesktopSessionRouter router = new DesktopSessionRouter("mac-test", store, tracker,
                Map.of(SessionSource.CODEX_DESKTOP, fakeBridge), directExec)) {

            // Unknown session binding must emit desktop_error (preserveDraft=true), never shell
            router.submitFollowUp(ChannelName.parse("session:unknown-999"), "req-x", "ls -la", "alice",
                    (ch, id, p, m) -> events.add(new Emitted(ch, id, p, m)));
            assertTrue(events.stream().anyMatch(e ->
                    "desktop_error".equals(e.payload().get("type"))
                            && "unknown_session_binding".equals(e.payload().get("code"))
                            && Boolean.TRUE.equals(e.payload().get("preserveDraft"))));

            // First valid submission enqueues once
            router.submitFollowUp(binding.sessionChannel(), "req-1", "continue", "alice",
                    (ch, id, p, m) -> events.add(new Emitted(ch, id, p, m)));
            assertTrue(firstSendStarted.await(5, TimeUnit.SECONDS));
            assertEquals(1, enqueueCalls.get());

            // 5 duplicate submissions with identical clientRequestId NEVER re-enqueue
            for (int i = 0; i < 5; i++) {
                router.submitFollowUp(binding.sessionChannel(), "req-1", "continue", "alice",
                        (ch, id, p, m) -> events.add(new Emitted(ch, id, p, m)));
            }
            assertEquals(1, enqueueCalls.get());
            assertTrue(events.stream().anyMatch(e -> Boolean.TRUE.equals(e.payload().get("duplicate"))));
        }

        // Simulate Daemon restart with persisted stateDir after native turn finishes
        nativeTurnDone.set(true);
        SessionBindingStore restartedStore = new SessionBindingStore(stateDir, mapper, auth);
        CommandExecutionTracker restartedTracker = new CommandExecutionTracker(stateDir, mapper);
        List<Emitted> restartEvents = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch reconciledLatch = new CountDownLatch(1);
        ExecutorService restartExec = Executors.newSingleThreadExecutor();
        try (DesktopSessionRouter restartedRouter = new DesktopSessionRouter("mac-test", restartedStore, restartedTracker,
                Map.of(SessionSource.CODEX_DESKTOP, fakeBridge), restartExec)) {
            restartedRouter.reconcileAllPendingOnStartup((ch, id, p, m) -> {
                restartEvents.add(new Emitted(ch, id, p, m));
                if ("turn_completed".equals(p.get("type"))) {
                    reconciledLatch.countDown();
                }
            });
            assertTrue(reconciledLatch.await(5, TimeUnit.SECONDS));
            assertEquals(1, enqueueCalls.get());
            assertEquals(CommandState.COMPLETED, restartedTracker.find(binding.relaygateSessionId(), "req-1").orElseThrow().state());

            // Reconciling again must NOT emit a second turn_completed notification
            restartedRouter.reconcile(binding.sessionChannel(), "req-1",
                    (ch, id, p, m) -> restartEvents.add(new Emitted(ch, id, p, m)));
            long completionNotifs = restartEvents.stream().filter(e -> "turn_completed".equals(e.payload().get("type"))).count();
            assertEquals(1, completionNotifs);
            assertFalse(restartedTracker.claimCompletionNotification(binding.relaygateSessionId(), "turn-99", "req-1"));
        }
    }

    @Test
    void abortsBeforeEnqueueWhenSnapshotTurnIdsFails() throws Exception {
        Path allowed = Files.createDirectories(tempDir.resolve("proj-snap"));
        Path stateDir = tempDir.resolve("state-snap");
        ProjectAuthorization auth = new ProjectAuthorization(List.of(allowed));
        SessionBindingStore store = new SessionBindingStore(stateDir, mapper, auth);
        SessionBinding binding = store.bind(SessionSource.CODEX_DESKTOP, "thread-snap", allowed.toString(), "Snap", Set.of());
        CommandExecutionTracker tracker = new CommandExecutionTracker(stateDir, mapper);
        AtomicInteger enqueueCalls = new AtomicInteger(0);

        DesktopSessionBridge failingSnapshotBridge = new DesktopSessionBridge() {
            @Override
            public SessionSource source() {
                return SessionSource.CODEX_DESKTOP;
            }

            @Override
            public List<DiscoveredDesktopSession> discover(ProjectAuthorization a, SessionBindingStore s) {
                return List.of();
            }

            @Override
            public DesktopContentSanitizer.SanitizedHistory readHistory(SessionBinding b) {
                throw new DesktopBridgeException("snapshot_failed", "readThread unavailable");
            }

            @Override
            public void sendFollowUp(SessionBinding b, CommandRecord cmd, String user, CommandExecutionTracker t, DesktopEventSink sink) {
                enqueueCalls.incrementAndGet();
            }

            @Override
            public ReconcileOutcome reconcile(SessionBinding b, CommandRecord cmd) {
                return ReconcileOutcome.error(CommandState.UNCERTAIN, null, "snapshot_failed", "down");
            }
        };

        List<Emitted> events = new CopyOnWriteArrayList<>();
        ExecutorService exec = Executors.newSingleThreadExecutor();
        try (DesktopSessionRouter router = new DesktopSessionRouter("mac-test", store, tracker,
                Map.of(SessionSource.CODEX_DESKTOP, failingSnapshotBridge), exec)) {
            router.submitFollowUp(binding.sessionChannel(), "req-snap-1", "继续", "alice",
                    (ch, id, p, m) -> events.add(new Emitted(ch, id, p, m)));
            assertEquals(0, enqueueCalls.get());
            assertTrue(tracker.find(binding.relaygateSessionId(), "req-snap-1").isEmpty());
            assertTrue(events.stream().anyMatch(e ->
                    "desktop_error".equals(e.payload().get("type"))
                            && "snapshot_failed".equals(e.payload().get("code"))
                            && Boolean.TRUE.equals(e.payload().get("preserveDraft"))));
        }
    }
}

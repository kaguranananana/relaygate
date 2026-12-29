package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DesktopSessionWatchReferenceCountTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @TempDir
    Path tempDir;

    @Test
    void keepsPollingUntilLastWatcherUnwatchesAndEmitsLiveUpdates() throws Exception {
        Path allowed = Files.createDirectories(tempDir.resolve("watch-proj"));
        ProjectAuthorization auth = new ProjectAuthorization(List.of(allowed));
        Path stateDir = tempDir.resolve("watch-state");
        SessionBindingStore bindingStore = new SessionBindingStore(stateDir, mapper, auth);
        CommandExecutionTracker tracker = new CommandExecutionTracker(stateDir, mapper);

        AtomicReference<DesktopContentSanitizer.SanitizedHistory> liveHistory = new AtomicReference<>(
                new DesktopContentSanitizer.SanitizedHistory(
                        SessionSource.CODEX_DESKTOP,
                        "th-watch",
                        "Watched",
                        List.of(new DesktopContentSanitizer.SanitizedTurn(
                                "t1", "running", null, List.of(), 1_700_000_000_000L,
                                List.of(new DesktopContentSanitizer.SanitizedMessage("user", "hello"))
                        ))
                ));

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
            public DesktopContentSanitizer.SanitizedHistory readHistory(SessionBinding binding) {
                return liveHistory.get();
            }

            @Override
            public void sendFollowUp(SessionBinding binding, CommandRecord command, String senderUserId,
                                     CommandExecutionTracker t, DesktopEventSink sink) {
            }

            @Override
            public ReconcileOutcome reconcile(SessionBinding binding, CommandRecord command) {
                return ReconcileOutcome.error(CommandState.UNCERTAIN, null, "noop", "noop");
            }
        };

        try (DesktopSessionRouter router = new DesktopSessionRouter(
                "mac-1", bindingStore, tracker, Map.of(SessionSource.CODEX_DESKTOP, fakeBridge),
                Executors.newSingleThreadExecutor(), 40L)) {
            SessionBinding binding = bindingStore.bind(
                    SessionSource.CODEX_DESKTOP, "th-watch", allowed.toString(), "Watched", Set.of());

            List<Map<String, Object>> emitted = Collections.synchronizedList(new ArrayList<>());
            CountDownLatch liveUpdateLatch = new CountDownLatch(1);
            CountDownLatch completedLatch = new CountDownLatch(1);
            DesktopSessionBridge.DesktopEventSink sink = (ch, id, payload, meta) -> {
                emitted.add(payload);
                if ("desktop_history".equals(payload.get("type")) && Boolean.TRUE.equals(payload.get("liveUpdate"))) {
                    liveUpdateLatch.countDown();
                }
                if ("turn_completed".equals(payload.get("type"))) {
                    completedLatch.countDown();
                }
            };

            router.watchSession(binding.sessionChannel(), "tab-phone", sink);
            router.watchSession(binding.sessionChannel(), "tab-desktop", sink);
            assertEquals(2, router.activeWatcherCount(binding.sessionChannel()));

            // Let initial baseline fingerprint be captured
            Thread.sleep(100L);

            // Desktop tab leaves, phone tab is STILL watching!
            router.unwatchSession(binding.sessionChannel(), "tab-desktop");
            assertEquals(1, router.activeWatcherCount(binding.sessionChannel()));

            // Now a turn finishes on desktop
            liveHistory.set(new DesktopContentSanitizer.SanitizedHistory(
                    SessionSource.CODEX_DESKTOP,
                    "th-watch",
                    "Watched",
                    List.of(new DesktopContentSanitizer.SanitizedTurn(
                            "t1", "completed", null, List.of("command"), 1_700_000_005_000L,
                            List.of(new DesktopContentSanitizer.SanitizedMessage("user", "hello"),
                                    new DesktopContentSanitizer.SanitizedMessage("assistant", "done!"))
                    ))
            ));

            assertTrue(liveUpdateLatch.await(2, TimeUnit.SECONDS),
                    "remaining watcher should still receive live desktop_history updates");
            assertTrue(completedLatch.await(2, TimeUnit.SECONDS),
                    "remaining watcher should receive turn_completed notification");

            // Last watcher leaves -> watch stops cleanly
            router.unwatchSession(binding.sessionChannel(), "tab-phone");
            assertEquals(0, router.activeWatcherCount(binding.sessionChannel()));
        }
    }
}

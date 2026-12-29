package io.relaygate.daemon;

import io.relaygate.daemon.desktop.SessionBinding;
import io.relaygate.daemon.desktop.SessionSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LocalAgentDaemonStopGuardTest {

    @TempDir
    Path tempDir;

    @Test
    void controlStopOnBoundDesktopSessionDoesNotKillActiveShellProcess() throws Exception {
        Path project = Files.createDirectories(tempDir.resolve("proj"));
        LocalAgentDaemon daemon = new LocalAgentDaemon(
                URI.create("ws://127.0.0.1:18080/ws"),
                "mac-guard",
                null,
                null,
                "alice",
                null,
                "Mac",
                project.toFile(),
                tempDir.resolve("state")
        );
        SessionBinding binding = daemon.desktopRouter().bindingStore().bind(
                SessionSource.CODEX_DESKTOP, "th-stop-test", project.toString(), "Bound", Set.of());

        Process shellProc = new ProcessBuilder("/bin/sh", "-c", "sleep 30").start();
        try {
            daemon.activeProcessRef().set(shellProc);
            List<Map<String, Object>> events = new ArrayList<>();

            daemon.handleControlStop(binding.sessionChannel().value(), "run-1", "shell",
                    (ch, id, payload, meta) -> events.add(payload));

            assertTrue(shellProc.isAlive(), "bound desktop stop MUST NOT kill unrelated shell process");
            assertEquals(1, events.size());
            assertEquals("desktop_error", events.get(0).get("type"));
            assertEquals("stop_not_supported", events.get(0).get("code"));
        } finally {
            shellProc.destroyForcibly();
            shellProc.waitFor(3, TimeUnit.SECONDS);
            daemon.desktopRouter().close();
        }
    }
}

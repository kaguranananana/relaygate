package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AntigravityDesktopSessionBridgeTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @TempDir
    Path tempDir;

    @Test
    void parsesTranscriptDistinguishingStepDoneFromTurnCompleteAndSanitizes() throws Exception {
        Path brainDir = Files.createDirectories(tempDir.resolve("brain"));
        Path convDir = Files.createDirectories(brainDir.resolve("conv-1/.system_generated/logs"));
        Path allowed = Files.createDirectories(tempDir.resolve("workspace"));
        Files.writeString(brainDir.resolve("conv-1/metadata.json"),
                mapper.writeValueAsString(Map.of("projectRoot", allowed.toString(), "title", "Agy Task")));

        // Turn 1 finished even though an earlier tool step kept RUNNING; Turn 2 has intermediate DONE then active tool!
        String transcript = """
                {"type":"USER_INPUT","turnId":"t1","text":"Start task"}
                {"type":"TOOL_CALL","toolName":"run_command","status":"RUNNING","command":"echo secret","output":"RAW_OUT"}
                {"type":"REASONING","text":"HIDDEN_REASONING"}
                {"type":"PLANNER_RESPONSE","status":"DONE","text":"RT82-DONE"}
                {"type":"USER_INPUT","turnId":"t2","text":"Second step"}
                {"type":"PLANNER_RESPONSE","status":"DONE","text":"Checking files now..."}
                {"type":"TOOL_CALL","toolName":"file_edit","status":"RUNNING","diff":"SECRET_DIFF"}
                """;
        Files.writeString(convDir.resolve("transcript.jsonl"), transcript);

        // Unauthorized conversation must NOT be discovered
        Path otherDir = Files.createDirectories(brainDir.resolve("conv-unauth/.system_generated/logs"));
        Files.writeString(otherDir.resolve("transcript.jsonl"), "{\"type\":\"USER_INPUT\",\"text\":\"private\"}\n");

        ProjectAuthorization auth = new ProjectAuthorization(List.of(allowed));
        SessionBindingStore store = new SessionBindingStore(tempDir.resolve("state"), mapper, auth);
        AntigravityDesktopSessionBridge bridge = new AntigravityDesktopSessionBridge(brainDir, null, null, mapper);

        List<DiscoveredDesktopSession> discovered = bridge.discover(auth, store);
        assertEquals(1, discovered.size());
        assertEquals("conv-1", discovered.get(0).nativeSessionId());

        SessionBinding binding = store.bind(SessionSource.ANTIGRAVITY_DESKTOP, "conv-1", allowed.toString(), "Agy Task", Set.of());
        DesktopContentSanitizer.SanitizedHistory history = bridge.readHistory(binding);
        assertEquals(2, history.turns().size());
        assertEquals("completed", history.turns().get(0).status());
        assertEquals(List.of("command"), history.turns().get(0).toolCategories());
        assertEquals("running", history.turns().get(1).status());

        String serialized = mapper.writeValueAsString(history.toWireMap(binding.sessionChannel().value()));
        assertFalse(serialized.contains("HIDDEN_REASONING"));
        assertFalse(serialized.contains("RAW_OUT"));
        assertFalse(serialized.contains("SECRET_DIFF"));
        assertFalse(serialized.contains("echo secret"));
    }

    @Test
    void rejectsNonLoopbackSidecarUrlAndReportsUnavailableWhenMissing() {
        assertThrows(DesktopBridgeException.class,
                () -> new AntigravityDesktopSessionBridge(tempDir, "http://example.com:18765", "tok", mapper));

        Path stateDir = tempDir.resolve("state-missing");
        ProjectAuthorization auth = new ProjectAuthorization(List.of(tempDir));
        SessionBindingStore store = new SessionBindingStore(stateDir, mapper, auth);
        CommandExecutionTracker tracker = new CommandExecutionTracker(stateDir, mapper);
        SessionBinding binding = store.bind(SessionSource.ANTIGRAVITY_DESKTOP, "conv-missing", tempDir.toString(), "T", Set.of());
        CommandRecord cmd = tracker.beginOrGet(binding, "req-sc-1", "hello", 0, List.of()).record();
        List<Map<String, Object>> events = new ArrayList<>();

        AntigravityDesktopSessionBridge bridge = new AntigravityDesktopSessionBridge(tempDir, null, null, mapper);
        bridge.sendFollowUp(binding, cmd, "alice", tracker, (ch, id, p, m) -> events.add(p));

        CommandRecord after = tracker.find(binding.relaygateSessionId(), "req-sc-1").orElseThrow();
        assertEquals(CommandState.FAILED, after.state());
        assertEquals("sidecar_unavailable", after.lastErrorCode());
    }

    @Test
    void deliversViaRealSidecarScriptSafelyAndTracksTranscriptCompletion() throws Exception {
        Path brainDir = Files.createDirectories(tempDir.resolve("brain-live"));
        Path allowed = Files.createDirectories(tempDir.resolve("ws-live"));
        Path convDir = Files.createDirectories(brainDir.resolve("conv-live/.system_generated/logs"));
        Path transcriptFile = convDir.resolve("transcript.jsonl");
        Files.writeString(transcriptFile, "{\"type\":\"USER_INPUT\",\"turnId\":\"t1\",\"text\":\"Remember RT82\"}\n"
                + "{\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"text\":\"ok\"}\n");

        Path argsLog = tempDir.resolve("agentapi-args.log");
        Path mockAgentApi = tempDir.resolve("mock-agentapi.mjs");
        Files.writeString(mockAgentApi, """
                #!/usr/bin/env node
                import fs from 'node:fs';
                const args = process.argv.slice(2);
                fs.appendFileSync(%s, JSON.stringify(args) + '\\n');
                const convId = args[1];
                const text = args[2];
                // Simulate native Antigravity appending SYSTEM_MESSAGE and PLANNER_RESPONSE to transcript.jsonl
                fs.appendFileSync(%s, JSON.stringify({ type: 'SYSTEM_MESSAGE', turnId: 't2', text }) + '\\n');
                fs.appendFileSync(%s, JSON.stringify({ type: 'PLANNER_RESPONSE', status: 'DONE', text: 'RT82-BRIDGE' }) + '\\n');
                process.stdout.write(JSON.stringify({ response: { sendMessage: { recipientId: convId, messageId: 'm-82' } } }));
                """.formatted(
                mapper.writeValueAsString(argsLog.toString()),
                mapper.writeValueAsString(transcriptFile.toString()),
                mapper.writeValueAsString(transcriptFile.toString())));
        Files.setPosixFilePermissions(mockAgentApi, Set.of(
                PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE, PosixFilePermission.OWNER_EXECUTE));

        Path sidecarScript = Path.of("../scripts/sidecar/relaygate-agy-bridge.mjs").toAbsolutePath().normalize();
        assertTrue(Files.isRegularFile(sidecarScript), "sidecar script must exist: " + sidecarScript);

        String token = "test-sidecar-token-12345";
        ProcessBuilder pb = new ProcessBuilder("node", sidecarScript.toString());
        pb.environment().put("RELAYGATE_SIDECAR_PORT", "0");
        pb.environment().put("RELAYGATE_AGY_SIDECAR_TOKEN", token);
        pb.environment().put("RELAYGATE_SIDECAR_ALLOWED_CONVERSATIONS", "conv-live");
        pb.environment().put("RELAYGATE_AGENTAPI_BIN", mockAgentApi.toString());
        Process sidecar = pb.start();
        try {
            BufferedReader reader = new BufferedReader(new InputStreamReader(sidecar.getInputStream(), StandardCharsets.UTF_8));
            String startLine = reader.readLine();
            int port = mapper.readTree(startLine).path("port").asInt();
            assertTrue(port > 0);

            Path stateDir = tempDir.resolve("state-live");
            ProjectAuthorization auth = new ProjectAuthorization(List.of(allowed));
            SessionBindingStore store = new SessionBindingStore(stateDir, mapper, auth);
            CommandExecutionTracker tracker = new CommandExecutionTracker(stateDir, mapper);
            SessionBinding binding = store.bind(SessionSource.ANTIGRAVITY_DESKTOP, "conv-live", allowed.toString(), "Live", Set.of());
            // Include shell metacharacters to prove execFile argument-array safety
            String promptWithShellMeta = "reply code; $(touch /tmp/should-not-exist) `whoami`";
            CommandRecord cmd = tracker.beginOrGet(binding, "req-82", promptWithShellMeta, 1, List.of("t1")).record();
            List<Map<String, Object>> events = Collections.synchronizedList(new ArrayList<>());

            AntigravityDesktopSessionBridge bridge = new AntigravityDesktopSessionBridge(
                    brainDir, "http://127.0.0.1:" + port, token, mapper, 40L, 120L, 5_000L);
            bridge.sendFollowUp(binding, cmd, "alice", tracker, (ch, id, p, m) -> events.add(p));

            CommandRecord done = tracker.find(binding.relaygateSessionId(), "req-82").orElseThrow();
            assertEquals(CommandState.COMPLETED, done.state());
            assertEquals("m-82", done.nativeReceiptId());
            assertEquals("RT82-BRIDGE", done.assistantSummary());
            assertEquals(1, events.stream().filter(e -> "turn_completed".equals(e.get("type"))).count());

            String loggedArgs = Files.readString(argsLog);
            assertTrue(loggedArgs.contains("$(touch /tmp/should-not-exist)"));
            assertTrue(loggedArgs.contains("[rg:req-82]"));
        } finally {
            sidecar.destroy();
            sidecar.waitFor(3, TimeUnit.SECONDS);
            sidecar.destroyForcibly();
        }
    }

    @Test
    void marksAmbiguousSidecarFailuresAsUncertainNotFailed() throws Exception {
        java.util.concurrent.atomic.AtomicInteger statusCode = new java.util.concurrent.atomic.AtomicInteger(502);
        com.sun.net.httpserver.HttpServer httpServer = com.sun.net.httpserver.HttpServer.create(
                new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        httpServer.createContext("/send-message", exchange -> {
            int code = statusCode.get();
            if (code == -1) {
                // Force immediate connection close (ambiguous mid-flight IOException)
                exchange.close();
                return;
            }
            byte[] body = "{\"ok\":false,\"error\":\"ambiguous\"}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(code, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        httpServer.start();
        try {
            int port = httpServer.getAddress().getPort();
            Path stateDir = tempDir.resolve("state-ambig");
            ProjectAuthorization auth = new ProjectAuthorization(List.of(tempDir));
            SessionBindingStore store = new SessionBindingStore(stateDir, mapper, auth);
            CommandExecutionTracker tracker = new CommandExecutionTracker(stateDir, mapper);
            SessionBinding binding = store.bind(SessionSource.ANTIGRAVITY_DESKTOP, "conv-ambig", tempDir.toString(), "Ambig", Set.of());
            AntigravityDesktopSessionBridge bridge = new AntigravityDesktopSessionBridge(
                    tempDir, "http://127.0.0.1:" + port, "tok", mapper, 30L, 100L, 2_000L);

            for (int[] caseSpec : new int[][]{{502, 1}, {504, 1}, {-1, 1}, {503, 0}, {401, 0}}) {
                statusCode.set(caseSpec[0]);
                boolean expectUncertain = caseSpec[1] == 1;
                String reqId = "req-sc-" + caseSpec[0];
                CommandRecord cmd = tracker.beginOrGet(binding, reqId, "hello", 0, List.of()).record();
                bridge.sendFollowUp(binding, cmd, "alice", tracker, (ch, id, p, m) -> {
                });
                CommandRecord after = tracker.find(binding.relaygateSessionId(), reqId).orElseThrow();
                assertEquals(expectUncertain ? CommandState.UNCERTAIN : CommandState.FAILED, after.state(),
                        "unexpected state for HTTP/mode " + caseSpec[0]);
            }
        } finally {
            httpServer.stop(0);
        }
    }

    @Test
    void waitsForSettleWindowBeforeCompletingImplicitPlannerDone() throws Exception {
        Path brainDir = Files.createDirectories(tempDir.resolve("brain-settle"));
        Path allowed = Files.createDirectories(tempDir.resolve("ws-settle"));
        Path convDir = Files.createDirectories(brainDir.resolve("conv-settle/.system_generated/logs"));
        Path transcriptFile = convDir.resolve("transcript.jsonl");
        Files.writeString(transcriptFile, "{\"type\":\"USER_INPUT\",\"turnId\":\"t1\",\"text\":\"Init\"}\n"
                + "{\"type\":\"FINAL_RESPONSE\",\"status\":\"DONE\",\"text\":\"ready\"}\n");

        com.sun.net.httpserver.HttpServer httpServer = com.sun.net.httpserver.HttpServer.create(
                new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        httpServer.createContext("/send-message", exchange -> {
            try {
                // Immediately write intermediate planner DONE (NO explicit terminal marker)
                Files.writeString(transcriptFile,
                        "{\"type\":\"USER_INPUT\",\"turnId\":\"t1\",\"text\":\"Init\"}\n"
                                + "{\"type\":\"FINAL_RESPONSE\",\"status\":\"DONE\",\"text\":\"ready\"}\n"
                                + "{\"type\":\"SYSTEM_MESSAGE\",\"turnId\":\"t2\",\"text\":\"[rg:req-settle] go\"}\n"
                                + "{\"type\":\"PLANNER_RESPONSE\",\"status\":\"DONE\",\"text\":\"PARTIAL_INTERMEDIATE\"}\n");
                byte[] body = "{\"ok\":true,\"recipientId\":\"conv-settle\",\"receiptId\":\"r-1\"}".getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } finally {
                exchange.close();
            }
        });
        httpServer.start();
        try {
            int port = httpServer.getAddress().getPort();
            Path stateDir = tempDir.resolve("state-settle");
            ProjectAuthorization auth = new ProjectAuthorization(List.of(allowed));
            SessionBindingStore store = new SessionBindingStore(stateDir, mapper, auth);
            CommandExecutionTracker tracker = new CommandExecutionTracker(stateDir, mapper);
            SessionBinding binding = store.bind(SessionSource.ANTIGRAVITY_DESKTOP, "conv-settle", allowed.toString(), "Settle", Set.of());
            CommandRecord cmd = tracker.beginOrGet(binding, "req-settle", "go", 1, List.of("t1")).record();
            List<Map<String, Object>> events = Collections.synchronizedList(new ArrayList<>());

            // After 80ms (< settleGraceMs=350ms), append a follow-up tool step and then final response!
            Thread writer = new Thread(() -> {
                try {
                    Thread.sleep(80);
                    Files.writeString(transcriptFile, Files.readString(transcriptFile)
                            + "{\"type\":\"TOOL_CALL\",\"toolName\":\"run_command\",\"status\":\"RUNNING\"}\n");
                    Thread.sleep(120);
                    Files.writeString(transcriptFile, Files.readString(transcriptFile)
                            + "{\"type\":\"FINAL_RESPONSE\",\"status\":\"DONE\",\"text\":\"FINAL_COMPLETE_RESULT\"}\n");
                } catch (Exception ignored) {
                }
            });
            writer.start();

            AntigravityDesktopSessionBridge bridge = new AntigravityDesktopSessionBridge(
                    brainDir, "http://127.0.0.1:" + port, "tok", mapper, 30L, 350L, 5_000L);
            bridge.sendFollowUp(binding, cmd, "alice", tracker, (ch, id, p, m) -> events.add(p));
            writer.join(2_000);

            CommandRecord done = tracker.find(binding.relaygateSessionId(), "req-settle").orElseThrow();
            assertEquals(CommandState.COMPLETED, done.state());
            assertTrue(done.assistantSummary().contains("FINAL_COMPLETE_RESULT"),
                    "must not prematurely complete on PARTIAL_INTERMEDIATE: " + done.assistantSummary());
            assertEquals(1, events.stream().filter(e -> "turn_completed".equals(e.get("type"))).count());
        } finally {
            httpServer.stop(0);
        }
    }
}

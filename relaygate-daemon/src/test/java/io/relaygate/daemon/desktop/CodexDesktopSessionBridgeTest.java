package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CodexDesktopSessionBridgeTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @TempDir
    Path tempDir;

    private Path writeMockCodex(String scriptBody) throws Exception {
        Path script = tempDir.resolve("mock-codex.mjs");
        Files.writeString(script, "#!/usr/bin/env node\n" + scriptBody);
        Files.setPosixFilePermissions(script, Set.of(
                PosixFilePermission.OWNER_READ,
                PosixFilePermission.OWNER_WRITE,
                PosixFilePermission.OWNER_EXECUTE
        ));
        return script;
    }

    @Test
    void discoversAuthorizedFollowsQueueIgnoresTransientInterruptedAndPreventsConcurrentSpoof() throws Exception {
        Path allowed = Files.createDirectories(tempDir.resolve("allowed"));
        Path unauthorized = Files.createDirectories(tempDir.resolve("unauthorized"));
        Path mockCodex = writeMockCodex("""
                import readline from 'node:readline';
                const allowed = %s;
                const unauthorized = %s;
                let queue = [];
                let readCountAfterQueue = 0;
                const baseTurns = [
                  { id: 't1', status: 'completed', items: [
                    { type: 'userMessage', text: 'remember RG71' },
                    { type: 'agentMessage', text: 'stored' }
                  ]}
                ];
                let turns = [...baseTurns];
                const rl = readline.createInterface({ input: process.stdin });
                function send(obj) { process.stdout.write(JSON.stringify(obj) + '\\n'); }
                rl.on('line', (line) => {
                  const msg = JSON.parse(line);
                  if (!msg.method) return;
                  if (msg.method === 'initialize') {
                    if (!msg.params?.capabilities?.experimentalApi) {
                      return send({ jsonrpc: '2.0', id: msg.id, error: { code: -32600, message: 'experimentalApi required' } });
                    }
                    return send({ jsonrpc: '2.0', id: msg.id, result: { capabilities: { experimentalApi: true } } });
                  }
                  if (msg.method === 'initialized') return;
                  if (msg.method === 'thread/list') {
                    return send({ jsonrpc: '2.0', id: msg.id, result: { data: [
                      { id: 'th-ok', cwd: allowed, title: 'Allowed Thread', status: 'idle' },
                      { id: 'th-nope', cwd: unauthorized, title: 'Secret Thread', status: 'idle' }
                    ]}});
                  }
                  if (msg.method === 'thread/queue/add') {
                    const id = 'qs-71';
                    queue = [{ id, clientUserMessageId: msg.params.clientUserMessageId }];
                    readCountAfterQueue = 0;
                    // Inject an unrelated concurrent desktop turn BEFORE mobile turn finishes!
                    turns = [
                      ...baseTurns,
                      { id: 't-desktop', status: 'completed', clientUserMessageId: 'desktop-other', items: [
                        { type: 'userMessage', text: 'desktop user question' },
                        { type: 'agentMessage', text: 'WRONG_DESKTOP_REPLY' }
                      ]}
                    ];
                    return send({ jsonrpc: '2.0', id: msg.id, result: { queuedSubmission: { id } } });
                  }
                  if (msg.method === 'thread/queue/list') {
                    if (readCountAfterQueue >= 1) queue = [];
                    return send({ jsonrpc: '2.0', id: msg.id, result: { data: queue, nextCursor: null } });
                  }
                  if (msg.method === 'thread/read') {
                    if (turns.length >= 2 && readCountAfterQueue < 3) {
                      readCountAfterQueue++;
                      if (readCountAfterQueue === 2) {
                        // Transient false-positive interrupted while desktop is actually running!
                        return send({ jsonrpc: '2.0', id: msg.id, result: { thread: { id: 'th-ok', title: 'Allowed Thread', turns: [
                          ...turns,
                          { id: 't-mobile', status: 'interrupted', items: [
                            { type: 'userMessage', clientId: 'req-71', content: [{ type: 'text', text: 'echo code' }] }
                          ]}
                        ]}}});
                      }
                      if (readCountAfterQueue === 3) {
                        return send({ jsonrpc: '2.0', id: msg.id, result: { thread: { id: 'th-ok', title: 'Allowed Thread', turns: [
                          ...turns,
                          { id: 't-mobile', status: 'completed', items: [
                            { type: 'userMessage', clientId: 'req-71', content: [{ type: 'text', text: 'echo code' }] },
                            { type: 'reasoning', text: 'INTERNAL_THOUGHT' },
                            { type: 'commandExecution', command: 'echo secret', stdout: 'RAW' },
                            { type: 'agentMessage', text: 'RG71-QUEUE' }
                          ]}
                        ]}}});
                      }
                    }
                    return send({ jsonrpc: '2.0', id: msg.id, result: { thread: { id: 'th-ok', title: 'Allowed Thread', turns }}});
                  }
                  send({ jsonrpc: '2.0', id: msg.id, error: { code: -32601, message: 'method not found' } });
                });
                """.formatted(mapper.writeValueAsString(allowed.toString()), mapper.writeValueAsString(unauthorized.toString())));

        ProjectAuthorization auth = new ProjectAuthorization(List.of(allowed));
        Path stateDir = tempDir.resolve("state");
        SessionBindingStore bindingStore = new SessionBindingStore(stateDir, mapper, auth);
        CommandExecutionTracker tracker = new CommandExecutionTracker(stateDir, mapper);
        StdioCodexDesktopTransport transport = new StdioCodexDesktopTransport(mockCodex.toString(), allowed.toFile(), mapper, 5L);

        try (CodexDesktopSessionBridge bridge = new CodexDesktopSessionBridge(transport, 40L, 5_000L, 5_000L, 10_000L)) {
            List<DiscoveredDesktopSession> discovered = bridge.discover(auth, bindingStore);
            assertEquals(1, discovered.size());
            assertEquals("th-ok", discovered.get(0).nativeSessionId());

            SessionBinding binding = bindingStore.bind(SessionSource.CODEX_DESKTOP, "th-ok", allowed.toString(), "Allowed", Set.of());
            CommandRecord cmd = tracker.beginOrGet(binding, "req-71", "echo code", 1, List.of("t1")).record();
            List<Map<String, Object>> emitted = Collections.synchronizedList(new ArrayList<>());

            bridge.sendFollowUp(binding, cmd, "alice", tracker, (ch, id, payload, meta) -> emitted.add(payload));

            CommandRecord finalRec = tracker.find(binding.relaygateSessionId(), "req-71").orElseThrow();
            assertEquals(CommandState.COMPLETED, finalRec.state());
            assertEquals("qs-71", finalRec.nativeReceiptId());
            assertEquals("t-mobile", finalRec.nativeTurnId());
            assertEquals("RG71-QUEUE", finalRec.assistantSummary());
            assertEquals(List.of("command"), finalRec.toolCategories());
            assertFalse(emitted.stream().anyMatch(p -> "FAILED".equals(p.get("state"))));
            assertEquals(1, emitted.stream().filter(p -> "turn_completed".equals(p.get("type"))).count());
            String allJson = mapper.writeValueAsString(emitted);
            assertFalse(allJson.contains("WRONG_DESKTOP_REPLY"));
            assertFalse(allJson.contains("INTERNAL_THOUGHT"));
            assertFalse(allJson.contains("echo secret"));
        }
    }

    @Test
    void detectsUnsupportedExperimentalApi() throws Exception {
        Path allowed = Files.createDirectories(tempDir.resolve("allowed-exp"));
        Path mockCodex = writeMockCodex("""
                import readline from 'node:readline';
                const rl = readline.createInterface({ input: process.stdin });
                rl.on('line', (line) => {
                  const msg = JSON.parse(line);
                  if (msg.method === 'initialize') {
                    process.stdout.write(JSON.stringify({
                      jsonrpc: '2.0', id: msg.id, result: { capabilities: { experimentalApi: false } }
                    }) + '\\n');
                  }
                });
                """);
        StdioCodexDesktopTransport transport = new StdioCodexDesktopTransport(mockCodex.toString(), allowed.toFile(), mapper, 5L);
        try {
            DesktopBridgeException ex = assertThrows(DesktopBridgeException.class, () -> transport.listThreads(allowed.toString()));
            assertEquals("experimental_api_unsupported", ex.code());
            assertTrue(ex.getMessage().contains("experimentalApi"));
        } finally {
            transport.close();
        }
    }

    @Test
    void withdrawsQueuedFollowUpViaThreadQueueDelete() throws Exception {
        Path allowed = Files.createDirectories(tempDir.resolve("allowed-cancel"));
        Path mockCodex = writeMockCodex("""
                import readline from 'node:readline';
                let queue = [{ id: 'qs-99', clientUserMessageId: 'req-99' }];
                const rl = readline.createInterface({ input: process.stdin });
                function send(obj) { process.stdout.write(JSON.stringify(obj) + '\\n'); }
                rl.on('line', (line) => {
                  const msg = JSON.parse(line);
                  if (!msg.method) return;
                  if (msg.method === 'initialize') {
                    return send({ jsonrpc: '2.0', id: msg.id, result: { capabilities: { experimentalApi: true } } });
                  }
                  if (msg.method === 'initialized') return;
                  if (msg.method === 'thread/queue/list') {
                    return send({ jsonrpc: '2.0', id: msg.id, result: { data: queue } });
                  }
                  if (msg.method === 'thread/queue/delete') {
                    queue = queue.filter(q => q.id !== msg.params.queuedSubmissionId);
                    return send({ jsonrpc: '2.0', id: msg.id, result: { deleted: true } });
                  }
                  send({ jsonrpc: '2.0', id: msg.id, error: { code: -32601, message: 'method not found' } });
                });
                """);
        ProjectAuthorization auth = new ProjectAuthorization(List.of(allowed));
        Path stateDir = tempDir.resolve("state-cancel");
        SessionBindingStore bindingStore = new SessionBindingStore(stateDir, mapper, auth);
        CommandExecutionTracker tracker = new CommandExecutionTracker(stateDir, mapper);
        StdioCodexDesktopTransport transport = new StdioCodexDesktopTransport(mockCodex.toString(), allowed.toFile(), mapper, 5L);

        try (CodexDesktopSessionBridge bridge = new CodexDesktopSessionBridge(transport, 40L, 5_000L, 5_000L, 10_000L);
             DesktopSessionRouter router = new DesktopSessionRouter("mac-1", bindingStore, tracker, Map.of(SessionSource.CODEX_DESKTOP, bridge))) {
            SessionBinding binding = bindingStore.bind(SessionSource.CODEX_DESKTOP, "th-cancel", allowed.toString(), "Cancel", Set.of());
            tracker.beginOrGet(binding, "req-99", "cancel me", 0, List.of());
            tracker.markQueued(binding.relaygateSessionId(), "req-99", "qs-99");
            List<Map<String, Object>> events = new ArrayList<>();
            boolean cancelled = router.cancelPendingQueued(binding.sessionChannel(), (ch, id, payload, meta) -> events.add(payload));
            assertTrue(cancelled);
            CommandRecord rec = tracker.find(binding.relaygateSessionId(), "req-99").orElseThrow();
            assertEquals(CommandState.FAILED, rec.state());
            assertEquals("cancelled_by_user", rec.lastErrorCode());
            assertEquals(1, events.size());
        }
    }
}

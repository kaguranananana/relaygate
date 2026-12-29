package io.relaygate.daemon.agent;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.protocol.ChannelName;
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
import static org.junit.jupiter.api.Assertions.assertTrue;

class AntigravityAcpAdapterCwdAndModelTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @TempDir
    Path tempDir;

    private Path writeMockAgy(Path cwdLogFile, boolean failSetModel) throws Exception {
        Path script = tempDir.resolve("mock-agy.mjs");
        Files.writeString(script, """
                #!/usr/bin/env node
                import fs from 'node:fs';
                import readline from 'node:readline';
                const logFile = %s;
                const failSetModel = %s;
                let seq = 0;
                const rl = readline.createInterface({ input: process.stdin });
                function send(obj) { process.stdout.write(JSON.stringify(obj) + '\\n'); }
                rl.on('line', (line) => {
                  const msg = JSON.parse(line);
                  if (!msg.method) return;
                  if (msg.method === 'initialize') {
                    return send({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: 1 } });
                  }
                  if (msg.method === 'session/new') {
                    seq++;
                    fs.appendFileSync(logFile, String(msg.params.cwd || '') + '\\n');
                    return send({ jsonrpc: '2.0', id: msg.id, result: { sessionId: 'acp-' + seq } });
                  }
                  if (msg.method === 'session/set_model') {
                    if (failSetModel) {
                      return send({ jsonrpc: '2.0', id: msg.id, error: { code: -32000, message: 'invalid model' } });
                    }
                    return send({ jsonrpc: '2.0', id: msg.id, result: {} });
                  }
                  if (msg.method === 'session/prompt') {
                    return send({ jsonrpc: '2.0', id: msg.id, result: { stopReason: 'end_turn' } });
                  }
                  send({ jsonrpc: '2.0', id: msg.id, result: {} });
                });
                """.formatted(mapper.writeValueAsString(cwdLogFile.toString()), failSetModel));
        Files.setPosixFilePermissions(script, Set.of(
                PosixFilePermission.OWNER_READ,
                PosixFilePermission.OWNER_WRITE,
                PosixFilePermission.OWNER_EXECUTE
        ));
        return script;
    }

    @Test
    void recreatesSessionWhenCwdChangesOnSameChannel() throws Exception {
        Path dirA = Files.createDirectories(tempDir.resolve("proj-a")).toRealPath();
        Path dirB = Files.createDirectories(tempDir.resolve("proj-b")).toRealPath();
        Path logFile = tempDir.resolve("cwds.log");
        Path mockAgy = writeMockAgy(logFile, false);

        ApprovalRegistry approvals = new ApprovalRegistry(30_000L);
        try (AntigravityAcpAdapter adapter = new AntigravityAcpAdapter(dirA.toFile(), mockAgy.toString(), mapper, approvals)) {
            ChannelName ch = ChannelName.parse("session:cwd-switch");
            List<Map<String, Object>> events = Collections.synchronizedList(new ArrayList<>());

            adapter.startTurn(new AgentAdapter.TurnRequest(
                    ch, "r1", "c1", "hi A", null, false, System.currentTimeMillis(), null, null, dirA.toString()),
                    (c, id, p, m) -> events.add(p));
            adapter.startTurn(new AgentAdapter.TurnRequest(
                    ch, "r2", "c2", "hi A again", null, false, System.currentTimeMillis(), null, null, dirA.toString()),
                    (c, id, p, m) -> events.add(p));
            adapter.startTurn(new AgentAdapter.TurnRequest(
                    ch, "r3", "c3", "hi B", null, false, System.currentTimeMillis(), null, null, dirB.toString()),
                    (c, id, p, m) -> events.add(p));

            List<String> recordedCwds = Files.readAllLines(logFile);
            assertEquals(List.of(dirA.toString(), dirB.toString()), recordedCwds);
        }
    }

    @Test
    void surfacesErrorInsteadOfSilentlyIgnoringSetModelFailure() throws Exception {
        Path dirA = Files.createDirectories(tempDir.resolve("proj-model-err")).toRealPath();
        Path logFile = tempDir.resolve("cwds-err.log");
        Path mockAgy = writeMockAgy(logFile, true);

        ApprovalRegistry approvals = new ApprovalRegistry(30_000L);
        try (AntigravityAcpAdapter adapter = new AntigravityAcpAdapter(dirA.toFile(), mockAgy.toString(), mapper, approvals)) {
            ChannelName ch = ChannelName.parse("session:model-fail");
            List<Map<String, Object>> events = Collections.synchronizedList(new ArrayList<>());

            adapter.startTurn(new AgentAdapter.TurnRequest(
                    ch, "r1", "c1", "hello", null, false, System.currentTimeMillis(), "bad-model", null, dirA.toString()),
                    (c, id, p, m) -> events.add(p));

            assertTrue(events.stream().anyMatch(p -> "error".equals(p.get("type"))
                    && String.valueOf(p.get("message")).contains("failed to switch model")));
            assertTrue(events.stream().noneMatch(p -> "exit".equals(p.get("type"))));
        }
    }
}

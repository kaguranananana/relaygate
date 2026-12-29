package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DesktopContentSanitizerTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void stripsReasoningToolArgsOutputsAndSecrets() throws Exception {
        String rawThread = """
                {
                  "id": "th-1",
                  "title": "Fix auth",
                  "turns": [
                    {
                      "id": "turn-1",
                      "status": "completed",
                      "clientUserMessageId": "req-42",
                      "items": [
                        { "type": "userMessage", "content": [{ "type": "text", "text": "Use token=supersecret12345 and sk-proj-1234567890abcdefghij" }] },
                        { "type": "reasoning", "text": "SECRET_CHAIN_OF_THOUGHT" },
                        { "type": "commandExecution", "command": "curl -H 'Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abcdefghijkl'", "stdout": "RAW_STDOUT_DATA" },
                        { "type": "fileChange", "diff": "SECRET_DIFF_CONTENT" },
                        { "type": "mcpToolCall", "args": { "password": "pw" }, "output": "RAW_MCP_OUTPUT" },
                        { "type": "agentMessage", "text": "Done! Found ghp_1234567890abcdefghijklmnop and AKIAIOSFODNN7EXAMPLE" }
                      ]
                    }
                  ]
                }
                """;
        JsonNode node = mapper.readTree(rawThread);
        DesktopContentSanitizer.SanitizedHistory history = DesktopContentSanitizer.sanitizeCodexThread(node, "th-1", "fallback");

        assertEquals(1, history.turns().size());
        DesktopContentSanitizer.SanitizedTurn turn = history.turns().get(0);
        assertEquals("req-42", turn.clientRequestId());
        assertEquals(List.of("command", "file_change", "mcp_tool"), turn.toolCategories());

        String serialized = mapper.writeValueAsString(history.toWireMap("session:codex-1"));
        assertFalse(serialized.contains("SECRET_CHAIN_OF_THOUGHT"));
        assertFalse(serialized.contains("RAW_STDOUT_DATA"));
        assertFalse(serialized.contains("SECRET_DIFF_CONTENT"));
        assertFalse(serialized.contains("RAW_MCP_OUTPUT"));
        assertFalse(serialized.contains("supersecret12345"));
        assertFalse(serialized.contains("sk-proj-1234567890abcdefghij"));
        assertFalse(serialized.contains("ghp_1234567890abcdefghijklmnop"));
        assertFalse(serialized.contains("AKIAIOSFODNN7EXAMPLE"));
        assertTrue(serialized.contains("[REDACTED]"));
        assertTrue(serialized.contains("[REDACTED_API_KEY]"));
        assertTrue(serialized.contains("[REDACTED_GH_TOKEN]"));
        assertTrue(serialized.contains("[REDACTED_AWS_KEY]"));
    }

    @Test
    void sanitizesForbiddenMapKeys() {
        Map<String, Object> cleaned = DesktopContentSanitizer.sanitizeMap(Map.of(
                "status", "ok",
                "reasoning", "hidden",
                "commandLine", "rm -rf /",
                "stdout", "leaked",
                "nested", Map.of("diff", "secret", "summary", "Bearer abcdefghijklmnop")
        ));
        assertEquals("ok", cleaned.get("status"));
        assertFalse(cleaned.containsKey("reasoning"));
        assertFalse(cleaned.containsKey("commandLine"));
        assertFalse(cleaned.containsKey("stdout"));
        assertEquals(Map.of("summary", "Bearer [REDACTED]"), cleaned.get("nested"));
    }

    @Test
    void fullTransparencyPreservesThinkingCommandsAndOutputs() throws Exception {
        String rawThread = """
                {
                  "id": "th-full",
                  "title": "Debug build",
                  "turns": [
                    {
                      "id": "turn-1",
                      "status": "completed",
                      "items": [
                        { "type": "userMessage", "content": [{ "type": "text", "text": "run mvn test" }] },
                        { "type": "reasoning", "summary": ["Checking Maven build logs"] },
                        { "type": "commandExecution", "command": "mvn test", "status": "completed", "exitCode": 0, "aggregatedOutput": "BUILD SUCCESS" },
                        { "type": "fileChange", "status": "completed", "changes": [{ "path": "web-console/index.html" }] },
                        { "type": "agentMessage", "text": "All tests passed." }
                      ]
                    }
                  ]
                }
                """;
        JsonNode node = mapper.readTree(rawThread);
        DesktopContentSanitizer.SanitizedHistory history =
                DesktopContentSanitizer.sanitizeCodexThread(node, "th-full", "fallback", true);
        assertEquals(1, history.turns().size());
        List<DesktopContentSanitizer.SanitizedStep> steps = history.turns().get(0).steps();
        assertEquals(3, steps.size());
        assertEquals("thinking", steps.get(0).kind());
        assertEquals("Checking Maven build logs", steps.get(0).detail());
        assertEquals("command", steps.get(1).kind());
        assertEquals("mvn test", steps.get(1).title());
        assertEquals("BUILD SUCCESS", steps.get(1).output());
        assertEquals("file_change", steps.get(2).kind());
        assertTrue(steps.get(2).title().contains("web-console/index.html"));
    }
}

package io.relaygate.daemon.agent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ModelAndEffortParsingTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    @SuppressWarnings("unchecked")
    void parsesCodexModelListWithReasoningEfforts() throws Exception {
        JsonNode resp = mapper.readTree("""
                {
                  "data": [
                    {
                      "id": "gpt-6.2-sol",
                      "displayName": "GPT-6.2-Sol",
                      "hidden": false,
                      "isDefault": true,
                      "defaultReasoningEffort": "medium",
                      "supportedReasoningEfforts": [
                        { "reasoningEffort": "low" },
                        { "reasoningEffort": "medium" },
                        { "reasoningEffort": "high" },
                        { "reasoningEffort": "xhigh" }
                      ]
                    },
                    {
                      "id": "secret-hidden",
                      "displayName": "Hidden",
                      "hidden": true
                    }
                  ]
                }
                """);
        List<Map<String, Object>> models = CodexAppServerAdapter.parseModelListResponse(resp);
        assertEquals(1, models.size());
        Map<String, Object> first = models.get(0);
        assertEquals("gpt-6.2-sol", first.get("id"));
        assertEquals("GPT-6.2-Sol", first.get("name"));
        assertEquals("medium", first.get("defaultEffort"));
        assertEquals(List.of("low", "medium", "high", "xhigh"), first.get("efforts"));
        assertEquals(Boolean.TRUE, first.get("isDefault"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void parsesAgyModelsSpaceSeparatedWithAnsiSpinnerAndGroupsEfforts() {
        String sample = "\r⠋ Fetching available models...\r⠙ Fetching available models...\r"
                + "gemini-4-neon-high            Gemini Neon (High)\n"
                + "gemini-4-neon-xhigh           Gemini Neon (XHigh)\n"
                + "gemini-4-neon-medium          Gemini Neon (Medium)\n"
                + "gemini-4-neon-low             Gemini Neon (Low)\n"
                + "gemini-pro-orchestrator-neon  Orchestrator (Neon)\n"
                + "claude-opus-5-5-low           Claude Opus 5.5 (Low)\n"
                + "claude-opus-5-5-high          Claude Opus 5.5 (High)\n";

        List<Map<String, Object>> models = AntigravityAcpAdapter.parseAgyModelsOutput(sample);
        assertEquals(3, models.size());

        Map<String, Object> neon = models.get(0);
        assertEquals("Gemini Neon", neon.get("name"));
        assertEquals("gemini-4-neon-medium", neon.get("id"));
        assertEquals("medium", neon.get("defaultEffort"));
        assertEquals(List.of("low", "medium", "high", "xhigh"), neon.get("efforts"));
        Map<String, String> neonMap = (Map<String, String>) neon.get("effortModelMap");
        assertEquals("gemini-4-neon-xhigh", neonMap.get("xhigh"));

        Map<String, Object> orch = models.get(1);
        assertEquals("Orchestrator (Neon)", orch.get("name"));
        assertEquals("gemini-pro-orchestrator-neon", orch.get("id"));
        assertTrue(((List<?>) orch.get("efforts")).isEmpty());

        Map<String, Object> opus = models.get(2);
        assertEquals("Claude Opus 5.5", opus.get("name"));
        assertEquals("high", opus.get("defaultEffort"));
        assertFalse(((Map<?, ?>) opus.get("effortModelMap")).isEmpty());
    }
}

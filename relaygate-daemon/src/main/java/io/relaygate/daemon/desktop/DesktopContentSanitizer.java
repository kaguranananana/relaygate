package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Strict privacy sanitizer for native desktop session content before forwarding over RelayGate.
 *
 * <p>Strips reasoning/thinking fields, raw shell command arguments, raw tool outputs, file contents,
 * diffs, and secret/token patterns. Keeps only visible user/assistant text, turn metadata, status,
 * and high-level tool category labels.</p>
 */
public final class DesktopContentSanitizer {

    public static final int DEFAULT_MAX_TEXT_LENGTH = 8_000;

    private static final Set<String> FORBIDDEN_FIELD_NAMES = Set.of(
            "reasoning",
            "thinking",
            "thought",
            "thoughts",
            "chainofthought",
            "chain_of_thought",
            "internalreasoning",
            "internal_reasoning",
            "reasoningcontent",
            "reasoning_content",
            "summaryreasoning",
            "summary_reasoning",
            "command",
            "commandline",
            "command_line",
            "args",
            "argv",
            "arguments",
            "script",
            "stdout",
            "stderr",
            "output",
            "aggregatedoutput",
            "aggregated_output",
            "tooloutput",
            "tool_output",
            "rawoutput",
            "raw_output",
            "filecontent",
            "file_content",
            "diff",
            "patch",
            "changes"
    );

    private static final List<SecretRule> SECRET_RULES = List.of(
            new SecretRule(Pattern.compile("-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\\s\\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----"),
                    "[REDACTED_PRIVATE_KEY]"),
            new SecretRule(Pattern.compile("\\bBearer\\s+[A-Za-z0-9._\\-+/=]{12,}", Pattern.CASE_INSENSITIVE),
                    "Bearer [REDACTED]"),
            new SecretRule(Pattern.compile("\\bsk-(?:proj-|ant-)?[A-Za-z0-9_\\-]{16,}\\b"),
                    "[REDACTED_API_KEY]"),
            new SecretRule(Pattern.compile("\\bgh[pousr]_[A-Za-z0-9]{20,}\\b"),
                    "[REDACTED_GH_TOKEN]"),
            new SecretRule(Pattern.compile("\\bAKIA[0-9A-Z]{16}\\b"),
                    "[REDACTED_AWS_KEY]"),
            new SecretRule(Pattern.compile("\\bAIza[0-9A-Za-z\\-_]{20,}\\b"),
                    "[REDACTED_GCP_KEY]"),
            new SecretRule(Pattern.compile("\\bxox[abpr]-[0-9A-Za-z\\-]{16,}\\b"),
                    "[REDACTED_SLACK_TOKEN]"),
            new SecretRule(Pattern.compile("\\beyJ[A-Za-z0-9_\\-]{10,}\\.eyJ[A-Za-z0-9_\\-]{10,}\\.[A-Za-z0-9_\\-]{8,}\\b"),
                    "[REDACTED_JWT]"),
            new SecretRule(Pattern.compile("(?i)\\b(token|api[_-]?key|secret|password|passwd|authorization)\\s*([:=])\\s*['\"]?([^\\s'\",;&]{8,})['\"]?"),
                    "$1$2[REDACTED]")
    );

    private record SecretRule(Pattern pattern, String replacement) {
    }

    public record SanitizedMessage(String role, String text) {
        public Map<String, Object> toWireMap() {
            return Map.of("role", role, "text", text);
        }
    }

    public record SanitizedTurn(
            String turnId,
            String status,
            String clientRequestId,
            List<String> toolCategories,
            long timestampMs,
            List<SanitizedMessage> messages
    ) {
        public String combinedAssistantText() {
            StringBuilder sb = new StringBuilder();
            for (SanitizedMessage msg : messages) {
                if ("assistant".equals(msg.role()) && msg.text() != null && !msg.text().isBlank()) {
                    if (sb.length() > 0) {
                        sb.append('\n');
                    }
                    sb.append(msg.text());
                }
            }
            return sb.toString();
        }

        public String combinedUserText() {
            StringBuilder sb = new StringBuilder();
            for (SanitizedMessage msg : messages) {
                if (("user".equals(msg.role()) || "system".equals(msg.role()))
                        && msg.text() != null && !msg.text().isBlank()) {
                    if (sb.length() > 0) {
                        sb.append('\n');
                    }
                    sb.append(msg.text());
                }
            }
            return sb.toString();
        }

        public Map<String, Object> toWireMap() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("turnId", turnId);
            m.put("status", status);
            if (clientRequestId != null && !clientRequestId.isBlank()) {
                m.put("clientRequestId", clientRequestId);
            }
            m.put("toolCategories", toolCategories);
            m.put("timestampMs", timestampMs);
            m.put("messages", messages.stream().map(SanitizedMessage::toWireMap).toList());
            return m;
        }
    }

    public record SanitizedHistory(
            SessionSource source,
            String nativeSessionId,
            String displayTitle,
            List<SanitizedTurn> turns
    ) {
        public Map<String, Object> toWireMap(String sessionChannel) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("type", "desktop_history");
            m.put("sessionChannel", sessionChannel);
            m.put("source", source.wireName());
            m.put("nativeSessionId", nativeSessionId);
            m.put("displayTitle", displayTitle);
            m.put("turns", turns.stream().map(SanitizedTurn::toWireMap).toList());
            return m;
        }
    }

    private DesktopContentSanitizer() {
    }

    public static String sanitizeText(String raw) {
        return sanitizeText(raw, DEFAULT_MAX_TEXT_LENGTH);
    }

    public static String sanitizeText(String raw, int maxLen) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        String text = raw;
        for (SecretRule rule : SECRET_RULES) {
            text = rule.pattern().matcher(text).replaceAll(rule.replacement());
        }
        text = text.trim();
        if (maxLen > 0 && text.length() > maxLen) {
            return text.substring(0, maxLen) + "…[truncated]";
        }
        return text;
    }

    public static String normalizeToolCategory(String rawType) {
        if (rawType == null || rawType.isBlank()) {
            return "tool";
        }
        String low = rawType.trim().toLowerCase(Locale.ROOT);
        if (low.contains("command") || low.contains("shell") || low.contains("exec") || low.contains("bash") || low.contains("terminal")) {
            return "command";
        }
        if (low.contains("file") || low.contains("edit") || low.contains("write") || low.contains("patch") || low.contains("read")) {
            return "file_change";
        }
        if (low.contains("mcp")) {
            return "mcp_tool";
        }
        if (low.contains("search") || low.contains("grep") || low.contains("find") || low.contains("web")) {
            return "search";
        }
        return "tool";
    }

    /**
     * Converts a Codex {@code thread/read} JSON payload into a strictly sanitized history view.
     */
    public static SanitizedHistory sanitizeCodexThread(JsonNode threadNode, String nativeThreadId, String fallbackTitle) {
        String title = extractSafeTitle(threadNode, fallbackTitle, nativeThreadId);
        List<SanitizedTurn> sanitizedTurns = new ArrayList<>();
        JsonNode turnsNode = threadNode == null ? null : threadNode.path("turns");
        if (turnsNode != null && turnsNode.isArray()) {
            int idx = 0;
            for (JsonNode turn : turnsNode) {
                idx++;
                String turnId = turn.path("id").asText("turn-" + idx);
                String status = normalizeStatus(turn.path("status").asText("unknown"));
                String clientReqId = firstNonBlank(
                        turn.path("clientUserMessageId").asText(null),
                        turn.path("clientRequestId").asText(null)
                );
                long ts = extractTimestamp(turn);
                List<SanitizedMessage> messages = new ArrayList<>();
                Set<String> tools = new LinkedHashSet<>();

                JsonNode items = turn.path("items");
                if (items != null && items.isArray()) {
                    for (JsonNode item : items) {
                        String itemType = item.path("type").asText("");
                        String itemTypeLow = itemType.toLowerCase(Locale.ROOT);

                        // Explicitly drop reasoning / thinking items
                        if (isReasoningType(itemTypeLow)) {
                            continue;
                        }
                        if (clientReqId == null) {
                            clientReqId = firstNonBlank(
                                    item.path("clientUserMessageId").asText(null),
                                    item.path("clientRequestId").asText(null),
                                    item.path("clientId").asText(null)
                            );
                        }
                        if ("usermessage".equals(itemTypeLow) || "user_message".equals(itemTypeLow)) {
                            String txt = extractVisibleText(item);
                            if (!txt.isEmpty()) {
                                messages.add(new SanitizedMessage("user", sanitizeText(txt)));
                            }
                        } else if ("agentmessage".equals(itemTypeLow) || "agent_message".equals(itemTypeLow)
                                || "assistantmessage".equals(itemTypeLow) || "assistant_message".equals(itemTypeLow)
                                || "final_answer".equals(itemTypeLow)) {
                            String txt = extractVisibleText(item);
                            if (!txt.isEmpty()) {
                                messages.add(new SanitizedMessage("assistant", sanitizeText(txt)));
                            }
                        } else if ("commandexecution".equals(itemTypeLow) || "command_execution".equals(itemTypeLow)
                                || "filechange".equals(itemTypeLow) || "file_change".equals(itemTypeLow)
                                || "mcptoolcall".equals(itemTypeLow) || "mcp_tool_call".equals(itemTypeLow)
                                || itemTypeLow.contains("tool") || itemTypeLow.contains("search")) {
                            tools.add(normalizeToolCategory(itemType));
                        }
                    }
                }
                sanitizedTurns.add(new SanitizedTurn(
                        turnId,
                        status,
                        clientReqId,
                        List.copyOf(tools),
                        ts,
                        List.copyOf(messages)
                ));
            }
        }
        return new SanitizedHistory(SessionSource.CODEX_DESKTOP, nativeThreadId, sanitizeText(title, 160), List.copyOf(sanitizedTurns));
    }

    /**
     * Strips forbidden keys recursively from arbitrary metadata maps before returning externally.
     */
    public static Map<String, Object> sanitizeMap(Map<String, ?> input) {
        Map<String, Object> out = new LinkedHashMap<>();
        if (input == null) {
            return out;
        }
        for (Map.Entry<String, ?> e : input.entrySet()) {
            String key = e.getKey();
            if (key == null || FORBIDDEN_FIELD_NAMES.contains(key.toLowerCase(Locale.ROOT))) {
                continue;
            }
            Object val = e.getValue();
            if (val instanceof String s) {
                out.put(key, sanitizeText(s));
            } else if (val instanceof Map<?, ?> sub) {
                Map<String, Object> converted = new LinkedHashMap<>();
                sub.forEach((k, v) -> converted.put(String.valueOf(k), v));
                out.put(key, sanitizeMap(converted));
            } else if (val instanceof Number || val instanceof Boolean || val == null) {
                out.put(key, val);
            }
        }
        return out;
    }

    public static boolean isReasoningType(String typeLower) {
        return typeLower.contains("reasoning") || typeLower.contains("thinking") || typeLower.equals("thought");
    }

    public static String extractVisibleText(JsonNode node) {
        if (node == null || node.isNull()) {
            return "";
        }
        if (node.isTextual()) {
            return node.asText();
        }
        if (node.has("text") && node.get("text").isTextual()) {
            return node.get("text").asText();
        }
        if (node.has("message") && node.get("message").isTextual()) {
            return node.get("message").asText();
        }
        JsonNode content = node.get("content");
        if (content != null) {
            if (content.isTextual()) {
                return content.asText();
            }
            if (content.isArray()) {
                StringBuilder sb = new StringBuilder();
                for (JsonNode part : content) {
                    String partType = part.path("type").asText("").toLowerCase(Locale.ROOT);
                    if (isReasoningType(partType) || partType.contains("tool")) {
                        continue;
                    }
                    String t = part.has("text") && part.get("text").isTextual()
                            ? part.get("text").asText()
                            : (part.isTextual() ? part.asText() : "");
                    if (!t.isBlank()) {
                        if (sb.length() > 0) {
                            sb.append('\n');
                        }
                        sb.append(t);
                    }
                }
                return sb.toString();
            }
        }
        return "";
    }

    private static String extractSafeTitle(JsonNode threadNode, String fallbackTitle, String nativeId) {
        if (threadNode != null) {
            String candidate = firstNonBlank(
                    threadNode.path("title").asText(null),
                    threadNode.path("name").asText(null),
                    threadNode.path("preview").asText(null)
            );
            if (candidate != null) {
                return candidate.length() > 120 ? candidate.substring(0, 120) : candidate;
            }
        }
        return (fallbackTitle != null && !fallbackTitle.isBlank()) ? fallbackTitle : nativeId;
    }

    private static String normalizeStatus(String raw) {
        if (raw == null || raw.isBlank()) {
            return "unknown";
        }
        return raw.trim().toLowerCase(Locale.ROOT);
    }

    private static long extractTimestamp(JsonNode node) {
        for (String field : List.of("updatedAt", "createdAt", "completedAt", "timestamp", "ts")) {
            JsonNode n = node.get(field);
            if (n != null && n.isNumber()) {
                long v = n.asLong();
                return v < 10_000_000_000L ? v * 1_000L : v;
            }
        }
        return System.currentTimeMillis();
    }

    private static String firstNonBlank(String... candidates) {
        for (String c : candidates) {
            if (c != null && !c.isBlank()) {
                return c.trim();
            }
        }
        return null;
    }
}

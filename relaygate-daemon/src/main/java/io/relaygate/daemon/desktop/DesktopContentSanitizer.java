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
    public static final int FULL_TRANSPARENCY_MAX_TEXT_LENGTH = 64_000;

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

    public record SanitizedStep(
            String kind,
            String title,
            String detail,
            String status,
            String output
    ) {
        public Map<String, Object> toWireMap() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("kind", kind);
            m.put("title", title);
            if (detail != null && !detail.isBlank()) {
                m.put("detail", detail);
            }
            if (status != null && !status.isBlank()) {
                m.put("status", status);
            }
            if (output != null && !output.isBlank()) {
                m.put("output", output);
            }
            return m;
        }
    }

    public record SanitizedTurn(
            String turnId,
            String status,
            String clientRequestId,
            List<String> toolCategories,
            long timestampMs,
            List<SanitizedMessage> messages,
            List<SanitizedStep> steps
    ) {
        public SanitizedTurn(
                String turnId,
                String status,
                String clientRequestId,
                List<String> toolCategories,
                long timestampMs,
                List<SanitizedMessage> messages
        ) {
            this(turnId, status, clientRequestId, toolCategories, timestampMs, messages, List.of());
        }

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
            if (steps != null && !steps.isEmpty()) {
                m.put("steps", steps.stream().map(SanitizedStep::toWireMap).toList());
            }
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
            return toWireMapPage(sessionChannel, turns.size(), null, false);
        }

        public Map<String, Object> toWireMapPage(String sessionChannel,
                                                 int pageSize,
                                                 Integer beforeIndex,
                                                 boolean liveUpdate) {
            int total = turns.size();
            int safeLimit = pageSize <= 0 ? Math.max(total, 1) : Math.min(pageSize, 50);
            int end = beforeIndex == null ? total : Math.max(0, Math.min(beforeIndex, total));
            int start = Math.max(0, end - safeLimit);
            List<SanitizedTurn> slice = turns.subList(start, end);

            Map<String, Object> m = new LinkedHashMap<>();
            m.put("type", "desktop_history");
            m.put("sessionChannel", sessionChannel);
            m.put("source", source.wireName());
            m.put("nativeSessionId", nativeSessionId);
            m.put("displayTitle", displayTitle);
            m.put("turns", slice.stream().map(SanitizedTurn::toWireMap).toList());
            m.put("totalTurns", total);
            m.put("startIndex", start);
            m.put("endIndex", end);
            m.put("hasMore", start > 0);
            m.put("pageSize", safeLimit);
            m.put("liveUpdate", liveUpdate);
            if (!turns.isEmpty()) {
                m.put("latestStatus", turns.get(total - 1).status());
            }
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

    public static String truncateRaw(String raw, int maxLen) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        String text = raw.trim();
        if (maxLen > 0 && text.length() > maxLen) {
            return text.substring(0, maxLen) + "…[truncated]";
        }
        return text;
    }

    /**
     * Converts a Codex {@code thread/read} JSON payload into a strictly sanitized history view.
     */
    public static SanitizedHistory sanitizeCodexThread(JsonNode threadNode, String nativeThreadId, String fallbackTitle) {
        return sanitizeCodexThread(threadNode, nativeThreadId, fallbackTitle, false);
    }

    /**
     * Converts a Codex {@code thread/read} JSON payload into a history view.
     * When {@code fullTransparency} is true (personal self-hosted mode), preserves reasoning summaries,
     * executed commands, file changes, and concise tool outputs for desktop-parity observability.
     */
    public static SanitizedHistory sanitizeCodexThread(JsonNode threadNode,
                                                       String nativeThreadId,
                                                       String fallbackTitle,
                                                       boolean fullTransparency) {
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
                List<SanitizedStep> steps = new ArrayList<>();
                Set<String> tools = new LinkedHashSet<>();

                JsonNode items = turn.path("items");
                if (items != null && items.isArray()) {
                    for (JsonNode item : items) {
                        String itemType = item.path("type").asText("");
                        String itemTypeLow = itemType.toLowerCase(Locale.ROOT);

                        if (isReasoningType(itemTypeLow)) {
                            if (fullTransparency) {
                                String thought = extractReasoningText(item);
                                if (!thought.isBlank()) {
                                    steps.add(new SanitizedStep("thinking", "思考过程", truncateRaw(thought, 4_000), "done", null));
                                }
                            }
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
                                messages.add(new SanitizedMessage("user",
                                        fullTransparency ? truncateRaw(txt, FULL_TRANSPARENCY_MAX_TEXT_LENGTH) : sanitizeText(txt)));
                            }
                        } else if ("agentmessage".equals(itemTypeLow) || "agent_message".equals(itemTypeLow)
                                || "assistantmessage".equals(itemTypeLow) || "assistant_message".equals(itemTypeLow)
                                || "final_answer".equals(itemTypeLow)) {
                            String txt = extractVisibleText(item);
                            if (!txt.isEmpty()) {
                                messages.add(new SanitizedMessage("assistant",
                                        fullTransparency ? truncateRaw(txt, FULL_TRANSPARENCY_MAX_TEXT_LENGTH) : sanitizeText(txt)));
                            }
                        } else if ("commandexecution".equals(itemTypeLow) || "command_execution".equals(itemTypeLow)
                                || "filechange".equals(itemTypeLow) || "file_change".equals(itemTypeLow)
                                || "mcptoolcall".equals(itemTypeLow) || "mcp_tool_call".equals(itemTypeLow)
                                || itemTypeLow.contains("tool") || itemTypeLow.contains("search")) {
                            String category = normalizeToolCategory(itemType);
                            tools.add(category);
                            if (fullTransparency) {
                                steps.add(buildCodexToolStep(item, itemTypeLow, category));
                            }
                        }
                    }
                }
                sanitizedTurns.add(new SanitizedTurn(
                        turnId,
                        status,
                        clientReqId,
                        List.copyOf(tools),
                        ts,
                        List.copyOf(messages),
                        List.copyOf(steps)
                ));
            }
        }
        return new SanitizedHistory(SessionSource.CODEX_DESKTOP, nativeThreadId,
                fullTransparency ? truncateRaw(title, 160) : sanitizeText(title, 160), List.copyOf(sanitizedTurns));
    }

    private static String extractReasoningText(JsonNode item) {
        StringBuilder sb = new StringBuilder();
        JsonNode summary = item.get("summary");
        if (summary != null) {
            if (summary.isTextual()) {
                sb.append(summary.asText());
            } else if (summary.isArray()) {
                for (JsonNode s : summary) {
                    String t = s.isTextual() ? s.asText() : s.path("text").asText("");
                    if (!t.isBlank()) {
                        if (sb.length() > 0) sb.append('\n');
                        sb.append(t);
                    }
                }
            }
        }
        if (sb.length() == 0) {
            String direct = extractVisibleText(item);
            if (!direct.isBlank()) {
                sb.append(direct);
            }
        }
        return sb.toString().trim();
    }

    private static SanitizedStep buildCodexToolStep(JsonNode item, String itemTypeLow, String category) {
        String st = normalizeStatus(item.path("status").asText("completed"));
        if ("commandexecution".equals(itemTypeLow) || "command_execution".equals(itemTypeLow)) {
            String cmd = item.path("command").asText("command");
            String exit = item.hasNonNull("exitCode") ? "exit " + item.path("exitCode").asText() : st;
            String out = truncateRaw(firstNonBlank(item.path("aggregatedOutput").asText(null), item.path("stdout").asText(null)), 2_000);
            return new SanitizedStep("command", truncateRaw(cmd, 300), exit, st, out.isBlank() ? null : out);
        }
        if ("filechange".equals(itemTypeLow) || "file_change".equals(itemTypeLow)) {
            StringBuilder files = new StringBuilder();
            JsonNode changes = item.path("changes");
            if (changes.isArray()) {
                for (JsonNode c : changes) {
                    String p = firstNonBlank(c.path("path").asText(null), c.path("file").asText(null));
                    if (p != null) {
                        if (files.length() > 0) files.append(", ");
                        files.append(p);
                    }
                }
            }
            String title = files.length() > 0 ? "修改文件: " + truncateRaw(files.toString(), 240) : "修改文件";
            return new SanitizedStep("file_change", title, null, st, null);
        }
        if ("mcptoolcall".equals(itemTypeLow) || "mcp_tool_call".equals(itemTypeLow)) {
            String srv = item.path("server").asText("");
            String tool = item.path("tool").asText("mcp_tool");
            String title = srv.isBlank() ? tool : (srv + " / " + tool);
            String args = item.hasNonNull("arguments") ? truncateRaw(item.path("arguments").toString(), 300) : null;
            return new SanitizedStep("mcp_tool", title, args, st, null);
        }
        if (itemTypeLow.contains("search")) {
            String query = item.path("query").asText("");
            return new SanitizedStep("search", query.isBlank() ? "搜索" : "搜索: " + truncateRaw(query, 240), null, st, null);
        }
        return new SanitizedStep(category, itemTypeLow, null, st, null);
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

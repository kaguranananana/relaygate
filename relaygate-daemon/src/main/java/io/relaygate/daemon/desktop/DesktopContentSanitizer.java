package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.*;
import java.util.regex.Pattern;

/** Privacy sanitizer for native desktop session content (strips reasoning, raw commands/outputs, and secrets). */
public final class DesktopContentSanitizer {

    public static final int DEFAULT_MAX_TEXT_LENGTH = 8_000;
    public static final int FULL_TRANSPARENCY_MAX_TEXT_LENGTH = 64_000;

    private static final Set<String> FORBIDDEN_FIELD_NAMES = Set.of(
            "reasoning", "thinking", "thought", "thoughts", "chainofthought", "chain_of_thought",
            "internalreasoning", "internal_reasoning", "reasoningcontent", "reasoning_content",
            "summaryreasoning", "summary_reasoning", "command", "commandline", "command_line",
            "args", "argv", "arguments", "script", "stdout", "stderr", "output",
            "aggregatedoutput", "aggregated_output", "tooloutput", "tool_output",
            "rawoutput", "raw_output", "filecontent", "file_content", "diff", "patch", "changes");

    private record SecretRule(Pattern pattern, String replacement) {}
    private static final List<SecretRule> SECRET_RULES = List.of(
            new SecretRule(Pattern.compile("-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\\s\\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----"), "[REDACTED_PRIVATE_KEY]"),
            new SecretRule(Pattern.compile("\\bBearer\\s+[A-Za-z0-9._\\-+/=]{12,}", Pattern.CASE_INSENSITIVE), "Bearer [REDACTED]"),
            new SecretRule(Pattern.compile("\\bsk-(?:proj-|ant-)?[A-Za-z0-9_\\-]{16,}\\b"), "[REDACTED_API_KEY]"),
            new SecretRule(Pattern.compile("\\bgh[pousr]_[A-Za-z0-9]{20,}\\b"), "[REDACTED_GH_TOKEN]"),
            new SecretRule(Pattern.compile("\\bAKIA[0-9A-Z]{16}\\b"), "[REDACTED_AWS_KEY]"),
            new SecretRule(Pattern.compile("\\bAIza[0-9A-Za-z\\-_]{20,}\\b"), "[REDACTED_GCP_KEY]"),
            new SecretRule(Pattern.compile("\\bxox[abpr]-[0-9A-Za-z\\-]{16,}\\b"), "[REDACTED_SLACK_TOKEN]"),
            new SecretRule(Pattern.compile("\\beyJ[A-Za-z0-9_\\-]{10,}\\.eyJ[A-Za-z0-9_\\-]{10,}\\.[A-Za-z0-9_\\-]{8,}\\b"), "[REDACTED_JWT]"),
            new SecretRule(Pattern.compile("(?i)\\b(token|api[_-]?key|secret|password|passwd|authorization)\\s*([:=])\\s*['\"]?([^\\s'\",;&]{8,})['\"]?"), "$1$2[REDACTED]"));

    public record SanitizedMessage(String role, String text) {
        public Map<String, Object> toWireMap() { return Map.of("role", role, "text", text); }
    }

    public record SanitizedStep(String kind, String title, String detail, String status, String output) {
        public Map<String, Object> toWireMap() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("kind", kind); m.put("title", title);
            if (detail != null && !detail.isBlank()) m.put("detail", detail);
            if (status != null && !status.isBlank()) m.put("status", status);
            if (output != null && !output.isBlank()) m.put("output", output);
            return m;
        }
    }

    public record SanitizedTurn(String turnId, String status, String clientRequestId, List<String> toolCategories,
                                long timestampMs, List<SanitizedMessage> messages, List<SanitizedStep> steps) {
        public SanitizedTurn(String turnId, String status, String clientRequestId, List<String> toolCategories,
                             long timestampMs, List<SanitizedMessage> messages) {
            this(turnId, status, clientRequestId, toolCategories, timestampMs, messages, List.of());
        }
        public String combinedAssistantText() { return joinRole("assistant"); }
        public String combinedUserText() { return joinRoles("user", "system"); }
        private String joinRole(String role) { return joinRoles(role); }
        private String joinRoles(String... roles) {
            StringBuilder sb = new StringBuilder();
            for (SanitizedMessage m : messages) {
                if (m.text() != null && !m.text().isBlank() && Arrays.asList(roles).contains(m.role())) {
                    if (sb.length() > 0) sb.append('\n');
                    sb.append(m.text());
                }
            }
            return sb.toString();
        }
        public Map<String, Object> toWireMap() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("turnId", turnId); m.put("status", status);
            if (clientRequestId != null && !clientRequestId.isBlank()) m.put("clientRequestId", clientRequestId);
            m.put("toolCategories", toolCategories); m.put("timestampMs", timestampMs);
            m.put("messages", messages.stream().map(SanitizedMessage::toWireMap).toList());
            if (steps != null && !steps.isEmpty()) m.put("steps", steps.stream().map(SanitizedStep::toWireMap).toList());
            return m;
        }
    }

    public record SanitizedHistory(SessionSource source, String nativeSessionId, String displayTitle, List<SanitizedTurn> turns) {
        public Map<String, Object> toWireMap(String sessionChannel) { return toWireMapPage(sessionChannel, turns.size(), null, false); }
        public Map<String, Object> toWireMapPage(String sessionChannel, int pageSize, Integer beforeIndex, boolean liveUpdate) {
            int total = turns.size();
            int limit = pageSize <= 0 ? Math.max(total, 1) : Math.min(pageSize, 50);
            int end = beforeIndex == null ? total : Math.max(0, Math.min(beforeIndex, total));
            int start = Math.max(0, end - limit);
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("type", "desktop_history"); m.put("sessionChannel", sessionChannel);
            m.put("source", source.wireName()); m.put("nativeSessionId", nativeSessionId); m.put("displayTitle", displayTitle);
            m.put("turns", turns.subList(start, end).stream().map(SanitizedTurn::toWireMap).toList());
            m.put("totalTurns", total); m.put("startIndex", start); m.put("endIndex", end);
            m.put("hasMore", start > 0); m.put("pageSize", limit); m.put("liveUpdate", liveUpdate);
            if (!turns.isEmpty()) m.put("latestStatus", turns.get(total - 1).status());
            return m;
        }
    }

    private DesktopContentSanitizer() {}

    public static String sanitizeText(String raw) { return sanitizeText(raw, DEFAULT_MAX_TEXT_LENGTH); }
    public static String sanitizeText(String raw, int maxLen) {
        if (raw == null || raw.isEmpty()) return "";
        String text = raw;
        for (SecretRule rule : SECRET_RULES) text = rule.pattern().matcher(text).replaceAll(rule.replacement());
        return truncateRaw(text, maxLen);
    }

    public static String truncateRaw(String raw, int maxLen) {
        if (raw == null || raw.isEmpty()) return "";
        String text = raw.trim();
        return (maxLen > 0 && text.length() > maxLen) ? text.substring(0, maxLen) + "…[truncated]" : text;
    }

    public static String normalizeToolCategory(String rawType) {
        if (rawType == null || rawType.isBlank()) return "tool";
        String low = rawType.trim().toLowerCase(Locale.ROOT);
        if (low.contains("command") || low.contains("shell") || low.contains("exec") || low.contains("bash") || low.contains("terminal")) return "command";
        if (low.contains("file") || low.contains("edit") || low.contains("write") || low.contains("patch") || low.contains("read")) return "file_change";
        if (low.contains("mcp")) return "mcp_tool";
        if (low.contains("search") || low.contains("grep") || low.contains("find") || low.contains("web")) return "search";
        return "tool";
    }

    public static SanitizedHistory sanitizeCodexThread(JsonNode threadNode, String nativeThreadId, String fallbackTitle) {
        return sanitizeCodexThread(threadNode, nativeThreadId, fallbackTitle, false);
    }

    public static SanitizedHistory sanitizeCodexThread(JsonNode threadNode, String nativeThreadId, String fallbackTitle, boolean fullTransparency) {
        String title = threadNode != null ? DesktopBridgeSupport.firstNonBlank(
                threadNode.path("title").asText(null), threadNode.path("name").asText(null), threadNode.path("preview").asText(null)) : null;
        if (title != null && title.length() > 120) title = title.substring(0, 120);
        if (title == null) title = (fallbackTitle != null && !fallbackTitle.isBlank()) ? fallbackTitle : nativeThreadId;

        List<SanitizedTurn> turns = new ArrayList<>();
        JsonNode turnsNode = threadNode == null ? null : threadNode.path("turns");
        if (turnsNode != null && turnsNode.isArray()) {
            int idx = 0;
            for (JsonNode turn : turnsNode) {
                idx++;
                String turnId = turn.path("id").asText("turn-" + idx);
                String status = normalizeStatus(turn.path("status").asText("unknown"));
                String reqId = DesktopBridgeSupport.firstNonBlank(turn.path("clientUserMessageId").asText(null), turn.path("clientRequestId").asText(null));
                long ts = DesktopBridgeSupport.extractTs(turn, System.currentTimeMillis(), "updatedAt", "createdAt", "completedAt", "timestamp", "ts");
                List<SanitizedMessage> messages = new ArrayList<>();
                List<SanitizedStep> steps = new ArrayList<>();
                Set<String> tools = new LinkedHashSet<>();
                JsonNode items = turn.path("items");
                if (items != null && items.isArray()) {
                    for (JsonNode item : items) {
                        String low = item.path("type").asText("").toLowerCase(Locale.ROOT);
                        if (isReasoningType(low)) {
                            if (fullTransparency) {
                                String thought = extractReasoningText(item);
                                if (!thought.isBlank()) steps.add(new SanitizedStep("thinking", "思考过程", truncateRaw(thought, 4_000), "done", null));
                            }
                            continue;
                        }
                        if (reqId == null) reqId = DesktopBridgeSupport.firstNonBlank(
                                item.path("clientUserMessageId").asText(null), item.path("clientRequestId").asText(null), item.path("clientId").asText(null));
                        if ("usermessage".equals(low) || "user_message".equals(low)) {
                            addMsg(messages, "user", extractVisibleText(item), fullTransparency);
                        } else if ("agentmessage".equals(low) || "agent_message".equals(low) || "assistantmessage".equals(low)
                                || "assistant_message".equals(low) || "final_answer".equals(low)) {
                            addMsg(messages, "assistant", extractVisibleText(item), fullTransparency);
                        } else if ("commandexecution".equals(low) || "command_execution".equals(low) || "filechange".equals(low)
                                || "file_change".equals(low) || "mcptoolcall".equals(low) || "mcp_tool_call".equals(low)
                                || low.contains("tool") || low.contains("search")) {
                            String cat = normalizeToolCategory(low);
                            tools.add(cat);
                            if (fullTransparency) steps.add(buildCodexToolStep(item, low, cat));
                        }
                    }
                }
                turns.add(new SanitizedTurn(turnId, status, reqId, List.copyOf(tools), ts, List.copyOf(messages), List.copyOf(steps)));
            }
        }
        return new SanitizedHistory(SessionSource.CODEX_DESKTOP, nativeThreadId,
                fullTransparency ? truncateRaw(title, 160) : sanitizeText(title, 160), List.copyOf(turns));
    }

    private static void addMsg(List<SanitizedMessage> list, String role, String raw, boolean full) {
        if (!raw.isEmpty()) list.add(new SanitizedMessage(role, full ? truncateRaw(raw, FULL_TRANSPARENCY_MAX_TEXT_LENGTH) : sanitizeText(raw)));
    }

    private static String extractReasoningText(JsonNode item) {
        StringBuilder sb = new StringBuilder();
        JsonNode summary = item.get("summary");
        if (summary != null) {
            if (summary.isTextual()) sb.append(summary.asText());
            else if (summary.isArray()) {
                for (JsonNode s : summary) {
                    String t = s.isTextual() ? s.asText() : s.path("text").asText("");
                    if (!t.isBlank()) { if (sb.length() > 0) sb.append('\n'); sb.append(t); }
                }
            }
        }
        if (sb.length() == 0) sb.append(extractVisibleText(item));
        return sb.toString().trim();
    }

    private static SanitizedStep buildCodexToolStep(JsonNode item, String low, String cat) {
        String st = normalizeStatus(item.path("status").asText("completed"));
        if ("commandexecution".equals(low) || "command_execution".equals(low)) {
            String exit = item.hasNonNull("exitCode") ? "exit " + item.path("exitCode").asText() : st;
            String out = truncateRaw(DesktopBridgeSupport.firstNonBlank(item.path("aggregatedOutput").asText(null), item.path("stdout").asText(null)), 2_000);
            return new SanitizedStep("command", truncateRaw(item.path("command").asText("command"), 300), exit, st, out.isBlank() ? null : out);
        }
        if ("filechange".equals(low) || "file_change".equals(low)) {
            StringBuilder files = new StringBuilder();
            if (item.path("changes").isArray()) {
                for (JsonNode c : item.path("changes")) {
                    String p = DesktopBridgeSupport.firstNonBlank(c.path("path").asText(null), c.path("file").asText(null));
                    if (p != null) { if (files.length() > 0) files.append(", "); files.append(p); }
                }
            }
            return new SanitizedStep("file_change", files.length() > 0 ? "修改文件: " + truncateRaw(files.toString(), 240) : "修改文件", null, st, null);
        }
        if ("mcptoolcall".equals(low) || "mcp_tool_call".equals(low)) {
            String srv = item.path("server").asText(""), tool = item.path("tool").asText("mcp_tool");
            return new SanitizedStep("mcp_tool", srv.isBlank() ? tool : srv + " / " + tool,
                    item.hasNonNull("arguments") ? truncateRaw(item.path("arguments").toString(), 300) : null, st, null);
        }
        if (low.contains("search")) {
            String q = item.path("query").asText("");
            return new SanitizedStep("search", q.isBlank() ? "搜索" : "搜索: " + truncateRaw(q, 240), null, st, null);
        }
        return new SanitizedStep(cat, low, null, st, null);
    }

    public static Map<String, Object> sanitizeMap(Map<String, ?> input) {
        Map<String, Object> out = new LinkedHashMap<>();
        if (input == null) return out;
        input.forEach((k, v) -> {
            if (k == null || FORBIDDEN_FIELD_NAMES.contains(k.toLowerCase(Locale.ROOT))) return;
            if (v instanceof String s) out.put(k, sanitizeText(s));
            else if (v instanceof Map<?, ?> sub) {
                Map<String, Object> conv = new LinkedHashMap<>();
                sub.forEach((sk, sv) -> conv.put(String.valueOf(sk), sv));
                out.put(k, sanitizeMap(conv));
            } else if (v instanceof Number || v instanceof Boolean || v == null) out.put(k, v);
        });
        return out;
    }

    public static boolean isReasoningType(String typeLower) {
        return typeLower.contains("reasoning") || typeLower.contains("thinking") || typeLower.equals("thought");
    }

    public static String extractVisibleText(JsonNode node) {
        if (node == null || node.isNull()) return "";
        if (node.isTextual()) return node.asText();
        if (node.has("text") && node.get("text").isTextual()) return node.get("text").asText();
        if (node.has("message") && node.get("message").isTextual()) return node.get("message").asText();
        JsonNode content = node.get("content");
        if (content == null) return "";
        if (content.isTextual()) return content.asText();
        if (!content.isArray()) return "";
        StringBuilder sb = new StringBuilder();
        for (JsonNode part : content) {
            String pt = part.path("type").asText("").toLowerCase(Locale.ROOT);
            if (isReasoningType(pt) || pt.contains("tool")) continue;
            String t = (part.has("text") && part.get("text").isTextual()) ? part.get("text").asText() : (part.isTextual() ? part.asText() : "");
            if (!t.isBlank()) { if (sb.length() > 0) sb.append('\n'); sb.append(t); }
        }
        return sb.toString();
    }

    private static String normalizeStatus(String raw) {
        return (raw == null || raw.isBlank()) ? "unknown" : raw.trim().toLowerCase(Locale.ROOT);
    }
}

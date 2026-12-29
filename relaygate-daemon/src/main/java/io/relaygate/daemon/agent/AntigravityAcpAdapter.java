package io.relaygate.daemon.agent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.protocol.ChannelName;

import java.io.File;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Managed {@code agy acp --stdio --disable-telemetry} adapter (Antigravity ACP v1).
 *
 * <p>Never passes {@code --dangerously-skip-permissions} and never attaches existing desktop
 * conversations.</p>
 */
public class AntigravityAcpAdapter implements AgentAdapter {

    private static final Set<String> CAPABILITIES = Set.of(
            "new_session",
            "resume_session",
            "prompt",
            "interrupt",
            "approval"
    );

    private static final Map<String, Object> BOUNDARIES = Map.of(
            "attachDesktopActive", false,
            "steer", false,
            "autoApprove", false,
            "note", "Managed independent ACP sessions only; --dangerously-skip-permissions is never used."
    );

    private final File workDir;
    private final String agyBinary;
    private final ObjectMapper mapper;
    private final ApprovalRegistry approvalRegistry;
    private final ConcurrentHashMap<String, SessionState> sessions = new ConcurrentHashMap<>();
    private volatile List<Map<String, Object>> cachedModels = List.of();
    private volatile long cachedModelsAtMs = 0L;

    private static final class SessionState {
        final ChannelName channel;
        final JsonRpcStdioClient client;
        final String sessionId;
        final String cwd;
        volatile String activeModel;
        volatile String activeRunId;
        volatile String activeCorrelationId;
        volatile long activeRequestedAtMs;
        volatile boolean firstDeltaSent;
        volatile EventSink sink;
        final AtomicBoolean closed = new AtomicBoolean(false);

        SessionState(ChannelName channel, JsonRpcStdioClient client, String sessionId, String cwd) {
            this.channel = channel;
            this.client = client;
            this.sessionId = sessionId;
            this.cwd = cwd;
        }
    }

    public AntigravityAcpAdapter(File workDir, ObjectMapper mapper, ApprovalRegistry approvalRegistry) {
        this(workDir, System.getenv().getOrDefault("RELAYGATE_AGY_BIN", "agy"), mapper, approvalRegistry);
    }

    public AntigravityAcpAdapter(File workDir, String agyBinary, ObjectMapper mapper, ApprovalRegistry approvalRegistry) {
        this.workDir = workDir;
        this.agyBinary = agyBinary;
        this.mapper = mapper;
        this.approvalRegistry = approvalRegistry;
    }

    @Override
    public String engine() {
        return "antigravity";
    }

    @Override
    public Set<String> capabilities() {
        return CAPABILITIES;
    }

    @Override
    public Map<String, Object> boundaries() {
        return BOUNDARIES;
    }

    @Override
    public List<Map<String, Object>> listModels() {
        long now = System.currentTimeMillis();
        if (!cachedModels.isEmpty() && now - cachedModelsAtMs < 300_000L) {
            return cachedModels;
        }
        try {
            Process proc = new ProcessBuilder(agyBinary, "models")
                    .directory(workDir)
                    .redirectErrorStream(true)
                    .start();
            StringBuilder raw = new StringBuilder();
            try (java.io.BufferedReader br = new java.io.BufferedReader(
                    new java.io.InputStreamReader(proc.getInputStream(), java.nio.charset.StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    raw.append(line).append('\n');
                }
            }
            proc.waitFor(10, java.util.concurrent.TimeUnit.SECONDS);
            proc.destroyForcibly();
            List<Map<String, Object>> out = parseAgyModelsOutput(raw.toString());
            if (!out.isEmpty()) {
                cachedModels = List.copyOf(out);
                cachedModelsAtMs = now;
            }
            return cachedModels;
        } catch (Exception e) {
            return cachedModels;
        }
    }

    static List<Map<String, Object>> parseAgyModelsOutput(String rawOutput) {
        if (rawOutput == null || rawOutput.isBlank()) {
            return List.of();
        }
        java.util.regex.Pattern ansi = java.util.regex.Pattern.compile("\\u001B\\[[;\\d]*[ -/]*[@-~]");
        java.util.regex.Pattern rowPattern = java.util.regex.Pattern.compile("^([A-Za-z0-9._-]+)(?:\\t|\\s{2,})(.+)$");
        java.util.regex.Pattern effortSuffix = java.util.regex.Pattern.compile("^(.*?)\\s*\\((Low|Medium|High|XHigh|Max)\\)\\s*$",
                java.util.regex.Pattern.CASE_INSENSITIVE);
        List<String> effortOrder = List.of("low", "medium", "high", "xhigh", "max");

        final class Group {
            final String baseName;
            final Map<String, String> effortToModelId = new LinkedHashMap<>();
            String standaloneId;
            Group(String baseName) {
                this.baseName = baseName;
            }
        }
        Map<String, Group> groups = new LinkedHashMap<>();

        String cleaned = ansi.matcher(rawOutput).replaceAll("");
        for (String line : cleaned.split("\\R")) {
            // Strip spinner carriage-return prefixes if present
            int cr = line.lastIndexOf('\r');
            String trimmed = (cr >= 0 ? line.substring(cr + 1) : line).trim();
            if (trimmed.isEmpty() || trimmed.toLowerCase(java.util.Locale.ROOT).startsWith("fetching")) {
                continue;
            }
            java.util.regex.Matcher m = rowPattern.matcher(trimmed);
            if (!m.matches()) {
                continue;
            }
            String id = m.group(1).trim();
            String displayName = m.group(2).trim();
            java.util.regex.Matcher em = effortSuffix.matcher(displayName);
            if (em.matches()) {
                String baseName = em.group(1).trim();
                String effort = em.group(2).trim().toLowerCase(java.util.Locale.ROOT);
                Group g = groups.computeIfAbsent(baseName, Group::new);
                g.effortToModelId.put(effort, id);
            } else {
                Group g = groups.computeIfAbsent(displayName, Group::new);
                g.standaloneId = id;
            }
        }

        List<Map<String, Object>> out = new java.util.ArrayList<>();
        for (Group g : groups.values()) {
            Map<String, Object> entry = new LinkedHashMap<>();
            if (!g.effortToModelId.isEmpty()) {
                List<String> sortedEfforts = new java.util.ArrayList<>();
                for (String e : effortOrder) {
                    if (g.effortToModelId.containsKey(e)) {
                        sortedEfforts.add(e);
                    }
                }
                for (String e : g.effortToModelId.keySet()) {
                    if (!sortedEfforts.contains(e)) {
                        sortedEfforts.add(e);
                    }
                }
                String defaultEffort = sortedEfforts.contains("medium") ? "medium"
                        : (sortedEfforts.contains("high") ? "high" : sortedEfforts.get(0));
                String defaultModelId = g.effortToModelId.get(defaultEffort);
                entry.put("id", defaultModelId);
                entry.put("name", g.baseName);
                entry.put("efforts", List.copyOf(sortedEfforts));
                entry.put("defaultEffort", defaultEffort);
                entry.put("effortModelMap", Map.copyOf(g.effortToModelId));
            } else if (g.standaloneId != null) {
                entry.put("id", g.standaloneId);
                entry.put("name", g.baseName);
                entry.put("efforts", List.of());
            } else {
                continue;
            }
            out.add(entry);
        }
        return out;
    }

    @Override
    public void startTurn(TurnRequest request, EventSink sink) {
        try {
            SessionState state = getOrCreateSession(request, sink);
            state.sink = sink;
            state.activeRunId = request.runId();
            state.activeCorrelationId = request.correlationId();
            state.activeRequestedAtMs = request.requestedAtMs();
            state.firstDeltaSent = false;

            sink.emit(request.sessionChannel(), "start-" + request.runId(),
                    orderedMap("type", "start", "engine", engine(), "runId", request.runId(),
                            "threadId", state.sessionId, "command", request.content()),
                    Map.of("engine", engine(), "runId", request.runId(),
                            "correlationId", request.correlationId(),
                            "requestAtMs", request.requestedAtMs()));

            String resolvedModel = resolveModelId(request.model(), request.reasoningEffort());
            if (resolvedModel != null && !resolvedModel.isBlank()
                    && !resolvedModel.equals(state.activeModel)) {
                try {
                    state.client.requestSync("session/set_model", Map.of(
                            "sessionId", state.sessionId,
                            "modelId", resolvedModel
                    ), 10);
                    state.activeModel = resolvedModel;
                } catch (Exception modelErr) {
                    sink.emit(request.sessionChannel(), "err-" + UUID.randomUUID(),
                            orderedMap("type", "error", "engine", engine(), "runId", request.runId(),
                                    "message", "failed to switch model to " + resolvedModel + ": " + modelErr.getMessage()),
                            Map.of("engine", engine(), "runId", request.runId(), "correlationId", request.correlationId()));
                    return;
                }
            }

            JsonNode result = state.client.requestSync("session/prompt", Map.of(
                    "sessionId", state.sessionId,
                    "prompt", List.of(Map.of("type", "text", "text", request.content()))
            ), 120);
            String stopReason = result == null ? "end_turn" : result.path("stopReason").asText("end_turn");
            int exitCode = "cancelled".equalsIgnoreCase(stopReason) ? 130 : 0;
            sink.emit(request.sessionChannel(), "done-" + request.runId(),
                    orderedMap("type", "exit", "engine", engine(), "runId", request.runId(),
                            "status", stopReason, "exitCode", exitCode, "threadId", state.sessionId),
                    Map.of("engine", engine(), "runId", request.runId(),
                            "correlationId", request.correlationId(),
                            "completedAtMs", System.currentTimeMillis()));
        } catch (Exception e) {
            sink.emit(request.sessionChannel(), "err-" + UUID.randomUUID(),
                    orderedMap("type", "error", "engine", engine(), "runId", request.runId(),
                            "message", String.valueOf(e.getMessage())),
                    Map.of("engine", engine(), "runId", request.runId(), "correlationId", request.correlationId()));
        }
    }

    @Override
    public void interrupt(ChannelName sessionChannel, String runId) {
        SessionState state = sessions.get(sessionChannel.value());
        if (state == null || !state.client.isAlive()) {
            return;
        }
        try {
            state.client.notify("session/cancel", Map.of("sessionId", state.sessionId));
        } catch (Exception ignored) {
        }
    }

    @Override
    public boolean sendApprovalDecision(ApprovalRegistry.PendingApproval approval, String decision) {
        SessionState state = sessions.get(approval.sessionChannel());
        if (state == null || !state.client.isAlive()) {
            return false;
        }
        String outcome = switch (decision == null ? "" : decision.toLowerCase()) {
            case "accept", "approve", "allow" -> "selected";
            default -> "cancelled";
        };
        try {
            Object optionId = approval.details().get("allowOptionId");
            Map<String, Object> result = "selected".equals(outcome) && optionId != null
                    ? Map.of("outcome", Map.of("outcome", "selected", "optionId", optionId))
                    : Map.of("outcome", Map.of("outcome", "cancelled"));
            state.client.respond(approval.rpcRequestId(), result);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @Override
    public void closeSession(ChannelName sessionChannel) {
        SessionState removed = sessions.remove(sessionChannel.value());
        approvalRegistry.cancelBySession(sessionChannel.value());
        if (removed != null && removed.closed.compareAndSet(false, true)) {
            removed.client.close();
        }
    }

    @Override
    public void close() {
        for (String key : List.copyOf(sessions.keySet())) {
            closeSession(ChannelName.parse(key));
        }
    }

    @SuppressWarnings("unchecked")
    String resolveModelId(String requestedModel, String requestedEffort) {
        if (requestedModel == null || requestedModel.isBlank()) {
            return null;
        }
        String trimmed = requestedModel.trim();
        if (requestedEffort == null || requestedEffort.isBlank()) {
            return trimmed;
        }
        String eff = requestedEffort.trim().toLowerCase(java.util.Locale.ROOT);
        for (Map<String, Object> entry : cachedModels) {
            Object rawMap = entry.get("effortModelMap");
            if (!(rawMap instanceof Map<?, ?> map)) {
                continue;
            }
            boolean matchesEntry = trimmed.equals(entry.get("id"))
                    || trimmed.equalsIgnoreCase(String.valueOf(entry.get("name")))
                    || map.values().stream().anyMatch(v -> trimmed.equals(String.valueOf(v)));
            if (matchesEntry && map.containsKey(eff)) {
                return String.valueOf(map.get(eff));
            }
        }
        return trimmed;
    }

    private String resolveCwd(TurnRequest request) {
        if (request != null && request.cwd() != null && !request.cwd().isBlank()) {
            File dir = new File(request.cwd().trim());
            if (dir.isDirectory()) {
                return dir.getAbsolutePath();
            }
        }
        return workDir.getAbsolutePath();
    }

    private SessionState getOrCreateSession(TurnRequest request, EventSink sink) throws Exception {
        String key = request.sessionChannel().value();
        String effectiveCwd = resolveCwd(request);
        File effectiveDir = new File(effectiveCwd);
        SessionState existing = sessions.get(key);
        if (existing != null && existing.client.isAlive() && java.util.Objects.equals(existing.cwd, effectiveCwd)) {
            return existing;
        }
        if (existing != null) {
            sessions.remove(key, existing);
            existing.client.close();
        }

        final SessionState[] holder = new SessionState[1];
        JsonRpcStdioClient client = new JsonRpcStdioClient(
                List.of(agyBinary, "acp", "--stdio", "--disable-telemetry"),
                effectiveDir,
                mapper,
                (method, params) -> {
                    SessionState s = holder[0];
                    if (s != null) {
                        handleNotification(s, method, params);
                    }
                },
                (rpcId, msg) -> {
                    SessionState s = holder[0];
                    if (s != null) {
                        handleServerRequest(s, rpcId, msg);
                    }
                },
                reason -> {
                    SessionState s = holder[0];
                    if (s != null) {
                        sessions.remove(key, s);
                        approvalRegistry.cancelBySession(key);
                    }
                }
        );

        try {
            client.requestSync("initialize", Map.of(
                    "protocolVersion", 1,
                    "clientCapabilities", Map.of(),
                    "clientInfo", Map.of("name", "relaygate-daemon", "version", "0.1.0")
            ), 15);

            JsonNode resp;
            if (request.resumeThreadId() != null && !request.resumeThreadId().isBlank()) {
                resp = client.requestSync("session/resume", Map.of(
                        "sessionId", request.resumeThreadId(),
                        "cwd", effectiveCwd,
                        "mcpServers", List.of()
                ), 20);
            } else {
                resp = client.requestSync("session/new", Map.of(
                        "cwd", effectiveCwd,
                        "mcpServers", List.of()
                ), 20);
            }
            String sessionId = resp == null ? request.resumeThreadId() : resp.path("sessionId").asText(request.resumeThreadId());
            if (sessionId == null || sessionId.isBlank()) {
                throw new IllegalStateException("antigravity acp did not return sessionId");
            }
            SessionState created = new SessionState(request.sessionChannel(), client, sessionId, effectiveCwd);
            created.sink = sink;
            holder[0] = created;
            sessions.put(key, created);
            return created;
        } catch (Exception e) {
            client.close();
            throw e;
        }
    }

    private void handleNotification(SessionState state, String method, JsonNode params) {
        EventSink sink = state.sink;
        if (sink == null || params == null || !"session/update".equals(method)) {
            return;
        }
        JsonNode upd = params.path("update");
        String type = upd.path("sessionUpdate").asText("");
        String runId = state.activeRunId != null ? state.activeRunId : "run";
        String corr = state.activeCorrelationId != null ? state.activeCorrelationId : runId;

        if ("agent_message_chunk".equals(type)) {
            String delta = upd.path("content").path("text").asText("");
            if (delta.isEmpty()) {
                return;
            }
            long now = System.currentTimeMillis();
            boolean isFirst = !state.firstDeltaSent;
            state.firstDeltaSent = true;
            Map<String, Object> meta = new LinkedHashMap<>();
            meta.put("engine", engine());
            meta.put("runId", runId);
            meta.put("correlationId", corr);
            meta.put("emittedAtMs", now);
            if (isFirst) {
                meta.put("firstDelta", true);
                meta.put("requestAtMs", state.activeRequestedAtMs);
                meta.put("firstDeltaAtMs", now);
                meta.put("engineTtftMs", Math.max(0L, now - state.activeRequestedAtMs));
            }
            sink.emit(state.channel, "chunk-" + UUID.randomUUID(),
                    orderedMap("type", "chunk", "engine", engine(), "runId", runId,
                            "delta", delta, "firstDelta", isFirst),
                    meta);
        } else if ("agent_thought_chunk".equals(type)) {
            String delta = upd.path("content").path("text").asText("");
            if (!delta.isEmpty()) {
                sink.emit(state.channel, "think-" + UUID.randomUUID(),
                        orderedMap("type", "thinking_chunk", "engine", engine(), "runId", runId, "delta", delta),
                        Map.of("engine", engine(), "runId", runId, "correlationId", corr));
            }
        } else if ("tool_call".equals(type) || "tool_call_update".equals(type)) {
            Map<String, Object> toolPayload = orderedMap("type", "tool_status", "engine", engine(), "runId", runId,
                    "tool", upd.path("kind").asText("tool"),
                    "status", upd.path("status").asText("running"),
                    "itemId", upd.path("toolCallId").asText(""));
            String title = upd.path("title").asText("");
            if (!title.isBlank()) {
                toolPayload.put("detail", title.length() > 300 ? title.substring(0, 300) + "…" : title);
            } else if (upd.hasNonNull("rawInput")) {
                String rawIn = upd.get("rawInput").toString();
                if (!rawIn.isBlank() && !"{}".equals(rawIn)) {
                    toolPayload.put("detail", rawIn.length() > 300 ? rawIn.substring(0, 300) + "…" : rawIn);
                }
            }
            if (upd.hasNonNull("rawOutput")) {
                String rawOut = upd.get("rawOutput").isTextual() ? upd.get("rawOutput").asText() : upd.get("rawOutput").toString();
                if (!rawOut.isBlank()) {
                    toolPayload.put("output", rawOut.length() > 1500 ? rawOut.substring(0, 1500) + "…" : rawOut);
                }
            }
            sink.emit(state.channel, "tool-" + UUID.randomUUID(),
                    toolPayload,
                    Map.of("engine", engine(), "runId", runId, "correlationId", corr));
        }
    }

    private void handleServerRequest(SessionState state, Object rpcId, JsonNode msg) {
        String method = msg.path("method").asText("");
        JsonNode params = msg.path("params");
        EventSink sink = state.sink;
        String runId = state.activeRunId != null ? state.activeRunId : "run";

        if ("session/request_permission".equals(method)) {
            String allowOptionId = null;
            if (params != null && params.has("options") && params.get("options").isArray()) {
                for (JsonNode opt : params.get("options")) {
                    if ("allow_once".equals(opt.path("kind").asText())) {
                        allowOptionId = opt.path("optionId").asText(null);
                        break;
                    }
                }
            }
            String title = params == null ? "permission" : params.path("toolCall").path("title").asText("permission");
            Map<String, Object> details = new LinkedHashMap<>();
            details.put("method", method);
            if (allowOptionId != null) {
                details.put("allowOptionId", allowOptionId);
            }
            ApprovalRegistry.PendingApproval pending = approvalRegistry.register(
                    engine(), state.channel.value(), runId, rpcId, title, details);
            if (sink != null) {
                sink.emit(state.channel, "apr-" + pending.approvalId(),
                        orderedMap("type", "approval_request",
                                "engine", engine(),
                                "runId", runId,
                                "approvalId", pending.approvalId(),
                                "kind", title,
                                "reason", title,
                                "expiresAtMs", pending.expiresAtMs(),
                                "options", List.of("accept", "decline")),
                        Map.of("engine", engine(), "runId", runId, "approvalId", pending.approvalId()));
            }
            return;
        }
        try {
            state.client.respond(rpcId, Map.of("outcome", Map.of("outcome", "cancelled")));
        } catch (Exception ignored) {
        }
    }

    private static Map<String, Object> orderedMap(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }
}

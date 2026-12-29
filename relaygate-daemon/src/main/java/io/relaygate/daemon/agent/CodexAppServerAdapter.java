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
 * Managed {@code codex app-server --stdio} adapter.
 *
 * <p>Never touches existing desktop sessions; each managed RelayGate session spawns its own
 * subprocess and creates/resumes its own thread with {@code approvalPolicy=on-request} and
 * zero auto-approval.</p>
 */
public class CodexAppServerAdapter implements AgentAdapter {

    private static final Set<String> CAPABILITIES = Set.of(
            "new_session",
            "resume_session",
            "read_history_non_ephemeral",
            "prompt",
            "steer",
            "interrupt",
            "approval"
    );

    private static final Map<String, Object> BOUNDARIES = Map.of(
            "attachDesktopActive", false,
            "ephemeralHistoryRead", false,
            "autoApprove", false,
            "note", "Managed independent threads only; cannot attach running desktop UI turns."
    );

    private final File workDir;
    private final String codexBinary;
    private final String sandboxMode;
    private final ObjectMapper mapper;
    private final ApprovalRegistry approvalRegistry;
    private final ConcurrentHashMap<String, SessionState> sessions = new ConcurrentHashMap<>();
    private volatile List<Map<String, Object>> cachedModels = List.of();
    private volatile long cachedModelsAtMs = 0L;

    private static final class SessionState {
        final ChannelName channel;
        final JsonRpcStdioClient client;
        final String threadId;
        volatile String activeRunId;
        volatile String activeTurnId;
        volatile String activeCorrelationId;
        volatile long activeRequestedAtMs;
        volatile boolean firstDeltaSent;
        volatile EventSink sink;
        final AtomicBoolean closed = new AtomicBoolean(false);

        SessionState(ChannelName channel, JsonRpcStdioClient client, String threadId) {
            this.channel = channel;
            this.client = client;
            this.threadId = threadId;
        }
    }

    public CodexAppServerAdapter(File workDir, ObjectMapper mapper, ApprovalRegistry approvalRegistry) {
        this(workDir,
                System.getenv().getOrDefault("RELAYGATE_CODEX_BIN", "codex"),
                System.getenv().getOrDefault("RELAYGATE_CODEX_SANDBOX", "read-only"),
                mapper,
                approvalRegistry);
    }

    public CodexAppServerAdapter(File workDir,
                                 String codexBinary,
                                 String sandboxMode,
                                 ObjectMapper mapper,
                                 ApprovalRegistry approvalRegistry) {
        this.workDir = workDir;
        this.codexBinary = codexBinary;
        this.sandboxMode = sandboxMode;
        this.mapper = mapper;
        this.approvalRegistry = approvalRegistry;
    }

    @Override
    public String engine() {
        return "codex";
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
        try (JsonRpcStdioClient client = new JsonRpcStdioClient(
                List.of(codexBinary, "app-server", "--stdio"),
                workDir,
                mapper,
                (m, p) -> {},
                (id, msg) -> {},
                r -> {})) {
            client.requestSync("initialize", Map.of(
                    "clientInfo", Map.of("name", "relaygate-daemon-models", "version", "0.1.0"),
                    "capabilities", Map.of()
            ), 15);
            client.notify("initialized", Map.of());
            JsonNode resp = client.requestSync("model/list", Map.of(), 15);
            List<Map<String, Object>> out = parseModelListResponse(resp);
            if (!out.isEmpty()) {
                cachedModels = List.copyOf(out);
                cachedModelsAtMs = now;
            }
            return cachedModels;
        } catch (Exception e) {
            return cachedModels;
        }
    }

    static List<Map<String, Object>> parseModelListResponse(JsonNode resp) {
        JsonNode arr = resp == null ? null : (resp.has("data") ? resp.get("data") : resp);
        List<Map<String, Object>> out = new java.util.ArrayList<>();
        if (arr != null && arr.isArray()) {
            for (JsonNode item : arr) {
                if (item.path("hidden").asBoolean(false)) {
                    continue;
                }
                String id = item.path("id").asText(item.path("model").asText(""));
                if (id.isBlank()) {
                    continue;
                }
                String name = item.path("displayName").asText(id);
                List<String> efforts = new java.util.ArrayList<>();
                JsonNode effArr = item.path("supportedReasoningEfforts");
                if (effArr != null && effArr.isArray()) {
                    for (JsonNode e : effArr) {
                        String val = e.isTextual() ? e.asText("") : e.path("reasoningEffort").asText("");
                        if (!val.isBlank() && !efforts.contains(val)) {
                            efforts.add(val);
                        }
                    }
                }
                String defaultEffort = item.path("defaultReasoningEffort").asText(efforts.isEmpty() ? "" : efforts.get(0));
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("id", id);
                entry.put("name", name);
                entry.put("efforts", List.copyOf(efforts));
                if (!defaultEffort.isBlank()) {
                    entry.put("defaultEffort", defaultEffort);
                }
                if (item.path("isDefault").asBoolean(false)) {
                    entry.put("isDefault", true);
                }
                out.add(entry);
                if (out.size() >= 16) {
                    break;
                }
            }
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

            Map<String, Object> startMeta = new LinkedHashMap<>();
            startMeta.put("engine", engine());
            startMeta.put("runId", request.runId());
            startMeta.put("correlationId", request.correlationId());
            startMeta.put("requestAtMs", request.requestedAtMs());
            startMeta.put("threadId", state.threadId);
            sink.emit(request.sessionChannel(), "start-" + request.runId(),
                    orderedMap("type", "start", "engine", engine(), "runId", request.runId(),
                            "threadId", state.threadId, "command", request.content()),
                    startMeta);

            Map<String, Object> turnParams = new LinkedHashMap<>();
            turnParams.put("threadId", state.threadId);
            turnParams.put("input", List.of(Map.of("type", "text", "text", request.content())));
            if (request.model() != null && !request.model().isBlank()) {
                turnParams.put("model", request.model().trim());
            }
            if (request.reasoningEffort() != null && !request.reasoningEffort().isBlank()) {
                turnParams.put("effort", request.reasoningEffort().trim());
            }
            String effectiveCwd = resolveCwd(request);
            if (effectiveCwd != null && !effectiveCwd.isBlank()) {
                turnParams.put("cwd", effectiveCwd);
            }
            JsonNode result = state.client.requestSync("turn/start", turnParams, 30);
            String turnId = result == null ? null : result.path("turn").path("id").asText(null);
            state.activeTurnId = turnId;
        } catch (Exception e) {
            sink.emit(request.sessionChannel(), "err-" + UUID.randomUUID(),
                    orderedMap("type", "error", "engine", engine(), "runId", request.runId(),
                            "message", String.valueOf(e.getMessage())),
                    Map.of("engine", engine(), "runId", request.runId(), "correlationId", request.correlationId()));
        }
    }

    @Override
    public boolean steer(ChannelName sessionChannel, String runId, String content, EventSink sink) {
        SessionState state = sessions.get(sessionChannel.value());
        if (state == null || state.activeTurnId == null || !state.client.isAlive()) {
            return false;
        }
        try {
            state.sink = sink;
            state.client.requestSync("turn/steer", Map.of(
                    "threadId", state.threadId,
                    "expectedTurnId", state.activeTurnId,
                    "input", List.of(Map.of("type", "text", "text", content))
            ), 15);
            sink.emit(sessionChannel, "steer-" + UUID.randomUUID(),
                    orderedMap("type", "status", "engine", engine(), "runId", runId, "status", "steered"),
                    Map.of("engine", engine(), "runId", runId));
            return true;
        } catch (Exception e) {
            sink.emit(sessionChannel, "err-" + UUID.randomUUID(),
                    orderedMap("type", "error", "engine", engine(), "runId", runId,
                            "message", "steer failed: " + e.getMessage()),
                    Map.of("engine", engine(), "runId", runId));
            return false;
        }
    }

    @Override
    public void interrupt(ChannelName sessionChannel, String runId) {
        SessionState state = sessions.get(sessionChannel.value());
        if (state == null || state.activeTurnId == null || !state.client.isAlive()) {
            return;
        }
        try {
            state.client.requestSync("turn/interrupt", Map.of(
                    "threadId", state.threadId,
                    "turnId", state.activeTurnId
            ), 10);
        } catch (Exception ignored) {
        }
    }

    @Override
    public boolean sendApprovalDecision(ApprovalRegistry.PendingApproval approval, String decision) {
        SessionState state = sessions.get(approval.sessionChannel());
        if (state == null || !state.client.isAlive()) {
            return false;
        }
        String codexDecision = switch (decision == null ? "" : decision.toLowerCase()) {
            case "accept", "approve", "allow" -> "accept";
            case "cancel" -> "cancel";
            default -> "decline";
        };
        try {
            state.client.respond(approval.rpcRequestId(), Map.of("decision", codexDecision));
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
        if (existing != null && existing.client.isAlive()) {
            return existing;
        }
        if (existing != null) {
            sessions.remove(key, existing);
            existing.client.close();
        }

        final SessionState[] holder = new SessionState[1];
        JsonRpcStdioClient client = new JsonRpcStdioClient(
                List.of(codexBinary, "app-server", "--stdio"),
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
                    "clientInfo", Map.of("name", "relaygate-daemon", "version", "0.1.0"),
                    "capabilities", Map.of()
            ), 15);
            client.notify("initialized", Map.of());

            JsonNode threadResp;
            if (request.resumeThreadId() != null && !request.resumeThreadId().isBlank()) {
                threadResp = client.requestSync("thread/resume", Map.of(
                        "threadId", request.resumeThreadId(),
                        "cwd", effectiveCwd,
                        "approvalPolicy", "on-request",
                        "sandbox", sandboxMode
                ), 20);
            } else {
                Map<String, Object> startParams = new LinkedHashMap<>();
                startParams.put("cwd", effectiveCwd);
                startParams.put("ephemeral", request.ephemeral());
                startParams.put("approvalPolicy", "on-request");
                startParams.put("sandbox", sandboxMode);
                if (request.model() != null && !request.model().isBlank()) {
                    startParams.put("model", request.model().trim());
                }
                threadResp = client.requestSync("thread/start", startParams, 20);
            }
            String threadId = threadResp == null ? null : threadResp.path("thread").path("id").asText(null);
            if (threadId == null || threadId.isBlank()) {
                throw new IllegalStateException("codex did not return thread.id");
            }
            SessionState created = new SessionState(request.sessionChannel(), client, threadId);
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
        if (sink == null || params == null) {
            return;
        }
        String runId = state.activeRunId != null ? state.activeRunId : "run";
        String corr = state.activeCorrelationId != null ? state.activeCorrelationId : runId;

        if ("item/agentMessage/delta".equals(method)) {
            String delta = params.path("delta").asText("");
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
            return;
        }

        if ("item/reasoning/summaryTextDelta".equals(method) || "item/reasoning/textDelta".equals(method)) {
            String delta = params.path("delta").asText("");
            if (!delta.isEmpty()) {
                sink.emit(state.channel, "think-" + UUID.randomUUID(),
                        orderedMap("type", "thinking_chunk", "engine", engine(), "runId", runId, "delta", delta),
                        Map.of("engine", engine(), "runId", runId, "correlationId", corr));
            }
            return;
        }

        if ("item/commandExecution/outputDelta".equals(method) || "item/fileChange/outputDelta".equals(method)) {
            String delta = params.path("delta").asText("");
            String itemId = params.path("itemId").asText("");
            if (!delta.isEmpty()) {
                sink.emit(state.channel, "tout-" + UUID.randomUUID(),
                        orderedMap("type", "tool_output", "engine", engine(), "runId", runId,
                                "itemId", itemId, "delta", delta),
                        Map.of("engine", engine(), "runId", runId, "correlationId", corr));
            }
            return;
        }

        if ("item/started".equals(method) || "item/completed".equals(method)) {
            JsonNode item = params.path("item");
            String itemType = item.path("type").asText("");
            if ("commandExecution".equals(itemType) || "fileChange".equals(itemType)
                    || "mcpToolCall".equals(itemType) || "webSearch".equals(itemType)) {
                String status = "item/started".equals(method) ? "running" : item.path("status").asText("completed");
                String label = switch (itemType) {
                    case "commandExecution" -> "command";
                    case "fileChange" -> "file_change";
                    case "webSearch" -> "search";
                    default -> "mcp_tool";
                };
                String detail = switch (itemType) {
                    case "commandExecution" -> item.path("command").asText("");
                    case "webSearch" -> item.path("query").asText("");
                    case "mcpToolCall" -> {
                        String srv = item.path("server").asText("");
                        String tool = item.path("tool").asText("");
                        yield srv.isBlank() ? tool : (srv + "/" + tool);
                    }
                    case "fileChange" -> {
                        StringBuilder paths = new StringBuilder();
                        JsonNode ch = item.path("changes");
                        if (ch.isArray()) {
                            for (JsonNode c : ch) {
                                String p = c.path("path").asText("");
                                if (!p.isBlank()) {
                                    if (paths.length() > 0) paths.append(", ");
                                    paths.append(p);
                                }
                            }
                        }
                        yield paths.toString();
                    }
                    default -> "";
                };
                Map<String, Object> toolPayload = orderedMap("type", "tool_status", "engine", engine(), "runId", runId,
                        "tool", label, "status", status, "itemId", item.path("id").asText(""));
                if (!detail.isBlank()) {
                    toolPayload.put("detail", detail.length() > 300 ? detail.substring(0, 300) + "…" : detail);
                }
                if (item.hasNonNull("exitCode")) {
                    toolPayload.put("exitCode", item.path("exitCode").asInt());
                }
                String aggOut = item.path("aggregatedOutput").asText("");
                if (!aggOut.isBlank()) {
                    toolPayload.put("output", aggOut.length() > 1500 ? aggOut.substring(0, 1500) + "…" : aggOut);
                }
                sink.emit(state.channel, "tool-" + UUID.randomUUID(),
                        toolPayload,
                        Map.of("engine", engine(), "runId", runId, "correlationId", corr));
            }
            return;
        }

        if ("turn/completed".equals(method)) {
            JsonNode turnNode = params.path("turn");
            String status = turnNode.path("status").asText("completed");
            String errMsg = turnNode.path("error").path("message").asText("");
            int exitCode = "completed".equalsIgnoreCase(status) ? 0 : 1;
            state.activeTurnId = null;
            Map<String, Object> exitPayload = orderedMap("type", "exit", "engine", engine(), "runId", runId,
                    "status", status, "exitCode", exitCode, "threadId", state.threadId);
            if (!errMsg.isBlank()) {
                exitPayload.put("errorMessage", errMsg);
            }
            sink.emit(state.channel, "done-" + runId,
                    exitPayload,
                    Map.of("engine", engine(), "runId", runId, "correlationId", corr,
                            "completedAtMs", System.currentTimeMillis()));
        }
    }

    private void handleServerRequest(SessionState state, Object rpcId, JsonNode msg) {
        String method = msg.path("method").asText("");
        JsonNode params = msg.path("params");
        EventSink sink = state.sink;
        String runId = state.activeRunId != null ? state.activeRunId : "run";

        if ("item/commandExecution/requestApproval".equals(method)
                || "item/fileChange/requestApproval".equals(method)
                || "item/permissions/requestApproval".equals(method)) {
            String summary = switch (method) {
                case "item/commandExecution/requestApproval" -> "command_approval";
                case "item/fileChange/requestApproval" -> "file_change_approval";
                default -> "permissions_approval";
            };
            String reason = params == null ? "" : params.path("reason").asText("");
            String itemId = params == null ? "" : params.path("itemId").asText("");
            ApprovalRegistry.PendingApproval pending = approvalRegistry.register(
                    engine(), state.channel.value(), runId, rpcId, summary,
                    Map.of("method", method, "itemId", itemId, "reason", reason));
            if (sink != null) {
                sink.emit(state.channel, "apr-" + pending.approvalId(),
                        orderedMap("type", "approval_request",
                                "engine", engine(),
                                "runId", runId,
                                "approvalId", pending.approvalId(),
                                "kind", summary,
                                "reason", reason,
                                "expiresAtMs", pending.expiresAtMs(),
                                "options", List.of("accept", "decline", "cancel")),
                        Map.of("engine", engine(), "runId", runId, "approvalId", pending.approvalId()));
            }
            return;
        }
        // Unknown server request: fail closed instead of auto-approving.
        try {
            state.client.respond(rpcId, Map.of("decision", "decline"));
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

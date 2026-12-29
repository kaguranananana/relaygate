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
    private volatile List<Map<String, String>> cachedModels = List.of();
    private volatile long cachedModelsAtMs = 0L;

    private static final class SessionState {
        final ChannelName channel;
        final JsonRpcStdioClient client;
        final String sessionId;
        volatile String activeModel;
        volatile String activeRunId;
        volatile String activeCorrelationId;
        volatile long activeRequestedAtMs;
        volatile boolean firstDeltaSent;
        volatile EventSink sink;
        final AtomicBoolean closed = new AtomicBoolean(false);

        SessionState(ChannelName channel, JsonRpcStdioClient client, String sessionId) {
            this.channel = channel;
            this.client = client;
            this.sessionId = sessionId;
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
    public List<Map<String, String>> listModels() {
        long now = System.currentTimeMillis();
        if (!cachedModels.isEmpty() && now - cachedModelsAtMs < 300_000L) {
            return cachedModels;
        }
        try {
            Process proc = new ProcessBuilder(agyBinary, "models")
                    .directory(workDir)
                    .redirectErrorStream(true)
                    .start();
            List<Map<String, String>> out = new java.util.ArrayList<>();
            try (java.io.BufferedReader br = new java.io.BufferedReader(
                    new java.io.InputStreamReader(proc.getInputStream(), java.nio.charset.StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    int tab = line.indexOf('\t');
                    if (tab <= 0) continue;
                    String id = line.substring(0, tab).trim();
                    String name = line.substring(tab + 1).trim();
                    if (!id.isBlank() && !name.isBlank()) {
                        out.add(Map.of("id", id, "name", name));
                    }
                }
            }
            proc.waitFor(10, java.util.concurrent.TimeUnit.SECONDS);
            proc.destroyForcibly();
            if (!out.isEmpty()) {
                cachedModels = List.copyOf(out);
                cachedModelsAtMs = now;
            }
            return cachedModels;
        } catch (Exception e) {
            return cachedModels;
        }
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

            if (request.model() != null && !request.model().isBlank()
                    && !request.model().trim().equals(state.activeModel)) {
                try {
                    state.client.requestSync("session/set_model", Map.of(
                            "sessionId", state.sessionId,
                            "modelId", request.model().trim()
                    ), 10);
                    state.activeModel = request.model().trim();
                } catch (Exception ignored) {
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

    private SessionState getOrCreateSession(TurnRequest request, EventSink sink) throws Exception {
        String key = request.sessionChannel().value();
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
                List.of(agyBinary, "acp", "--stdio", "--disable-telemetry"),
                workDir,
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
                        "cwd", workDir.getAbsolutePath(),
                        "mcpServers", List.of()
                ), 20);
            } else {
                resp = client.requestSync("session/new", Map.of(
                        "cwd", workDir.getAbsolutePath(),
                        "mcpServers", List.of()
                ), 20);
            }
            String sessionId = resp == null ? request.resumeThreadId() : resp.path("sessionId").asText(request.resumeThreadId());
            if (sessionId == null || sessionId.isBlank()) {
                throw new IllegalStateException("antigravity acp did not return sessionId");
            }
            SessionState created = new SessionState(request.sessionChannel(), client, sessionId);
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
        } else if ("tool_call".equals(type) || "tool_call_update".equals(type)) {
            sink.emit(state.channel, "tool-" + UUID.randomUUID(),
                    orderedMap("type", "tool_status", "engine", engine(), "runId", runId,
                            "tool", upd.path("kind").asText("tool"),
                            "status", upd.path("status").asText("running"),
                            "itemId", upd.path("toolCallId").asText("")),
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

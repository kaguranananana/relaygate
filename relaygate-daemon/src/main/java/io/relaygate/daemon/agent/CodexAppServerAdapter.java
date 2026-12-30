package io.relaygate.daemon.agent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.protocol.ChannelName;

import java.io.File;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/** Managed {@code codex app-server --stdio} adapter (independent threads, {@code approvalPolicy=on-request}). */
public class CodexAppServerAdapter implements AgentAdapter {

    private static final Set<String> CAPABILITIES = Set.of("new_session", "resume_session", "read_history_non_ephemeral", "prompt", "steer", "interrupt", "approval");
    private static final Map<String, Object> BOUNDARIES = Map.of("attachDesktopActive", false, "ephemeralHistoryRead", false, "autoApprove", false,
            "note", "Managed independent threads only; cannot attach running desktop UI turns.");

    private final File workDir;
    private final String codexBinary, sandboxMode;
    private final ObjectMapper mapper;
    private final ApprovalRegistry approvalRegistry;
    private final ConcurrentHashMap<String, SessionState> sessions = new ConcurrentHashMap<>();
    private volatile List<Map<String, Object>> cachedModels = List.of();
    private volatile long cachedModelsAtMs = 0L;

    private static final class SessionState {
        final ChannelName channel; final JsonRpcStdioClient client; final String threadId;
        volatile String activeRunId, activeTurnId, activeCorrelationId;
        volatile long activeRequestedAtMs;
        volatile boolean firstDeltaSent;
        volatile EventSink sink;
        final AtomicBoolean closed = new AtomicBoolean(false);
        SessionState(ChannelName ch, JsonRpcStdioClient c, String tid) { channel = ch; client = c; threadId = tid; }
    }

    public CodexAppServerAdapter(File workDir, ObjectMapper mapper, ApprovalRegistry approvalRegistry) {
        this(workDir, System.getenv().getOrDefault("RELAYGATE_CODEX_BIN", "codex"),
                System.getenv().getOrDefault("RELAYGATE_CODEX_SANDBOX", "read-only"), mapper, approvalRegistry);
    }

    public CodexAppServerAdapter(File workDir, String codexBinary, String sandboxMode, ObjectMapper mapper, ApprovalRegistry approvalRegistry) {
        this.workDir = workDir; this.codexBinary = codexBinary; this.sandboxMode = sandboxMode;
        this.mapper = mapper; this.approvalRegistry = approvalRegistry;
    }

    @Override public String engine() { return "codex"; }
    @Override public Set<String> capabilities() { return CAPABILITIES; }
    @Override public Map<String, Object> boundaries() { return BOUNDARIES; }

    @Override
    public List<Map<String, Object>> listModels() {
        long now = System.currentTimeMillis();
        if (!cachedModels.isEmpty() && now - cachedModelsAtMs < 300_000L) return cachedModels;
        try (JsonRpcStdioClient client = new JsonRpcStdioClient(List.of(codexBinary, "app-server", "--stdio"),
                workDir, mapper, (m, p) -> {}, (id, msg) -> {}, r -> {})) {
            client.requestSync("initialize", Map.of("clientInfo", Map.of("name", "relaygate-daemon-models", "version", "0.1.0"), "capabilities", Map.of()), 15);
            client.notify("initialized", Map.of());
            List<Map<String, Object>> out = parseModelListResponse(client.requestSync("model/list", Map.of(), 15));
            if (!out.isEmpty()) { cachedModels = List.copyOf(out); cachedModelsAtMs = now; }
        } catch (Exception ignored) {}
        return cachedModels;
    }

    static List<Map<String, Object>> parseModelListResponse(JsonNode resp) {
        JsonNode arr = resp == null ? null : (resp.has("data") ? resp.get("data") : resp);
        List<Map<String, Object>> out = new ArrayList<>();
        if (arr == null || !arr.isArray()) return out;
        for (JsonNode item : arr) {
            if (item.path("hidden").asBoolean(false)) continue;
            String id = item.path("id").asText(item.path("model").asText(""));
            if (id.isBlank()) continue;
            List<String> efforts = new ArrayList<>();
            if (item.path("supportedReasoningEfforts").isArray()) {
                for (JsonNode e : item.get("supportedReasoningEfforts")) {
                    String val = e.isTextual() ? e.asText("") : e.path("reasoningEffort").asText("");
                    if (!val.isBlank() && !efforts.contains(val)) efforts.add(val);
                }
            }
            String defEff = item.path("defaultReasoningEffort").asText(efforts.isEmpty() ? "" : efforts.get(0));
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("id", id); entry.put("name", item.path("displayName").asText(id)); entry.put("efforts", List.copyOf(efforts));
            if (!defEff.isBlank()) entry.put("defaultEffort", defEff);
            if (item.path("isDefault").asBoolean(false)) entry.put("isDefault", true);
            out.add(entry);
            if (out.size() >= 16) break;
        }
        return out;
    }

    @Override
    public void startTurn(TurnRequest req, EventSink sink) {
        try {
            SessionState s = getOrCreateSession(req, sink);
            s.sink = sink; s.activeRunId = req.runId(); s.activeCorrelationId = req.correlationId();
            s.activeRequestedAtMs = req.requestedAtMs(); s.firstDeltaSent = false;
            sink.emit(req.sessionChannel(), "start-" + req.runId(),
                    orderedMap("type", "start", "engine", engine(), "runId", req.runId(), "threadId", s.threadId, "command", req.content()),
                    orderedMap("engine", engine(), "runId", req.runId(), "correlationId", req.correlationId(),
                            "requestAtMs", req.requestedAtMs(), "threadId", s.threadId));
            Map<String, Object> params = orderedMap("threadId", s.threadId, "input", List.of(Map.of("type", "text", "text", req.content())));
            if (req.model() != null && !req.model().isBlank()) params.put("model", req.model().trim());
            if (req.reasoningEffort() != null && !req.reasoningEffort().isBlank()) params.put("effort", req.reasoningEffort().trim());
            String cwd = resolveCwd(req);
            if (cwd != null && !cwd.isBlank()) params.put("cwd", cwd);
            JsonNode result = s.client.requestSync("turn/start", params, 30);
            s.activeTurnId = result == null ? null : result.path("turn").path("id").asText(null);
        } catch (Exception e) {
            sink.emit(req.sessionChannel(), "err-" + UUID.randomUUID(),
                    orderedMap("type", "error", "engine", engine(), "runId", req.runId(), "message", String.valueOf(e.getMessage())),
                    Map.of("engine", engine(), "runId", req.runId(), "correlationId", req.correlationId()));
        }
    }

    @Override
    public boolean steer(ChannelName ch, String runId, String content, EventSink sink) {
        SessionState s = sessions.get(ch.value());
        if (s == null || s.activeTurnId == null || !s.client.isAlive()) return false;
        try {
            s.sink = sink;
            s.client.requestSync("turn/steer", Map.of("threadId", s.threadId, "expectedTurnId", s.activeTurnId,
                    "input", List.of(Map.of("type", "text", "text", content))), 15);
            sink.emit(ch, "steer-" + UUID.randomUUID(), orderedMap("type", "status", "engine", engine(), "runId", runId, "status", "steered"),
                    Map.of("engine", engine(), "runId", runId));
            return true;
        } catch (Exception e) {
            sink.emit(ch, "err-" + UUID.randomUUID(), orderedMap("type", "error", "engine", engine(), "runId", runId, "message", "steer failed: " + e.getMessage()),
                    Map.of("engine", engine(), "runId", runId));
            return false;
        }
    }

    @Override
    public void interrupt(ChannelName ch, String runId) {
        SessionState s = sessions.get(ch.value());
        if (s == null || s.activeTurnId == null || !s.client.isAlive()) return;
        try { s.client.requestSync("turn/interrupt", Map.of("threadId", s.threadId, "turnId", s.activeTurnId), 10); }
        catch (Exception ignored) {}
    }

    @Override
    public boolean sendApprovalDecision(ApprovalRegistry.PendingApproval approval, String decision) {
        SessionState s = sessions.get(approval.sessionChannel());
        if (s == null || !s.client.isAlive()) return false;
        String d = switch (decision == null ? "" : decision.toLowerCase()) { case "accept", "approve", "allow" -> "accept"; case "cancel" -> "cancel"; default -> "decline"; };
        try { s.client.respond(approval.rpcRequestId(), Map.of("decision", d)); return true; }
        catch (Exception e) { return false; }
    }

    @Override
    public void closeSession(ChannelName ch) {
        SessionState removed = sessions.remove(ch.value());
        approvalRegistry.cancelBySession(ch.value());
        if (removed != null && removed.closed.compareAndSet(false, true)) removed.client.close();
    }

    @Override public void close() { List.copyOf(sessions.keySet()).forEach(k -> closeSession(ChannelName.parse(k))); }

    private String resolveCwd(TurnRequest req) {
        if (req != null && req.cwd() != null && !req.cwd().isBlank()) {
            File d = new File(req.cwd().trim());
            if (d.isDirectory()) return d.getAbsolutePath();
        }
        return workDir.getAbsolutePath();
    }

    private SessionState getOrCreateSession(TurnRequest req, EventSink sink) throws Exception {
        String key = req.sessionChannel().value(), cwd = resolveCwd(req);
        SessionState existing = sessions.get(key);
        if (existing != null && existing.client.isAlive()) return existing;
        if (existing != null) { sessions.remove(key, existing); existing.client.close(); }
        SessionState[] holder = new SessionState[1];
        JsonRpcStdioClient client = new JsonRpcStdioClient(List.of(codexBinary, "app-server", "--stdio"), new File(cwd), mapper,
                (m, p) -> { if (holder[0] != null) handleNotification(holder[0], m, p); },
                (id, msg) -> { if (holder[0] != null) handleServerRequest(holder[0], id, msg); },
                r -> { if (holder[0] != null) { sessions.remove(key, holder[0]); approvalRegistry.cancelBySession(key); } });
        try {
            client.requestSync("initialize", Map.of("clientInfo", Map.of("name", "relaygate-daemon", "version", "0.1.0"), "capabilities", Map.of()), 15);
            client.notify("initialized", Map.of());
            Map<String, Object> params = orderedMap("cwd", cwd, "approvalPolicy", "on-request", "sandbox", sandboxMode);
            String rpc;
            if (req.resumeThreadId() != null && !req.resumeThreadId().isBlank()) {
                params.put("threadId", req.resumeThreadId()); rpc = "thread/resume";
            } else {
                params.put("ephemeral", req.ephemeral());
                if (req.model() != null && !req.model().isBlank()) params.put("model", req.model().trim());
                rpc = "thread/start";
            }
            JsonNode resp = client.requestSync(rpc, params, 20);
            String threadId = resp == null ? null : resp.path("thread").path("id").asText(null);
            if (threadId == null || threadId.isBlank()) throw new IllegalStateException("codex did not return thread.id");
            SessionState created = new SessionState(req.sessionChannel(), client, threadId);
            created.sink = sink; holder[0] = created; sessions.put(key, created);
            return created;
        } catch (Exception e) { client.close(); throw e; }
    }

    private void handleNotification(SessionState s, String method, JsonNode params) {
        EventSink sink = s.sink;
        if (sink == null || params == null) return;
        String runId = s.activeRunId != null ? s.activeRunId : "run";
        String corr = s.activeCorrelationId != null ? s.activeCorrelationId : runId;
        switch (method) {
            case "item/agentMessage/delta" -> {
                String delta = params.path("delta").asText("");
                if (delta.isEmpty()) return;
                long now = System.currentTimeMillis();
                boolean isFirst = !s.firstDeltaSent; s.firstDeltaSent = true;
                Map<String, Object> meta = orderedMap("engine", engine(), "runId", runId, "correlationId", corr, "emittedAtMs", now);
                if (isFirst) { meta.put("firstDelta", true); meta.put("requestAtMs", s.activeRequestedAtMs); meta.put("firstDeltaAtMs", now); meta.put("engineTtftMs", Math.max(0L, now - s.activeRequestedAtMs)); }
                sink.emit(s.channel, "chunk-" + UUID.randomUUID(), orderedMap("type", "chunk", "engine", engine(), "runId", runId, "delta", delta, "firstDelta", isFirst), meta);
            }
            case "item/reasoning/summaryTextDelta", "item/reasoning/textDelta" -> {
                String delta = params.path("delta").asText("");
                if (!delta.isEmpty()) sink.emit(s.channel, "think-" + UUID.randomUUID(), orderedMap("type", "thinking_chunk", "engine", engine(), "runId", runId, "delta", delta),
                        Map.of("engine", engine(), "runId", runId, "correlationId", corr));
            }
            case "item/commandExecution/outputDelta", "item/fileChange/outputDelta" -> {
                String delta = params.path("delta").asText("");
                if (!delta.isEmpty()) sink.emit(s.channel, "tout-" + UUID.randomUUID(),
                        orderedMap("type", "tool_output", "engine", engine(), "runId", runId, "itemId", params.path("itemId").asText(""), "delta", delta),
                        Map.of("engine", engine(), "runId", runId, "correlationId", corr));
            }
            case "item/started", "item/completed" -> {
                JsonNode item = params.path("item");
                String t = item.path("type").asText("");
                if (!Set.of("commandExecution", "fileChange", "mcpToolCall", "webSearch").contains(t)) return;
                String status = "item/started".equals(method) ? "running" : item.path("status").asText("completed");
                String label = switch (t) { case "commandExecution" -> "command"; case "fileChange" -> "file_change"; case "webSearch" -> "search"; default -> "mcp_tool"; };
                String detail = switch (t) {
                    case "commandExecution" -> item.path("command").asText("");
                    case "webSearch" -> item.path("query").asText("");
                    case "mcpToolCall" -> item.path("server").asText("").isBlank() ? item.path("tool").asText("") : item.path("server").asText() + "/" + item.path("tool").asText("");
                    default -> {
                        List<String> paths = new ArrayList<>();
                        if (item.path("changes").isArray()) item.path("changes").forEach(c -> { if (!c.path("path").asText("").isBlank()) paths.add(c.path("path").asText()); });
                        yield String.join(", ", paths);
                    }
                };
                Map<String, Object> p = orderedMap("type", "tool_status", "engine", engine(), "runId", runId, "tool", label, "status", status, "itemId", item.path("id").asText(""));
                if (!detail.isBlank()) p.put("detail", detail.length() > 300 ? detail.substring(0, 300) + "…" : detail);
                if (item.hasNonNull("exitCode")) p.put("exitCode", item.path("exitCode").asInt());
                String agg = item.path("aggregatedOutput").asText("");
                if (!agg.isBlank()) p.put("output", agg.length() > 1500 ? agg.substring(0, 1500) + "…" : agg);
                sink.emit(s.channel, "tool-" + UUID.randomUUID(), p, Map.of("engine", engine(), "runId", runId, "correlationId", corr));
            }
            case "turn/completed" -> {
                JsonNode tn = params.path("turn");
                String status = tn.path("status").asText("completed"), err = tn.path("error").path("message").asText("");
                s.activeTurnId = null;
                Map<String, Object> p = orderedMap("type", "exit", "engine", engine(), "runId", runId,
                        "status", status, "exitCode", "completed".equalsIgnoreCase(status) ? 0 : 1, "threadId", s.threadId);
                if (!err.isBlank()) p.put("errorMessage", err);
                sink.emit(s.channel, "done-" + runId, p, Map.of("engine", engine(), "runId", runId, "correlationId", corr, "completedAtMs", System.currentTimeMillis()));
            }
            default -> {}
        }
    }

    private void handleServerRequest(SessionState s, Object rpcId, JsonNode msg) {
        String method = msg.path("method").asText("");
        if (Set.of("item/commandExecution/requestApproval", "item/fileChange/requestApproval", "item/permissions/requestApproval").contains(method)) {
            JsonNode params = msg.path("params");
            String summary = method.contains("commandExecution") ? "command_approval" : (method.contains("fileChange") ? "file_change_approval" : "permissions_approval");
            String reason = params == null ? "" : params.path("reason").asText("");
            var pending = approvalRegistry.register(engine(), s.channel.value(), s.activeRunId != null ? s.activeRunId : "run", rpcId, summary,
                    Map.of("method", method, "itemId", params == null ? "" : params.path("itemId").asText(""), "reason", reason));
            if (s.sink != null) s.sink.emit(s.channel, "apr-" + pending.approvalId(),
                    orderedMap("type", "approval_request", "engine", engine(), "runId", pending.runId(), "approvalId", pending.approvalId(),
                            "kind", summary, "reason", reason, "expiresAtMs", pending.expiresAtMs(), "options", List.of("accept", "decline", "cancel")),
                    Map.of("engine", engine(), "runId", pending.runId(), "approvalId", pending.approvalId()));
            return;
        }
        try { s.client.respond(rpcId, Map.of("decision", "decline")); } catch (Exception ignored) {}
    }

    private static Map<String, Object> orderedMap(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put(String.valueOf(kv[i]), kv[i + 1]);
        return m;
    }
}

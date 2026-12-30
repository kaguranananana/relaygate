package io.relaygate.daemon.agent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.protocol.ChannelName;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.*;

/** Managed {@code agy acp --stdio --disable-telemetry} adapter (Antigravity ACP v1). */
public class AntigravityAcpAdapter implements AgentAdapter {

    private static final Set<String> CAPABILITIES = Set.of("new_session", "resume_session", "prompt", "interrupt", "approval");
    private static final Map<String, Object> BOUNDARIES = Map.of("attachDesktopActive", false, "steer", false, "autoApprove", false,
            "note", "Managed independent ACP sessions only; --dangerously-skip-permissions is never used.");

    private final File workDir;
    private final String agyBinary;
    private final ObjectMapper mapper;
    private final ApprovalRegistry approvalRegistry;
    private final ConcurrentHashMap<String, SessionState> sessions = new ConcurrentHashMap<>();
    private volatile List<Map<String, Object>> cachedModels = List.of();
    private volatile long cachedModelsAtMs = 0L;

    private static final class SessionState {
        final ChannelName channel; final JsonRpcStdioClient client; final String sessionId, cwd;
        volatile String activeModel, activeRunId, activeCorrelationId;
        volatile long activeRequestedAtMs;
        volatile boolean firstDeltaSent;
        volatile EventSink sink;
        final AtomicBoolean closed = new AtomicBoolean(false);
        SessionState(ChannelName ch, JsonRpcStdioClient c, String sid, String cwd) { channel = ch; client = c; sessionId = sid; this.cwd = cwd; }
    }

    public AntigravityAcpAdapter(File workDir, ObjectMapper mapper, ApprovalRegistry approvalRegistry) {
        this(workDir, System.getenv().getOrDefault("RELAYGATE_AGY_BIN", "agy"), mapper, approvalRegistry);
    }

    public AntigravityAcpAdapter(File workDir, String agyBinary, ObjectMapper mapper, ApprovalRegistry approvalRegistry) {
        this.workDir = workDir; this.agyBinary = agyBinary; this.mapper = mapper; this.approvalRegistry = approvalRegistry;
    }

    @Override public String engine() { return "antigravity"; }
    @Override public Set<String> capabilities() { return CAPABILITIES; }
    @Override public Map<String, Object> boundaries() { return BOUNDARIES; }

    @Override
    public List<Map<String, Object>> listModels() {
        long now = System.currentTimeMillis();
        if (!cachedModels.isEmpty() && now - cachedModelsAtMs < 300_000L) return cachedModels;
        try {
            Process proc = new ProcessBuilder(agyBinary, "models").directory(workDir).redirectErrorStream(true).start();
            StringBuilder raw = new StringBuilder();
            try (BufferedReader br = new BufferedReader(new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8))) {
                String line; while ((line = br.readLine()) != null) raw.append(line).append('\n');
            }
            proc.waitFor(10, TimeUnit.SECONDS); proc.destroyForcibly();
            List<Map<String, Object>> out = parseAgyModelsOutput(raw.toString());
            if (!out.isEmpty()) { cachedModels = List.copyOf(out); cachedModelsAtMs = now; }
        } catch (Exception ignored) {}
        return cachedModels;
    }

    static List<Map<String, Object>> parseAgyModelsOutput(String rawOutput) {
        if (rawOutput == null || rawOutput.isBlank()) return List.of();
        Pattern row = Pattern.compile("^([A-Za-z0-9._-]+)(?:\\t|\\s{2,})(.+)$");
        Pattern effortSuffix = Pattern.compile("^(.*?)\\s*\\((Low|Medium|High|XHigh|Max)\\)\\s*$", Pattern.CASE_INSENSITIVE);
        List<String> order = List.of("low", "medium", "high", "xhigh", "max");
        record GroupHolder(String baseName, Map<String, String> map, String[] standalone) {}
        Map<String, GroupHolder> groups = new LinkedHashMap<>();
        String cleaned = rawOutput.replaceAll("\\u001B\\[[;\\d]*[ -/]*[@-~]", "");
        for (String line : cleaned.split("\\R")) {
            String trimmed = line.substring(line.lastIndexOf('\r') + 1).trim();
            if (trimmed.isEmpty() || trimmed.toLowerCase(Locale.ROOT).startsWith("fetching")) continue;
            Matcher m = row.matcher(trimmed);
            if (!m.matches()) continue;
            String id = m.group(1).trim(), name = m.group(2).trim();
            Matcher em = effortSuffix.matcher(name);
            if (em.matches()) {
                groups.computeIfAbsent(em.group(1).trim(), k -> new GroupHolder(k, new LinkedHashMap<>(), new String[1]))
                        .map().put(em.group(2).trim().toLowerCase(Locale.ROOT), id);
            } else {
                groups.computeIfAbsent(name, k -> new GroupHolder(k, new LinkedHashMap<>(), new String[1])).standalone()[0] = id;
            }
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (GroupHolder g : groups.values()) {
            Map<String, Object> entry = new LinkedHashMap<>();
            if (!g.map().isEmpty()) {
                List<String> sorted = new ArrayList<>();
                order.stream().filter(g.map()::containsKey).forEach(sorted::add);
                g.map().keySet().stream().filter(e -> !sorted.contains(e)).forEach(sorted::add);
                String def = sorted.contains("medium") ? "medium" : (sorted.contains("high") ? "high" : sorted.get(0));
                entry.put("id", g.map().get(def)); entry.put("name", g.baseName()); entry.put("efforts", List.copyOf(sorted));
                entry.put("defaultEffort", def); entry.put("effortModelMap", Map.copyOf(g.map()));
            } else if (g.standalone()[0] != null) {
                entry.put("id", g.standalone()[0]); entry.put("name", g.baseName()); entry.put("efforts", List.of());
            } else continue;
            out.add(entry);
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
                    orderedMap("type", "start", "engine", engine(), "runId", req.runId(), "threadId", s.sessionId, "command", req.content()),
                    Map.of("engine", engine(), "runId", req.runId(), "correlationId", req.correlationId(), "requestAtMs", req.requestedAtMs()));
            String resolvedModel = resolveModelId(req.model(), req.reasoningEffort());
            if (resolvedModel != null && !resolvedModel.isBlank() && !resolvedModel.equals(s.activeModel)) {
                try {
                    s.client.requestSync("session/set_model", Map.of("sessionId", s.sessionId, "modelId", resolvedModel), 10);
                    s.activeModel = resolvedModel;
                } catch (Exception modelErr) {
                    sink.emit(req.sessionChannel(), "err-" + UUID.randomUUID(),
                            orderedMap("type", "error", "engine", engine(), "runId", req.runId(), "message", "failed to switch model to " + resolvedModel + ": " + modelErr.getMessage()),
                            Map.of("engine", engine(), "runId", req.runId(), "correlationId", req.correlationId()));
                    return;
                }
            }
            JsonNode result = s.client.requestSync("session/prompt", Map.of("sessionId", s.sessionId, "prompt", List.of(Map.of("type", "text", "text", req.content()))), 120);
            String stopReason = result == null ? "end_turn" : result.path("stopReason").asText("end_turn");
            sink.emit(req.sessionChannel(), "done-" + req.runId(),
                    orderedMap("type", "exit", "engine", engine(), "runId", req.runId(), "status", stopReason,
                            "exitCode", "cancelled".equalsIgnoreCase(stopReason) ? 130 : 0, "threadId", s.sessionId),
                    Map.of("engine", engine(), "runId", req.runId(), "correlationId", req.correlationId(), "completedAtMs", System.currentTimeMillis()));
        } catch (Exception e) {
            sink.emit(req.sessionChannel(), "err-" + UUID.randomUUID(),
                    orderedMap("type", "error", "engine", engine(), "runId", req.runId(), "message", String.valueOf(e.getMessage())),
                    Map.of("engine", engine(), "runId", req.runId(), "correlationId", req.correlationId()));
        }
    }

    @Override
    public void interrupt(ChannelName ch, String runId) {
        SessionState s = sessions.get(ch.value());
        if (s != null && s.client.isAlive()) { try { s.client.notify("session/cancel", Map.of("sessionId", s.sessionId)); } catch (Exception ignored) {} }
    }

    @Override
    public boolean sendApprovalDecision(ApprovalRegistry.PendingApproval approval, String decision) {
        SessionState s = sessions.get(approval.sessionChannel());
        if (s == null || !s.client.isAlive()) return false;
        boolean allow = Set.of("accept", "approve", "allow").contains(decision == null ? "" : decision.toLowerCase());
        Object optId = approval.details().get("allowOptionId");
        Map<String, Object> result = (allow && optId != null)
                ? Map.of("outcome", Map.of("outcome", "selected", "optionId", optId))
                : Map.of("outcome", Map.of("outcome", "cancelled"));
        try { s.client.respond(approval.rpcRequestId(), result); return true; } catch (Exception e) { return false; }
    }

    @Override
    public void closeSession(ChannelName ch) {
        SessionState removed = sessions.remove(ch.value());
        approvalRegistry.cancelBySession(ch.value());
        if (removed != null && removed.closed.compareAndSet(false, true)) removed.client.close();
    }

    @Override public void close() { List.copyOf(sessions.keySet()).forEach(k -> closeSession(ChannelName.parse(k))); }

    String resolveModelId(String requestedModel, String requestedEffort) {
        if (requestedModel == null || requestedModel.isBlank()) return null;
        String trimmed = requestedModel.trim();
        if (requestedEffort == null || requestedEffort.isBlank()) return trimmed;
        String eff = requestedEffort.trim().toLowerCase(Locale.ROOT);
        for (Map<String, Object> entry : cachedModels) {
            if (!(entry.get("effortModelMap") instanceof Map<?, ?> map)) continue;
            boolean matches = trimmed.equals(entry.get("id")) || trimmed.equalsIgnoreCase(String.valueOf(entry.get("name")))
                    || map.values().stream().anyMatch(v -> trimmed.equals(String.valueOf(v)));
            if (matches && map.containsKey(eff)) return String.valueOf(map.get(eff));
        }
        return trimmed;
    }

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
        if (existing != null && existing.client.isAlive() && Objects.equals(existing.cwd, cwd)) return existing;
        if (existing != null) { sessions.remove(key, existing); existing.client.close(); }
        SessionState[] holder = new SessionState[1];
        JsonRpcStdioClient client = new JsonRpcStdioClient(List.of(agyBinary, "acp", "--stdio", "--disable-telemetry"), new File(cwd), mapper,
                (m, p) -> { if (holder[0] != null) handleNotification(holder[0], m, p); },
                (id, msg) -> { if (holder[0] != null) handleServerRequest(holder[0], id, msg); },
                r -> { if (holder[0] != null) { sessions.remove(key, holder[0]); approvalRegistry.cancelBySession(key); } });
        try {
            client.requestSync("initialize", Map.of("protocolVersion", 1, "clientCapabilities", Map.of(),
                    "clientInfo", Map.of("name", "relaygate-daemon", "version", "0.1.0")), 15);
            JsonNode resp = (req.resumeThreadId() != null && !req.resumeThreadId().isBlank())
                    ? client.requestSync("session/resume", Map.of("sessionId", req.resumeThreadId(), "cwd", cwd, "mcpServers", List.of()), 20)
                    : client.requestSync("session/new", Map.of("cwd", cwd, "mcpServers", List.of()), 20);
            String sid = resp == null ? req.resumeThreadId() : resp.path("sessionId").asText(req.resumeThreadId());
            if (sid == null || sid.isBlank()) throw new IllegalStateException("antigravity acp did not return sessionId");
            SessionState created = new SessionState(req.sessionChannel(), client, sid, cwd);
            created.sink = sink; holder[0] = created; sessions.put(key, created);
            return created;
        } catch (Exception e) { client.close(); throw e; }
    }

    private void handleNotification(SessionState s, String method, JsonNode params) {
        EventSink sink = s.sink;
        if (sink == null || params == null || !"session/update".equals(method)) return;
        JsonNode upd = params.path("update");
        String type = upd.path("sessionUpdate").asText("");
        String runId = s.activeRunId != null ? s.activeRunId : "run";
        String corr = s.activeCorrelationId != null ? s.activeCorrelationId : runId;
        if ("agent_message_chunk".equals(type)) {
            String delta = upd.path("content").path("text").asText("");
            if (delta.isEmpty()) return;
            long now = System.currentTimeMillis();
            boolean isFirst = !s.firstDeltaSent; s.firstDeltaSent = true;
            Map<String, Object> meta = orderedMap("engine", engine(), "runId", runId, "correlationId", corr, "emittedAtMs", now);
            if (isFirst) { meta.put("firstDelta", true); meta.put("requestAtMs", s.activeRequestedAtMs); meta.put("firstDeltaAtMs", now); meta.put("engineTtftMs", Math.max(0L, now - s.activeRequestedAtMs)); }
            sink.emit(s.channel, "chunk-" + UUID.randomUUID(), orderedMap("type", "chunk", "engine", engine(), "runId", runId, "delta", delta, "firstDelta", isFirst), meta);
        } else if ("agent_thought_chunk".equals(type)) {
            String delta = upd.path("content").path("text").asText("");
            if (!delta.isEmpty()) sink.emit(s.channel, "think-" + UUID.randomUUID(), orderedMap("type", "thinking_chunk", "engine", engine(), "runId", runId, "delta", delta),
                    Map.of("engine", engine(), "runId", runId, "correlationId", corr));
        } else if ("tool_call".equals(type) || "tool_call_update".equals(type)) {
            Map<String, Object> p = orderedMap("type", "tool_status", "engine", engine(), "runId", runId,
                    "tool", upd.path("kind").asText("tool"), "status", upd.path("status").asText("running"), "itemId", upd.path("toolCallId").asText(""));
            String title = upd.path("title").asText("");
            String detail = !title.isBlank() ? title : (upd.hasNonNull("rawInput") ? upd.get("rawInput").toString() : "");
            if (!detail.isBlank() && !"{}".equals(detail)) p.put("detail", detail.length() > 300 ? detail.substring(0, 300) + "…" : detail);
            if (upd.hasNonNull("rawOutput")) {
                String out = upd.get("rawOutput").isTextual() ? upd.get("rawOutput").asText() : upd.get("rawOutput").toString();
                if (!out.isBlank()) p.put("output", out.length() > 1500 ? out.substring(0, 1500) + "…" : out);
            }
            sink.emit(s.channel, "tool-" + UUID.randomUUID(), p, Map.of("engine", engine(), "runId", runId, "correlationId", corr));
        }
    }

    private void handleServerRequest(SessionState s, Object rpcId, JsonNode msg) {
        if ("session/request_permission".equals(msg.path("method").asText(""))) {
            JsonNode params = msg.path("params");
            String allowOpt = null;
            if (params != null && params.path("options").isArray()) {
                for (JsonNode opt : params.get("options")) {
                    if ("allow_once".equals(opt.path("kind").asText())) { allowOpt = opt.path("optionId").asText(null); break; }
                }
            }
            String title = params == null ? "permission" : params.path("toolCall").path("title").asText("permission");
            Map<String, Object> details = orderedMap("method", "session/request_permission");
            if (allowOpt != null) details.put("allowOptionId", allowOpt);
            var pending = approvalRegistry.register(engine(), s.channel.value(), s.activeRunId != null ? s.activeRunId : "run", rpcId, title, details);
            if (s.sink != null) s.sink.emit(s.channel, "apr-" + pending.approvalId(),
                    orderedMap("type", "approval_request", "engine", engine(), "runId", pending.runId(), "approvalId", pending.approvalId(),
                            "kind", title, "reason", title, "expiresAtMs", pending.expiresAtMs(), "options", List.of("accept", "decline")),
                    Map.of("engine", engine(), "runId", pending.runId(), "approvalId", pending.approvalId()));
            return;
        }
        try { s.client.respond(rpcId, Map.of("outcome", Map.of("outcome", "cancelled"))); } catch (Exception ignored) {}
    }

    private static Map<String, Object> orderedMap(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put(String.valueOf(kv[i]), kv[i + 1]);
        return m;
    }
}

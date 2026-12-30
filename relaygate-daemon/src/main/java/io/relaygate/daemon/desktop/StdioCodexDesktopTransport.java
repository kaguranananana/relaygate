package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.daemon.agent.JsonRpcStdioClient;

import java.io.File;
import java.util.*;
import java.util.concurrent.TimeoutException;

/** Stdio JSON-RPC transport backed by {@code codex app-server --stdio} with {@code experimentalApi=true}. */
public final class StdioCodexDesktopTransport implements CodexDesktopTransport {

    private final String codexBinary;
    private final File workDir;
    private final ObjectMapper mapper;
    private final long rpcTimeoutSeconds;
    private volatile JsonRpcStdioClient client;

    public StdioCodexDesktopTransport(String codexBinary, File workDir, ObjectMapper mapper) {
        this(codexBinary, workDir, mapper, 15L);
    }

    public StdioCodexDesktopTransport(String codexBinary, File workDir, ObjectMapper mapper, long rpcTimeoutSeconds) {
        this.codexBinary = (codexBinary == null || codexBinary.isBlank()) ? "codex" : codexBinary.trim();
        this.workDir = workDir;
        this.mapper = mapper;
        this.rpcTimeoutSeconds = rpcTimeoutSeconds;
    }

    private synchronized JsonRpcStdioClient ensureClient() {
        if (client != null && client.isAlive()) return client;
        close();
        try {
            JsonRpcStdioClient created = new JsonRpcStdioClient(
                    List.of(codexBinary, "app-server", "--stdio"), workDir, mapper, (m, p) -> {}, (id, msg) -> {}, r -> {});
            try {
                JsonNode init = created.requestSync("initialize", Map.of(
                        "clientInfo", Map.of("name", "relaygate-daemon-desktop-bridge", "version", "0.1.0"),
                        "capabilities", Map.of("experimentalApi", true)), rpcTimeoutSeconds);
                if (init != null && init.path("capabilities").has("experimentalApi")
                        && !init.path("capabilities").path("experimentalApi").asBoolean(true)) {
                    throw new DesktopBridgeException("experimental_api_unsupported", "codex app-server reported experimentalApi=false");
                }
                created.notify("initialized", Map.of());
                return this.client = created;
            } catch (Exception e) {
                created.close();
                throw (e instanceof DesktopBridgeException d) ? d : translateException("initialize", e);
            }
        } catch (DesktopBridgeException e) { throw e; }
        catch (Exception e) { throw new DesktopBridgeException("experimental_api_unsupported", "failed to launch codex app-server: " + e.getMessage(), e); }
    }

    @Override
    public JsonNode listThreads(String cwd) {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("limit", 100);
        if (cwd != null && !cwd.isBlank()) params.put("cwd", cwd);
        return call("thread/list", params);
    }

    @Override
    public JsonNode readThread(String threadId, boolean includeTurns) {
        return call("thread/read", Map.of("threadId", threadId, "includeTurns", includeTurns));
    }

    @Override
    public String queueAdd(String threadId, String clientUserMessageId, String text) {
        JsonNode result = call("thread/queue/add", Map.of("threadId", threadId, "clientUserMessageId", clientUserMessageId,
                "input", List.of(Map.of("type", "text", "text", text))));
        String receiptId = result == null ? null : result.path("queuedSubmission").path("id").asText(null);
        if (receiptId == null || receiptId.isBlank()) {
            throw new DesktopBridgeException("native_receipt_mismatch", "thread/queue/add response missing queuedSubmission.id");
        }
        return receiptId;
    }

    @Override
    public List<JsonNode> queueList(String threadId) {
        JsonNode res = call("thread/queue/list", Map.of("threadId", threadId));
        List<JsonNode> items = new ArrayList<>();
        if (res != null) {
            JsonNode arr = res.has("data") ? res.get("data")
                    : (res.has("queuedSubmissions") ? res.get("queuedSubmissions") : (res.has("items") ? res.get("items") : (res.isArray() ? res : null)));
            if (arr != null && arr.isArray()) arr.forEach(items::add);
        }
        return items;
    }

    @Override
    public boolean queueDelete(String threadId, String queuedSubmissionId) {
        if (threadId == null || threadId.isBlank() || queuedSubmissionId == null || queuedSubmissionId.isBlank()) return false;
        try { ensureClient().requestSync("thread/queue/delete", Map.of("threadId", threadId, "queuedSubmissionId", queuedSubmissionId), rpcTimeoutSeconds); return true; }
        catch (Exception e) { return false; }
    }

    private JsonNode call(String method, Map<String, Object> params) {
        try { return ensureClient().requestSync(method, params, rpcTimeoutSeconds); }
        catch (Exception e) { throw translateException(method, e); }
    }

    private DesktopBridgeException translateException(String method, Exception e) {
        String msg = String.valueOf(e.getMessage()), low = msg.toLowerCase(Locale.ROOT);
        if (e instanceof TimeoutException || e.getCause() instanceof TimeoutException || low.contains("timeout"))
            return new DesktopBridgeException("rpc_timeout", method + " timed out: " + msg, e);
        if (low.contains("method not found") || low.contains("unknown method") || low.contains("experimental"))
            return new DesktopBridgeException("experimental_api_unsupported", method + " unsupported: " + msg, e);
        if (low.contains("closed") || low.contains("exited"))
            return new DesktopBridgeException("transport_closed", method + " lost connection: " + msg, e);
        return new DesktopBridgeException("native_rpc_error", method + " failed: " + msg, e);
    }

    @Override public synchronized void close() { if (client != null) { client.close(); client = null; } }
}

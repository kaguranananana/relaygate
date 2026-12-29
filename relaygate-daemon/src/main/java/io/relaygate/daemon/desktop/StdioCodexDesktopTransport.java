package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.daemon.agent.JsonRpcStdioClient;

import java.io.File;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeoutException;

/**
 * Real stdio JSON-RPC transport backed by an independent {@code codex app-server --stdio} process
 * initialized with {@code capabilities.experimentalApi = true}.
 */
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
        if (client != null && client.isAlive()) {
            return client;
        }
        if (client != null) {
            client.close();
            client = null;
        }
        try {
            JsonRpcStdioClient created = new JsonRpcStdioClient(
                    List.of(codexBinary, "app-server", "--stdio"),
                    workDir,
                    mapper,
                    (method, params) -> {
                        // Read/queue bridge polls explicitly; ignore unsolicited notifications.
                    },
                    (rpcId, msg) -> {
                        // Never auto-approve any server request on an independent desktop bridge.
                    },
                    reason -> {
                    }
            );
            try {
                JsonNode initResp = created.requestSync("initialize", Map.of(
                        "clientInfo", Map.of("name", "relaygate-daemon-desktop-bridge", "version", "0.1.0"),
                        "capabilities", Map.of("experimentalApi", true)
                ), rpcTimeoutSeconds);
                if (initResp != null && initResp.has("capabilities")
                        && initResp.path("capabilities").has("experimentalApi")
                        && !initResp.path("capabilities").path("experimentalApi").asBoolean(true)) {
                    created.close();
                    throw new DesktopBridgeException("experimental_api_unsupported",
                            "codex app-server reported experimentalApi=false");
                }
                created.notify("initialized", Map.of());
                this.client = created;
                return created;
            } catch (DesktopBridgeException e) {
                created.close();
                throw e;
            } catch (Exception e) {
                created.close();
                throw translateException("initialize", e);
            }
        } catch (DesktopBridgeException e) {
            throw e;
        } catch (Exception e) {
            throw new DesktopBridgeException("experimental_api_unsupported",
                    "failed to launch codex app-server (" + codexBinary + "): " + e.getMessage(), e);
        }
    }

    @Override
    public JsonNode listThreads(String cwd) {
        JsonRpcStdioClient rpc = ensureClient();
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("limit", 100);
        if (cwd != null && !cwd.isBlank()) {
            params.put("cwd", cwd);
        }
        try {
            return rpc.requestSync("thread/list", params, rpcTimeoutSeconds);
        } catch (Exception e) {
            throw translateException("thread/list", e);
        }
    }

    @Override
    public JsonNode readThread(String threadId, boolean includeTurns) {
        JsonRpcStdioClient rpc = ensureClient();
        try {
            return rpc.requestSync("thread/read", Map.of(
                    "threadId", threadId,
                    "includeTurns", includeTurns
            ), rpcTimeoutSeconds);
        } catch (Exception e) {
            throw translateException("thread/read", e);
        }
    }

    @Override
    public String queueAdd(String threadId, String clientUserMessageId, String text) {
        JsonRpcStdioClient rpc = ensureClient();
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("threadId", threadId);
        params.put("clientUserMessageId", clientUserMessageId);
        params.put("input", List.of(Map.of("type", "text", "text", text)));
        try {
            JsonNode result = rpc.requestSync("thread/queue/add", params, rpcTimeoutSeconds);
            String receiptId = result == null ? null : result.path("queuedSubmission").path("id").asText(null);
            if (receiptId == null || receiptId.isBlank()) {
                throw new DesktopBridgeException("native_receipt_mismatch",
                        "thread/queue/add response missing result.queuedSubmission.id");
            }
            return receiptId;
        } catch (DesktopBridgeException e) {
            throw e;
        } catch (Exception e) {
            throw translateException("thread/queue/add", e);
        }
    }

    @Override
    public List<JsonNode> queueList(String threadId) {
        JsonRpcStdioClient rpc = ensureClient();
        try {
            JsonNode result = rpc.requestSync("thread/queue/list", Map.of("threadId", threadId), rpcTimeoutSeconds);
            List<JsonNode> items = new ArrayList<>();
            if (result != null) {
                JsonNode arr = result.has("data") ? result.get("data")
                        : (result.has("queuedSubmissions") ? result.get("queuedSubmissions")
                        : (result.has("items") ? result.get("items") : (result.isArray() ? result : null)));
                if (arr != null && arr.isArray()) {
                    arr.forEach(items::add);
                }
            }
            return items;
        } catch (Exception e) {
            throw translateException("thread/queue/list", e);
        }
    }

    @Override
    public boolean queueDelete(String threadId, String queuedSubmissionId) {
        if (threadId == null || threadId.isBlank() || queuedSubmissionId == null || queuedSubmissionId.isBlank()) {
            return false;
        }
        JsonRpcStdioClient rpc = ensureClient();
        try {
            rpc.requestSync("thread/queue/delete", Map.of(
                    "threadId", threadId,
                    "queuedSubmissionId", queuedSubmissionId
            ), rpcTimeoutSeconds);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private DesktopBridgeException translateException(String method, Exception e) {
        String msg = String.valueOf(e.getMessage());
        String low = msg.toLowerCase(Locale.ROOT);
        if (e instanceof TimeoutException || (e.getCause() instanceof TimeoutException) || low.contains("timeout")) {
            return new DesktopBridgeException("rpc_timeout", method + " timed out: " + msg, e);
        }
        if (low.contains("method not found") || low.contains("unknown method") || low.contains("experimental")) {
            return new DesktopBridgeException("experimental_api_unsupported",
                    method + " unsupported by codex app-server: " + msg, e);
        }
        if (low.contains("closed") || low.contains("exited")) {
            return new DesktopBridgeException("transport_closed", method + " lost connection: " + msg, e);
        }
        return new DesktopBridgeException("native_rpc_error", method + " failed: " + msg, e);
    }

    @Override
    public synchronized void close() {
        if (client != null) {
            client.close();
            client = null;
        }
    }
}

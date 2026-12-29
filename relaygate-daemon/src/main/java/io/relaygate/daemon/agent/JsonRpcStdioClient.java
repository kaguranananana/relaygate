package io.relaygate.daemon.agent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Minimal newline-delimited JSON-RPC 2.0 client over a managed child process's stdio pipes.
 */
public class JsonRpcStdioClient implements AutoCloseable {

    private final ObjectMapper mapper;
    private final Process process;
    private final BufferedWriter stdin;
    private final AtomicLong nextId = new AtomicLong(1L);
    private final ConcurrentHashMap<Long, CompletableFuture<JsonNode>> inflight = new ConcurrentHashMap<>();
    private final Object writeLock = new Object();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final Thread readerThread;

    public JsonRpcStdioClient(List<String> command,
                              File workDir,
                              ObjectMapper mapper,
                              BiConsumer<String, JsonNode> onNotification,
                              BiConsumer<Object, JsonNode> onServerRequest,
                              Consumer<String> onExit) throws Exception {
        this.mapper = mapper;
        ProcessBuilder pb = new ProcessBuilder(command);
        if (workDir != null && workDir.isDirectory()) {
            pb.directory(workDir);
        }
        pb.redirectErrorStream(false);
        this.process = pb.start();
        this.stdin = new BufferedWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8));

        // Drain stderr on a daemon thread so the child never blocks on a full pipe buffer.
        Thread stderrDrainer = new Thread(() -> {
            try (BufferedReader err = new BufferedReader(
                    new InputStreamReader(process.getErrorStream(), StandardCharsets.UTF_8))) {
                while (err.readLine() != null) {
                    // Intentionally do not log prompts/tokens/tool outputs from child stderr.
                }
            } catch (Exception ignored) {
            }
        }, "agent-stderr-" + process.pid());
        stderrDrainer.setDaemon(true);
        stderrDrainer.start();

        this.readerThread = new Thread(() -> {
            try (BufferedReader out = new BufferedReader(
                    new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = out.readLine()) != null) {
                    if (line.isBlank()) {
                        continue;
                    }
                    JsonNode msg;
                    try {
                        msg = mapper.readTree(line);
                    } catch (Exception ignored) {
                        continue;
                    }
                    boolean hasMethod = msg.hasNonNull("method");
                    boolean hasId = msg.has("id") && !msg.get("id").isNull();
                    if (hasMethod && hasId) {
                        if (onServerRequest != null) {
                            Object reqId = msg.get("id").isNumber() ? msg.get("id").asLong() : msg.get("id").asText();
                            onServerRequest.accept(reqId, msg);
                        }
                    } else if (hasMethod) {
                        if (onNotification != null) {
                            onNotification.accept(msg.get("method").asText(), msg.get("params"));
                        }
                    } else if (hasId) {
                        long id = msg.get("id").asLong();
                        CompletableFuture<JsonNode> fut = inflight.remove(id);
                        if (fut != null) {
                            if (msg.hasNonNull("error")) {
                                String errMsg = msg.get("error").path("message").asText("rpc error");
                                fut.completeExceptionally(new IllegalStateException(errMsg));
                            } else {
                                fut.complete(msg.get("result"));
                            }
                        }
                    }
                }
            } catch (Exception ignored) {
            } finally {
                failAllInflight("agent subprocess closed");
                if (onExit != null && !closed.get()) {
                    onExit.accept("subprocess exited");
                }
            }
        }, "agent-stdout-" + process.pid());
        this.readerThread.setDaemon(true);
        this.readerThread.start();
    }

    public CompletableFuture<JsonNode> request(String method, Object params) {
        long id = nextId.getAndIncrement();
        CompletableFuture<JsonNode> fut = new CompletableFuture<>();
        inflight.put(id, fut);
        Map<String, Object> frame = new LinkedHashMap<>();
        frame.put("jsonrpc", "2.0");
        frame.put("id", id);
        frame.put("method", method);
        frame.put("params", params == null ? Map.of() : params);
        try {
            writeFrame(frame);
        } catch (Exception e) {
            inflight.remove(id);
            fut.completeExceptionally(e);
        }
        return fut;
    }

    public JsonNode requestSync(String method, Object params, long timeoutSeconds) throws Exception {
        return request(method, params).get(timeoutSeconds, TimeUnit.SECONDS);
    }

    public void notify(String method, Object params) throws Exception {
        Map<String, Object> frame = new LinkedHashMap<>();
        frame.put("jsonrpc", "2.0");
        frame.put("method", method);
        frame.put("params", params == null ? Map.of() : params);
        writeFrame(frame);
    }

    public void respond(Object id, Object result) throws Exception {
        Map<String, Object> frame = new LinkedHashMap<>();
        frame.put("jsonrpc", "2.0");
        frame.put("id", id);
        frame.put("result", result == null ? Map.of() : result);
        writeFrame(frame);
    }

    public boolean isAlive() {
        return !closed.get() && process.isAlive();
    }

    private void writeFrame(Map<String, Object> frame) throws Exception {
        String encoded = mapper.writeValueAsString(frame);
        synchronized (writeLock) {
            if (closed.get()) {
                throw new IllegalStateException("json-rpc client closed");
            }
            stdin.write(encoded);
            stdin.newLine();
            stdin.flush();
        }
    }

    private void failAllInflight(String reason) {
        inflight.forEach((id, fut) -> fut.completeExceptionally(new IllegalStateException(reason)));
        inflight.clear();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        failAllInflight("json-rpc client closed");
        try {
            stdin.close();
        } catch (Exception ignored) {
        }
        process.descendants().forEach(ProcessHandle::destroy);
        process.destroy();
        try {
            if (!process.waitFor(2, TimeUnit.SECONDS)) {
                process.descendants().forEach(ProcessHandle::destroyForcibly);
                process.destroyForcibly();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            process.destroyForcibly();
        }
    }
}

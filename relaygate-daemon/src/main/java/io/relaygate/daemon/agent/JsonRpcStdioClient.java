package io.relaygate.daemon.agent;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/** Minimal newline-delimited JSON-RPC 2.0 client over a child process's stdio pipes. */
public class JsonRpcStdioClient implements AutoCloseable {

    private final ObjectMapper mapper;
    private final Process process;
    private final BufferedWriter stdin;
    private final AtomicLong nextId = new AtomicLong(1L);
    private final ConcurrentHashMap<Long, CompletableFuture<JsonNode>> inflight = new ConcurrentHashMap<>();
    private final Object writeLock = new Object();
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public JsonRpcStdioClient(List<String> command, File workDir, ObjectMapper mapper,
                              BiConsumer<String, JsonNode> onNotification,
                              BiConsumer<Object, JsonNode> onServerRequest,
                              Consumer<String> onExit) throws Exception {
        this.mapper = mapper;
        ProcessBuilder pb = new ProcessBuilder(command).redirectErrorStream(false);
        if (workDir != null && workDir.isDirectory()) pb.directory(workDir);
        this.process = pb.start();
        this.stdin = new BufferedWriter(new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8));

        startDaemon("agent-stderr-" + process.pid(), () -> {
            try (BufferedReader err = new BufferedReader(new InputStreamReader(process.getErrorStream(), StandardCharsets.UTF_8))) {
                while (err.readLine() != null) {}
            } catch (Exception ignored) {}
        });
        startDaemon("agent-stdout-" + process.pid(), () -> {
            try (BufferedReader out = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = out.readLine()) != null) {
                    if (line.isBlank()) continue;
                    JsonNode msg;
                    try { msg = mapper.readTree(line); } catch (Exception ignored) { continue; }
                    boolean hasMethod = msg.hasNonNull("method");
                    boolean hasId = msg.has("id") && !msg.get("id").isNull();
                    if (hasMethod && hasId && onServerRequest != null) {
                        onServerRequest.accept(msg.get("id").isNumber() ? msg.get("id").asLong() : msg.get("id").asText(), msg);
                    } else if (hasMethod && onNotification != null) {
                        onNotification.accept(msg.get("method").asText(), msg.get("params"));
                    } else if (hasId) {
                        CompletableFuture<JsonNode> fut = inflight.remove(msg.get("id").asLong());
                        if (fut != null) {
                            if (msg.hasNonNull("error")) fut.completeExceptionally(new IllegalStateException(msg.get("error").path("message").asText("rpc error")));
                            else fut.complete(msg.get("result"));
                        }
                    }
                }
            } catch (Exception ignored) {}
            finally {
                failAllInflight("agent subprocess closed");
                if (onExit != null && !closed.get()) onExit.accept("subprocess exited");
            }
        });
    }

    private static void startDaemon(String name, Runnable task) {
        Thread t = new Thread(task, name); t.setDaemon(true); t.start();
    }

    public CompletableFuture<JsonNode> request(String method, Object params) {
        long id = nextId.getAndIncrement();
        CompletableFuture<JsonNode> fut = new CompletableFuture<>();
        inflight.put(id, fut);
        try { writeFrame(Map.of("jsonrpc", "2.0", "id", id, "method", method, "params", params == null ? Map.of() : params)); }
        catch (Exception e) { inflight.remove(id); fut.completeExceptionally(e); }
        return fut;
    }

    public JsonNode requestSync(String method, Object params, long timeoutSeconds) throws Exception {
        return request(method, params).get(timeoutSeconds, TimeUnit.SECONDS);
    }

    public void notify(String method, Object params) throws Exception {
        writeFrame(Map.of("jsonrpc", "2.0", "method", method, "params", params == null ? Map.of() : params));
    }

    public void respond(Object id, Object result) throws Exception {
        writeFrame(Map.of("jsonrpc", "2.0", "id", id, "result", result == null ? Map.of() : result));
    }

    public boolean isAlive() { return !closed.get() && process.isAlive(); }

    private void writeFrame(Map<String, Object> frame) throws Exception {
        String encoded = mapper.writeValueAsString(frame);
        synchronized (writeLock) {
            if (closed.get()) throw new IllegalStateException("json-rpc client closed");
            stdin.write(encoded); stdin.newLine(); stdin.flush();
        }
    }

    private void failAllInflight(String reason) {
        inflight.forEach((id, fut) -> fut.completeExceptionally(new IllegalStateException(reason)));
        inflight.clear();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        failAllInflight("json-rpc client closed");
        try { stdin.close(); } catch (Exception ignored) {}
        process.descendants().forEach(ProcessHandle::destroy);
        process.destroy();
        try {
            if (!process.waitFor(2, TimeUnit.SECONDS)) {
                process.descendants().forEach(ProcessHandle::destroyForcibly);
                process.destroyForcibly();
            }
        } catch (InterruptedException e) { Thread.currentThread().interrupt(); process.destroyForcibly(); }
    }
}

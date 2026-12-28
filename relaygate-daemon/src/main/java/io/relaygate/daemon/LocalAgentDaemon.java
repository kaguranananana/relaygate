package io.relaygate.daemon;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.ChannelNamespace;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import io.relaygate.protocol.WSFrameType;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Lightweight local Agent Daemon bridging local shell / CLI agents (Claude Code / Codex / zsh)
 * to RelayGate over an outbound WebSocket connection, with serialized frame writes, heartbeat
 * keepalive, auto-reconnect, optional passcode auth bootstrap, and cold EventBatch archiving.
 */
public class LocalAgentDaemon {

    private static final long HEARTBEAT_INTERVAL_SECONDS = 20L;
    private static final long INITIAL_RECONNECT_MILLIS = 1_000L;
    private static final long MAX_RECONNECT_MILLIS = 15_000L;
    private static final long STABLE_CONNECTION_MILLIS = 10_000L;
    private static final long SEND_TIMEOUT_SECONDS = 10L;

    private final URI baseServerUri;
    private final String nodeId;
    private final String deviceDisplayName;
    private final ChannelName daemonChannel;
    private final String controlBaseUrl;
    private final String userId;
    private final String accessPasscode;
    private final File workDir;
    private final WSEnvelopeCodec codec = new WSEnvelopeCodec();
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final HttpClient httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private final ExecutorService runner = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "daemon-command-runner");
        t.setDaemon(true);
        return t;
    });
    private final ExecutorService sendExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "daemon-ws-sender");
        t.setDaemon(true);
        return t;
    });
    private final ScheduledExecutorService heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "daemon-heartbeat");
        t.setDaemon(true);
        return t;
    });
    private final AtomicReference<Process> activeProcess = new AtomicReference<>();
    private final AtomicReference<WebSocket> activeSocket = new AtomicReference<>();
    private final ConcurrentHashMap<String, AtomicLong> sessionSeqs = new ConcurrentHashMap<>();
    private final EventBatchArchiver archiver;
    private final AtomicReference<String> bearerToken;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public LocalAgentDaemon(URI serverUri, String nodeId) {
        this(serverUri, nodeId, null, null, null, null, null, null);
    }

    public LocalAgentDaemon(URI serverUri, String nodeId, String controlBaseUrl) {
        this(serverUri, nodeId, controlBaseUrl, null, null, null, null, null);
    }

    public LocalAgentDaemon(URI serverUri, String nodeId, String controlBaseUrl, String bearerToken) {
        this(serverUri, nodeId, controlBaseUrl, bearerToken, null, null, null, null);
    }

    public LocalAgentDaemon(URI serverUri,
                            String nodeId,
                            String controlBaseUrl,
                            String bearerToken,
                            String userId,
                            String accessPasscode,
                            String deviceDisplayName,
                            File workDir) {
        this.baseServerUri = serverUri;
        this.nodeId = nodeId;
        this.deviceDisplayName = (deviceDisplayName == null || deviceDisplayName.isBlank())
                ? defaultDisplayName(nodeId) : deviceDisplayName.trim();
        this.daemonChannel = ChannelName.of(ChannelNamespace.DAEMON, nodeId);
        this.controlBaseUrl = normalizeBaseUrl(controlBaseUrl);
        this.userId = (userId == null || userId.isBlank()) ? System.getProperty("user.name", "dev-user") : userId.trim();
        this.accessPasscode = accessPasscode;
        this.workDir = (workDir != null && workDir.isDirectory()) ? workDir : new File(System.getProperty("user.dir"));
        this.bearerToken = new AtomicReference<>(bearerToken);
        this.archiver = (this.controlBaseUrl == null)
                ? null : new EventBatchArchiver(this.controlBaseUrl, bearerToken);
    }

    public void start() throws InterruptedException {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            running.set(false);
            Process p = activeProcess.getAndSet(null);
            if (p != null) {
                p.descendants().forEach(ProcessHandle::destroyForcibly);
                p.destroyForcibly();
            }
            WebSocket ws = activeSocket.getAndSet(null);
            if (ws != null) {
                ws.abort();
            }
            if (archiver != null) {
                archiver.close();
            }
            heartbeatScheduler.shutdownNow();
            sendExecutor.shutdownNow();
            runner.shutdownNow();
        }));

        long backoffMillis = INITIAL_RECONNECT_MILLIS;
        while (running.get()) {
            long startedAt = System.currentTimeMillis();
            try {
                bootstrapAuthIfConfigured();
                URI connectUri = buildConnectUri(baseServerUri, bearerToken.get());
                runSingleConnection(connectUri);
                if (System.currentTimeMillis() - startedAt >= STABLE_CONNECTION_MILLIS) {
                    backoffMillis = INITIAL_RECONNECT_MILLIS;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                System.err.println("[daemon] connection error: " + e.getMessage());
            }
            if (!running.get()) {
                break;
            }
            System.out.println("[daemon] reconnecting in " + backoffMillis + "ms...");
            Thread.sleep(backoffMillis);
            backoffMillis = Math.min(backoffMillis * 2L, MAX_RECONNECT_MILLIS);
        }
    }

    private void runSingleConnection(URI connectUri) throws InterruptedException {
        CountDownLatch closed = new CountDownLatch(1);
        StringBuilder frameBuffer = new StringBuilder();
        AtomicReference<ScheduledFuture<?>> pingTask = new AtomicReference<>();

        WebSocket ws = httpClient.newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .buildAsync(connectUri, new WebSocket.Listener() {
                    @Override
                    public void onOpen(WebSocket webSocket) {
                        activeSocket.set(webSocket);
                        System.out.println("[daemon] connected to " + redactToken(connectUri)
                                + ", subscribing " + daemonChannel + " (cwd=" + workDir.getAbsolutePath() + ")");
                        enqueueSend(webSocket, WSEnvelope.builder(WSFrameType.SUBSCRIBE).channel(daemonChannel).build());
                        pingTask.set(heartbeatScheduler.scheduleAtFixedRate(
                                () -> enqueueSend(webSocket, WSEnvelope.builder(WSFrameType.PING)
                                        .serverTimestamp(System.currentTimeMillis()).build()),
                                HEARTBEAT_INTERVAL_SECONDS, HEARTBEAT_INTERVAL_SECONDS, TimeUnit.SECONDS));
                        webSocket.request(1);
                    }

                    @Override
                    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                        frameBuffer.append(data);
                        if (last) {
                            try {
                                handleFrame(webSocket, codec.decode(frameBuffer.toString()));
                            } catch (Exception e) {
                                System.err.println("[daemon] failed to handle frame: " + e.getMessage());
                            }
                            frameBuffer.setLength(0);
                        }
                        webSocket.request(1);
                        return null;
                    }

                    @Override
                    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
                        activeSocket.compareAndSet(webSocket, null);
                        System.out.println("[daemon] closed code=" + statusCode + " reason=" + reason);
                        closed.countDown();
                        return null;
                    }

                    @Override
                    public void onError(WebSocket webSocket, Throwable error) {
                        activeSocket.compareAndSet(webSocket, null);
                        System.err.println("[daemon] ws error: " + error.getMessage());
                        closed.countDown();
                    }
                })
                .join();

        try {
            closed.await();
        } finally {
            activeSocket.compareAndSet(ws, null);
            ScheduledFuture<?> task = pingTask.getAndSet(null);
            if (task != null) {
                task.cancel(false);
            }
            ws.abort();
        }
    }

    @SuppressWarnings("unchecked")
    private void bootstrapAuthIfConfigured() throws Exception {
        if (controlBaseUrl == null || accessPasscode == null || accessPasscode.isBlank()) {
            return;
        }
        Map<String, Object> tokenPayload = Map.of(
                "userId", userId,
                "role", "daemon",
                "deviceId", nodeId,
                "passcode", accessPasscode);
        HttpRequest tokenReq = HttpRequest.newBuilder(URI.create(controlBaseUrl + "/api/v1/auth/token"))
                .timeout(Duration.ofSeconds(8))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(tokenPayload)))
                .build();
        HttpResponse<String> tokenResp = httpClient.send(tokenReq, HttpResponse.BodyHandlers.ofString());
        if (tokenResp.statusCode() >= 300) {
            throw new IllegalStateException("control token auth failed status=" + tokenResp.statusCode()
                    + " body=" + tokenResp.body());
        }
        Map<String, Object> parsed = objectMapper.readValue(tokenResp.body(), Map.class);
        String token = String.valueOf(parsed.get("token"));
        bearerToken.set(token);
        if (archiver != null) {
            archiver.updateBearerToken(token);
        }

        Map<String, Object> devPayload = Map.of(
                "deviceId", nodeId,
                "ownerUserId", userId,
                "name", deviceDisplayName);
        HttpRequest devReq = HttpRequest.newBuilder(URI.create(controlBaseUrl + "/api/v1/devices"))
                .timeout(Duration.ofSeconds(8))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + token)
                .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(devPayload)))
                .build();
        HttpResponse<String> devResp = httpClient.send(devReq, HttpResponse.BodyHandlers.ofString());
        if (devResp.statusCode() >= 300) {
            throw new IllegalStateException("device registration failed status=" + devResp.statusCode()
                    + " body=" + devResp.body());
        }
        System.out.println("[daemon] authenticated & registered device=" + nodeId + " user=" + userId);
    }

    private void handleFrame(WebSocket ws, WSEnvelope envelope) {
        if (envelope.getFrameType() == WSFrameType.RECONNECT) {
            System.out.println("[daemon] received RECONNECT directive from gateway, rotating connection");
            sendExecutor.execute(() -> {
                try {
                    ws.sendClose(WebSocket.NORMAL_CLOSURE, "gateway reconnect").get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    ws.abort();
                }
            });
            return;
        }
        if (envelope.getFrameType() != WSFrameType.DATA) {
            return;
        }
        if (envelope.isAckRequired() && envelope.getId() != null) {
            enqueueSend(ws, WSEnvelope.builder(WSFrameType.ACK).ackId(envelope.getId()).build());
        }
        if (!(envelope.getPayload() instanceof Map<?, ?> map)) {
            return;
        }
        String type = String.valueOf(map.get("type"));
        if ("control".equals(type) && "stop".equals(map.get("command"))) {
            Process p = activeProcess.getAndSet(null);
            if (p != null) {
                p.descendants().forEach(ProcessHandle::destroyForcibly);
                p.destroyForcibly();
                System.out.println("[daemon] active process stopped by remote control command");
            }
            return;
        }
        if ("prompt".equals(type)) {
            String sessionCh = map.get("sessionChannel") == null ? "session:demo-1" : String.valueOf(map.get("sessionChannel"));
            String content = map.get("content") == null ? "" : String.valueOf(map.get("content"));
            String runId = map.get("runId") == null ? "run-" + UUID.randomUUID().toString().substring(0, 8) : String.valueOf(map.get("runId"));
            runner.execute(() -> streamShellOutput(ChannelName.parse(sessionCh), runId, content));
        }
    }

    private void streamShellOutput(ChannelName sessionChannel, String runId, String command) {
        emitSessionEvent(sessionChannel, "start-" + runId,
                orderedMap("type", "start", "runId", runId, "command", command, "cwd", workDir.getAbsolutePath()));
        try {
            ProcessBuilder pb = buildShellCommand(command)
                    .directory(workDir)
                    .redirectErrorStream(true);
            Process proc = pb.start();
            activeProcess.set(proc);
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    emitSessionEvent(sessionChannel, "chunk-" + UUID.randomUUID(),
                            orderedMap("type", "chunk", "runId", runId, "delta", line));
                }
            }
            int exitCode = proc.waitFor();
            emitSessionEvent(sessionChannel, "done-" + runId,
                    orderedMap("type", "exit", "runId", runId, "exitCode", exitCode));
        } catch (Exception e) {
            emitSessionEvent(sessionChannel, "err-" + UUID.randomUUID(),
                    orderedMap("type", "error", "runId", runId, "message", String.valueOf(e.getMessage())));
        } finally {
            activeProcess.set(null);
        }
    }

    private ProcessBuilder buildShellCommand(String command) {
        String customShell = System.getenv("RELAYGATE_SHELL");
        if (customShell != null && !customShell.isBlank()) {
            return new ProcessBuilder(customShell, "-lc", command);
        }
        File zsh = new File("/bin/zsh");
        if (zsh.exists() && zsh.canExecute()) {
            return new ProcessBuilder("/bin/zsh", "-lc", command);
        }
        return new ProcessBuilder("/bin/sh", "-c", command);
    }

    private void emitSessionEvent(ChannelName sessionChannel, String id, Map<String, Object> payload) {
        // Align with gateway PerChannelSeqGenerator epoch-based monotonic sequence space
        long ts = System.currentTimeMillis();
        long seq = sessionSeqs.computeIfAbsent(sessionChannel.value(), k -> new AtomicLong(0L))
                .updateAndGet(prev -> Math.max(prev + 1L, ts * 1_000L));
        WSEnvelope envelope = WSEnvelope.builder(WSFrameType.DATA)
                .id(id)
                .channel(sessionChannel)
                .seq(seq)
                .serverTimestamp(ts)
                .payload(payload)
                .build();
        enqueueSend(null, envelope);
        if (archiver != null) {
            archiver.enqueue(sessionChannel.value(), seq, id, "daemon:" + nodeId, payload, ts);
        }
    }

    /**
     * Serializes all outbound WebSocket frames on a single thread and awaits each sendText future so
     * JDK HttpClient WebSocket never throws {@code IllegalStateException("Send pending")}.
     * When {@code pinnedSocket} is null, resolves the currently active socket so in-flight commands
     * continue streaming across gateway reconnects.
     */
    private void enqueueSend(WebSocket pinnedSocket, WSEnvelope envelope) {
        String encoded = codec.encode(envelope);
        sendExecutor.execute(() -> {
            WebSocket target = pinnedSocket != null ? pinnedSocket : activeSocket.get();
            if (target == null || target.isOutputClosed()) {
                return;
            }
            try {
                target.sendText(encoded, true).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (Exception e) {
                System.err.println("[daemon] sendText failed type=" + envelope.getFrameType() + " cause=" + e.getMessage());
            }
        });
    }

    private static URI buildConnectUri(URI base, String token) {
        if (token == null || token.isBlank() || (base.getQuery() != null && base.getQuery().contains("token="))) {
            return base;
        }
        String raw = base.toString();
        String sep = raw.contains("?") ? "&" : "?";
        return URI.create(raw + sep + "token=" + URLEncoder.encode(token, StandardCharsets.UTF_8));
    }

    private static String redactToken(URI uri) {
        return uri.toString().replaceAll("(token=)[^&]+", "$1***");
    }

    private static String normalizeBaseUrl(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String trimmed = raw.trim();
        return trimmed.endsWith("/") ? trimmed.substring(0, trimmed.length() - 1) : trimmed;
    }

    private static String defaultDisplayName(String nodeId) {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return nodeId;
        }
    }

    private static Map<String, Object> orderedMap(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }

    public static void main(String[] args) throws Exception {
        String url = args.length > 0 ? args[0] : envOrDefault("RELAYGATE_WS_URL", "ws://localhost:8090/ws");
        String nodeId = args.length > 1 ? args[1] : envOrDefault("RELAYGATE_NODE_ID", "mac-01");
        String controlUrl = args.length > 2 ? args[2] : System.getenv("RELAYGATE_CONTROL_URL");
        String token = args.length > 3 ? args[3] : System.getenv("RELAYGATE_AUTH_TOKEN");
        String userId = envOrDefault("RELAYGATE_USER_ID", System.getProperty("user.name", "dev-user"));
        String passcode = System.getenv("RELAYGATE_PASSCODE");
        String deviceName = System.getenv("RELAYGATE_DEVICE_NAME");
        String workDirPath = System.getenv("RELAYGATE_WORKDIR");
        File workDir = (workDirPath == null || workDirPath.isBlank()) ? null : new File(workDirPath);
        new LocalAgentDaemon(URI.create(url), nodeId, controlUrl, token, userId, passcode, deviceName, workDir).start();
    }

    private static String envOrDefault(String key, String fallback) {
        String val = System.getenv(key);
        return (val == null || val.isBlank()) ? fallback : val.trim();
    }
}

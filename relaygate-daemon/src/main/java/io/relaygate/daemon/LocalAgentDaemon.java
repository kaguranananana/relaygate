package io.relaygate.daemon;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.daemon.agent.AgentAdapter;
import io.relaygate.daemon.agent.AntigravityAcpAdapter;
import io.relaygate.daemon.agent.ApprovalRegistry;
import io.relaygate.daemon.agent.CodexAppServerAdapter;
import io.relaygate.daemon.desktop.AntigravityDesktopSessionBridge;
import io.relaygate.daemon.desktop.CodexDesktopSessionBridge;
import io.relaygate.daemon.desktop.CommandExecutionTracker;
import io.relaygate.daemon.desktop.DesktopSessionBridge;
import io.relaygate.daemon.desktop.DesktopSessionRouter;
import io.relaygate.daemon.desktop.ProjectAuthorization;
import io.relaygate.daemon.desktop.SessionBinding;
import io.relaygate.daemon.desktop.SessionBindingStore;
import io.relaygate.daemon.desktop.SessionSource;
import io.relaygate.daemon.desktop.StdioCodexDesktopTransport;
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
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
    private static final long DEFAULT_TOKEN_REFRESH_SECONDS = 12L * 3_600L;
    private static final long MIN_TOKEN_REFRESH_COOLDOWN_MS = 5_000L;
    private static final int MAX_SEEN_INBOUND_IDS = 2_048;
    private static final long INITIAL_RECONNECT_MILLIS = 1_000L;
    private static final long MAX_RECONNECT_MILLIS = 15_000L;
    private static final long STABLE_CONNECTION_MILLIS = 10_000L;
    private static final long SEND_TIMEOUT_SECONDS = 10L;
    // Keep each WebSocket text fragment well below Netty's 64 KiB maxFrameBytes even for 3-byte UTF-8 CJK text.
    static final int MAX_WS_FRAME_CHARS = 16_000;

    private final URI baseServerUri;
    private final String nodeId;
    private final String deviceDisplayName;
    private final ChannelName daemonChannel;
    private final String controlBaseUrl;
    private final String userId;
    private final String accessPasscode;
    private final File workDir;
    private final ProjectAuthorization projectAuthorization;
    private final WSEnvelopeCodec codec = new WSEnvelopeCodec();
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final HttpClient httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private final ExecutorService runner = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "daemon-agent-runner");
        t.setDaemon(true);
        return t;
    });
    private final ExecutorService shellRunner = Executors.newSingleThreadExecutor(r -> {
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
    private final ConcurrentHashMap<String, String> sessionEngines = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Deque<Map<String, Object>>> sessionMetaRing = new ConcurrentHashMap<>();
    private static final int MAX_DIAG_META_PER_SESSION = 100;
    private final ApprovalRegistry approvalRegistry = new ApprovalRegistry(120_000L);
    private final Map<String, AgentAdapter> adapters;
    private final AntigravityDesktopSessionBridge agyDesktopBridge;
    private final DesktopSessionRouter desktopRouter;
    private final EventBatchArchiver archiver;
    private final AtomicReference<String> bearerToken;
    private final AtomicLong lastTokenRefreshMs = new AtomicLong(0L);
    private final Object tokenRefreshLock = new Object();
    private final AtomicBoolean hasSubscribedDaemon = new AtomicBoolean(false);
    private final AtomicLong lastDaemonSeq = new AtomicLong(0L);
    private final AtomicLong lastSubscribedLatestSeq = new AtomicLong(0L);
    private final Map<String, Boolean> seenInboundIds = new LinkedHashMap<>(256, 0.75f, false) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) {
            return size() > MAX_SEEN_INBOUND_IDS;
        }
    };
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
        this(serverUri, nodeId, controlBaseUrl, bearerToken, userId, accessPasscode, deviceDisplayName, workDir,
                resolvePathEnv("RELAYGATE_STATE_DIR", Path.of(System.getProperty("user.home", "."), ".relaygate", "state")));
    }

    LocalAgentDaemon(URI serverUri,
                     String nodeId,
                     String controlBaseUrl,
                     String bearerToken,
                     String userId,
                     String accessPasscode,
                     String deviceDisplayName,
                     File workDir,
                     Path stateDir) {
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
        this.adapters = Map.of(
                "codex", new CodexAppServerAdapter(this.workDir, this.objectMapper, this.approvalRegistry),
                "antigravity", new AntigravityAcpAdapter(this.workDir, this.objectMapper, this.approvalRegistry)
        );
        this.projectAuthorization = ProjectAuthorization.fromEnvOrDefault(
                System.getenv("RELAYGATE_AUTHORIZED_ROOTS"), this.workDir);
        SessionBindingStore bindingStore = new SessionBindingStore(stateDir, this.objectMapper, this.projectAuthorization);
        CommandExecutionTracker commandTracker = new CommandExecutionTracker(stateDir, this.objectMapper);
        String codexBin = envOrDefault("RELAYGATE_CODEX_BIN", "codex");
        long codexPollMs = envLong("RELAYGATE_CODEX_POLL_MS", 1_500L);
        long codexInterruptedGraceMs = envLong("RELAYGATE_CODEX_INTERRUPTED_GRACE_MS", 15_000L);
        long codexQueueGraceMs = envLong("RELAYGATE_CODEX_QUEUE_GRACE_MS", 10_000L);
        Path agyBrainDir = resolvePathEnv("RELAYGATE_AGY_BRAIN_DIR",
                Path.of(System.getProperty("user.home", "."), ".gemini", "antigravity", "brain"));
        String agySidecarUrl = System.getenv("RELAYGATE_AGY_SIDECAR_URL");
        String agySidecarToken = System.getenv("RELAYGATE_AGY_SIDECAR_TOKEN");
        long agyPollMs = envLong("RELAYGATE_AGY_POLL_MS", 1_500L);
        long agySettleMs = envLong("RELAYGATE_AGY_SETTLE_MS", 2_000L);
        boolean fullTransparency = !"false".equalsIgnoreCase(envOrDefault("RELAYGATE_FULL_TRANSPARENCY", "true"));
        DesktopSessionBridge codexDesktop = new CodexDesktopSessionBridge(
                new StdioCodexDesktopTransport(codexBin, this.workDir, this.objectMapper),
                codexPollMs, codexInterruptedGraceMs, codexQueueGraceMs, 180_000L, fullTransparency);
        this.agyDesktopBridge = new AntigravityDesktopSessionBridge(
                agyBrainDir, agySidecarUrl, agySidecarToken, this.objectMapper, agyPollMs, agySettleMs, 180_000L, fullTransparency);
        this.desktopRouter = new DesktopSessionRouter(
                nodeId,
                bindingStore,
                commandTracker,
                Map.of(
                        SessionSource.CODEX_DESKTOP, codexDesktop,
                        SessionSource.ANTIGRAVITY_DESKTOP, this.agyDesktopBridge
                ));
        this.archiver = (this.controlBaseUrl == null)
                ? null : new EventBatchArchiver(this.controlBaseUrl, bearerToken, this::refreshTokenForControlOrNull);
    }

    public void start() throws InterruptedException {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            running.set(false);
            desktopRouter.close();
            adapters.values().forEach(AgentAdapter::close);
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
            shellRunner.shutdownNow();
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
        AtomicReference<ScheduledFuture<?>> tokenRefreshTask = new AtomicReference<>();

        WebSocket ws = httpClient.newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .buildAsync(connectUri, new WebSocket.Listener() {
                    @Override
                    public void onOpen(WebSocket webSocket) {
                        activeSocket.set(webSocket);
                        WSEnvelope subscribeEnvelope = buildDaemonSubscribeEnvelope();
                        System.out.println("[daemon] connected to " + redactToken(connectUri)
                                + ", subscribing " + daemonChannel
                                + (subscribeEnvelope.getLastSeq() != null ? " lastSeq=" + subscribeEnvelope.getLastSeq() : "")
                                + " (cwd=" + workDir.getAbsolutePath() + ")");
                        enqueueSend(webSocket, subscribeEnvelope);
                        desktopRouter.reconcileAllPendingOnStartup(LocalAgentDaemon.this::emitSessionEvent);
                        pingTask.set(heartbeatScheduler.scheduleAtFixedRate(
                                () -> enqueueSend(webSocket, WSEnvelope.builder(WSFrameType.PING)
                                        .serverTimestamp(System.currentTimeMillis()).build()),
                                HEARTBEAT_INTERVAL_SECONDS, HEARTBEAT_INTERVAL_SECONDS, TimeUnit.SECONDS));
                        if (canRefreshAuthToken()) {
                            long refreshSec = Math.max(60L, envLong("RELAYGATE_TOKEN_REFRESH_SECONDS", DEFAULT_TOKEN_REFRESH_SECONDS));
                            tokenRefreshTask.set(heartbeatScheduler.scheduleAtFixedRate(
                                    () -> refreshTokenForControlOrNull(),
                                    refreshSec, refreshSec, TimeUnit.SECONDS));
                        }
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
            ScheduledFuture<?> refreshTask = tokenRefreshTask.getAndSet(null);
            if (refreshTask != null) {
                refreshTask.cancel(false);
            }
            ws.abort();
        }
    }

    WSEnvelope buildDaemonSubscribeEnvelope() {
        WSEnvelope.Builder builder = WSEnvelope.builder(WSFrameType.SUBSCRIBE).channel(daemonChannel);
        if (hasSubscribedDaemon.get()) {
            builder.lastSeq(lastDaemonSeq.get());
        }
        return builder.build();
    }

    private boolean canRefreshAuthToken() {
        return controlBaseUrl != null && accessPasscode != null && !accessPasscode.isBlank();
    }

    private String refreshTokenForControlOrNull() {
        if (!canRefreshAuthToken()) {
            return null;
        }
        try {
            return issueFreshAuthToken(false);
        } catch (Exception e) {
            System.err.println("[daemon] periodic/401 token refresh failed: " + e.getMessage());
            return null;
        }
    }

    @SuppressWarnings("unchecked")
    private String issueFreshAuthToken(boolean force) throws Exception {
        synchronized (tokenRefreshLock) {
            long now = System.currentTimeMillis();
            String current = bearerToken.get();
            if (!force && current != null && !current.isBlank()
                    && (now - lastTokenRefreshMs.get()) < MIN_TOKEN_REFRESH_COOLDOWN_MS) {
                return current;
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
            lastTokenRefreshMs.set(System.currentTimeMillis());
            if (archiver != null) {
                archiver.updateBearerToken(token);
            }
            return token;
        }
    }

    private void bootstrapAuthIfConfigured() throws Exception {
        if (!canRefreshAuthToken()) {
            return;
        }
        String token = issueFreshAuthToken(true);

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

    void handleFrame(WebSocket ws, WSEnvelope envelope) {
        if (envelope.getFrameType() == WSFrameType.SUBSCRIBED) {
            if (daemonChannel.value().equals(envelope.getChannel())) {
                long latestSeq = envelope.getSeq() != null ? envelope.getSeq() : 0L;
                lastSubscribedLatestSeq.set(latestSeq);
                if (hasSubscribedDaemon.compareAndSet(false, true) && latestSeq > 0L) {
                    lastDaemonSeq.accumulateAndGet(latestSeq, Math::max);
                }
            }
            return;
        }
        if (envelope.getFrameType() == WSFrameType.CAUGHT_UP) {
            if (daemonChannel.value().equals(envelope.getChannel())) {
                hasSubscribedDaemon.set(true);
                long caughtUpSeq = extractCaughtUpSeq(envelope);
                if (caughtUpSeq > 0L) {
                    lastDaemonSeq.accumulateAndGet(caughtUpSeq, Math::max);
                }
            }
            return;
        }
        if (envelope.getFrameType() == WSFrameType.ERROR) {
            if (daemonChannel.value().equals(envelope.getChannel())
                    && envelope.getPayload() instanceof Map<?, ?> errMap
                    && "cursor_expired".equals(errMap.get("code"))) {
                long latest = lastSubscribedLatestSeq.get();
                if (latest > 0L) {
                    lastDaemonSeq.accumulateAndGet(latest, Math::max);
                }
            }
            return;
        }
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
        if (daemonChannel.value().equals(envelope.getChannel()) && envelope.getSeq() != null && envelope.getSeq() > 0L) {
            hasSubscribedDaemon.set(true);
            lastDaemonSeq.accumulateAndGet(envelope.getSeq(), Math::max);
        }
        if (envelope.isAckRequired() && envelope.getId() != null) {
            enqueueSend(ws, WSEnvelope.builder(WSFrameType.ACK).ackId(envelope.getId()).build());
        }
        if (!markInboundSeen(envelope.getId())) {
            return;
        }
        if (!(envelope.getPayload() instanceof Map<?, ?> map)) {
            return;
        }
        String type = String.valueOf(map.get("type"));
        if ("discover_desktop_sessions".equals(type)) {
            ChannelName replyCh = extractReplyChannel(map);
            if (replyCh == null) {
                return;
            }
            String sourceFilter = map.get("source") == null ? null : String.valueOf(map.get("source"));
            runner.execute(() -> desktopRouter.discover(replyCh, sourceFilter, this::emitSessionEvent));
            return;
        }
        if ("bind_desktop_session".equals(type)) {
            ChannelName replyCh = extractReplyChannel(map);
            if (replyCh == null) {
                return;
            }
            String rawSource = map.get("source") == null ? "" : String.valueOf(map.get("source"));
            String nativeId = map.get("nativeSessionId") == null ? "" : String.valueOf(map.get("nativeSessionId"));
            String projectRoot = map.get("projectRoot") == null ? "" : String.valueOf(map.get("projectRoot"));
            String displayTitle = map.get("displayTitle") == null ? null : String.valueOf(map.get("displayTitle"));
            runner.execute(() -> desktopRouter.bind(replyCh, rawSource, nativeId, projectRoot, displayTitle, this::emitSessionEvent)
                    .ifPresent(this::registerBindingWithControlIfConfigured));
            return;
        }
        if ("list_bindings".equals(type)) {
            ChannelName replyCh = extractReplyChannel(map);
            if (replyCh == null) {
                return;
            }
            runner.execute(() -> desktopRouter.listBindings(replyCh, this::emitSessionEvent));
            return;
        }
        if ("desktop_history".equals(type)) {
            ChannelName target = extractReplyChannel(map);
            if (target == null) {
                return;
            }
            Integer limit = parseOptionalInt(map.get("limit"));
            Integer beforeIndex = parseOptionalInt(map.get("beforeIndex"));
            runner.execute(() -> desktopRouter.readHistory(target, limit, beforeIndex, this::emitSessionEvent));
            return;
        }
        if ("watch_desktop_session".equals(type)) {
            ChannelName target = extractReplyChannel(map);
            if (target != null) {
                String watcherId = map.get("watcherId") == null ? null : String.valueOf(map.get("watcherId"));
                desktopRouter.watchSession(target, watcherId, this::emitSessionEvent);
            }
            return;
        }
        if ("unwatch_desktop_session".equals(type)) {
            ChannelName target = extractReplyChannel(map);
            if (target != null) {
                String watcherId = map.get("watcherId") == null ? null : String.valueOf(map.get("watcherId"));
                desktopRouter.unwatchSession(target, watcherId);
            }
            return;
        }
        if ("desktop_followup".equals(type)) {
            ChannelName target = extractReplyChannel(map);
            if (target == null) {
                return;
            }
            String clientReqId = map.get("clientRequestId") == null ? null : String.valueOf(map.get("clientRequestId"));
            String content = map.get("content") == null ? "" : String.valueOf(map.get("content"));
            String senderUserId = map.get("senderUserId") == null ? this.userId : String.valueOf(map.get("senderUserId"));
            runner.execute(() -> desktopRouter.submitFollowUp(target, clientReqId, content, senderUserId, this::emitSessionEvent));
            return;
        }
        if ("reconcile_command".equals(type)) {
            ChannelName target = extractReplyChannel(map);
            if (target == null) {
                return;
            }
            String clientReqId = map.get("clientRequestId") == null ? null : String.valueOf(map.get("clientRequestId"));
            runner.execute(() -> desktopRouter.reconcile(target, clientReqId, this::emitSessionEvent));
            return;
        }
        if ("list_models".equals(type)) {
            ChannelName replyCh = extractReplyChannel(map);
            if (replyCh != null) {
                runner.execute(() -> emitModelsList(replyCh));
            }
            return;
        }
        if ("capabilities".equals(type)) {
            String sessionCh = map.get("sessionChannel") == null ? null : String.valueOf(map.get("sessionChannel"));
            if (sessionCh != null && !sessionCh.isBlank()) {
                emitCapabilities(ChannelName.parse(sessionCh));
            }
            return;
        }
        if ("diagnostics".equals(type)) {
            String sessionCh = map.get("sessionChannel") == null ? null : String.valueOf(map.get("sessionChannel"));
            if (sessionCh != null && !sessionCh.isBlank()) {
                emitDiagnostics(ChannelName.parse(sessionCh));
            }
            return;
        }
        if ("approval_response".equals(type)) {
            String sessionCh = map.get("sessionChannel") == null ? "" : String.valueOf(map.get("sessionChannel"));
            String runId = map.get("runId") == null ? "" : String.valueOf(map.get("runId"));
            String approvalId = map.get("approvalId") == null ? "" : String.valueOf(map.get("approvalId"));
            String decision = map.get("decision") == null ? "decline" : String.valueOf(map.get("decision"));
            handleApprovalResponse(sessionCh, runId, approvalId, decision);
            return;
        }
        if ("steer".equals(type)) {
            String sessionCh = map.get("sessionChannel") == null ? "" : String.valueOf(map.get("sessionChannel"));
            String runId = map.get("runId") == null ? "" : String.valueOf(map.get("runId"));
            String content = map.get("content") == null ? "" : String.valueOf(map.get("content"));
            String engine = resolveEngine(map, sessionCh);
            AgentAdapter adapter = adapters.get(engine);
            if (adapter != null && !sessionCh.isBlank()) {
                ChannelName ch = ChannelName.parse(sessionCh);
                runner.execute(() -> {
                    boolean ok = adapter.steer(ch, runId, content, this::emitSessionEvent);
                    if (!ok) {
                        emitSessionEvent(ch, "err-" + UUID.randomUUID(),
                                orderedMap("type", "error", "engine", engine, "runId", runId,
                                        "message", "steer not supported or no active turn for engine=" + engine),
                                Map.of("engine", engine, "runId", runId));
                    }
                });
            }
            return;
        }
        if ("control".equals(type) && "stop".equals(map.get("command"))) {
            String sessionCh = map.get("sessionChannel") == null ? null : String.valueOf(map.get("sessionChannel"));
            String runId = map.get("runId") == null ? null : String.valueOf(map.get("runId"));
            String engine = resolveEngine(map, sessionCh);
            runner.execute(() -> handleControlStop(sessionCh, runId, engine, this::emitSessionEvent));
            return;
        }
        if ("prompt".equals(type)) {
            String sessionCh = map.get("sessionChannel") == null ? "session:demo-1" : String.valueOf(map.get("sessionChannel"));
            String content = map.get("content") == null ? "" : String.valueOf(map.get("content"));
            String runId = map.get("runId") == null ? "run-" + UUID.randomUUID().toString().substring(0, 8) : String.valueOf(map.get("runId"));
            String engine = map.get("engine") == null ? "shell" : String.valueOf(map.get("engine")).trim().toLowerCase();
            String resumeThreadId = map.get("resumeThreadId") == null ? null : String.valueOf(map.get("resumeThreadId"));
            boolean ephemeral = Boolean.TRUE.equals(map.get("ephemeral"));
            String correlationId = extractCorrelationId(envelope, runId);
            long requestedAtMs = envelope.getServerTimestamp() != null ? envelope.getServerTimestamp() : System.currentTimeMillis();
            ChannelName target = ChannelName.parse(sessionCh);
            // Strict routing invariant: bound desktop sessions (or explicit desktop engine requests)
            // MUST NEVER fall back to shell execution or allow arbitrary engine switching.
            boolean explicitDesktop = "codex_desktop".equals(engine) || "antigravity_desktop".equals(engine)
                    || Boolean.TRUE.equals(map.get("desktop")) || map.get("source") != null;
            if (desktopRouter.isBoundSession(target.value()) || explicitDesktop) {
                String clientReqId = map.get("clientRequestId") != null
                        ? String.valueOf(map.get("clientRequestId"))
                        : runId;
                String senderUserId = map.get("senderUserId") == null ? this.userId : String.valueOf(map.get("senderUserId"));
                runner.execute(() -> desktopRouter.submitFollowUp(target, clientReqId, content, senderUserId, this::emitSessionEvent));
                return;
            }
            String requestedCwd = map.get("cwd") == null ? null : String.valueOf(map.get("cwd")).trim();
            String validatedCwd = null;
            if (requestedCwd != null && !requestedCwd.isBlank()) {
                try {
                    validatedCwd = projectAuthorization.requireAuthorized(requestedCwd);
                } catch (Exception e) {
                    emitSessionEvent(target, "err-" + UUID.randomUUID(),
                            orderedMap("type", "error", "engine", engine, "runId", runId,
                                    "message", "unauthorized project directory: " + requestedCwd),
                            Map.of("engine", engine, "runId", runId, "correlationId", correlationId));
                    return;
                }
            }
            final String finalValidatedCwd = validatedCwd;
            if (adapters.containsKey(engine)) {
                AgentAdapter adapter = adapters.get(engine);
                String model = map.get("model") == null ? null : String.valueOf(map.get("model")).trim();
                String reasoningEffort = map.get("reasoningEffort") == null ? null : String.valueOf(map.get("reasoningEffort")).trim();
                boolean preferDesktopAgy = "antigravity".equals(engine)
                        && !sessionEngines.containsKey(target.value())
                        && (resumeThreadId == null || resumeThreadId.isBlank())
                        && agyDesktopBridge.isSidecarConfigured();
                if (preferDesktopAgy) {
                    String projectDir = finalValidatedCwd != null ? finalValidatedCwd
                            : ProjectAuthorization.canonicalize(workDir.toPath()).toString();
                    String titleHint = content.length() > 60 ? content.substring(0, 60) : content;
                    runner.execute(() -> {
                        var createdOpt = agyDesktopBridge.createNativeConversation(content, model, titleHint);
                        if (createdOpt.isPresent()) {
                            var created = createdOpt.get();
                            desktopRouter.bind(target, SessionSource.ANTIGRAVITY_DESKTOP.wireName(),
                                    created.conversationId(), projectDir, created.title(), this::emitSessionEvent)
                                    .ifPresent(this::registerBindingWithControlIfConfigured);
                            return;
                        }
                        // Fallback to managed ACP adapter if Sidecar is unreachable
                        sessionEngines.put(target.value(), engine);
                        AgentAdapter.TurnRequest req = new AgentAdapter.TurnRequest(
                                target, runId, correlationId, content, resumeThreadId, ephemeral, requestedAtMs,
                                model, reasoningEffort, finalValidatedCwd);
                        adapter.startTurn(req, this::emitSessionEvent);
                    });
                    return;
                }
                sessionEngines.put(target.value(), engine);
                AgentAdapter.TurnRequest req = new AgentAdapter.TurnRequest(
                        target, runId, correlationId, content, resumeThreadId, ephemeral, requestedAtMs,
                        model, reasoningEffort, finalValidatedCwd);
                runner.execute(() -> adapter.startTurn(req, this::emitSessionEvent));
            } else {
                sessionEngines.put(target.value(), "shell");
                File effectiveDir = (finalValidatedCwd != null && new File(finalValidatedCwd).isDirectory())
                        ? new File(finalValidatedCwd) : workDir;
                shellRunner.execute(() -> streamShellOutput(target, runId, correlationId, requestedAtMs, content, effectiveDir));
            }
        }
    }

    private String resolveEngine(Map<?, ?> map, String sessionCh) {
        if (map.get("engine") != null && !String.valueOf(map.get("engine")).isBlank()) {
            return String.valueOf(map.get("engine")).trim().toLowerCase();
        }
        if (sessionCh != null && !sessionCh.isBlank()) {
            String remembered = sessionEngines.get(sessionCh);
            if (remembered != null) {
                return remembered;
            }
        }
        return "shell";
    }

    private String extractCorrelationId(WSEnvelope envelope, String fallback) {
        if (envelope.getMeta() != null && envelope.getMeta().get("correlationId") != null) {
            return String.valueOf(envelope.getMeta().get("correlationId"));
        }
        return fallback;
    }

    private void emitModelsList(ChannelName replyChannel) {
        Map<String, Object> modelsByEngine = new LinkedHashMap<>();
        for (AgentAdapter adapter : adapters.values()) {
            modelsByEngine.put(adapter.engine(), adapter.listModels());
        }
        List<Map<String, String>> projects = discoverAuthorizedProjects();
        emitSessionEvent(replyChannel, "models-" + UUID.randomUUID(),
                orderedMap("type", "models_list",
                        "deviceId", nodeId,
                        "models", modelsByEngine,
                        "projects", projects,
                        "defaultCwd", ProjectAuthorization.canonicalize(workDir.toPath()).toString()),
                Map.of("kind", "models_list"));
    }

    List<Map<String, String>> discoverAuthorizedProjects() {
        Map<String, Map<String, String>> unique = new LinkedHashMap<>();
        Path defaultCanonical = ProjectAuthorization.canonicalize(workDir.toPath());
        if (projectAuthorization.isAuthorized(defaultCanonical) && java.nio.file.Files.isDirectory(defaultCanonical)) {
            unique.put(defaultCanonical.toString(), Map.of(
                    "path", defaultCanonical.toString(),
                    "name", defaultCanonical.getFileName() != null ? defaultCanonical.getFileName().toString() : defaultCanonical.toString()));
        }
        for (Path root : projectAuthorization.authorizedRoots()) {
            if (!java.nio.file.Files.isDirectory(root)) {
                continue;
            }
            unique.putIfAbsent(root.toString(), Map.of(
                    "path", root.toString(),
                    "name", root.getFileName() != null ? root.getFileName().toString() : root.toString()));
            try (java.util.stream.Stream<Path> children = java.nio.file.Files.list(root)) {
                List<Path> dirs = children
                        .filter(java.nio.file.Files::isDirectory)
                        .filter(p -> p.getFileName() != null && !p.getFileName().toString().startsWith("."))
                        .sorted()
                        .toList();
                for (Path child : dirs) {
                    if (unique.size() >= 30) {
                        break;
                    }
                    Path canon = ProjectAuthorization.canonicalize(child);
                    if (projectAuthorization.isAuthorized(canon) && isLikelyProjectDir(canon)) {
                        unique.putIfAbsent(canon.toString(), Map.of(
                                "path", canon.toString(),
                                "name", canon.getFileName().toString()));
                    }
                }
            } catch (Exception ignored) {
            }
        }
        return List.copyOf(unique.values());
    }

    private static boolean isLikelyProjectDir(Path dir) {
        return java.nio.file.Files.exists(dir.resolve(".git"))
                || java.nio.file.Files.exists(dir.resolve("pom.xml"))
                || java.nio.file.Files.exists(dir.resolve("package.json"))
                || java.nio.file.Files.exists(dir.resolve("pyproject.toml"))
                || java.nio.file.Files.exists(dir.resolve("Cargo.toml"))
                || java.nio.file.Files.exists(dir.resolve("go.mod"))
                || java.nio.file.Files.exists(dir.resolve("AGENTS.md"));
    }

    private static Integer parseOptionalInt(Object val) {
        if (val == null) {
            return null;
        }
        if (val instanceof Number n) {
            return n.intValue();
        }
        try {
            String s = String.valueOf(val).trim();
            return s.isEmpty() ? null : Integer.parseInt(s);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private void emitCapabilities(ChannelName sessionChannel) {
        Map<String, Object> engines = new LinkedHashMap<>();
        engines.put("shell", orderedMap(
                "capabilities", List.of("prompt", "interrupt"),
                "boundaries", Map.of("attachDesktopActive", false, "approval", false)));
        for (AgentAdapter adapter : adapters.values()) {
            engines.put(adapter.engine(), orderedMap(
                    "capabilities", adapter.capabilities().stream().sorted().toList(),
                    "boundaries", adapter.boundaries()));
        }
        emitSessionEvent(sessionChannel, "caps-" + UUID.randomUUID(),
                orderedMap("type", "capabilities", "deviceId", nodeId, "engines", engines),
                Map.of("kind", "capabilities"));
    }

    private void emitDiagnostics(ChannelName sessionChannel) {
        Deque<Map<String, Object>> ring = sessionMetaRing.get(sessionChannel.value());
        List<Map<String, Object>> snapshot;
        if (ring == null) {
            snapshot = List.of();
        } else {
            synchronized (ring) {
                snapshot = List.copyOf(ring);
            }
        }
        emitSessionEvent(sessionChannel, "diag-" + UUID.randomUUID(),
                orderedMap("type", "diagnostics", "sessionChannel", sessionChannel.value(),
                        "count", snapshot.size(), "events", snapshot),
                Map.of("kind", "diagnostics"));
    }

    private void handleApprovalResponse(String sessionCh, String runId, String approvalId, String decision) {
        if (sessionCh.isBlank()) {
            return;
        }
        ChannelName ch = ChannelName.parse(sessionCh);
        ApprovalRegistry.ResolutionResult res = approvalRegistry.resolve(approvalId, ch.value(), runId);
        if (!res.accepted()) {
            emitSessionEvent(ch, "apr-rej-" + UUID.randomUUID(),
                    orderedMap("type", "approval_rejected", "runId", runId, "approvalId", approvalId,
                            "status", res.status().name().toLowerCase(), "reason", res.reason()),
                    Map.of("kind", "approval_rejected", "runId", runId, "approvalId", approvalId));
            return;
        }
        ApprovalRegistry.PendingApproval pending = res.approval();
        AgentAdapter adapter = adapters.get(pending.engine());
        boolean sent = adapter != null && adapter.sendApprovalDecision(pending, decision);
        emitSessionEvent(ch, "apr-ok-" + approvalId,
                orderedMap("type", "approval_resolved", "engine", pending.engine(), "runId", runId,
                        "approvalId", approvalId, "decision", decision, "forwarded", sent),
                Map.of("kind", "approval_resolved", "engine", pending.engine(), "runId", runId, "approvalId", approvalId));
    }

    private void streamShellOutput(ChannelName sessionChannel, String runId, String correlationId, long requestedAtMs, String command, File effectiveDir) {
        File runDir = (effectiveDir != null && effectiveDir.isDirectory()) ? effectiveDir : workDir;
        emitSessionEvent(sessionChannel, "start-" + runId,
                orderedMap("type", "start", "engine", "shell", "runId", runId, "command", command, "cwd", runDir.getAbsolutePath()),
                Map.of("engine", "shell", "runId", runId, "correlationId", correlationId, "requestAtMs", requestedAtMs));
        try {
            ProcessBuilder pb = buildShellCommand(command)
                    .directory(runDir)
                    .redirectErrorStream(true);
            Process proc = pb.start();
            activeProcess.set(proc);
            boolean firstDelta = true;
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    long now = System.currentTimeMillis();
                    Map<String, Object> meta = new LinkedHashMap<>();
                    meta.put("engine", "shell");
                    meta.put("runId", runId);
                    meta.put("correlationId", correlationId);
                    meta.put("emittedAtMs", now);
                    if (firstDelta) {
                        meta.put("firstDelta", true);
                        meta.put("requestAtMs", requestedAtMs);
                        meta.put("firstDeltaAtMs", now);
                        meta.put("engineTtftMs", Math.max(0L, now - requestedAtMs));
                    }
                    emitSessionEvent(sessionChannel, "chunk-" + UUID.randomUUID(),
                            orderedMap("type", "chunk", "engine", "shell", "runId", runId,
                                    "delta", line, "firstDelta", firstDelta),
                            meta);
                    firstDelta = false;
                }
            }
            int exitCode = proc.waitFor();
            emitSessionEvent(sessionChannel, "done-" + runId,
                    orderedMap("type", "exit", "engine", "shell", "runId", runId, "exitCode", exitCode),
                    Map.of("engine", "shell", "runId", runId, "correlationId", correlationId));
        } catch (Exception e) {
            emitSessionEvent(sessionChannel, "err-" + UUID.randomUUID(),
                    orderedMap("type", "error", "engine", "shell", "runId", runId, "message", String.valueOf(e.getMessage())),
                    Map.of("engine", "shell", "runId", runId, "correlationId", correlationId));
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
        emitSessionEvent(sessionChannel, id, payload, null);
    }

    private void emitSessionEvent(ChannelName sessionChannel, String id, Map<String, Object> payload, Map<String, Object> meta) {
        // Align with gateway PerChannelSeqGenerator epoch-based monotonic sequence space
        long ts = System.currentTimeMillis();
        long seq = sessionSeqs.computeIfAbsent(sessionChannel.value(), k -> new AtomicLong(0L))
                .updateAndGet(prev -> Math.max(prev + 1L, ts * 1_000L));
        recordSanitizedMetadata(sessionChannel.value(), seq, id, payload.get("type"), meta, ts);
        WSEnvelope envelope = WSEnvelope.builder(WSFrameType.DATA)
                .id(id)
                .channel(sessionChannel)
                .seq(seq)
                .serverTimestamp(ts)
                .meta(meta)
                .payload(payload)
                .build();
        enqueueSend(null, envelope);
        if (archiver != null) {
            archiver.enqueue(sessionChannel.value(), seq, id, "daemon:" + nodeId, payload, ts);
        }
    }

    /**
     * Keeps a bounded, sanitized metadata ring buffer per session (no tokens, prompts, command bodies,
     * or tool outputs) for targeted session diagnostics.
     */
    private void recordSanitizedMetadata(String channel, long seq, String eventId, Object eventType,
                                         Map<String, Object> meta, long ts) {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("ts", ts);
        item.put("seq", seq);
        item.put("id", eventId);
        item.put("type", eventType == null ? "unknown" : String.valueOf(eventType));
        if (meta != null) {
            for (String allowed : List.of("engine", "runId", "correlationId", "firstDelta", "engineTtftMs", "approvalId", "kind")) {
                if (meta.containsKey(allowed)) {
                    item.put(allowed, meta.get(allowed));
                }
            }
        }
        Deque<Map<String, Object>> ring = sessionMetaRing.computeIfAbsent(channel, k -> new ArrayDeque<>());
        synchronized (ring) {
            ring.addLast(item);
            while (ring.size() > MAX_DIAG_META_PER_SESSION) {
                ring.removeFirst();
            }
        }
    }

    /**
     * Serializes all outbound WebSocket frames on a single thread and awaits each sendText future so
     * JDK HttpClient WebSocket never throws {@code IllegalStateException("Send pending")}.
     * When {@code pinnedSocket} is null, resolves the currently active socket so in-flight commands
     * continue streaming across gateway reconnects.
     */
    static List<String> fragmentText(String text, int maxChunkChars) {
        if (text == null || text.isEmpty() || maxChunkChars <= 0 || text.length() <= maxChunkChars) {
            return List.of(text == null ? "" : text);
        }
        List<String> parts = new java.util.ArrayList<>();
        int offset = 0;
        int len = text.length();
        while (offset < len) {
            int end = Math.min(len, offset + maxChunkChars);
            // Avoid splitting a UTF-16 surrogate pair across WebSocket frames
            if (end < len && Character.isHighSurrogate(text.charAt(end - 1))) {
                end--;
            }
            parts.add(text.substring(offset, end));
            offset = end;
        }
        return parts;
    }

    private void enqueueSend(WebSocket pinnedSocket, WSEnvelope envelope) {
        String encoded = codec.encode(envelope);
        List<String> fragments = fragmentText(encoded, MAX_WS_FRAME_CHARS);
        sendExecutor.execute(() -> {
            WebSocket target = pinnedSocket != null ? pinnedSocket : activeSocket.get();
            if (target == null || target.isOutputClosed()) {
                return;
            }
            try {
                for (int i = 0; i < fragments.size(); i++) {
                    boolean last = (i == fragments.size() - 1);
                    target.sendText(fragments.get(i), last).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                }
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

    void handleControlStop(String sessionCh, String runId, String engine, DesktopSessionBridge.DesktopEventSink sink) {
        if (sessionCh != null && !sessionCh.isBlank() && desktopRouter.isBoundSession(sessionCh)) {
            ChannelName target = ChannelName.parse(sessionCh);
            if (desktopRouter.cancelPendingQueued(target, sink)) {
                System.out.println("[daemon] cancelled pending queued desktop follow-up session=" + sessionCh);
                return;
            }
            sink.emit(target, "derr-stop-" + UUID.randomUUID(),
                    orderedMap("type", "desktop_error",
                            "sessionChannel", target.value(),
                            "code", "stop_not_supported",
                            "message", "remote stop is not supported for running native desktop sessions (only queued items can be withdrawn)",
                            "preserveDraft", false),
                    Map.of("kind", "desktop_error", "code", "stop_not_supported"));
            return;
        }
        AgentAdapter adapter = adapters.get(engine);
        if (adapter != null && sessionCh != null && !sessionCh.isBlank()) {
            adapter.interrupt(ChannelName.parse(sessionCh), runId);
            System.out.println("[daemon] interrupt forwarded to engine=" + engine + " session=" + sessionCh);
            return;
        }
        stopActiveShellProcess();
    }

    DesktopSessionRouter desktopRouter() {
        return desktopRouter;
    }

    AtomicReference<Process> activeProcessRef() {
        return activeProcess;
    }

    private void stopActiveShellProcess() {
        Process p = activeProcess.getAndSet(null);
        if (p != null) {
            p.descendants().forEach(ProcessHandle::destroyForcibly);
            p.destroyForcibly();
            System.out.println("[daemon] active process stopped by remote control command");
        }
    }

    private ChannelName extractReplyChannel(Map<?, ?> map) {
        Object raw = map.get("sessionChannel") != null ? map.get("sessionChannel") : map.get("replyChannel");
        if (raw == null || String.valueOf(raw).isBlank()) {
            System.err.println("[daemon] desktop command missing sessionChannel/replyChannel");
            return null;
        }
        return ChannelName.parse(String.valueOf(raw).trim());
    }

    boolean markInboundSeen(String messageId) {
        if (messageId == null || messageId.isBlank()) {
            return true;
        }
        synchronized (seenInboundIds) {
            if (seenInboundIds.containsKey(messageId)) {
                return false;
            }
            seenInboundIds.put(messageId, Boolean.TRUE);
            return true;
        }
    }

    private static long extractCaughtUpSeq(WSEnvelope envelope) {
        if (envelope.getPayload() instanceof Map<?, ?> map && map.get("toSeq") != null) {
            Object raw = map.get("toSeq");
            if (raw instanceof Number n) {
                return n.longValue();
            }
            try {
                return Long.parseLong(String.valueOf(raw).trim());
            } catch (NumberFormatException ignored) {
                // fall through
            }
        }
        return envelope.getSeq() != null ? envelope.getSeq() : 0L;
    }

    long lastDaemonSeq() {
        return lastDaemonSeq.get();
    }

    private void registerBindingWithControlIfConfigured(SessionBinding binding) {
        if (controlBaseUrl == null) {
            return;
        }
        String token = bearerToken.get();
        if (token == null || token.isBlank()) {
            return;
        }
        try {
            Map<String, Object> body = orderedMap(
                    "sessionId", binding.relaygateSessionId(),
                    "deviceId", nodeId,
                    "ownerUserId", userId,
                    "title", binding.displayTitle(),
                    "source", binding.source().wireName(),
                    "nativeId", binding.nativeSessionId());
            String json = objectMapper.writeValueAsString(body);
            HttpResponse<String> resp = sendRegisterBindingRequest(json, token);
            if (resp.statusCode() == 401 && canRefreshAuthToken()) {
                String refreshed = refreshTokenForControlOrNull();
                if (refreshed != null && !refreshed.isBlank()) {
                    resp = sendRegisterBindingRequest(json, refreshed);
                }
            }
            if (resp.statusCode() >= 300) {
                System.err.println("[daemon] control session registration failed status=" + resp.statusCode());
            }
        } catch (Exception e) {
            System.err.println("[daemon] control session registration error: " + e.getMessage());
        }
    }

    private HttpResponse<String> sendRegisterBindingRequest(String json, String token) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create(controlBaseUrl + "/api/v1/sessions"))
                .timeout(Duration.ofSeconds(8))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + token)
                .POST(HttpRequest.BodyPublishers.ofString(json))
                .build();
        return httpClient.send(req, HttpResponse.BodyHandlers.ofString());
    }

    private static Path resolvePathEnv(String key, Path fallback) {
        String raw = System.getenv(key);
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        String trimmed = raw.trim();
        if (trimmed.startsWith("~/")) {
            return Path.of(System.getProperty("user.home", "."), trimmed.substring(2));
        }
        return Path.of(trimmed);
    }

    private static long envLong(String key, long fallback) {
        String raw = System.getenv(key);
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private static String envOrDefault(String key, String fallback) {
        String val = System.getenv(key);
        return (val == null || val.isBlank()) ? fallback : val.trim();
    }
}

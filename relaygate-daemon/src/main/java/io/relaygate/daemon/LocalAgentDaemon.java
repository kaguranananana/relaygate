package io.relaygate.daemon;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.daemon.agent.*;
import io.relaygate.daemon.desktop.*;
import io.relaygate.protocol.*;

import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.Stream;

/** Local Agent Daemon bridging shell / CLI / native desktop sessions to RelayGate over outbound WebSocket. */
public class LocalAgentDaemon {

    private static final long HEARTBEAT_INTERVAL_SECONDS = 20L;
    private static final long DEFAULT_TOKEN_REFRESH_SECONDS = 12L * 3_600L;
    private static final long MIN_TOKEN_REFRESH_COOLDOWN_MS = 5_000L;
    private static final int MAX_SEEN_INBOUND_IDS = 2_048;
    private static final int MAX_DIAG_META_PER_SESSION = 100;
    private static final long INITIAL_RECONNECT_MS = 1_000L, MAX_RECONNECT_MS = 15_000L, STABLE_CONN_MS = 10_000L, SEND_TIMEOUT_SEC = 10L;
    static final int MAX_WS_FRAME_CHARS = 16_000;

    private final URI baseServerUri;
    private final String nodeId, deviceDisplayName, controlBaseUrl, userId, accessPasscode;
    private final ChannelName daemonChannel;
    private final File workDir;
    private final ProjectAuthorization projectAuthorization;
    private final WSEnvelopeCodec codec = new WSEnvelopeCodec();
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final HttpClient httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private final ExecutorService runner = Executors.newCachedThreadPool(daemonFactory("daemon-agent-runner"));
    private final ExecutorService shellRunner = Executors.newSingleThreadExecutor(daemonFactory("daemon-command-runner"));
    private final ExecutorService sendExecutor = Executors.newSingleThreadExecutor(daemonFactory("daemon-ws-sender"));
    private final ScheduledExecutorService heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(daemonFactory("daemon-heartbeat"));
    private final AtomicReference<Process> activeProcess = new AtomicReference<>();
    private final AtomicReference<WebSocket> activeSocket = new AtomicReference<>();
    private final ConcurrentHashMap<String, AtomicLong> sessionSeqs = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> sessionEngines = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Deque<Map<String, Object>>> sessionMetaRing = new ConcurrentHashMap<>();
    private final ApprovalRegistry approvalRegistry = new ApprovalRegistry(120_000L);
    private final Map<String, AgentAdapter> adapters;
    private final AntigravityDesktopSessionBridge agyDesktopBridge;
    private final DesktopSessionRouter desktopRouter;
    private final EventBatchArchiver archiver;
    private final AtomicReference<String> bearerToken;
    private final AtomicLong lastTokenRefreshMs = new AtomicLong(), lastDaemonSeq = new AtomicLong(), lastSubscribedLatestSeq = new AtomicLong();
    private final Object tokenRefreshLock = new Object();
    private final AtomicBoolean hasSubscribedDaemon = new AtomicBoolean(false), running = new AtomicBoolean(true);
    private final Map<String, Boolean> seenInboundIds = new LinkedHashMap<>(256, 0.75f, false) {
        @Override protected boolean removeEldestEntry(Map.Entry<String, Boolean> eldest) { return size() > MAX_SEEN_INBOUND_IDS; }
    };

    private static ThreadFactory daemonFactory(String name) {
        return r -> { Thread t = new Thread(r, name); t.setDaemon(true); return t; };
    }

    public LocalAgentDaemon(URI serverUri, String nodeId) { this(serverUri, nodeId, null, null, null, null, null, null); }
    public LocalAgentDaemon(URI serverUri, String nodeId, String controlBaseUrl) { this(serverUri, nodeId, controlBaseUrl, null, null, null, null, null); }
    public LocalAgentDaemon(URI serverUri, String nodeId, String controlBaseUrl, String bearerToken) { this(serverUri, nodeId, controlBaseUrl, bearerToken, null, null, null, null); }
    public LocalAgentDaemon(URI serverUri, String nodeId, String controlBaseUrl, String bearerToken, String userId,
                            String accessPasscode, String deviceDisplayName, File workDir) {
        this(serverUri, nodeId, controlBaseUrl, bearerToken, userId, accessPasscode, deviceDisplayName, workDir,
                resolvePathEnv("RELAYGATE_STATE_DIR", Path.of(System.getProperty("user.home", "."), ".relaygate", "state")));
    }

    LocalAgentDaemon(URI serverUri, String nodeId, String controlBaseUrl, String bearerToken, String userId,
                     String accessPasscode, String deviceDisplayName, File workDir, Path stateDir) {
        this.baseServerUri = serverUri;
        this.nodeId = nodeId;
        this.deviceDisplayName = (deviceDisplayName == null || deviceDisplayName.isBlank()) ? defaultDisplayName(nodeId) : deviceDisplayName.trim();
        this.daemonChannel = ChannelName.of(ChannelNamespace.DAEMON, nodeId);
        this.controlBaseUrl = normalizeBaseUrl(controlBaseUrl);
        this.userId = (userId == null || userId.isBlank()) ? System.getProperty("user.name", "dev-user") : userId.trim();
        this.accessPasscode = accessPasscode;
        this.workDir = (workDir != null && workDir.isDirectory()) ? workDir : new File(System.getProperty("user.dir"));
        this.bearerToken = new AtomicReference<>(bearerToken);
        this.adapters = Map.of(
                "codex", new CodexAppServerAdapter(this.workDir, this.objectMapper, this.approvalRegistry),
                "antigravity", new AntigravityAcpAdapter(this.workDir, this.objectMapper, this.approvalRegistry));
        this.projectAuthorization = ProjectAuthorization.fromEnvOrDefault(System.getenv("RELAYGATE_AUTHORIZED_ROOTS"), this.workDir);
        boolean fullTrans = !"false".equalsIgnoreCase(envOrDefault("RELAYGATE_FULL_TRANSPARENCY", "true"));
        DesktopSessionBridge codexDesktop = new CodexDesktopSessionBridge(
                new StdioCodexDesktopTransport(envOrDefault("RELAYGATE_CODEX_BIN", "codex"), this.workDir, this.objectMapper),
                envLong("RELAYGATE_CODEX_POLL_MS", 1_500L), envLong("RELAYGATE_CODEX_INTERRUPTED_GRACE_MS", 15_000L),
                envLong("RELAYGATE_CODEX_QUEUE_GRACE_MS", 10_000L), 180_000L, fullTrans);
        this.agyDesktopBridge = new AntigravityDesktopSessionBridge(
                resolvePathEnv("RELAYGATE_AGY_BRAIN_DIR", Path.of(System.getProperty("user.home", "."), ".gemini", "antigravity", "brain")),
                System.getenv("RELAYGATE_AGY_SIDECAR_URL"), System.getenv("RELAYGATE_AGY_SIDECAR_TOKEN"), this.objectMapper,
                envLong("RELAYGATE_AGY_POLL_MS", 1_500L), envLong("RELAYGATE_AGY_SETTLE_MS", 2_000L), 180_000L, fullTrans);
        this.desktopRouter = new DesktopSessionRouter(nodeId,
                new SessionBindingStore(stateDir, this.objectMapper, this.projectAuthorization),
                new CommandExecutionTracker(stateDir, this.objectMapper),
                Map.of(SessionSource.CODEX_DESKTOP, codexDesktop, SessionSource.ANTIGRAVITY_DESKTOP, this.agyDesktopBridge));
        this.archiver = this.controlBaseUrl == null ? null : new EventBatchArchiver(this.controlBaseUrl, bearerToken, this::refreshTokenForControlOrNull);
    }

    public void start() throws InterruptedException {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            running.set(false);
            desktopRouter.close();
            adapters.values().forEach(AgentAdapter::close);
            Process p = activeProcess.getAndSet(null);
            if (p != null) { p.descendants().forEach(ProcessHandle::destroyForcibly); p.destroyForcibly(); }
            WebSocket ws = activeSocket.getAndSet(null);
            if (ws != null) ws.abort();
            if (archiver != null) archiver.close();
            heartbeatScheduler.shutdownNow(); sendExecutor.shutdownNow(); shellRunner.shutdownNow(); runner.shutdownNow();
        }));
        long backoff = INITIAL_RECONNECT_MS;
        while (running.get()) {
            long started = System.currentTimeMillis();
            try {
                bootstrapAuthIfConfigured();
                runSingleConnection(buildConnectUri(baseServerUri, bearerToken.get()));
                if (System.currentTimeMillis() - started >= STABLE_CONN_MS) backoff = INITIAL_RECONNECT_MS;
            } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
            catch (Exception e) { System.err.println("[daemon] connection error: " + e.getMessage()); }
            if (!running.get()) break;
            System.out.println("[daemon] reconnecting in " + backoff + "ms...");
            Thread.sleep(backoff);
            backoff = Math.min(backoff * 2L, MAX_RECONNECT_MS);
        }
    }

    private void runSingleConnection(URI connectUri) throws InterruptedException {
        CountDownLatch closed = new CountDownLatch(1);
        StringBuilder frameBuf = new StringBuilder();
        AtomicReference<ScheduledFuture<?>> pingTask = new AtomicReference<>(), refreshTask = new AtomicReference<>();
        WebSocket ws = httpClient.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(10))
                .buildAsync(connectUri, new WebSocket.Listener() {
                    @Override public void onOpen(WebSocket webSocket) {
                        activeSocket.set(webSocket);
                        WSEnvelope sub = buildDaemonSubscribeEnvelope();
                        System.out.println("[daemon] connected to " + connectUri.toString().replaceAll("(token=)[^&]+", "$1***")
                                + ", subscribing " + daemonChannel + (sub.getLastSeq() != null ? " lastSeq=" + sub.getLastSeq() : "") + " (cwd=" + workDir.getAbsolutePath() + ")");
                        enqueueSend(webSocket, sub);
                        desktopRouter.reconcileAllPendingOnStartup(LocalAgentDaemon.this::emitSessionEvent);
                        pingTask.set(heartbeatScheduler.scheduleAtFixedRate(
                                () -> enqueueSend(webSocket, WSEnvelope.builder(WSFrameType.PING).serverTimestamp(System.currentTimeMillis()).build()),
                                HEARTBEAT_INTERVAL_SECONDS, HEARTBEAT_INTERVAL_SECONDS, TimeUnit.SECONDS));
                        if (canRefreshAuthToken()) {
                            long sec = Math.max(60L, envLong("RELAYGATE_TOKEN_REFRESH_SECONDS", DEFAULT_TOKEN_REFRESH_SECONDS));
                            refreshTask.set(heartbeatScheduler.scheduleAtFixedRate(LocalAgentDaemon.this::refreshTokenForControlOrNull, sec, sec, TimeUnit.SECONDS));
                        }
                        webSocket.request(1);
                    }
                    @Override public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                        frameBuf.append(data);
                        if (last) {
                            try { handleFrame(webSocket, codec.decode(frameBuf.toString())); }
                            catch (Exception e) { System.err.println("[daemon] failed to handle frame: " + e.getMessage()); }
                            frameBuf.setLength(0);
                        }
                        webSocket.request(1);
                        return null;
                    }
                    @Override public CompletionStage<?> onClose(WebSocket webSocket, int code, String reason) {
                        activeSocket.compareAndSet(webSocket, null);
                        System.out.println("[daemon] closed code=" + code + " reason=" + reason);
                        closed.countDown(); return null;
                    }
                    @Override public void onError(WebSocket webSocket, Throwable err) {
                        activeSocket.compareAndSet(webSocket, null);
                        System.err.println("[daemon] ws error: " + err.getMessage());
                        closed.countDown();
                    }
                }).join();
        try { closed.await(); }
        finally {
            activeSocket.compareAndSet(ws, null);
            Optional.ofNullable(pingTask.getAndSet(null)).ifPresent(t -> t.cancel(false));
            Optional.ofNullable(refreshTask.getAndSet(null)).ifPresent(t -> t.cancel(false));
            ws.abort();
        }
    }

    WSEnvelope buildDaemonSubscribeEnvelope() {
        WSEnvelope.Builder b = WSEnvelope.builder(WSFrameType.SUBSCRIBE).channel(daemonChannel);
        if (hasSubscribedDaemon.get()) b.lastSeq(lastDaemonSeq.get());
        return b.build();
    }

    private boolean canRefreshAuthToken() { return controlBaseUrl != null && accessPasscode != null && !accessPasscode.isBlank(); }

    private String refreshTokenForControlOrNull() {
        if (!canRefreshAuthToken()) return null;
        try { return issueFreshAuthToken(false); }
        catch (Exception e) { System.err.println("[daemon] token refresh failed: " + e.getMessage()); return null; }
    }

    private HttpResponse<String> postControlJson(String path, Map<String, Object> body, String token) throws Exception {
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(controlBaseUrl + path))
                .timeout(Duration.ofSeconds(8)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(objectMapper.writeValueAsString(body)));
        if (token != null && !token.isBlank()) req.header("Authorization", "Bearer " + token);
        return httpClient.send(req.build(), HttpResponse.BodyHandlers.ofString());
    }

    @SuppressWarnings("unchecked")
    private String issueFreshAuthToken(boolean force) throws Exception {
        synchronized (tokenRefreshLock) {
            String cur = bearerToken.get();
            if (!force && cur != null && !cur.isBlank() && System.currentTimeMillis() - lastTokenRefreshMs.get() < MIN_TOKEN_REFRESH_COOLDOWN_MS) return cur;
            HttpResponse<String> resp = postControlJson("/api/v1/auth/token",
                    Map.of("userId", userId, "role", "daemon", "deviceId", nodeId, "passcode", accessPasscode), null);
            if (resp.statusCode() >= 300) throw new IllegalStateException("control token auth failed status=" + resp.statusCode() + " body=" + resp.body());
            String token = String.valueOf(objectMapper.readValue(resp.body(), Map.class).get("token"));
            bearerToken.set(token);
            lastTokenRefreshMs.set(System.currentTimeMillis());
            if (archiver != null) archiver.updateBearerToken(token);
            return token;
        }
    }

    private void bootstrapAuthIfConfigured() throws Exception {
        if (!canRefreshAuthToken()) return;
        String token = issueFreshAuthToken(true);
        HttpResponse<String> resp = postControlJson("/api/v1/devices", Map.of("deviceId", nodeId, "ownerUserId", userId, "name", deviceDisplayName), token);
        if (resp.statusCode() >= 300) throw new IllegalStateException("device registration failed status=" + resp.statusCode() + " body=" + resp.body());
        System.out.println("[daemon] authenticated & registered device=" + nodeId + " user=" + userId);
    }

    void handleFrame(WebSocket ws, WSEnvelope env) {
        if (env.getFrameType() == WSFrameType.SUBSCRIBED) {
            if (daemonChannel.value().equals(env.getChannel())) {
                long latest = env.getSeq() != null ? env.getSeq() : 0L;
                lastSubscribedLatestSeq.set(latest);
                if (hasSubscribedDaemon.compareAndSet(false, true) && latest > 0L) lastDaemonSeq.accumulateAndGet(latest, Math::max);
            }
            return;
        }
        if (env.getFrameType() == WSFrameType.CAUGHT_UP) {
            if (daemonChannel.value().equals(env.getChannel())) {
                hasSubscribedDaemon.set(true);
                long seq = extractCaughtUpSeq(env);
                if (seq > 0L) lastDaemonSeq.accumulateAndGet(seq, Math::max);
            }
            return;
        }
        if (env.getFrameType() == WSFrameType.ERROR) {
            if (daemonChannel.value().equals(env.getChannel()) && env.getPayload() instanceof Map<?, ?> em && "cursor_expired".equals(em.get("code"))) {
                long latest = lastSubscribedLatestSeq.get();
                if (latest > 0L) lastDaemonSeq.accumulateAndGet(latest, Math::max);
            }
            return;
        }
        if (env.getFrameType() == WSFrameType.RECONNECT) {
            System.out.println("[daemon] received RECONNECT directive, rotating connection");
            sendExecutor.execute(() -> {
                try { ws.sendClose(WebSocket.NORMAL_CLOSURE, "gateway reconnect").get(SEND_TIMEOUT_SEC, TimeUnit.SECONDS); }
                catch (Exception ignored) { ws.abort(); }
            });
            return;
        }
        if (env.getFrameType() != WSFrameType.DATA) return;
        if (daemonChannel.value().equals(env.getChannel()) && env.getSeq() != null && env.getSeq() > 0L) {
            hasSubscribedDaemon.set(true);
            lastDaemonSeq.accumulateAndGet(env.getSeq(), Math::max);
        }
        if (env.isAckRequired() && env.getId() != null) enqueueSend(ws, WSEnvelope.builder(WSFrameType.ACK).ackId(env.getId()).build());
        if (!markInboundSeen(env.getId()) || !(env.getPayload() instanceof Map<?, ?> map)) return;

        switch (String.valueOf(map.get("type"))) {
            case "discover_desktop_sessions" -> withReply(map, ch -> runner.execute(() -> desktopRouter.discover(ch, str(map, "source"), this::emitSessionEvent)));
            case "bind_desktop_session" -> withReply(map, ch -> runner.execute(() -> desktopRouter.bind(ch, strOr(map, "source", ""),
                    strOr(map, "nativeSessionId", ""), strOr(map, "projectRoot", ""), str(map, "displayTitle"), this::emitSessionEvent)
                    .ifPresent(this::registerBindingWithControlIfConfigured)));
            case "list_bindings" -> withReply(map, ch -> runner.execute(() -> desktopRouter.listBindings(ch, this::emitSessionEvent)));
            case "desktop_history" -> withReply(map, ch -> runner.execute(() -> desktopRouter.readHistory(ch, parseOptInt(map.get("limit")), parseOptInt(map.get("beforeIndex")), this::emitSessionEvent)));
            case "watch_desktop_session" -> withReply(map, ch -> desktopRouter.watchSession(ch, str(map, "watcherId"), this::emitSessionEvent));
            case "unwatch_desktop_session" -> withReply(map, ch -> desktopRouter.unwatchSession(ch, str(map, "watcherId")));
            case "desktop_followup" -> withReply(map, ch -> runner.execute(() -> desktopRouter.submitFollowUp(ch, str(map, "clientRequestId"), rawStr(map, "content"), strOr(map, "senderUserId", userId), this::emitSessionEvent)));
            case "reconcile_command" -> withReply(map, ch -> runner.execute(() -> desktopRouter.reconcile(ch, str(map, "clientRequestId"), this::emitSessionEvent)));
            case "list_models" -> withReply(map, ch -> runner.execute(() -> emitModelsList(ch)));
            case "capabilities" -> { String sc = str(map, "sessionChannel"); if (sc != null) emitCapabilities(ChannelName.parse(sc)); }
            case "diagnostics" -> { String sc = str(map, "sessionChannel"); if (sc != null) emitDiagnostics(ChannelName.parse(sc)); }
            case "approval_response" -> handleApprovalResponse(strOr(map, "sessionChannel", ""), strOr(map, "runId", ""), strOr(map, "approvalId", ""), strOr(map, "decision", "decline"));
            case "steer" -> {
                String sc = strOr(map, "sessionChannel", ""), runId = strOr(map, "runId", ""), engine = resolveEngine(map, sc);
                AgentAdapter adapter = adapters.get(engine);
                if (adapter != null && !sc.isBlank()) {
                    ChannelName ch = ChannelName.parse(sc);
                    runner.execute(() -> {
                        if (!adapter.steer(ch, runId, rawStr(map, "content"), this::emitSessionEvent)) {
                            emitSessionEvent(ch, "err-" + UUID.randomUUID(),
                                    orderedMap("type", "error", "engine", engine, "runId", runId, "message", "steer not supported or no active turn for engine=" + engine),
                                    Map.of("engine", engine, "runId", runId));
                        }
                    });
                }
            }
            case "control" -> {
                if ("stop".equals(map.get("command"))) {
                    String sc = str(map, "sessionChannel"), runId = str(map, "runId"), engine = resolveEngine(map, sc);
                    runner.execute(() -> handleControlStop(sc, runId, engine, this::emitSessionEvent));
                }
            }
            case "prompt" -> handlePrompt(env, map);
            default -> {}
        }
    }

    private void handlePrompt(WSEnvelope env, Map<?, ?> map) {
        String content = rawStr(map, "content");
        String runId = strOr(map, "runId", "run-" + UUID.randomUUID().toString().substring(0, 8));
        String engine = strOr(map, "engine", "shell").toLowerCase();
        String resumeThreadId = str(map, "resumeThreadId");
        boolean ephemeral = Boolean.TRUE.equals(map.get("ephemeral"));
        String corrId = (env.getMeta() != null && env.getMeta().get("correlationId") != null) ? String.valueOf(env.getMeta().get("correlationId")) : runId;
        long reqAt = env.getServerTimestamp() != null ? env.getServerTimestamp() : System.currentTimeMillis();
        ChannelName target = ChannelName.parse(strOr(map, "sessionChannel", "session:demo-1"));
        boolean explicitDesktop = "codex_desktop".equals(engine) || "antigravity_desktop".equals(engine) || Boolean.TRUE.equals(map.get("desktop")) || map.get("source") != null;
        if (desktopRouter.isBoundSession(target.value()) || explicitDesktop) {
            runner.execute(() -> desktopRouter.submitFollowUp(target, strOr(map, "clientRequestId", runId), content, strOr(map, "senderUserId", userId), this::emitSessionEvent));
            return;
        }
        String reqCwd = str(map, "cwd"), validCwd = null;
        if (reqCwd != null) {
            try { validCwd = projectAuthorization.requireAuthorized(reqCwd); }
            catch (Exception e) {
                emitSessionEvent(target, "err-" + UUID.randomUUID(), orderedMap("type", "error", "engine", engine, "runId", runId,
                        "message", "unauthorized project directory: " + reqCwd), Map.of("engine", engine, "runId", runId, "correlationId", corrId));
                return;
            }
        }
        final String cwd = validCwd;
        if (adapters.containsKey(engine)) {
            AgentAdapter adapter = adapters.get(engine);
            String model = str(map, "model"), effort = str(map, "reasoningEffort");
            boolean preferDesktopAgy = "antigravity".equals(engine) && !sessionEngines.containsKey(target.value())
                    && (resumeThreadId == null) && agyDesktopBridge.isSidecarConfigured();
            if (preferDesktopAgy) {
                String projDir = cwd != null ? cwd : ProjectAuthorization.canonicalize(workDir.toPath()).toString();
                runner.execute(() -> {
                    var created = agyDesktopBridge.createNativeConversation(content, model, content.length() > 60 ? content.substring(0, 60) : content);
                    if (created.isPresent()) {
                        desktopRouter.bind(target, SessionSource.ANTIGRAVITY_DESKTOP.wireName(), created.get().conversationId(),
                                projDir, created.get().title(), this::emitSessionEvent).ifPresent(this::registerBindingWithControlIfConfigured);
                        return;
                    }
                    sessionEngines.put(target.value(), engine);
                    adapter.startTurn(new AgentAdapter.TurnRequest(target, runId, corrId, content, resumeThreadId, ephemeral, reqAt, model, effort, cwd), this::emitSessionEvent);
                });
                return;
            }
            sessionEngines.put(target.value(), engine);
            runner.execute(() -> adapter.startTurn(new AgentAdapter.TurnRequest(target, runId, corrId, content, resumeThreadId, ephemeral, reqAt, model, effort, cwd), this::emitSessionEvent));
        } else {
            sessionEngines.put(target.value(), "shell");
            File dir = (cwd != null && new File(cwd).isDirectory()) ? new File(cwd) : workDir;
            shellRunner.execute(() -> streamShellOutput(target, runId, corrId, reqAt, content, dir));
        }
    }

    private String resolveEngine(Map<?, ?> map, String sc) {
        String explicit = str(map, "engine");
        if (explicit != null) return explicit.toLowerCase();
        return (sc != null && sessionEngines.containsKey(sc)) ? sessionEngines.get(sc) : "shell";
    }

    private void emitModelsList(ChannelName replyCh) {
        Map<String, Object> models = new LinkedHashMap<>();
        adapters.values().forEach(a -> models.put(a.engine(), a.listModels()));
        emitSessionEvent(replyCh, "models-" + UUID.randomUUID(),
                orderedMap("type", "models_list", "deviceId", nodeId, "models", models,
                        "projects", discoverAuthorizedProjects(), "defaultCwd", ProjectAuthorization.canonicalize(workDir.toPath()).toString()),
                Map.of("kind", "models_list"));
    }

    List<Map<String, String>> discoverAuthorizedProjects() {
        Map<String, Map<String, String>> unique = new LinkedHashMap<>();
        Path def = ProjectAuthorization.canonicalize(workDir.toPath());
        if (projectAuthorization.isAuthorized(def) && Files.isDirectory(def)) unique.put(def.toString(), projEntry(def));
        for (Path root : projectAuthorization.authorizedRoots()) {
            if (!Files.isDirectory(root)) continue;
            unique.putIfAbsent(root.toString(), projEntry(root));
            try (Stream<Path> children = Files.list(root)) {
                for (Path child : children.filter(Files::isDirectory).filter(p -> p.getFileName() != null && !p.getFileName().toString().startsWith(".")).sorted().toList()) {
                    if (unique.size() >= 30) break;
                    Path c = ProjectAuthorization.canonicalize(child);
                    if (projectAuthorization.isAuthorized(c) && Stream.of(".git", "pom.xml", "package.json", "pyproject.toml", "Cargo.toml", "go.mod", "AGENTS.md").anyMatch(m -> Files.exists(c.resolve(m)))) {
                        unique.putIfAbsent(c.toString(), projEntry(c));
                    }
                }
            } catch (Exception ignored) {}
        }
        return List.copyOf(unique.values());
    }

    private static Map<String, String> projEntry(Path p) {
        return Map.of("path", p.toString(), "name", p.getFileName() != null ? p.getFileName().toString() : p.toString());
    }

    private void emitCapabilities(ChannelName ch) {
        Map<String, Object> engines = new LinkedHashMap<>();
        engines.put("shell", orderedMap("capabilities", List.of("prompt", "interrupt"), "boundaries", Map.of("attachDesktopActive", false, "approval", false)));
        adapters.values().forEach(a -> engines.put(a.engine(), orderedMap("capabilities", a.capabilities().stream().sorted().toList(), "boundaries", a.boundaries())));
        emitSessionEvent(ch, "caps-" + UUID.randomUUID(), orderedMap("type", "capabilities", "deviceId", nodeId, "engines", engines), Map.of("kind", "capabilities"));
    }

    private void emitDiagnostics(ChannelName ch) {
        Deque<Map<String, Object>> ring = sessionMetaRing.get(ch.value());
        List<Map<String, Object>> snap;
        if (ring == null) snap = List.of();
        else synchronized (ring) { snap = List.copyOf(ring); }
        emitSessionEvent(ch, "diag-" + UUID.randomUUID(), orderedMap("type", "diagnostics", "sessionChannel", ch.value(), "count", snap.size(), "events", snap), Map.of("kind", "diagnostics"));
    }

    private void handleApprovalResponse(String sc, String runId, String approvalId, String decision) {
        if (sc.isBlank()) return;
        ChannelName ch = ChannelName.parse(sc);
        ApprovalRegistry.ResolutionResult res = approvalRegistry.resolve(approvalId, ch.value(), runId);
        if (!res.accepted()) {
            emitSessionEvent(ch, "apr-rej-" + UUID.randomUUID(), orderedMap("type", "approval_rejected", "runId", runId, "approvalId", approvalId,
                    "status", res.status().name().toLowerCase(), "reason", res.reason()), Map.of("kind", "approval_rejected", "runId", runId, "approvalId", approvalId));
            return;
        }
        ApprovalRegistry.PendingApproval pending = res.approval();
        AgentAdapter adapter = adapters.get(pending.engine());
        boolean sent = adapter != null && adapter.sendApprovalDecision(pending, decision);
        emitSessionEvent(ch, "apr-ok-" + approvalId, orderedMap("type", "approval_resolved", "engine", pending.engine(), "runId", runId,
                "approvalId", approvalId, "decision", decision, "forwarded", sent), Map.of("kind", "approval_resolved", "engine", pending.engine(), "runId", runId, "approvalId", approvalId));
    }

    private void streamShellOutput(ChannelName ch, String runId, String corrId, long reqAt, String cmd, File dir) {
        File runDir = (dir != null && dir.isDirectory()) ? dir : workDir;
        emitSessionEvent(ch, "start-" + runId, orderedMap("type", "start", "engine", "shell", "runId", runId, "command", cmd, "cwd", runDir.getAbsolutePath()),
                Map.of("engine", "shell", "runId", runId, "correlationId", corrId, "requestAtMs", reqAt));
        try {
            String custom = System.getenv("RELAYGATE_SHELL");
            ProcessBuilder pb = (custom != null && !custom.isBlank()) ? new ProcessBuilder(custom, "-lc", cmd)
                    : (new File("/bin/zsh").canExecute() ? new ProcessBuilder("/bin/zsh", "-lc", cmd) : new ProcessBuilder("/bin/sh", "-c", cmd));
            Process proc = pb.directory(runDir).redirectErrorStream(true).start();
            activeProcess.set(proc);
            boolean first = true;
            try (BufferedReader br = new BufferedReader(new InputStreamReader(proc.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    long now = System.currentTimeMillis();
                    Map<String, Object> meta = orderedMap("engine", "shell", "runId", runId, "correlationId", corrId, "emittedAtMs", now);
                    if (first) { meta.put("firstDelta", true); meta.put("requestAtMs", reqAt); meta.put("firstDeltaAtMs", now); meta.put("engineTtftMs", Math.max(0L, now - reqAt)); }
                    emitSessionEvent(ch, "chunk-" + UUID.randomUUID(), orderedMap("type", "chunk", "engine", "shell", "runId", runId, "delta", line, "firstDelta", first), meta);
                    first = false;
                }
            }
            emitSessionEvent(ch, "done-" + runId, orderedMap("type", "exit", "engine", "shell", "runId", runId, "exitCode", proc.waitFor()),
                    Map.of("engine", "shell", "runId", runId, "correlationId", corrId));
        } catch (Exception e) {
            emitSessionEvent(ch, "err-" + UUID.randomUUID(), orderedMap("type", "error", "engine", "shell", "runId", runId, "message", String.valueOf(e.getMessage())),
                    Map.of("engine", "shell", "runId", runId, "correlationId", corrId));
        } finally { activeProcess.set(null); }
    }

    private void emitSessionEvent(ChannelName ch, String id, Map<String, Object> payload) { emitSessionEvent(ch, id, payload, null); }
    private void emitSessionEvent(ChannelName ch, String id, Map<String, Object> payload, Map<String, Object> meta) {
        long ts = System.currentTimeMillis();
        long seq = sessionSeqs.computeIfAbsent(ch.value(), k -> new AtomicLong()).updateAndGet(p -> Math.max(p + 1L, ts * 1_000L));
        Map<String, Object> diag = orderedMap("ts", ts, "seq", seq, "id", id, "type", payload.get("type") == null ? "unknown" : String.valueOf(payload.get("type")));
        if (meta != null) for (String k : new String[]{"engine", "runId", "correlationId", "firstDelta", "engineTtftMs", "approvalId", "kind"}) if (meta.containsKey(k)) diag.put(k, meta.get(k));
        Deque<Map<String, Object>> ring = sessionMetaRing.computeIfAbsent(ch.value(), k -> new ArrayDeque<>());
        synchronized (ring) { ring.addLast(diag); while (ring.size() > MAX_DIAG_META_PER_SESSION) ring.removeFirst(); }
        enqueueSend(null, WSEnvelope.builder(WSFrameType.DATA).id(id).channel(ch).seq(seq).serverTimestamp(ts).meta(meta).payload(payload).build());
        if (archiver != null) archiver.enqueue(ch.value(), seq, id, "daemon:" + nodeId, payload, ts);
    }

    static List<String> fragmentText(String text, int maxChunkChars) {
        if (text == null || text.isEmpty() || maxChunkChars <= 0 || text.length() <= maxChunkChars) return List.of(text == null ? "" : text);
        List<String> parts = new ArrayList<>();
        for (int off = 0, len = text.length(); off < len; ) {
            int end = Math.min(len, off + maxChunkChars);
            if (end < len && Character.isHighSurrogate(text.charAt(end - 1))) end--;
            parts.add(text.substring(off, end));
            off = end;
        }
        return parts;
    }

    private void enqueueSend(WebSocket pinned, WSEnvelope env) {
        List<String> parts = fragmentText(codec.encode(env), MAX_WS_FRAME_CHARS);
        sendExecutor.execute(() -> {
            WebSocket target = pinned != null ? pinned : activeSocket.get();
            if (target == null || target.isOutputClosed()) return;
            try {
                for (int i = 0; i < parts.size(); i++) target.sendText(parts.get(i), i == parts.size() - 1).get(SEND_TIMEOUT_SEC, TimeUnit.SECONDS);
            } catch (Exception e) { System.err.println("[daemon] sendText failed type=" + env.getFrameType() + " cause=" + e.getMessage()); }
        });
    }

    void handleControlStop(String sc, String runId, String engine, DesktopSessionBridge.DesktopEventSink sink) {
        if (sc != null && !sc.isBlank() && desktopRouter.isBoundSession(sc)) {
            ChannelName target = ChannelName.parse(sc);
            if (desktopRouter.cancelPendingQueued(target, sink)) return;
            sink.emit(target, "derr-stop-" + UUID.randomUUID(),
                    orderedMap("type", "desktop_error", "sessionChannel", target.value(), "code", "stop_not_supported",
                            "message", "remote stop is not supported for running native desktop sessions (only queued items can be withdrawn)", "preserveDraft", false),
                    Map.of("kind", "desktop_error", "code", "stop_not_supported"));
            return;
        }
        AgentAdapter adapter = adapters.get(engine);
        if (adapter != null && sc != null && !sc.isBlank()) { adapter.interrupt(ChannelName.parse(sc), runId); return; }
        Process p = activeProcess.getAndSet(null);
        if (p != null) { p.descendants().forEach(ProcessHandle::destroyForcibly); p.destroyForcibly(); }
    }

    private void registerBindingWithControlIfConfigured(SessionBinding b) {
        String token = bearerToken.get();
        if (controlBaseUrl == null || token == null || token.isBlank()) return;
        try {
            Map<String, Object> body = orderedMap("sessionId", b.relaygateSessionId(), "deviceId", nodeId, "ownerUserId", userId,
                    "title", b.displayTitle(), "source", b.source().wireName(), "nativeId", b.nativeSessionId());
            HttpResponse<String> resp = postControlJson("/api/v1/sessions", body, token);
            if (resp.statusCode() == 401 && canRefreshAuthToken()) {
                String refreshed = refreshTokenForControlOrNull();
                if (refreshed != null && !refreshed.isBlank()) resp = postControlJson("/api/v1/sessions", body, refreshed);
            }
            if (resp.statusCode() >= 300) System.err.println("[daemon] control session registration failed status=" + resp.statusCode());
        } catch (Exception e) { System.err.println("[daemon] control session registration error: " + e.getMessage()); }
    }

    DesktopSessionRouter desktopRouter() { return desktopRouter; }
    AtomicReference<Process> activeProcessRef() { return activeProcess; }
    long lastDaemonSeq() { return lastDaemonSeq.get(); }

    boolean markInboundSeen(String id) {
        if (id == null || id.isBlank()) return true;
        synchronized (seenInboundIds) { return seenInboundIds.put(id, Boolean.TRUE) == null; }
    }

    private void withReply(Map<?, ?> map, java.util.function.Consumer<ChannelName> action) {
        Object raw = map.get("sessionChannel") != null ? map.get("sessionChannel") : map.get("replyChannel");
        if (raw == null || String.valueOf(raw).isBlank()) { System.err.println("[daemon] command missing sessionChannel/replyChannel"); return; }
        action.accept(ChannelName.parse(String.valueOf(raw).trim()));
    }

    private static String rawStr(Map<?, ?> m, String k) { Object v = m.get(k); return v == null ? "" : String.valueOf(v); }
    private static String str(Map<?, ?> m, String k) { Object v = m.get(k); return (v == null || String.valueOf(v).isBlank()) ? null : String.valueOf(v).trim(); }
    private static String strOr(Map<?, ?> m, String k, String def) { String v = str(m, k); return v != null ? v : def; }
    private static Integer parseOptInt(Object v) {
        if (v == null) return null;
        if (v instanceof Number n) return n.intValue();
        try { String s = String.valueOf(v).trim(); return s.isEmpty() ? null : Integer.parseInt(s); } catch (NumberFormatException e) { return null; }
    }
    private static long extractCaughtUpSeq(WSEnvelope env) {
        if (env.getPayload() instanceof Map<?, ?> m && m.get("toSeq") != null) {
            Object raw = m.get("toSeq");
            if (raw instanceof Number n) return n.longValue();
            try { return Long.parseLong(String.valueOf(raw).trim()); } catch (NumberFormatException ignored) {}
        }
        return env.getSeq() != null ? env.getSeq() : 0L;
    }
    private static URI buildConnectUri(URI base, String token) {
        if (token == null || token.isBlank() || (base.getQuery() != null && base.getQuery().contains("token="))) return base;
        return URI.create(base + (base.toString().contains("?") ? "&" : "?") + "token=" + URLEncoder.encode(token, StandardCharsets.UTF_8));
    }
    private static String normalizeBaseUrl(String raw) {
        if (raw == null || raw.isBlank()) return null;
        String t = raw.trim(); return t.endsWith("/") ? t.substring(0, t.length() - 1) : t;
    }
    private static String defaultDisplayName(String nodeId) {
        try { return InetAddress.getLocalHost().getHostName(); } catch (Exception e) { return nodeId; }
    }
    private static Map<String, Object> orderedMap(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) m.put(String.valueOf(kv[i]), kv[i + 1]);
        return m;
    }
    private static Path resolvePathEnv(String key, Path fallback) {
        String raw = System.getenv(key);
        if (raw == null || raw.isBlank()) return fallback;
        String t = raw.trim();
        return t.startsWith("~/") ? Path.of(System.getProperty("user.home", "."), t.substring(2)) : Path.of(t);
    }
    private static long envLong(String key, long fallback) {
        try { String r = System.getenv(key); return (r == null || r.isBlank()) ? fallback : Long.parseLong(r.trim()); }
        catch (NumberFormatException e) { return fallback; }
    }
    private static String envOrDefault(String key, String fallback) { String v = System.getenv(key); return (v == null || v.isBlank()) ? fallback : v.trim(); }

    public static void main(String[] args) throws Exception {
        String url = args.length > 0 ? args[0] : envOrDefault("RELAYGATE_WS_URL", "ws://localhost:8090/ws");
        String nodeId = args.length > 1 ? args[1] : envOrDefault("RELAYGATE_NODE_ID", "mac-01");
        String controlUrl = args.length > 2 ? args[2] : System.getenv("RELAYGATE_CONTROL_URL");
        String token = args.length > 3 ? args[3] : System.getenv("RELAYGATE_AUTH_TOKEN");
        String workDirPath = System.getenv("RELAYGATE_WORKDIR");
        new LocalAgentDaemon(URI.create(url), nodeId, controlUrl, token,
                envOrDefault("RELAYGATE_USER_ID", System.getProperty("user.name", "dev-user")),
                System.getenv("RELAYGATE_PASSCODE"), System.getenv("RELAYGATE_DEVICE_NAME"),
                (workDirPath == null || workDirPath.isBlank()) ? null : new File(workDirPath)).start();
    }
}

package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.protocol.ChannelName;

import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.regex.*;
import java.util.stream.Stream;

import static io.relaygate.daemon.desktop.DesktopBridgeSupport.*;

/** Native Antigravity desktop session bridge (transcript reader + loopback-only Sidecar IPC). */
public final class AntigravityDesktopSessionBridge implements DesktopSessionBridge {

    private static final Pattern REQ_TAG_PATTERN = Pattern.compile("\\[rg:([A-Za-z0-9._:\\-]+)\\]");

    private final Path brainDir;
    private final String sidecarUrl, sidecarToken;
    private final ObjectMapper mapper;
    private final HttpClient httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private final long pollIntervalMs, settleGraceMs, maxPollDurationMs;
    private final boolean fullTransparency;

    private record ParsedTurn(DesktopContentSanitizer.SanitizedTurn sanitized, boolean explicitTerminal, boolean implicitPlannerDone, int eventCount) {}
    private record ParsedTranscript(DesktopContentSanitizer.SanitizedHistory history, List<ParsedTurn> parsedTurns, long fileSizeBytes, long lastModifiedMs) {}
    public record CreatedConversation(String conversationId, String title) {}

    public AntigravityDesktopSessionBridge(Path brainDir, String sidecarUrl, String sidecarToken, ObjectMapper mapper) {
        this(brainDir, sidecarUrl, sidecarToken, mapper, 1_500L, 2_000L, 120_000L, false);
    }
    public AntigravityDesktopSessionBridge(Path brainDir, String sidecarUrl, String sidecarToken, ObjectMapper mapper, long pollIntervalMs, long maxPollDurationMs) {
        this(brainDir, sidecarUrl, sidecarToken, mapper, pollIntervalMs, 2_000L, maxPollDurationMs, false);
    }
    public AntigravityDesktopSessionBridge(Path brainDir, String sidecarUrl, String sidecarToken, ObjectMapper mapper, long pollIntervalMs, long settleGraceMs, long maxPollDurationMs) {
        this(brainDir, sidecarUrl, sidecarToken, mapper, pollIntervalMs, settleGraceMs, maxPollDurationMs, false);
    }
    public AntigravityDesktopSessionBridge(Path brainDir, String sidecarUrl, String sidecarToken, ObjectMapper mapper,
                                           long pollIntervalMs, long settleGraceMs, long maxPollDurationMs, boolean fullTransparency) {
        this.brainDir = brainDir;
        this.sidecarUrl = normalizeAndValidateLoopback(sidecarUrl);
        this.sidecarToken = (sidecarToken == null || sidecarToken.isBlank()) ? null : sidecarToken.trim();
        this.mapper = mapper;
        this.pollIntervalMs = Math.max(20L, pollIntervalMs);
        this.settleGraceMs = Math.max(0L, settleGraceMs);
        this.maxPollDurationMs = Math.max(500L, maxPollDurationMs);
        this.fullTransparency = fullTransparency;
    }

    public boolean isSidecarConfigured() { return sidecarUrl != null; }

    private HttpResponse<String> postSidecarJson(String path, Map<String, Object> body, int timeoutSec) throws Exception {
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(sidecarUrl + path))
                .timeout(Duration.ofSeconds(timeoutSec))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)));
        if (sidecarToken != null) req.header("Authorization", "Bearer " + sidecarToken);
        return httpClient.send(req.build(), HttpResponse.BodyHandlers.ofString());
    }

    public Optional<CreatedConversation> createNativeConversation(String prompt, String model, String title) {
        if (sidecarUrl == null || prompt == null || prompt.isBlank()) return Optional.empty();
        try {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("prompt", prompt);
            if (model != null && !model.isBlank()) body.put("model", model.trim());
            if (title != null && !title.isBlank()) body.put("title", title.trim());
            HttpResponse<String> resp = postSidecarJson("/new-conversation", body, 20);
            if (resp.statusCode() >= 300) return Optional.empty();
            JsonNode parsed = mapper.readTree(resp.body());
            String convId = parsed.path("conversationId").asText("");
            if (convId.isBlank()) return Optional.empty();
            return Optional.of(new CreatedConversation(convId, DesktopContentSanitizer.truncateRaw(
                    parsed.path("title").asText(firstNonBlank(title, prompt)), 120)));
        } catch (Exception e) { return Optional.empty(); }
    }

    @Override public SessionSource source() { return SessionSource.ANTIGRAVITY_DESKTOP; }

    @Override
    public List<DiscoveredDesktopSession> discover(ProjectAuthorization auth, SessionBindingStore bindingStore) {
        if (brainDir == null || !Files.isDirectory(brainDir)) return List.of();
        record Candidate(Path dir, Path transcript, long updatedAt) {}
        List<Candidate> candidates = new ArrayList<>();
        try (Stream<Path> dirs = Files.list(brainDir)) {
            for (Path dir : dirs.filter(Files::isDirectory).toList()) {
                firstRegularFile(dir, ".system_generated/logs/transcript.jsonl", "transcript.jsonl",
                        ".system_generated/logs/transcript_full.jsonl", "transcript_full.jsonl")
                        .ifPresent(t -> candidates.add(new Candidate(dir, t, safeLastModified(t))));
            }
        } catch (IOException ignored) { return List.of(); }
        candidates.sort((a, b) -> Long.compare(b.updatedAt(), a.updatedAt()));
        List<DiscoveredDesktopSession> out = new ArrayList<>();
        for (int i = 0; i < candidates.size() && i < 40 && out.size() < 25; i++) {
            Candidate c = candidates.get(i);
            String convId = c.dir().getFileName().toString();
            Optional<SessionBinding> existing = bindingStore.findByNative(SessionSource.ANTIGRAVITY_DESKTOP, convId);
            String projectRoot = resolveProjectRoot(c.dir(), c.transcript(), auth)
                    .orElse(existing.map(SessionBinding::projectRoot).orElse(null));
            if (projectRoot == null || !auth.isAuthorized(projectRoot)) continue;
            DesktopContentSanitizer.SanitizedHistory history = parseTranscript(c.transcript(), convId, null);
            boolean hasHuman = history.turns().stream().flatMap(t -> t.messages().stream())
                    .anyMatch(m -> "user".equals(m.role()) && m.text() != null && !m.text().isBlank());
            if (!hasHuman && existing.isEmpty()) continue;
            String title = resolveDisplayTitle(c.dir(), history, existing.map(SessionBinding::displayTitle).orElse(convId));
            String status = history.turns().isEmpty() ? "idle" : history.turns().get(history.turns().size() - 1).status();
            out.add(new DiscoveredDesktopSession(SessionSource.ANTIGRAVITY_DESKTOP, convId,
                    ProjectAuthorization.canonicalize(Path.of(projectRoot)).toString(),
                    DesktopContentSanitizer.sanitizeText(title, 120), status, c.updatedAt(),
                    SessionBinding.defaultCapabilities(SessionSource.ANTIGRAVITY_DESKTOP), existing.isPresent(),
                    existing.map(SessionBinding::relaygateSessionId).orElse(null)));
        }
        return out;
    }

    @Override
    public DesktopContentSanitizer.SanitizedHistory readHistory(SessionBinding binding) {
        Path transcript = locateTranscriptForId(binding.nativeSessionId())
                .orElseThrow(() -> new DesktopBridgeException("transcript_not_found",
                        "antigravity transcript not found for conversation: " + binding.nativeSessionId()));
        return parseTranscript(transcript, binding.nativeSessionId(), binding.displayTitle());
    }

    @Override
    public List<String> snapshotTurnIds(SessionBinding binding) {
        Optional<Path> t = locateTranscriptForId(binding.nativeSessionId());
        if (t.isEmpty()) return List.of();
        try { return parseTranscript(t.get(), binding.nativeSessionId(), binding.displayTitle()).turns().stream().map(DesktopContentSanitizer.SanitizedTurn::turnId).toList(); }
        catch (DesktopBridgeException e) { throw e; }
        catch (Exception e) { throw new DesktopBridgeException("snapshot_failed", "failed to snapshot baseline turns: " + e.getMessage(), e); }
    }

    @Override
    public void sendFollowUp(SessionBinding binding, CommandRecord command, String senderUserId,
                             CommandExecutionTracker tracker, DesktopEventSink sink) {
        ChannelName ch = binding.sessionChannel();
        if (sidecarUrl == null) {
            emitStatus(sink, ch, tracker.markFailed(binding.relaygateSessionId(), command.clientRequestId(),
                    "sidecar_unavailable", "RELAYGATE_AGY_SIDECAR_URL is not configured"), false);
            return;
        }
        String who = firstNonBlank(senderUserId, "mobile");
        String taggedText = "[RelayGate user=" + who + " req=" + command.clientRequestId() + "] [rg:" + command.clientRequestId() + "] "
                + (command.promptText() == null ? "" : command.promptText());
        String receiptId;
        try {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("conversationId", binding.nativeSessionId());
            body.put("clientRequestId", command.clientRequestId());
            body.put("text", taggedText);
            if (senderUserId != null && !senderUserId.isBlank()) body.put("senderUserId", senderUserId);
            HttpResponse<String> resp = postSidecarJson("/send-message", body, 15);
            int sc = resp.statusCode();
            if (sc >= 300) {
                String cleanBody = DesktopContentSanitizer.sanitizeText(resp.body(), 200);
                CommandRecord rec = (sc == 502 || sc == 504)
                        ? tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(), "sidecar_ambiguous_response", "sidecar HTTP " + sc + ": " + cleanBody)
                        : tracker.markFailed(binding.relaygateSessionId(), command.clientRequestId(), sc == 503 ? "sidecar_unavailable" : "native_rpc_error", "sidecar HTTP " + sc + ": " + cleanBody);
                emitStatus(sink, ch, rec, false);
                return;
            }
            String recipientId = mapper.readTree(resp.body()).path("recipientId").asText("");
            if (!binding.nativeSessionId().equals(recipientId)) {
                emitStatus(sink, ch, tracker.markFailed(binding.relaygateSessionId(), command.clientRequestId(),
                        "native_receipt_mismatch", "recipientId mismatch: expected " + binding.nativeSessionId() + " got " + recipientId), false);
                return;
            }
            receiptId = mapper.readTree(resp.body()).path("receiptId").asText(recipientId);
        } catch (ConnectException e) {
            emitStatus(sink, ch, tracker.markFailed(binding.relaygateSessionId(), command.clientRequestId(),
                    "sidecar_unavailable", "cannot connect to local sidecar: " + e.getMessage()), false);
            return;
        } catch (HttpTimeoutException e) {
            emitStatus(sink, ch, tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(),
                    "sidecar_timeout", "sidecar request timed out; reconcile before retrying"), false);
            return;
        } catch (IOException e) {
            emitStatus(sink, ch, tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(),
                    "sidecar_io_error", "sidecar IPC interrupted: " + e.getMessage()), false);
            return;
        } catch (Exception e) {
            emitStatus(sink, ch, tracker.markFailed(binding.relaygateSessionId(), command.clientRequestId(),
                    "sidecar_unavailable", "sidecar IPC failed: " + e.getMessage()), false);
            return;
        }
        CommandRecord queued = tracker.markQueued(binding.relaygateSessionId(), command.clientRequestId(), receiptId);
        emitStatus(sink, ch, queued, false);
        pollTranscript(binding, queued, tracker, sink);
    }

    private void pollTranscript(SessionBinding binding, CommandRecord command,
                                CommandExecutionTracker tracker, DesktopEventSink sink) {
        ChannelName ch = binding.sessionChannel();
        long startedAt = System.currentTimeMillis(), settleStartMs = 0L;
        CommandState lastState = CommandState.QUEUED;
        String settleSig = null;

        while (System.currentTimeMillis() - startedAt < maxPollDurationMs) {
            if (Thread.currentThread().isInterrupted()) return;
            sleepQuietly(pollIntervalMs);
            Optional<Path> tOpt = locateTranscriptForId(binding.nativeSessionId());
            if (tOpt.isEmpty()) continue;
            ParsedTranscript parsed = parseTranscriptDetailed(tOpt.get(), binding.nativeSessionId(), binding.displayTitle());
            Optional<ParsedTurn> matched = findMatchingParsedTurn(parsed, command);
            if (matched.isEmpty()) continue;
            ParsedTurn pt = matched.get();
            DesktopContentSanitizer.SanitizedTurn turn = pt.sanitized();

            if ("failed".equals(turn.status()) || "error".equals(turn.status())) {
                CommandRecord failed = tracker.markFailed(binding.relaygateSessionId(), command.clientRequestId(), "native_turn_failed", turn.combinedAssistantText());
                emitStatus(sink, ch, failed, false);
                emitTurnCompletedOnce(tracker, sink, ch, failed, turn.turnId(), "failed", turn.combinedAssistantText());
                return;
            }
            if (pt.explicitTerminal()) {
                completeTurn(tracker, sink, ch, binding, command, turn);
                return;
            }
            if (pt.implicitPlannerDone()) {
                String sig = turn.turnId() + ":" + pt.eventCount() + ":" + parsed.fileSizeBytes();
                long now = System.currentTimeMillis();
                if (!sig.equals(settleSig)) { settleSig = sig; settleStartMs = now; }
                if (now - settleStartMs >= settleGraceMs) {
                    completeTurn(tracker, sink, ch, binding, command, turn);
                    return;
                }
            } else { settleSig = null; settleStartMs = 0L; }

            if (lastState != CommandState.RUNNING) {
                emitStatus(sink, ch, tracker.markRunning(binding.relaygateSessionId(), command.clientRequestId(), turn.turnId(), turn.toolCategories()), false);
                lastState = CommandState.RUNNING;
            }
        }
        emitStatus(sink, ch, tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(),
                "poll_timeout", "timed out waiting for Antigravity turn completion"), false);
    }

    private static void completeTurn(CommandExecutionTracker tracker, DesktopEventSink sink, ChannelName ch,
                                     SessionBinding binding, CommandRecord cmd, DesktopContentSanitizer.SanitizedTurn turn) {
        CommandRecord done = tracker.markCompleted(binding.relaygateSessionId(), cmd.clientRequestId(),
                turn.turnId(), turn.combinedAssistantText(), turn.toolCategories());
        emitStatus(sink, ch, done, false);
        emitTurnCompletedOnce(tracker, sink, ch, done, turn.turnId(), "completed", turn.combinedAssistantText());
    }

    @Override
    public ReconcileOutcome reconcile(SessionBinding binding, CommandRecord command) {
        Optional<Path> tOpt = locateTranscriptForId(binding.nativeSessionId());
        if (tOpt.isEmpty()) return ReconcileOutcome.error(CommandState.UNCERTAIN, command.nativeReceiptId(), "transcript_not_found", "transcript not found");
        ParsedTranscript parsed = parseTranscriptDetailed(tOpt.get(), binding.nativeSessionId(), binding.displayTitle());
        Optional<ParsedTurn> matched = findMatchingParsedTurn(parsed, command);
        if (matched.isEmpty()) return ReconcileOutcome.of(command.nativeReceiptId() != null ? CommandState.QUEUED : CommandState.UNCERTAIN, command.nativeReceiptId(), null, null, List.of());
        ParsedTurn pt = matched.get();
        DesktopContentSanitizer.SanitizedTurn t = pt.sanitized();
        if ("failed".equals(t.status()) || "error".equals(t.status()))
            return ReconcileOutcome.error(CommandState.FAILED, command.nativeReceiptId(), "native_turn_failed", t.combinedAssistantText());
        if (pt.explicitTerminal() || (pt.implicitPlannerDone() && System.currentTimeMillis() - parsed.lastModifiedMs() >= settleGraceMs))
            return ReconcileOutcome.of(CommandState.COMPLETED, command.nativeReceiptId(), t.turnId(), t.combinedAssistantText(), t.toolCategories());
        return ReconcileOutcome.of(CommandState.RUNNING, command.nativeReceiptId(), t.turnId(), null, t.toolCategories());
    }

    public DesktopContentSanitizer.SanitizedHistory parseTranscript(Path transcriptPath, String conversationId, String fallbackTitle) {
        return parseTranscriptDetailed(transcriptPath, conversationId, fallbackTitle).history();
    }

    private ParsedTranscript parseTranscriptDetailed(Path transcriptPath, String conversationId, String fallbackTitle) {
        List<JsonNode> events = new ArrayList<>();
        long fileSize, lastModified;
        try {
            fileSize = Files.size(transcriptPath);
            lastModified = Files.getLastModifiedTime(transcriptPath).toMillis();
            for (String line : Files.readAllLines(transcriptPath, StandardCharsets.UTF_8)) {
                if (line != null && !line.isBlank()) {
                    try { events.add(mapper.readTree(line)); } catch (Exception ignored) {}
                }
            }
        } catch (IOException e) { throw new DesktopBridgeException("transcript_read_error", "failed reading transcript: " + e.getMessage(), e); }

        List<List<JsonNode>> groups = new ArrayList<>();
        List<JsonNode> cur = null;
        for (JsonNode ev : events) {
            String type = ev.path("type").asText("").toUpperCase(Locale.ROOT);
            boolean internalSys = "SYSTEM_MESSAGE".equals(type) && isInternalSystemNotification(DesktopContentSanitizer.extractVisibleText(ev));
            if (cur == null || "USER_INPUT".equals(type) || "USER".equals(type) || "USER_MESSAGE".equals(type)
                    || ("SYSTEM_MESSAGE".equals(type) && !internalSys)) {
                cur = new ArrayList<>();
                groups.add(cur);
            }
            cur.add(ev);
        }
        List<ParsedTurn> parsedTurns = new ArrayList<>(groups.size());
        List<DesktopContentSanitizer.SanitizedTurn> sanitizedTurns = new ArrayList<>(groups.size());
        for (int i = 0; i < groups.size(); i++) {
            ParsedTurn pt = buildParsedTurn(groups.get(i), i + 1, i < groups.size() - 1);
            parsedTurns.add(pt);
            sanitizedTurns.add(pt.sanitized());
        }
        String title = firstNonBlank(fallbackTitle, conversationId);
        return new ParsedTranscript(new DesktopContentSanitizer.SanitizedHistory(SessionSource.ANTIGRAVITY_DESKTOP,
                conversationId, DesktopContentSanitizer.sanitizeText(title, 120), sanitizedTurns), parsedTurns, fileSize, lastModified);
    }

    private ParsedTurn buildParsedTurn(List<JsonNode> group, int turnIndex, boolean hasLaterTurn) {
        String turnId = "turn-" + turnIndex, clientReqId = null;
        long ts = 0L;
        List<DesktopContentSanitizer.SanitizedMessage> messages = new ArrayList<>();
        List<DesktopContentSanitizer.SanitizedStep> steps = new ArrayList<>();
        Set<String> tools = new LinkedHashSet<>();
        boolean explicitCompleted = false, explicitFailed = false;
        int lastPlannerDone = -1, lastToolAfterPlanner = -1;

        for (int i = 0; i < group.size(); i++) {
            JsonNode ev = group.get(i);
            String type = ev.path("type").asText("").toUpperCase(Locale.ROOT);
            String status = ev.path("status").asText("").toUpperCase(Locale.ROOT);
            if (i == 0) turnId = firstNonBlank(ev.path("turnId").asText(null), ev.path("id").asText(null), turnId);
            ts = Math.max(ts, extractTs(ev, 0L, "timestampMs", "timestamp", "ts", "createdAt", "updatedAt"));
            if (clientReqId == null) clientReqId = extractRequestId(ev);

            if (DesktopContentSanitizer.isReasoningType(type.toLowerCase(Locale.ROOT))) {
                addThinkingStep(steps, DesktopContentSanitizer.extractVisibleText(ev), status);
                continue;
            }
            if ("TASK_COMPLETE".equals(type) || "TURN_COMPLETE".equals(type) || "FINAL_RESPONSE".equals(type)
                    || ev.path("turnComplete").asBoolean(false) || ev.hasNonNull("stopReason")) {
                String sr = ev.path("stopReason").asText("").toLowerCase(Locale.ROOT);
                if ("error".equals(sr) || "failed".equals(status)) explicitFailed = true;
                else explicitCompleted = true;
            }

            if ("USER_INPUT".equals(type) || "USER".equals(type) || "USER_MESSAGE".equals(type)) {
                String raw = DesktopContentSanitizer.extractVisibleText(ev);
                if (!isInternalSystemNotification(raw)) addTextMsg(messages, "user", stripPromptEnvelope(raw));
            } else if ("SYSTEM_MESSAGE".equals(type)) {
                String raw = DesktopContentSanitizer.extractVisibleText(ev);
                if (!isInternalSystemNotification(raw)) {
                    String follow = extractFollowupText(raw);
                    if (follow != null && !follow.isEmpty()) addTextMsg(messages, "user", follow);
                    else addTextMsg(messages, "system", stripPromptEnvelope(raw));
                }
            } else if ("PLANNER_RESPONSE".equals(type) || "ASSISTANT".equals(type) || "MODEL_RESPONSE".equals(type) || "FINAL_RESPONSE".equals(type)) {
                if (fullTransparency) {
                    addThinkingStep(steps, ev.path("thinking").asText(""), status);
                    if (ev.path("tool_calls").isArray()) {
                        for (JsonNode tc : ev.get("tool_calls")) {
                            String name = tc.path("name").asText("tool");
                            String cat = DesktopContentSanitizer.normalizeToolCategory(name);
                            tools.add(cat);
                            steps.add(new DesktopContentSanitizer.SanitizedStep(cat, name, summarizeToolArgs(tc.get("args")),
                                    status.isBlank() ? "done" : status.toLowerCase(Locale.ROOT), null));
                        }
                    }
                }
                addTextMsg(messages, "assistant", DesktopContentSanitizer.extractVisibleText(ev));
                if ("ERROR".equals(status) || "FAILED".equals(status)) explicitFailed = true;
                else if ("DONE".equals(status) || "COMPLETED".equals(status)) lastPlannerDone = i;
            } else if ("GENERIC".equals(type)) {
                if (fullTransparency) attachGenericOutput(steps, ev, status);
                if (i > lastPlannerDone && "RUNNING".equals(status)) lastToolAfterPlanner = i;
            } else if (type.contains("TOOL") || type.contains("COMMAND") || type.contains("FILE") || ev.has("toolName") || ev.has("tool")) {
                String rawTool = firstNonBlank(ev.path("toolName").asText(null), ev.path("tool").asText(null), type);
                String cat = DesktopContentSanitizer.normalizeToolCategory(rawTool);
                tools.add(cat);
                if (fullTransparency) steps.add(new DesktopContentSanitizer.SanitizedStep(cat, rawTool,
                        summarizeToolArgs(ev.has("args") ? ev.get("args") : ev), status.isBlank() ? "done" : status.toLowerCase(Locale.ROOT), null));
                if (i > lastPlannerDone) lastToolAfterPlanner = i;
            }
        }

        boolean explicitTerminal = explicitCompleted || hasLaterTurn;
        boolean implicitDone = !explicitFailed && !explicitTerminal && lastPlannerDone >= 0 && lastToolAfterPlanner < lastPlannerDone;
        String turnStatus = explicitFailed ? "failed" : ((explicitTerminal || implicitDone) ? "completed" : "running");
        if (!"running".equals(turnStatus)) {
            for (int s = 0; s < steps.size(); s++) {
                DesktopContentSanitizer.SanitizedStep st = steps.get(s);
                if ("running".equalsIgnoreCase(st.status()) || "inprogress".equalsIgnoreCase(st.status())) {
                    steps.set(s, new DesktopContentSanitizer.SanitizedStep(st.kind(), st.title(),
                            st.detail() != null ? st.detail().replaceAll("\\s*·\\s*running$", "") : null, "done", st.output()));
                }
            }
        }
        return new ParsedTurn(new DesktopContentSanitizer.SanitizedTurn(turnId, turnStatus, clientReqId, List.copyOf(tools),
                ts > 0 ? ts : System.currentTimeMillis(), List.copyOf(messages), List.copyOf(steps)), explicitTerminal, implicitDone, group.size());
    }

    private void addThinkingStep(List<DesktopContentSanitizer.SanitizedStep> steps, String thought, String status) {
        if (fullTransparency && thought != null && !thought.isBlank()) {
            steps.add(new DesktopContentSanitizer.SanitizedStep("thinking", "思考过程",
                    DesktopContentSanitizer.truncateRaw(thought, 4_000), status.isBlank() ? "done" : status.toLowerCase(Locale.ROOT), null));
        }
    }

    private void addTextMsg(List<DesktopContentSanitizer.SanitizedMessage> list, String role, String raw) {
        if (raw == null || raw.isEmpty()) return;
        list.add(new DesktopContentSanitizer.SanitizedMessage(role, fullTransparency
                ? DesktopContentSanitizer.truncateRaw(raw, DesktopContentSanitizer.FULL_TRANSPARENCY_MAX_TEXT_LENGTH)
                : DesktopContentSanitizer.sanitizeText(raw)));
    }

    private static void attachGenericOutput(List<DesktopContentSanitizer.SanitizedStep> steps, JsonNode ev, String status) {
        boolean hasExit = ev.hasNonNull("exit_code");
        if (!hasExit && !"RUNNING".equals(status)) return;
        String exitLabel = hasExit ? ("exit " + ev.path("exit_code").asText()) : status.toLowerCase(Locale.ROOT);
        String preview = DesktopContentSanitizer.truncateRaw(ev.path("content").asText(""), 1_500);
        for (int s = steps.size() - 1; s >= 0; s--) {
            DesktopContentSanitizer.SanitizedStep prev = steps.get(s);
            if ("command".equals(prev.kind()) && (prev.output() == null || prev.output().isBlank())) {
                steps.set(s, new DesktopContentSanitizer.SanitizedStep(prev.kind(), prev.title(),
                        prev.detail() != null ? prev.detail() + " · " + exitLabel : exitLabel,
                        hasExit ? "done" : status.toLowerCase(Locale.ROOT), preview.isBlank() ? null : preview));
                return;
            }
        }
        if (hasExit) steps.add(new DesktopContentSanitizer.SanitizedStep("command", "命令执行", exitLabel, "done", preview.isBlank() ? null : preview));
    }

    private static String summarizeToolArgs(JsonNode args) {
        if (args == null || args.isNull() || args.isMissingNode()) return null;
        for (String key : new String[]{"CommandLine", "command", "Path", "path", "query", "toolSummary", "focus", "Url", "url"}) {
            if (args.hasNonNull(key)) {
                String s = args.get(key).asText("").trim();
                if (s.startsWith("\"")) s = (s.endsWith("\"") && s.length() >= 2) ? s.substring(1, s.length() - 1) : s.substring(1);
                s = s.replace("\\\\", "\\").replace("\\\"", "\"").replaceAll("\\\\[nrt]|[\\r\\n]+", " ").replaceAll("\\s{2,}", " ").trim();
                if (!s.isBlank()) return DesktopContentSanitizer.truncateRaw(s, 280);
            }
        }
        String raw = args.toString();
        return raw.equals("{}") ? null : DesktopContentSanitizer.truncateRaw(raw, 200);
    }

    private static Optional<ParsedTurn> findMatchingParsedTurn(ParsedTranscript parsed, CommandRecord cmd) {
        return findMatchingTurn(parsed.history(), cmd).flatMap(t -> parsed.parsedTurns().stream().filter(p -> p.sanitized() == t).findFirst());
    }

    static Optional<DesktopContentSanitizer.SanitizedTurn> findMatchingTurn(DesktopContentSanitizer.SanitizedHistory history, CommandRecord cmd) {
        String reqId = cmd.clientRequestId();
        for (DesktopContentSanitizer.SanitizedTurn turn : history.turns()) {
            if (reqId.equals(turn.clientRequestId())) return Optional.of(turn);
        }
        Set<String> baseline = new LinkedHashSet<>(cmd.baselineTurnIds());
        for (DesktopContentSanitizer.SanitizedTurn turn : history.turns()) {
            if (!baseline.contains(turn.turnId()) && turn.combinedUserText().contains(reqId)) return Optional.of(turn);
        }
        return Optional.empty();
    }

    private Optional<Path> locateTranscriptForId(String convId) {
        if (brainDir == null || convId == null || convId.isBlank() || convId.contains("/") || convId.contains("\\") || convId.contains("..")) return Optional.empty();
        return firstRegularFile(brainDir.resolve(convId), ".system_generated/logs/transcript_full.jsonl", "transcript_full.jsonl",
                ".system_generated/logs/transcript.jsonl", "transcript.jsonl");
    }

    private static Optional<Path> firstRegularFile(Path dir, String... rels) {
        for (String rel : rels) {
            Path p = dir.resolve(rel);
            if (Files.isRegularFile(p)) return Optional.of(p);
        }
        return Optional.empty();
    }

    private Optional<String> resolveProjectRoot(Path convDir, Path transcript, ProjectAuthorization auth) {
        for (String name : new String[]{"metadata.json", "conversation.json"}) {
            String found = extractRootField(convDir.resolve(name));
            if (found != null) return Optional.of(found);
        }
        try (Stream<String> lines = Files.lines(transcript, StandardCharsets.UTF_8)) {
            List<String> sample = lines.limit(80).toList();
            for (String line : sample) {
                try {
                    String found = extractRootFromNode(mapper.readTree(line));
                    if (found != null) return Optional.of(found);
                } catch (Exception ignored) {}
            }
            if (auth != null) {
                for (Path root : auth.authorizedRoots()) {
                    String prefix = root.toString().endsWith("/") ? root.toString() : root + "/";
                    for (String line : sample) {
                        int idx = line.indexOf(prefix);
                        if (idx < 0) continue;
                        int end = idx + prefix.length();
                        while (end < line.length() && "\"'\\\n\r )]}".indexOf(line.charAt(end)) < 0) end++;
                        try {
                            Path matched = Path.of(line.substring(idx, end));
                            Path cur = Files.isDirectory(matched) ? matched : matched.getParent();
                            for (Path p = cur; p != null && p.startsWith(root); p = p.getParent()) {
                                if (Files.exists(p.resolve(".git"))) return Optional.of(p.toString());
                            }
                            if (cur != null && auth.isAuthorized(cur.toString())) return Optional.of(cur.toString());
                        } catch (Exception ignored) {}
                    }
                }
            }
        } catch (IOException ignored) {}
        return Optional.empty();
    }

    private String extractRootField(Path file) {
        if (!Files.isRegularFile(file)) return null;
        try { return extractRootFromNode(mapper.readTree(Files.readString(file, StandardCharsets.UTF_8))); }
        catch (Exception ignored) { return null; }
    }

    private static String extractRootFromNode(JsonNode n) {
        return firstNonBlank(n.path("projectRoot").asText(null), n.path("workspaceRoot").asText(null),
                n.path("workspace").asText(null), n.path("cwd").asText(null));
    }

    private static boolean isInternalSystemNotification(String raw) {
        if (raw == null || raw.isBlank()) return false;
        String t = raw.trim();
        return !t.contains("[RelayGate ") && !t.contains("[rg:")
                && (t.startsWith("The following is a <SYSTEM_MESSAGE>") || (t.startsWith("<SYSTEM_MESSAGE>") && !t.contains("<USER_REQUEST>")));
    }

    private static String extractFollowupText(String raw) {
        Matcher m = REQ_TAG_PATTERN.matcher(raw == null ? "" : raw);
        if (!m.find()) return null;
        String after = raw.substring(m.end());
        int close = after.indexOf("</SYSTEM_MESSAGE>");
        return (close >= 0 ? after.substring(0, close) : after).trim();
    }

    private static String stripPromptEnvelope(String raw) {
        if (raw == null || raw.isEmpty()) return "";
        int s = raw.indexOf("<USER_REQUEST>"), e = raw.indexOf("</USER_REQUEST>");
        return (s >= 0 && e > s) ? raw.substring(s + 14, e).trim() : raw;
    }

    private String resolveDisplayTitle(Path convDir, DesktopContentSanitizer.SanitizedHistory history, String fallback) {
        Path meta = convDir.resolve("metadata.json");
        if (Files.isRegularFile(meta)) {
            try {
                JsonNode m = mapper.readTree(Files.readString(meta, StandardCharsets.UTF_8));
                String t = firstNonBlank(m.path("title").asText(null), m.path("displayTitle").asText(null));
                if (t != null) return t;
            } catch (Exception ignored) {}
        }
        if (!history.turns().isEmpty()) {
            String first = history.turns().get(0).combinedUserText();
            if (!first.isBlank()) return first.length() > 60 ? first.substring(0, 60) : first;
        }
        return fallback;
    }

    private static String extractRequestId(JsonNode ev) {
        String explicit = firstNonBlank(ev.path("clientRequestId").asText(null), ev.path("clientUserMessageId").asText(null));
        if (explicit != null) return explicit;
        Matcher m = REQ_TAG_PATTERN.matcher(DesktopContentSanitizer.extractVisibleText(ev));
        return m.find() ? m.group(1) : null;
    }

    private static String normalizeAndValidateLoopback(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) return null;
        String trimmed = rawUrl.trim().replaceAll("/$", "");
        URI uri = URI.create(trimmed);
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        String host = uri.getHost() == null ? "" : uri.getHost().toLowerCase(Locale.ROOT);
        if (!"http".equals(scheme) && !"https".equals(scheme)) throw new DesktopBridgeException("invalid_request", "RELAYGATE_AGY_SIDECAR_URL must use http/https");
        if (!Set.of("127.0.0.1", "localhost", "::1", "[::1]").contains(host)) {
            throw new DesktopBridgeException("invalid_request", "RELAYGATE_AGY_SIDECAR_URL must be loopback-only, got: " + host);
        }
        return trimmed;
    }

    private static long safeLastModified(Path p) {
        try { return Files.getLastModifiedTime(p).toMillis(); } catch (IOException e) { return System.currentTimeMillis(); }
    }
}

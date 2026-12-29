package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.protocol.ChannelName;

import java.io.IOException;
import java.net.ConnectException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Native Antigravity desktop session bridge:
 * <ul>
 *   <li>Reads authorized {@code transcript.jsonl} files incrementally and strictly sanitizes them,
 *       distinguishing single-step {@code DONE}/{@code RUNNING} from full turn completion.</li>
 *   <li>Delivers follow-ups strictly via loopback-only authenticated local Sidecar HTTP IPC
 *       ({@code scripts/sidecar/relaygate-agy-bridge.mjs}). Never creates an ACP copy pretending
 *       to be the original desktop session.</li>
 * </ul>
 */
public final class AntigravityDesktopSessionBridge implements DesktopSessionBridge {

    private static final Pattern REQ_TAG_PATTERN = Pattern.compile("\\[rg:([A-Za-z0-9._:\\-]+)\\]");

    private final Path brainDir;
    private final String sidecarUrl;
    private final String sidecarToken;
    private final ObjectMapper mapper;
    private final HttpClient httpClient;
    private final long pollIntervalMs;
    private final long settleGraceMs;
    private final long maxPollDurationMs;
    private final boolean fullTransparency;

    private record ParsedTurn(
            DesktopContentSanitizer.SanitizedTurn sanitized,
            boolean explicitTerminal,
            boolean implicitPlannerDone,
            int eventCount
    ) {
    }

    private record ParsedTranscript(
            DesktopContentSanitizer.SanitizedHistory history,
            List<ParsedTurn> parsedTurns,
            long fileSizeBytes,
            long lastModifiedMs
    ) {
    }

    public AntigravityDesktopSessionBridge(Path brainDir,
                                           String sidecarUrl,
                                           String sidecarToken,
                                           ObjectMapper mapper) {
        this(brainDir, sidecarUrl, sidecarToken, mapper, 1_500L, 2_000L, 120_000L);
    }

    public AntigravityDesktopSessionBridge(Path brainDir,
                                           String sidecarUrl,
                                           String sidecarToken,
                                           ObjectMapper mapper,
                                           long pollIntervalMs,
                                           long maxPollDurationMs) {
        this(brainDir, sidecarUrl, sidecarToken, mapper, pollIntervalMs, 2_000L, maxPollDurationMs);
    }

    public AntigravityDesktopSessionBridge(Path brainDir,
                                           String sidecarUrl,
                                           String sidecarToken,
                                           ObjectMapper mapper,
                                           long pollIntervalMs,
                                           long settleGraceMs,
                                           long maxPollDurationMs) {
        this(brainDir, sidecarUrl, sidecarToken, mapper, pollIntervalMs, settleGraceMs, maxPollDurationMs, false);
    }

    public AntigravityDesktopSessionBridge(Path brainDir,
                                           String sidecarUrl,
                                           String sidecarToken,
                                           ObjectMapper mapper,
                                           long pollIntervalMs,
                                           long settleGraceMs,
                                           long maxPollDurationMs,
                                           boolean fullTransparency) {
        this.brainDir = brainDir;
        this.sidecarUrl = normalizeAndValidateLoopback(sidecarUrl);
        this.sidecarToken = (sidecarToken == null || sidecarToken.isBlank()) ? null : sidecarToken.trim();
        this.mapper = mapper;
        this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        this.pollIntervalMs = Math.max(20L, pollIntervalMs);
        this.settleGraceMs = Math.max(0L, settleGraceMs);
        this.maxPollDurationMs = Math.max(500L, maxPollDurationMs);
        this.fullTransparency = fullTransparency;
    }

    public boolean isSidecarConfigured() {
        return sidecarUrl != null;
    }

    public record CreatedConversation(String conversationId, String title) {}

    public Optional<CreatedConversation> createNativeConversation(String prompt, String model, String title) {
        if (sidecarUrl == null || prompt == null || prompt.isBlank()) {
            return Optional.empty();
        }
        try {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("prompt", prompt);
            if (model != null && !model.isBlank()) {
                body.put("model", model.trim());
            }
            if (title != null && !title.isBlank()) {
                body.put("title", title.trim());
            }
            HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(URI.create(sidecarUrl + "/new-conversation"))
                    .timeout(Duration.ofSeconds(20))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)));
            if (sidecarToken != null) {
                reqBuilder.header("Authorization", "Bearer " + sidecarToken);
            }
            HttpResponse<String> resp = httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() >= 300) {
                return Optional.empty();
            }
            JsonNode parsed = mapper.readTree(resp.body());
            String convId = parsed.path("conversationId").asText("");
            if (convId.isBlank()) {
                return Optional.empty();
            }
            String resolvedTitle = parsed.path("title").asText(title != null && !title.isBlank() ? title : prompt);
            return Optional.of(new CreatedConversation(convId, DesktopContentSanitizer.truncateRaw(resolvedTitle, 120)));
        } catch (Exception e) {
            return Optional.empty();
        }
    }

    @Override
    public SessionSource source() {
        return SessionSource.ANTIGRAVITY_DESKTOP;
    }

    @Override
    public List<DiscoveredDesktopSession> discover(ProjectAuthorization auth, SessionBindingStore bindingStore) {
        if (brainDir == null || !Files.isDirectory(brainDir)) {
            return List.of();
        }
        record Candidate(Path dir, Path transcript, long updatedAt) {}
        List<Candidate> candidates = new ArrayList<>();
        try (Stream<Path> dirs = Files.list(brainDir)) {
            for (Path dir : dirs.filter(Files::isDirectory).toList()) {
                Optional<Path> transcriptOpt = locateTranscriptForDiscovery(dir);
                if (transcriptOpt.isPresent()) {
                    candidates.add(new Candidate(dir, transcriptOpt.get(), safeLastModified(transcriptOpt.get())));
                }
            }
        } catch (IOException ignored) {
            return List.of();
        }
        candidates.sort((a, b) -> Long.compare(b.updatedAt(), a.updatedAt()));
        List<DiscoveredDesktopSession> out = new ArrayList<>();
        int scanned = 0;
        for (Candidate c : candidates) {
            if (scanned >= 40 || out.size() >= 25) {
                break;
            }
            scanned++;
            String conversationId = c.dir().getFileName().toString();
            Optional<SessionBinding> existing = bindingStore.findByNative(SessionSource.ANTIGRAVITY_DESKTOP, conversationId);
            String projectRoot = resolveProjectRoot(c.dir(), c.transcript(), auth)
                    .orElse(existing.map(SessionBinding::projectRoot).orElse(null));
            // Strict default-deny: never expose conversations whose projectRoot is unknown or unauthorized.
            if (projectRoot == null || !auth.isAuthorized(projectRoot)) {
                continue;
            }
            DesktopContentSanitizer.SanitizedHistory history = parseTranscript(c.transcript(), conversationId, null);
            // Skip internal subagent / swarm worker transcripts that have no human user messages
            boolean hasHumanMessage = history.turns().stream()
                    .flatMap(t -> t.messages().stream())
                    .anyMatch(m -> "user".equals(m.role()) && m.text() != null && !m.text().isBlank());
            if (!hasHumanMessage && existing.isEmpty()) {
                continue;
            }
            String title = resolveDisplayTitle(c.dir(), history, existing.map(SessionBinding::displayTitle).orElse(conversationId));
            String status = history.turns().isEmpty()
                    ? "idle"
                    : history.turns().get(history.turns().size() - 1).status();
            out.add(new DiscoveredDesktopSession(
                    SessionSource.ANTIGRAVITY_DESKTOP,
                    conversationId,
                    ProjectAuthorization.canonicalize(Path.of(projectRoot)).toString(),
                    DesktopContentSanitizer.sanitizeText(title, 120),
                    status,
                    c.updatedAt(),
                    SessionBinding.defaultCapabilities(SessionSource.ANTIGRAVITY_DESKTOP),
                    existing.isPresent(),
                    existing.map(SessionBinding::relaygateSessionId).orElse(null)
            ));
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
        Optional<Path> transcriptOpt = locateTranscriptForId(binding.nativeSessionId());
        if (transcriptOpt.isEmpty()) {
            // Truly new conversation with no transcript yet: no historical turns exist to spoof.
            return List.of();
        }
        try {
            return parseTranscript(transcriptOpt.get(), binding.nativeSessionId(), binding.displayTitle()).turns().stream()
                    .map(DesktopContentSanitizer.SanitizedTurn::turnId)
                    .toList();
        } catch (DesktopBridgeException e) {
            throw e;
        } catch (Exception e) {
            throw new DesktopBridgeException("snapshot_failed",
                    "failed to snapshot baseline Antigravity turns: " + e.getMessage(), e);
        }
    }

    @Override
    public void sendFollowUp(SessionBinding binding,
                             CommandRecord command,
                             String senderUserId,
                             CommandExecutionTracker tracker,
                             DesktopEventSink sink) {
        ChannelName ch = binding.sessionChannel();
        if (sidecarUrl == null) {
            CommandRecord failed = tracker.markFailed(
                    binding.relaygateSessionId(),
                    command.clientRequestId(),
                    "sidecar_unavailable",
                    "RELAYGATE_AGY_SIDECAR_URL is not configured; cannot message native Antigravity desktop session");
            emitStatus(sink, ch, failed, false);
            return;
        }

        String taggedText = buildTaggedPrompt(command.clientRequestId(), senderUserId, command.promptText());
        String receiptId;
        try {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("conversationId", binding.nativeSessionId());
            body.put("clientRequestId", command.clientRequestId());
            body.put("text", taggedText);
            if (senderUserId != null && !senderUserId.isBlank()) {
                body.put("senderUserId", senderUserId);
            }
            // Use a 15s HTTP timeout (> sidecar's 10s execFile timeout) so sidecar timeout responses arrive cleanly.
            HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(URI.create(sidecarUrl + "/send-message"))
                    .timeout(Duration.ofSeconds(15))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)));
            if (sidecarToken != null) {
                reqBuilder.header("Authorization", "Bearer " + sidecarToken);
            }
            HttpResponse<String> resp = httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() >= 300) {
                int sc = resp.statusCode();
                String sanitizedBody = DesktopContentSanitizer.sanitizeText(resp.body(), 200);
                // 502/504 are ambiguous: agentapi may have accepted the message before timing out or returning bad JSON.
                if (sc == 502 || sc == 504) {
                    CommandRecord unc = tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(),
                            "sidecar_ambiguous_response",
                            "sidecar returned HTTP " + sc + " (reconcile before retrying): " + sanitizedBody);
                    emitStatus(sink, ch, unc, false);
                    return;
                }
                String code = sc == 503 ? "sidecar_unavailable" : "native_rpc_error";
                CommandRecord failed = tracker.markFailed(binding.relaygateSessionId(), command.clientRequestId(),
                        code, "sidecar returned HTTP " + sc + ": " + sanitizedBody);
                emitStatus(sink, ch, failed, false);
                return;
            }
            JsonNode parsed = mapper.readTree(resp.body());
            String recipientId = parsed.path("recipientId").asText("");
            if (!binding.nativeSessionId().equals(recipientId)) {
                CommandRecord failed = tracker.markFailed(binding.relaygateSessionId(), command.clientRequestId(),
                        "native_receipt_mismatch",
                        "sidecar recipientId mismatch: expected " + binding.nativeSessionId() + " got " + recipientId);
                emitStatus(sink, ch, failed, false);
                return;
            }
            receiptId = parsed.path("receiptId").asText(recipientId);
        } catch (ConnectException e) {
            CommandRecord failed = tracker.markFailed(binding.relaygateSessionId(), command.clientRequestId(),
                    "sidecar_unavailable", "cannot connect to local Antigravity sidecar: " + e.getMessage());
            emitStatus(sink, ch, failed, false);
            return;
        } catch (HttpTimeoutException e) {
            // Request body may already have reached agentapi; mark UNCERTAIN so caller reconciles.
            CommandRecord unc = tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(),
                    "sidecar_timeout", "sidecar request timed out; reconcile before retrying");
            emitStatus(sink, ch, unc, false);
            return;
        } catch (IOException e) {
            // Connection reset / EOF mid-response after HTTP request may already have been delivered.
            CommandRecord unc = tracker.markUncertain(binding.relaygateSessionId(), command.clientRequestId(),
                    "sidecar_io_error", "sidecar IPC connection interrupted (reconcile before retrying): " + e.getMessage());
            emitStatus(sink, ch, unc, false);
            return;
        } catch (Exception e) {
            CommandRecord failed = tracker.markFailed(binding.relaygateSessionId(), command.clientRequestId(),
                    "sidecar_unavailable", "sidecar IPC failed: " + e.getMessage());
            emitStatus(sink, ch, failed, false);
            return;
        }

        CommandRecord queued = tracker.markQueued(binding.relaygateSessionId(), command.clientRequestId(), receiptId);
        emitStatus(sink, ch, queued, false);
        pollTranscript(binding, queued, tracker, sink);
    }

    private void pollTranscript(SessionBinding binding,
                                CommandRecord command,
                                CommandExecutionTracker tracker,
                                DesktopEventSink sink) {
        ChannelName ch = binding.sessionChannel();
        long startedAt = System.currentTimeMillis();
        CommandState lastState = CommandState.QUEUED;
        String settleSignature = null;
        long settleStartMs = 0L;

        while (System.currentTimeMillis() - startedAt < maxPollDurationMs) {
            if (Thread.currentThread().isInterrupted()) {
                return;
            }
            sleepQuietly(pollIntervalMs);
            Optional<Path> transcriptOpt = locateTranscriptForId(binding.nativeSessionId());
            if (transcriptOpt.isEmpty()) {
                continue;
            }
            ParsedTranscript parsed = parseTranscriptDetailed(
                    transcriptOpt.get(), binding.nativeSessionId(), binding.displayTitle());
            Optional<ParsedTurn> matchedOpt = findMatchingParsedTurn(parsed, command);
            if (matchedOpt.isEmpty()) {
                continue;
            }
            ParsedTurn parsedTurn = matchedOpt.get();
            DesktopContentSanitizer.SanitizedTurn turn = parsedTurn.sanitized();

            if ("failed".equals(turn.status()) || "error".equals(turn.status())) {
                CommandRecord failed = tracker.markFailed(
                        binding.relaygateSessionId(), command.clientRequestId(),
                        "native_turn_failed", turn.combinedAssistantText());
                emitStatus(sink, ch, failed, false);
                emitTurnCompletedOnce(tracker, sink, ch, failed, turn.turnId(), "failed", turn.combinedAssistantText());
                return;
            }

            if (parsedTurn.explicitTerminal()) {
                CommandRecord done = tracker.markCompleted(
                        binding.relaygateSessionId(), command.clientRequestId(),
                        turn.turnId(), turn.combinedAssistantText(), turn.toolCategories());
                emitStatus(sink, ch, done, false);
                emitTurnCompletedOnce(tracker, sink, ch, done, turn.turnId(), "completed", turn.combinedAssistantText());
                return;
            }

            if (parsedTurn.implicitPlannerDone()) {
                // Multi-step guard: wait for settleGraceMs with zero new events/bytes before finalizing implicit DONE.
                String sig = turn.turnId() + ":" + parsedTurn.eventCount() + ":" + parsed.fileSizeBytes();
                long now = System.currentTimeMillis();
                if (!sig.equals(settleSignature)) {
                    settleSignature = sig;
                    settleStartMs = now;
                }
                if (now - settleStartMs >= settleGraceMs) {
                    CommandRecord done = tracker.markCompleted(
                            binding.relaygateSessionId(), command.clientRequestId(),
                            turn.turnId(), turn.combinedAssistantText(), turn.toolCategories());
                    emitStatus(sink, ch, done, false);
                    emitTurnCompletedOnce(tracker, sink, ch, done, turn.turnId(), "completed", turn.combinedAssistantText());
                    return;
                }
            } else {
                settleSignature = null;
                settleStartMs = 0L;
            }

            if (lastState != CommandState.RUNNING) {
                CommandRecord running = tracker.markRunning(
                        binding.relaygateSessionId(), command.clientRequestId(),
                        turn.turnId(), turn.toolCategories());
                emitStatus(sink, ch, running, false);
                lastState = CommandState.RUNNING;
            }
        }
        CommandRecord unc = tracker.markUncertain(
                binding.relaygateSessionId(), command.clientRequestId(),
                "poll_timeout", "timed out waiting for Antigravity turn completion in transcript.jsonl");
        emitStatus(sink, ch, unc, false);
    }

    @Override
    public ReconcileOutcome reconcile(SessionBinding binding, CommandRecord command) {
        Optional<Path> transcriptOpt = locateTranscriptForId(binding.nativeSessionId());
        if (transcriptOpt.isEmpty()) {
            return ReconcileOutcome.error(CommandState.UNCERTAIN, command.nativeReceiptId(),
                    "transcript_not_found", "transcript.jsonl not found for conversation " + binding.nativeSessionId());
        }
        ParsedTranscript parsed = parseTranscriptDetailed(
                transcriptOpt.get(), binding.nativeSessionId(), binding.displayTitle());
        Optional<ParsedTurn> matched = findMatchingParsedTurn(parsed, command);
        if (matched.isEmpty()) {
            return ReconcileOutcome.of(
                    command.nativeReceiptId() != null ? CommandState.QUEUED : CommandState.UNCERTAIN,
                    command.nativeReceiptId(), null, null, List.of());
        }
        ParsedTurn parsedTurn = matched.get();
        DesktopContentSanitizer.SanitizedTurn turn = parsedTurn.sanitized();
        if ("failed".equals(turn.status()) || "error".equals(turn.status())) {
            return ReconcileOutcome.error(CommandState.FAILED, command.nativeReceiptId(),
                    "native_turn_failed", turn.combinedAssistantText());
        }
        if (parsedTurn.explicitTerminal()) {
            return ReconcileOutcome.of(CommandState.COMPLETED, command.nativeReceiptId(),
                    turn.turnId(), turn.combinedAssistantText(), turn.toolCategories());
        }
        if (parsedTurn.implicitPlannerDone()
                && System.currentTimeMillis() - parsed.lastModifiedMs() >= settleGraceMs) {
            return ReconcileOutcome.of(CommandState.COMPLETED, command.nativeReceiptId(),
                    turn.turnId(), turn.combinedAssistantText(), turn.toolCategories());
        }
        return ReconcileOutcome.of(CommandState.RUNNING, command.nativeReceiptId(),
                turn.turnId(), null, turn.toolCategories());
    }

    /**
     * Parses an Antigravity {@code transcript.jsonl} into sanitized turns.
     *
     * <p>Accurately distinguishes single-step {@code DONE}/{@code RUNNING} from full turn completion:
     * historical steps inside a turn may remain {@code RUNNING}, and intermediate planner replies
     * can carry {@code DONE} while subsequent tool calls are still active.</p>
     */
    public DesktopContentSanitizer.SanitizedHistory parseTranscript(Path transcriptPath,
                                                                    String conversationId,
                                                                    String fallbackTitle) {
        return parseTranscriptDetailed(transcriptPath, conversationId, fallbackTitle).history();
    }

    private ParsedTranscript parseTranscriptDetailed(Path transcriptPath,
                                                     String conversationId,
                                                     String fallbackTitle) {
        List<JsonNode> events = new ArrayList<>();
        long fileSize = 0L;
        long lastModified = 0L;
        try {
            fileSize = Files.size(transcriptPath);
            lastModified = Files.getLastModifiedTime(transcriptPath).toMillis();
            for (String line : Files.readAllLines(transcriptPath, StandardCharsets.UTF_8)) {
                if (line == null || line.isBlank()) {
                    continue;
                }
                try {
                    events.add(mapper.readTree(line));
                } catch (Exception ignored) {
                }
            }
        } catch (IOException e) {
            throw new DesktopBridgeException("transcript_read_error", "failed reading transcript: " + e.getMessage(), e);
        }

        List<List<JsonNode>> groups = new ArrayList<>();
        List<JsonNode> current = null;
        for (JsonNode ev : events) {
            String type = ev.path("type").asText("").toUpperCase(Locale.ROOT);
            boolean isInternalSys = "SYSTEM_MESSAGE".equals(type)
                    && isInternalSystemNotification(DesktopContentSanitizer.extractVisibleText(ev));
            boolean startsNewTurn = "USER_INPUT".equals(type)
                    || ("SYSTEM_MESSAGE".equals(type) && !isInternalSys)
                    || "USER".equals(type) || "USER_MESSAGE".equals(type);
            if (startsNewTurn || current == null) {
                current = new ArrayList<>();
                groups.add(current);
            }
            current.add(ev);
        }

        List<ParsedTurn> parsedTurns = new ArrayList<>();
        List<DesktopContentSanitizer.SanitizedTurn> sanitizedTurns = new ArrayList<>();
        for (int i = 0; i < groups.size(); i++) {
            List<JsonNode> group = groups.get(i);
            boolean hasLaterTurn = i < groups.size() - 1;
            ParsedTurn pt = buildParsedTurn(group, i + 1, hasLaterTurn);
            parsedTurns.add(pt);
            sanitizedTurns.add(pt.sanitized());
        }
        String title = (fallbackTitle != null && !fallbackTitle.isBlank()) ? fallbackTitle : conversationId;
        DesktopContentSanitizer.SanitizedHistory history = new DesktopContentSanitizer.SanitizedHistory(
                SessionSource.ANTIGRAVITY_DESKTOP, conversationId, DesktopContentSanitizer.sanitizeText(title, 120), sanitizedTurns);
        return new ParsedTranscript(history, parsedTurns, fileSize, lastModified);
    }

    private ParsedTurn buildParsedTurn(List<JsonNode> group, int turnIndex, boolean hasLaterTurn) {
        String turnId = "turn-" + turnIndex;
        String clientReqId = null;
        long ts = 0L;
        List<DesktopContentSanitizer.SanitizedMessage> messages = new ArrayList<>();
        List<DesktopContentSanitizer.SanitizedStep> steps = new ArrayList<>();
        Set<String> tools = new LinkedHashSet<>();

        boolean explicitCompleted = false;
        boolean explicitFailed = false;
        int lastPlannerDoneIndex = -1;
        int lastToolOrRunningAfterPlanner = -1;

        for (int i = 0; i < group.size(); i++) {
            JsonNode ev = group.get(i);
            String type = ev.path("type").asText("").toUpperCase(Locale.ROOT);
            String status = ev.path("status").asText("").toUpperCase(Locale.ROOT);
            if (i == 0 && ev.hasNonNull("turnId")) {
                turnId = ev.get("turnId").asText(turnId);
            } else if (i == 0 && ev.hasNonNull("id")) {
                turnId = ev.get("id").asText(turnId);
            }
            long evTs = extractTs(ev);
            if (evTs > ts) {
                ts = evTs;
            }
            if (clientReqId == null) {
                clientReqId = extractRequestId(ev);
            }

            if (DesktopContentSanitizer.isReasoningType(type.toLowerCase(Locale.ROOT))) {
                if (fullTransparency) {
                    String thought = DesktopContentSanitizer.extractVisibleText(ev);
                    if (!thought.isBlank()) {
                        steps.add(new DesktopContentSanitizer.SanitizedStep(
                                "thinking", "思考过程", DesktopContentSanitizer.truncateRaw(thought, 4_000),
                                status.isBlank() ? "done" : status.toLowerCase(Locale.ROOT), null));
                    }
                }
                continue;
            }

            if ("TASK_COMPLETE".equals(type) || "TURN_COMPLETE".equals(type) || "FINAL_RESPONSE".equals(type)
                    || ev.path("turnComplete").asBoolean(false)
                    || ev.hasNonNull("stopReason")) {
                String stopReason = ev.path("stopReason").asText("").toLowerCase(Locale.ROOT);
                if ("error".equals(stopReason) || "failed".equals(status)) {
                    explicitFailed = true;
                } else {
                    explicitCompleted = true;
                }
            }

            if ("USER_INPUT".equals(type) || "USER".equals(type) || "USER_MESSAGE".equals(type)) {
                String rawTxt = DesktopContentSanitizer.extractVisibleText(ev);
                if (isInternalSystemNotification(rawTxt)) {
                    continue;
                }
                String txt = stripAntigravityPromptEnvelope(rawTxt);
                if (!txt.isEmpty()) {
                    messages.add(new DesktopContentSanitizer.SanitizedMessage("user",
                            fullTransparency ? DesktopContentSanitizer.truncateRaw(txt, DesktopContentSanitizer.FULL_TRANSPARENCY_MAX_TEXT_LENGTH)
                                    : DesktopContentSanitizer.sanitizeText(txt)));
                }
            } else if ("SYSTEM_MESSAGE".equals(type)) {
                String rawTxt = DesktopContentSanitizer.extractVisibleText(ev);
                if (isInternalSystemNotification(rawTxt)) {
                    continue;
                }
                String relayText = extractRelayGateFollowupText(rawTxt);
                if (relayText != null && !relayText.isEmpty()) {
                    messages.add(new DesktopContentSanitizer.SanitizedMessage("user",
                            fullTransparency ? DesktopContentSanitizer.truncateRaw(relayText, DesktopContentSanitizer.FULL_TRANSPARENCY_MAX_TEXT_LENGTH)
                                    : DesktopContentSanitizer.sanitizeText(relayText)));
                } else {
                    String txt = stripAntigravityPromptEnvelope(rawTxt);
                    if (!txt.isEmpty()) {
                        messages.add(new DesktopContentSanitizer.SanitizedMessage("system",
                                fullTransparency ? DesktopContentSanitizer.truncateRaw(txt, DesktopContentSanitizer.FULL_TRANSPARENCY_MAX_TEXT_LENGTH)
                                        : DesktopContentSanitizer.sanitizeText(txt)));
                    }
                }
            } else if ("PLANNER_RESPONSE".equals(type) || "ASSISTANT".equals(type) || "MODEL_RESPONSE".equals(type)
                    || "FINAL_RESPONSE".equals(type)) {
                if (fullTransparency) {
                    String thinking = ev.path("thinking").asText("");
                    if (!thinking.isBlank()) {
                        steps.add(new DesktopContentSanitizer.SanitizedStep(
                                "thinking", "思考过程", DesktopContentSanitizer.truncateRaw(thinking, 4_000),
                                status.isBlank() ? "done" : status.toLowerCase(Locale.ROOT), null));
                    }
                    JsonNode toolCalls = ev.get("tool_calls");
                    if (toolCalls != null && toolCalls.isArray()) {
                        for (JsonNode tc : toolCalls) {
                            String name = tc.path("name").asText("tool");
                            String cat = DesktopContentSanitizer.normalizeToolCategory(name);
                            tools.add(cat);
                            String detail = summarizeToolArgs(name, tc.get("args"));
                            steps.add(new DesktopContentSanitizer.SanitizedStep(
                                    cat, name, detail,
                                    status.isBlank() ? "done" : status.toLowerCase(Locale.ROOT), null));
                        }
                    }
                }
                String txt = DesktopContentSanitizer.extractVisibleText(ev);
                if (!txt.isEmpty()) {
                    messages.add(new DesktopContentSanitizer.SanitizedMessage("assistant",
                            fullTransparency ? DesktopContentSanitizer.truncateRaw(txt, DesktopContentSanitizer.FULL_TRANSPARENCY_MAX_TEXT_LENGTH)
                                    : DesktopContentSanitizer.sanitizeText(txt)));
                }
                if ("ERROR".equals(status) || "FAILED".equals(status)) {
                    explicitFailed = true;
                } else if ("DONE".equals(status) || "COMPLETED".equals(status)) {
                    lastPlannerDoneIndex = i;
                }
            } else if ("GENERIC".equals(type)) {
                if (fullTransparency) {
                    String content = ev.path("content").asText("");
                    boolean hasExit = ev.hasNonNull("exit_code");
                    if (hasExit || "RUNNING".equals(status)) {
                        String exitLabel = hasExit ? ("exit " + ev.path("exit_code").asText()) : status.toLowerCase(Locale.ROOT);
                        String outputPreview = DesktopContentSanitizer.truncateRaw(content, 1_500);
                        // Attach output to the most recent command step lacking output, or append a step
                        boolean attached = false;
                        for (int s = steps.size() - 1; s >= 0; s--) {
                            DesktopContentSanitizer.SanitizedStep prev = steps.get(s);
                            if ("command".equals(prev.kind()) && (prev.output() == null || prev.output().isBlank())) {
                                steps.set(s, new DesktopContentSanitizer.SanitizedStep(
                                        prev.kind(), prev.title(),
                                        prev.detail() != null ? prev.detail() + " · " + exitLabel : exitLabel,
                                        hasExit ? "done" : status.toLowerCase(Locale.ROOT),
                                        outputPreview.isBlank() ? null : outputPreview));
                                attached = true;
                                break;
                            }
                        }
                        if (!attached && hasExit) {
                            steps.add(new DesktopContentSanitizer.SanitizedStep(
                                    "command", "命令执行", exitLabel, "done",
                                    outputPreview.isBlank() ? null : outputPreview));
                        }
                    }
                }
                if (i > lastPlannerDoneIndex && "RUNNING".equals(status)) {
                    lastToolOrRunningAfterPlanner = i;
                }
            } else if (type.contains("TOOL") || type.contains("COMMAND") || type.contains("FILE")
                    || ev.has("toolName") || ev.has("tool")) {
                String rawTool = firstNonBlank(ev.path("toolName").asText(null), ev.path("tool").asText(null), type);
                String cat = DesktopContentSanitizer.normalizeToolCategory(rawTool);
                tools.add(cat);
                if (fullTransparency) {
                    String detail = summarizeToolArgs(rawTool, ev.has("args") ? ev.get("args") : ev);
                    steps.add(new DesktopContentSanitizer.SanitizedStep(
                            cat, rawTool, detail, status.isBlank() ? "done" : status.toLowerCase(Locale.ROOT), null));
                }
                if (i > lastPlannerDoneIndex) {
                    lastToolOrRunningAfterPlanner = i;
                }
            }
        }

        boolean explicitTerminal = explicitCompleted || hasLaterTurn;
        boolean implicitPlannerDone = !explicitFailed && !explicitTerminal
                && lastPlannerDoneIndex >= 0 && lastToolOrRunningAfterPlanner < lastPlannerDoneIndex;

        String turnStatus;
        if (explicitFailed) {
            turnStatus = "failed";
        } else if (explicitTerminal || implicitPlannerDone) {
            turnStatus = "completed";
        } else {
            turnStatus = "running";
        }

        // Once a turn has settled (completed/failed), never leave historical steps stuck as "running".
        if (!"running".equals(turnStatus) && !steps.isEmpty()) {
            for (int s = 0; s < steps.size(); s++) {
                DesktopContentSanitizer.SanitizedStep st = steps.get(s);
                if ("running".equalsIgnoreCase(st.status()) || "inprogress".equalsIgnoreCase(st.status())) {
                    String cleanDetail = st.detail() != null
                            ? st.detail().replaceAll("\\s*·\\s*running$", "")
                            : null;
                    steps.set(s, new DesktopContentSanitizer.SanitizedStep(
                            st.kind(), st.title(), cleanDetail, "done", st.output()));
                }
            }
        }

        DesktopContentSanitizer.SanitizedTurn sanitized = new DesktopContentSanitizer.SanitizedTurn(
                turnId, turnStatus, clientReqId, List.copyOf(tools), ts > 0 ? ts : System.currentTimeMillis(),
                List.copyOf(messages), List.copyOf(steps));
        return new ParsedTurn(sanitized, explicitTerminal, implicitPlannerDone, group.size());
    }

    private static String summarizeToolArgs(String toolName, JsonNode args) {
        if (args == null || args.isNull() || args.isMissingNode()) {
            return null;
        }
        String[] priorityKeys = {"CommandLine", "command", "Path", "path", "query", "toolSummary", "focus", "Url", "url"};
        for (String key : priorityKeys) {
            if (args.hasNonNull(key)) {
                String raw = unquoteJsonString(args.get(key).asText(""));
                if (!raw.isBlank()) {
                    return DesktopContentSanitizer.truncateRaw(raw, 280);
                }
            }
        }
        String raw = args.toString();
        return raw.equals("{}") ? null : DesktopContentSanitizer.truncateRaw(raw, 200);
    }

    private static String unquoteJsonString(String s) {
        if (s == null) return "";
        String trimmed = s.trim();
        if (trimmed.startsWith("\"")) {
            trimmed = trimmed.endsWith("\"") && trimmed.length() >= 2
                    ? trimmed.substring(1, trimmed.length() - 1)
                    : trimmed.substring(1);
        }
        return trimmed
                .replace("\\\\", "\\")
                .replace("\\\"", "\"")
                .replace("\\n", " ")
                .replace("\\r", " ")
                .replace("\\t", " ")
                .replaceAll("[\\r\\n]+", " ")
                .replaceAll("\\s{2,}", " ")
                .trim();
    }

    private static Optional<ParsedTurn> findMatchingParsedTurn(ParsedTranscript parsed, CommandRecord command) {
        String reqId = command.clientRequestId();
        for (ParsedTurn pt : parsed.parsedTurns()) {
            if (reqId.equals(pt.sanitized().clientRequestId())) {
                return Optional.of(pt);
            }
        }
        Set<String> baseline = new LinkedHashSet<>(command.baselineTurnIds());
        for (ParsedTurn pt : parsed.parsedTurns()) {
            if (baseline.contains(pt.sanitized().turnId())) {
                continue;
            }
            if (pt.sanitized().combinedUserText().contains(reqId)) {
                return Optional.of(pt);
            }
        }
        return Optional.empty();
    }

    static Optional<DesktopContentSanitizer.SanitizedTurn> findMatchingTurn(
            DesktopContentSanitizer.SanitizedHistory history, CommandRecord command) {
        String reqId = command.clientRequestId();
        for (DesktopContentSanitizer.SanitizedTurn turn : history.turns()) {
            if (reqId.equals(turn.clientRequestId())) {
                return Optional.of(turn);
            }
        }
        Set<String> baseline = new LinkedHashSet<>(command.baselineTurnIds());
        for (DesktopContentSanitizer.SanitizedTurn turn : history.turns()) {
            if (baseline.contains(turn.turnId())) {
                continue;
            }
            if (turn.combinedUserText().contains(reqId)) {
                return Optional.of(turn);
            }
        }
        return Optional.empty();
    }

    private Optional<Path> locateTranscriptForId(String conversationId) {
        if (brainDir == null || conversationId == null || conversationId.isBlank()) {
            return Optional.empty();
        }
        // Reject path traversal
        if (conversationId.contains("/") || conversationId.contains("\\") || conversationId.contains("..")) {
            return Optional.empty();
        }
        return locateTranscript(brainDir.resolve(conversationId));
    }

    private Optional<Path> locateTranscript(Path conversationDir) {
        // Prefer untruncated transcript_full.jsonl over compact transcript.jsonl (which replaces
        // long fields with "<truncated N bytes>"). Fall back to transcript.jsonl when absent.
        Path nestedFull = conversationDir.resolve(".system_generated/logs/transcript_full.jsonl");
        if (Files.isRegularFile(nestedFull)) {
            return Optional.of(nestedFull);
        }
        Path directFull = conversationDir.resolve("transcript_full.jsonl");
        if (Files.isRegularFile(directFull)) {
            return Optional.of(directFull);
        }
        Path nested = conversationDir.resolve(".system_generated/logs/transcript.jsonl");
        if (Files.isRegularFile(nested)) {
            return Optional.of(nested);
        }
        Path direct = conversationDir.resolve("transcript.jsonl");
        if (Files.isRegularFile(direct)) {
            return Optional.of(direct);
        }
        return Optional.empty();
    }

    private Optional<Path> locateTranscriptForDiscovery(Path conversationDir) {
        // Discovery only scans metadata/title/status across up to 40 sessions; prefer compact transcript.jsonl.
        Path nested = conversationDir.resolve(".system_generated/logs/transcript.jsonl");
        if (Files.isRegularFile(nested)) {
            return Optional.of(nested);
        }
        Path direct = conversationDir.resolve("transcript.jsonl");
        if (Files.isRegularFile(direct)) {
            return Optional.of(direct);
        }
        return locateTranscript(conversationDir);
    }

    private Optional<String> resolveProjectRoot(Path conversationDir, Path transcript, ProjectAuthorization auth) {
        for (String metaName : List.of("metadata.json", "conversation.json")) {
            Path metaFile = conversationDir.resolve(metaName);
            if (Files.isRegularFile(metaFile)) {
                try {
                    JsonNode meta = mapper.readTree(Files.readString(metaFile, StandardCharsets.UTF_8));
                    String found = firstNonBlank(
                            meta.path("projectRoot").asText(null),
                            meta.path("workspaceRoot").asText(null),
                            meta.path("workspace").asText(null),
                            meta.path("cwd").asText(null)
                    );
                    if (found != null) {
                        return Optional.of(found);
                    }
                } catch (Exception ignored) {
                }
            }
        }
        try (Stream<String> lines = Files.lines(transcript, StandardCharsets.UTF_8)) {
            List<String> sample = lines.limit(80).toList();
            for (String line : sample) {
                try {
                    JsonNode node = mapper.readTree(line);
                    String found = firstNonBlank(
                            node.path("projectRoot").asText(null),
                            node.path("workspaceRoot").asText(null),
                            node.path("workspace").asText(null),
                            node.path("cwd").asText(null)
                    );
                    if (found != null) {
                        return Optional.of(found);
                    }
                } catch (Exception ignored) {
                }
            }
            // Fallback for real Antigravity transcripts that omit top-level cwd/metadata.json:
            // match referenced absolute paths strictly inside authorized roots only (still default-deny!).
            if (auth != null) {
                for (Path root : auth.authorizedRoots()) {
                    String rootPrefix = root.toString();
                    String prefixWithSep = rootPrefix.endsWith("/") ? rootPrefix : rootPrefix + "/";
                    for (String line : sample) {
                        int idx = line.indexOf(prefixWithSep);
                        if (idx < 0) {
                            continue;
                        }
                        int end = idx + prefixWithSep.length();
                        while (end < line.length()) {
                            char c = line.charAt(end);
                            if (c == '"' || c == '\'' || c == '\\' || c == '\n' || c == '\r' || c == ' ' || c == ')' || c == ']' || c == '}') {
                                break;
                            }
                            end++;
                        }
                        String rawPath = line.substring(idx, end);
                        try {
                            Path matched = Path.of(rawPath);
                            Path candidate = Files.isDirectory(matched) ? matched : matched.getParent();
                            // Walk up to nearest git repo root inside authorized root for a clean project path
                            Path cur = candidate;
                            while (cur != null && cur.startsWith(root)) {
                                if (Files.exists(cur.resolve(".git"))) {
                                    return Optional.of(cur.toString());
                                }
                                cur = cur.getParent();
                            }
                            if (candidate != null && auth.isAuthorized(candidate.toString())) {
                                return Optional.of(candidate.toString());
                            }
                        } catch (Exception ignored) {
                        }
                    }
                }
            }
        } catch (IOException ignored) {
        }
        return Optional.empty();
    }

    private static boolean isInternalSystemNotification(String raw) {
        if (raw == null || raw.isBlank()) {
            return false;
        }
        String trimmed = raw.trim();
        if (trimmed.contains("[RelayGate ") || trimmed.contains("[rg:")) {
            return false;
        }
        return trimmed.startsWith("The following is a <SYSTEM_MESSAGE>")
                || (trimmed.startsWith("<SYSTEM_MESSAGE>") && !trimmed.contains("<USER_REQUEST>"));
    }

    private static String extractRelayGateFollowupText(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        Matcher m = REQ_TAG_PATTERN.matcher(raw);
        if (!m.find()) {
            return null;
        }
        String after = raw.substring(m.end());
        int closeSys = after.indexOf("</SYSTEM_MESSAGE>");
        if (closeSys >= 0) {
            after = after.substring(0, closeSys);
        }
        return after.trim();
    }

    private static String stripAntigravityPromptEnvelope(String raw) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        int startTag = raw.indexOf("<USER_REQUEST>");
        int endTag = raw.indexOf("</USER_REQUEST>");
        if (startTag >= 0 && endTag > startTag) {
            return raw.substring(startTag + "<USER_REQUEST>".length(), endTag).trim();
        }
        return raw;
    }

    private String resolveDisplayTitle(Path conversationDir,
                                       DesktopContentSanitizer.SanitizedHistory history,
                                       String fallback) {
        Path metaFile = conversationDir.resolve("metadata.json");
        if (Files.isRegularFile(metaFile)) {
            try {
                JsonNode meta = mapper.readTree(Files.readString(metaFile, StandardCharsets.UTF_8));
                String t = firstNonBlank(meta.path("title").asText(null), meta.path("displayTitle").asText(null));
                if (t != null) {
                    return t;
                }
            } catch (Exception ignored) {
            }
        }
        if (!history.turns().isEmpty()) {
            String firstUser = history.turns().get(0).combinedUserText();
            if (!firstUser.isBlank()) {
                return firstUser.length() > 60 ? firstUser.substring(0, 60) : firstUser;
            }
        }
        return fallback;
    }

    private static String extractRequestId(JsonNode ev) {
        String explicit = firstNonBlank(ev.path("clientRequestId").asText(null), ev.path("clientUserMessageId").asText(null));
        if (explicit != null) {
            return explicit;
        }
        String text = DesktopContentSanitizer.extractVisibleText(ev);
        if (!text.isEmpty()) {
            Matcher m = REQ_TAG_PATTERN.matcher(text);
            if (m.find()) {
                return m.group(1);
            }
        }
        return null;
    }

    private static String buildTaggedPrompt(String clientRequestId, String senderUserId, String promptText) {
        String who = (senderUserId == null || senderUserId.isBlank()) ? "mobile" : senderUserId.trim();
        return "[RelayGate user=" + who + " req=" + clientRequestId + "] [rg:" + clientRequestId + "] "
                + (promptText == null ? "" : promptText);
    }

    private static String normalizeAndValidateLoopback(String rawUrl) {
        if (rawUrl == null || rawUrl.isBlank()) {
            return null;
        }
        String trimmed = rawUrl.trim();
        if (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        URI uri = URI.create(trimmed);
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        String host = uri.getHost() == null ? "" : uri.getHost().toLowerCase(Locale.ROOT);
        if (!"http".equals(scheme) && !"https".equals(scheme)) {
            throw new DesktopBridgeException("invalid_request", "RELAYGATE_AGY_SIDECAR_URL must use http/https");
        }
        if (!"127.0.0.1".equals(host) && !"localhost".equals(host) && !"::1".equals(host) && !"[::1]".equals(host)) {
            throw new DesktopBridgeException("invalid_request",
                    "RELAYGATE_AGY_SIDECAR_URL must be loopback-only (127.0.0.1/localhost/::1), got: " + host);
        }
        return trimmed;
    }

    private static void emitStatus(DesktopEventSink sink, ChannelName ch, CommandRecord rec, boolean duplicate) {
        sink.emit(ch, "cmd-" + rec.clientRequestId() + "-" + rec.state().name().toLowerCase(Locale.ROOT) + "-" + rec.updatedAtMs(),
                rec.toStatusPayload(duplicate),
                Map.of("kind", "command_status", "source", rec.source().wireName(),
                        "clientRequestId", rec.clientRequestId(), "state", rec.state().name()));
    }

    private static void emitTurnCompletedOnce(CommandExecutionTracker tracker,
                                              DesktopEventSink sink,
                                              ChannelName ch,
                                              CommandRecord rec,
                                              String turnId,
                                              String status,
                                              String summary) {
        if (!tracker.claimCompletionNotification(rec.relaygateSessionId(), turnId, rec.clientRequestId())) {
            return;
        }
        String dedupKey = tracker.dedupKey(rec.relaygateSessionId(), turnId, rec.clientRequestId());
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "turn_completed");
        payload.put("sessionChannel", ch.value());
        payload.put("relaygateSessionId", rec.relaygateSessionId());
        payload.put("source", rec.source().wireName());
        payload.put("nativeSessionId", rec.nativeSessionId());
        payload.put("turnId", turnId == null ? rec.clientRequestId() : turnId);
        payload.put("clientRequestId", rec.clientRequestId());
        payload.put("status", status);
        if (summary != null && !summary.isBlank()) {
            payload.put("summary", DesktopContentSanitizer.sanitizeText(summary, 500));
        }
        payload.put("dedupKey", dedupKey);
        payload.put("completedAtMs", System.currentTimeMillis());
        sink.emit(ch, "tcd-" + UUID.nameUUIDFromBytes(dedupKey.getBytes(StandardCharsets.UTF_8)),
                payload,
                Map.of("kind", "turn_completed", "source", rec.source().wireName(),
                        "clientRequestId", rec.clientRequestId(), "dedupKey", dedupKey));
    }

    private static long extractTs(JsonNode n) {
        for (String k : List.of("timestampMs", "timestamp", "ts", "createdAt", "updatedAt")) {
            if (n.has(k) && n.get(k).isNumber()) {
                long v = n.get(k).asLong();
                return v < 10_000_000_000L ? v * 1_000L : v;
            }
        }
        return 0L;
    }

    private static long safeLastModified(Path p) {
        try {
            return Files.getLastModifiedTime(p).toMillis();
        } catch (IOException e) {
            return System.currentTimeMillis();
        }
    }

    private static String firstNonBlank(String... values) {
        for (String v : values) {
            if (v != null && !v.isBlank()) {
                return v.trim();
            }
        }
        return null;
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}

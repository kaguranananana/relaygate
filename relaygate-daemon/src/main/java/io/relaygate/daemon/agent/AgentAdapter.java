package io.relaygate.daemon.agent;

import io.relaygate.protocol.ChannelName;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Adapter contract for managed local coding-agent subprocesses (Codex App Server / Antigravity ACP).
 *
 * <p>Adapters own subprocess lifecycle, protocol translation, first-delta marking, and approval
 * bridging. They never auto-approve tool calls and never claim unsupported capabilities.</p>
 */
public interface AgentAdapter extends AutoCloseable {

    record TurnRequest(
            ChannelName sessionChannel,
            String runId,
            String correlationId,
            String content,
            String resumeThreadId,
            boolean ephemeral,
            long requestedAtMs,
            String model,
            String reasoningEffort,
            String cwd
    ) {
        public TurnRequest(ChannelName sessionChannel,
                           String runId,
                           String correlationId,
                           String content,
                           String resumeThreadId,
                           boolean ephemeral,
                           long requestedAtMs) {
            this(sessionChannel, runId, correlationId, content, resumeThreadId, ephemeral, requestedAtMs, null, null, null);
        }

        public TurnRequest(ChannelName sessionChannel,
                           String runId,
                           String correlationId,
                           String content,
                           String resumeThreadId,
                           boolean ephemeral,
                           long requestedAtMs,
                           String model) {
            this(sessionChannel, runId, correlationId, content, resumeThreadId, ephemeral, requestedAtMs, model, null, null);
        }
    }

    interface EventSink {
        void emit(ChannelName sessionChannel, String eventId, Map<String, Object> payload, Map<String, Object> meta);
    }

    String engine();

    Set<String> capabilities();

    Map<String, Object> boundaries();

    default List<Map<String, Object>> listModels() {
        return List.of();
    }

    void startTurn(TurnRequest request, EventSink sink);

    default boolean steer(ChannelName sessionChannel, String runId, String content, EventSink sink) {
        return false;
    }

    void interrupt(ChannelName sessionChannel, String runId);

    boolean sendApprovalDecision(ApprovalRegistry.PendingApproval approval, String decision);

    void closeSession(ChannelName sessionChannel);

    @Override
    void close();
}

package io.relaygate.daemon.desktop;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.List;

/**
 * Injectable transport interface for talking to an independent {@code codex app-server --stdio} process.
 */
public interface CodexDesktopTransport extends AutoCloseable {

    JsonNode listThreads(String cwd);

    JsonNode readThread(String threadId, boolean includeTurns);

    /**
     * Submits a follow-up via {@code thread/queue/add} and returns {@code result.queuedSubmission.id}.
     */
    String queueAdd(String threadId, String clientUserMessageId, String text);

    List<JsonNode> queueList(String threadId);

    default boolean queueDelete(String threadId, String queuedSubmissionId) {
        return false;
    }

    @Override
    default void close() {
    }
}

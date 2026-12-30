package io.relaygate.daemon.desktop;

import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.ChannelNamespace;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Persisted record of a remote follow-up command targeting a bound desktop session. */
public record CommandRecord(
        String relaygateSessionId, String clientRequestId, SessionSource source, String nativeSessionId,
        String promptText, CommandState state, String nativeReceiptId, String nativeTurnId,
        int baselineTurnCount, List<String> baselineTurnIds, String lastErrorCode, String lastErrorMessage,
        String assistantSummary, List<String> toolCategories, long createdAtMs, long updatedAtMs,
        Long completedAtMs, boolean completionNotified, int attemptCount
) {
    public String key() { return relaygateSessionId + "::" + clientRequestId; }
    public ChannelName sessionChannel() { return ChannelName.of(ChannelNamespace.SESSION, relaygateSessionId); }

    CommandRecord withTransition(CommandState nextState, String receiptId, String turnId,
                                 String errCode, String errMsg, String summary,
                                 List<String> tools, Long completedAt) {
        return new CommandRecord(relaygateSessionId, clientRequestId, source, nativeSessionId, promptText,
                nextState, receiptId, turnId, baselineTurnCount, baselineTurnIds, errCode, errMsg,
                summary, tools, createdAtMs, System.currentTimeMillis(), completedAt, completionNotified, attemptCount);
    }

    CommandRecord withCompletionNotified() {
        return new CommandRecord(relaygateSessionId, clientRequestId, source, nativeSessionId, promptText,
                state, nativeReceiptId, nativeTurnId, baselineTurnCount, baselineTurnIds, lastErrorCode,
                lastErrorMessage, assistantSummary, toolCategories, createdAtMs, updatedAtMs, completedAtMs, true, attemptCount);
    }

    public Map<String, Object> toStatusPayload(boolean duplicate) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("type", "command_status");
        m.put("sessionChannel", sessionChannel().value());
        m.put("relaygateSessionId", relaygateSessionId);
        m.put("clientRequestId", clientRequestId);
        m.put("source", source.wireName());
        m.put("nativeSessionId", nativeSessionId);
        m.put("state", state.name());
        m.put("duplicate", duplicate);
        if (nativeReceiptId != null) m.put("nativeReceiptId", nativeReceiptId);
        if (nativeTurnId != null) m.put("nativeTurnId", nativeTurnId);
        if (assistantSummary != null) m.put("assistantText", assistantSummary);
        if (toolCategories != null && !toolCategories.isEmpty()) m.put("toolCategories", toolCategories);
        if (lastErrorCode != null) m.put("errorCode", lastErrorCode);
        if (lastErrorMessage != null) m.put("errorMessage", lastErrorMessage);
        m.put("updatedAtMs", updatedAtMs);
        if (completedAtMs != null) m.put("completedAtMs", completedAtMs);
        return m;
    }
}

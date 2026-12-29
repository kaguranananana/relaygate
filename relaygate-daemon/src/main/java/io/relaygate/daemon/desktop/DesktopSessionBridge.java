package io.relaygate.daemon.desktop;

import io.relaygate.protocol.ChannelName;

import java.util.List;
import java.util.Map;

/**
 * Bridge contract for reading and continuing existing native desktop coding-agent sessions.
 */
public interface DesktopSessionBridge extends AutoCloseable {

    interface DesktopEventSink {
        void emit(ChannelName sessionChannel, String eventId, Map<String, Object> payload, Map<String, Object> meta);
    }

    SessionSource source();

    List<DiscoveredDesktopSession> discover(ProjectAuthorization auth, SessionBindingStore bindingStore);

    DesktopContentSanitizer.SanitizedHistory readHistory(SessionBinding binding);

    /**
     * Snapshots current turn IDs/count before enqueueing so new turn matching is strictly bounded.
     */
    default List<String> snapshotTurnIds(SessionBinding binding) {
        return readHistory(binding).turns().stream()
                .map(DesktopContentSanitizer.SanitizedTurn::turnId)
                .toList();
    }

    void sendFollowUp(SessionBinding binding,
                      CommandRecord command,
                      String senderUserId,
                      CommandExecutionTracker tracker,
                      DesktopEventSink sink);

    ReconcileOutcome reconcile(SessionBinding binding, CommandRecord command);

    default boolean cancelQueued(SessionBinding binding, CommandRecord command) {
        return false;
    }

    @Override
    default void close() {
    }
}

package io.relaygate.daemon.desktop;

import java.util.List;

/**
 * Result of a read-only reconciliation against a native desktop session.
 */
public record ReconcileOutcome(
        CommandState state,
        String nativeReceiptId,
        String nativeTurnId,
        String assistantText,
        List<String> toolCategories,
        String errorCode,
        String errorMessage
) {
    public static ReconcileOutcome of(CommandState state,
                                      String nativeReceiptId,
                                      String nativeTurnId,
                                      String assistantText,
                                      List<String> toolCategories) {
        return new ReconcileOutcome(state, nativeReceiptId, nativeTurnId, assistantText,
                toolCategories == null ? List.of() : List.copyOf(toolCategories), null, null);
    }

    public static ReconcileOutcome error(CommandState state,
                                         String nativeReceiptId,
                                         String errorCode,
                                         String errorMessage) {
        return new ReconcileOutcome(state, nativeReceiptId, null, null, List.of(), errorCode, errorMessage);
    }
}

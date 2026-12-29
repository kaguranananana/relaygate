package io.relaygate.daemon.desktop;

/**
 * Reliable command execution lifecycle state for desktop session follow-ups.
 */
public enum CommandState {
    RECEIVED,
    QUEUED,
    RUNNING,
    COMPLETED,
    FAILED,
    UNCERTAIN;

    public boolean isTerminal() {
        return this == COMPLETED || this == FAILED;
    }

    public boolean needsReconciliation() {
        return this == RECEIVED || this == QUEUED || this == RUNNING || this == UNCERTAIN;
    }
}

package io.relaygate.daemon.agent;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe, one-shot approval gate binding each pending agent tool/command permission request
 * strictly to its {@code (sessionChannel, runId, approvalId, expiry)}.
 *
 * <p>Guarantees that expired, mismatched, or duplicate responses are rejected and can never
 * trigger duplicate execution.</p>
 */
public class ApprovalRegistry {

    public enum Status {
        PENDING,
        RESOLVED,
        EXPIRED,
        NOT_FOUND,
        MISMATCH
    }

    public record PendingApproval(
            String approvalId,
            String engine,
            String sessionChannel,
            String runId,
            Object rpcRequestId,
            String summary,
            Map<String, Object> details,
            long createdAtMs,
            long expiresAtMs
    ) {
    }

    public record ResolutionResult(Status status, PendingApproval approval, String reason) {
        public boolean accepted() {
            return status == Status.RESOLVED;
        }
    }

    private final long defaultTtlMillis;
    private final ConcurrentHashMap<String, PendingApproval> pending = new ConcurrentHashMap<>();

    public ApprovalRegistry() {
        this(120_000L);
    }

    public ApprovalRegistry(long defaultTtlMillis) {
        this.defaultTtlMillis = Math.max(1_000L, defaultTtlMillis);
    }

    public PendingApproval register(String engine,
                                    String sessionChannel,
                                    String runId,
                                    Object rpcRequestId,
                                    String summary,
                                    Map<String, Object> details) {
        return register(engine, sessionChannel, runId, rpcRequestId, summary, details, System.currentTimeMillis());
    }

    public PendingApproval register(String engine,
                                    String sessionChannel,
                                    String runId,
                                    Object rpcRequestId,
                                    String summary,
                                    Map<String, Object> details,
                                    long nowMs) {
        pruneExpired(nowMs);
        String approvalId = "apr-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        PendingApproval entry = new PendingApproval(
                approvalId,
                engine,
                sessionChannel,
                runId,
                rpcRequestId,
                summary,
                details == null ? Map.of() : Map.copyOf(details),
                nowMs,
                nowMs + defaultTtlMillis
        );
        pending.put(approvalId, entry);
        return entry;
    }

    public ResolutionResult resolve(String approvalId, String sessionChannel, String runId) {
        return resolve(approvalId, sessionChannel, runId, System.currentTimeMillis());
    }

    public ResolutionResult resolve(String approvalId, String sessionChannel, String runId, long nowMs) {
        if (approvalId == null || approvalId.isBlank()) {
            return new ResolutionResult(Status.NOT_FOUND, null, "missing approvalId");
        }
        PendingApproval current = pending.get(approvalId);
        if (current == null) {
            return new ResolutionResult(Status.NOT_FOUND, null, "approval not found or already resolved");
        }
        if (sessionChannel == null || !current.sessionChannel().equals(sessionChannel)
                || runId == null || !current.runId().equals(runId)) {
            return new ResolutionResult(Status.MISMATCH, null, "approval does not match sessionChannel or runId");
        }
        if (nowMs > current.expiresAtMs()) {
            pending.remove(approvalId, current);
            return new ResolutionResult(Status.EXPIRED, current, "approval expired");
        }
        // Atomic one-shot consume: only the first caller wins; duplicates see NOT_FOUND.
        boolean removed = pending.remove(approvalId, current);
        if (!removed) {
            return new ResolutionResult(Status.NOT_FOUND, null, "approval already resolved");
        }
        return new ResolutionResult(Status.RESOLVED, current, "ok");
    }

    public int cancelBySession(String sessionChannel) {
        int removed = 0;
        for (Map.Entry<String, PendingApproval> entry : pending.entrySet()) {
            if (entry.getValue().sessionChannel().equals(sessionChannel)) {
                if (pending.remove(entry.getKey(), entry.getValue())) {
                    removed++;
                }
            }
        }
        return removed;
    }

    public Optional<PendingApproval> peek(String approvalId) {
        return Optional.ofNullable(pending.get(approvalId));
    }

    public int pendingCount() {
        return pending.size();
    }

    private void pruneExpired(long nowMs) {
        pending.entrySet().removeIf(e -> nowMs > e.getValue().expiresAtMs());
    }
}

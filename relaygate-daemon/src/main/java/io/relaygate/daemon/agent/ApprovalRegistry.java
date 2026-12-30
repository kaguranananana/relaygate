package io.relaygate.daemon.agent;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/** Thread-safe, one-shot approval gate binding each permission request to {@code (sessionChannel, runId, approvalId, expiry)}. */
public class ApprovalRegistry {

    public enum Status { PENDING, RESOLVED, EXPIRED, NOT_FOUND, MISMATCH }
    public record PendingApproval(String approvalId, String engine, String sessionChannel, String runId,
                                  Object rpcRequestId, String summary, Map<String, Object> details,
                                  long createdAtMs, long expiresAtMs) {}
    public record ResolutionResult(Status status, PendingApproval approval, String reason) {
        public boolean accepted() { return status == Status.RESOLVED; }
    }

    private final long defaultTtlMillis;
    private final ConcurrentHashMap<String, PendingApproval> pending = new ConcurrentHashMap<>();

    public ApprovalRegistry() { this(120_000L); }
    public ApprovalRegistry(long defaultTtlMillis) { this.defaultTtlMillis = Math.max(1_000L, defaultTtlMillis); }

    public PendingApproval register(String engine, String sessionChannel, String runId, Object rpcRequestId,
                                    String summary, Map<String, Object> details) {
        return register(engine, sessionChannel, runId, rpcRequestId, summary, details, System.currentTimeMillis());
    }

    public PendingApproval register(String engine, String sessionChannel, String runId, Object rpcRequestId,
                                    String summary, Map<String, Object> details, long nowMs) {
        pending.entrySet().removeIf(e -> nowMs > e.getValue().expiresAtMs());
        String id = "apr-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        PendingApproval entry = new PendingApproval(id, engine, sessionChannel, runId, rpcRequestId, summary,
                details == null ? Map.of() : Map.copyOf(details), nowMs, nowMs + defaultTtlMillis);
        pending.put(id, entry);
        return entry;
    }

    public ResolutionResult resolve(String approvalId, String sessionChannel, String runId) {
        return resolve(approvalId, sessionChannel, runId, System.currentTimeMillis());
    }

    public ResolutionResult resolve(String approvalId, String sessionChannel, String runId, long nowMs) {
        if (approvalId == null || approvalId.isBlank()) return new ResolutionResult(Status.NOT_FOUND, null, "missing approvalId");
        PendingApproval cur = pending.get(approvalId);
        if (cur == null) return new ResolutionResult(Status.NOT_FOUND, null, "approval not found or already resolved");
        if (sessionChannel == null || !cur.sessionChannel().equals(sessionChannel) || runId == null || !cur.runId().equals(runId))
            return new ResolutionResult(Status.MISMATCH, null, "approval does not match sessionChannel or runId");
        if (nowMs > cur.expiresAtMs()) {
            pending.remove(approvalId, cur);
            return new ResolutionResult(Status.EXPIRED, cur, "approval expired");
        }
        return pending.remove(approvalId, cur)
                ? new ResolutionResult(Status.RESOLVED, cur, "ok")
                : new ResolutionResult(Status.NOT_FOUND, null, "approval already resolved");
    }

    public int cancelBySession(String sessionChannel) {
        int removed = 0;
        for (var e : pending.entrySet()) {
            if (e.getValue().sessionChannel().equals(sessionChannel) && pending.remove(e.getKey(), e.getValue())) removed++;
        }
        return removed;
    }

    public Optional<PendingApproval> peek(String approvalId) { return Optional.ofNullable(pending.get(approvalId)); }
    public int pendingCount() { return pending.size(); }
}

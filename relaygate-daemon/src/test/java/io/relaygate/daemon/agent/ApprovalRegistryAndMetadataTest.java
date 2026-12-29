package io.relaygate.daemon.agent;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ApprovalRegistryAndMetadataTest {

    @Test
    void approvalIsStrictlyBoundAndSingleUse() {
        ApprovalRegistry registry = new ApprovalRegistry(5_000L);
        ApprovalRegistry.PendingApproval pending = registry.register(
                "codex", "session:s-1", "run-1", 42L, "command_approval", Map.of("itemId", "i-1"), 1_000L);

        // Wrong session rejected
        assertFalse(registry.resolve(pending.approvalId(), "session:s-2", "run-1", 1_500L).accepted());
        assertEquals(ApprovalRegistry.Status.MISMATCH,
                registry.resolve(pending.approvalId(), "session:s-2", "run-1", 1_500L).status());

        // Wrong run rejected
        assertEquals(ApprovalRegistry.Status.MISMATCH,
                registry.resolve(pending.approvalId(), "session:s-1", "run-2", 1_500L).status());

        // Valid resolution succeeds exactly once
        ApprovalRegistry.ResolutionResult first = registry.resolve(pending.approvalId(), "session:s-1", "run-1", 2_000L);
        assertTrue(first.accepted());
        assertEquals(42L, first.approval().rpcRequestId());

        // Duplicate replay rejected
        ApprovalRegistry.ResolutionResult second = registry.resolve(pending.approvalId(), "session:s-1", "run-1", 2_100L);
        assertFalse(second.accepted());
        assertEquals(ApprovalRegistry.Status.NOT_FOUND, second.status());
    }

    @Test
    void expiredApprovalIsRejectedAndRemoved() {
        ApprovalRegistry registry = new ApprovalRegistry(2_000L);
        ApprovalRegistry.PendingApproval pending = registry.register(
                "antigravity", "session:s-9", "run-9", 7L, "permission", Map.of(), 10_000L);

        ApprovalRegistry.ResolutionResult expired = registry.resolve(pending.approvalId(), "session:s-9", "run-9", 12_001L);
        assertFalse(expired.accepted());
        assertEquals(ApprovalRegistry.Status.EXPIRED, expired.status());
        assertEquals(0, registry.pendingCount());
    }
}

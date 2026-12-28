package io.relaygate.gateway.routing;

import io.relaygate.gateway.config.KafkaRoutingProperties;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TopicSlotClaimerTest {

    private KafkaRoutingProperties props(List<String> pool, int replicas) {
        KafkaRoutingProperties p = new KafkaRoutingProperties();
        p.setInstanceTopicPool(pool);
        p.setReplicasPerTopic(replicas);
        p.setSlotLeaseMillis(30_000);
        p.setSlotRenewIntervalMillis(10_000);
        return p;
    }

    @Test
    void claimsReplicaZeroAcrossAllTopicsFirstAndFailsFastWhenExhausted() {
        InMemoryRoutingRedisStore store = new InMemoryRoutingRedisStore();
        KafkaRoutingProperties config = props(List.of("rg.inst.0", "rg.inst.1"), 2);

        try (TopicSlotClaimer n1 = new TopicSlotClaimer(store, config, "gw-1", true);
             TopicSlotClaimer n2 = new TopicSlotClaimer(store, config, "gw-2", true);
             TopicSlotClaimer n3 = new TopicSlotClaimer(store, config, "gw-3", true);
             TopicSlotClaimer n4 = new TopicSlotClaimer(store, config, "gw-4", true);
             TopicSlotClaimer overflow = new TopicSlotClaimer(store, config, "gw-5", true)) {

            n1.claim();
            n2.claim();
            n3.claim();
            n4.claim();

            assertThat(n1.claimedTopic()).isEqualTo("rg.inst.0");
            assertThat(n1.claimedReplicaIndex()).isZero();
            assertThat(n2.claimedTopic()).isEqualTo("rg.inst.1");
            assertThat(n2.claimedReplicaIndex()).isZero();
            assertThat(n3.claimedTopic()).isEqualTo("rg.inst.0");
            assertThat(n3.claimedReplicaIndex()).isEqualTo(1);
            assertThat(n4.claimedTopic()).isEqualTo("rg.inst.1");
            assertThat(n4.claimedReplicaIndex()).isEqualTo(1);

            assertThatThrownBy(overflow::claim)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("exhausted");
        }
    }

    @Test
    void expiredLeaseSelfHealsAfterCrashAndOldOwnerCannotDeleteNewOwnerSlot() {
        InMemoryRoutingRedisStore store = new InMemoryRoutingRedisStore();
        KafkaRoutingProperties config = props(List.of("rg.inst.0"), 1);

        TopicSlotClaimer crashedNode = new TopicSlotClaimer(store, config, "gw-dead", true);
        crashedNode.claim();
        assertThat(crashedNode.claimedTopic()).isEqualTo("rg.inst.0");

        // Renew keeps lease alive before expiry
        store.advanceClockMillis(20_000);
        crashedNode.renewOnce();
        assertThat(crashedNode.isLeaseHealthy()).isTrue();

        // Simulate kill -9: no more renewals, TTL expires after 30s
        store.advanceClockMillis(31_000);

        try (TopicSlotClaimer replacement = new TopicSlotClaimer(store, config, "gw-new", true)) {
            replacement.claim();
            assertThat(replacement.claimedTopic()).isEqualTo("rg.inst.0");
            assertThat(store.getSlotOwner("rg:slot:rg.inst.0")).isEqualTo("gw-new");

            // Even if crashedNode later calls close(), owner-verified Lua MUST NOT delete gw-new's slot
            crashedNode.close();
            assertThat(store.getSlotOwner("rg:slot:rg.inst.0")).isEqualTo("gw-new");
        }
        // After replacement closes cleanly, slot is freed immediately
        assertThat(store.getSlotOwner("rg:slot:rg.inst.0")).isNull();
    }

    @Test
    void permanentLeaseLossFiresFencingListenerAndClearsClaimedTopic() {
        InMemoryRoutingRedisStore store = new InMemoryRoutingRedisStore();
        KafkaRoutingProperties config = props(List.of("rg.inst.0"), 1);

        TopicSlotClaimer partitionedNode = new TopicSlotClaimer(store, config, "gw-old", true);
        java.util.concurrent.atomic.AtomicBoolean fenced = new java.util.concurrent.atomic.AtomicBoolean(false);
        partitionedNode.addLeaseLostListener(() -> fenced.set(true));
        partitionedNode.claim();

        // Simulate GC pause > 30s and replacement claiming the slot
        store.advanceClockMillis(31_000);
        try (TopicSlotClaimer healthyNode = new TopicSlotClaimer(store, config, "gw-new", true)) {
            healthyNode.claim();

            // Partitioned node wakes up and tries to renew -> must fence itself immediately
            partitionedNode.renewOnce();
            assertThat(fenced.get()).isTrue();
            assertThat(partitionedNode.isLeaseHealthy()).isFalse();
            assertThat(partitionedNode.claimedTopic()).isNull();
        } finally {
            partitionedNode.close();
        }
    }
}

package io.relaygate.gateway.routing;

import io.relaygate.gateway.config.KafkaRoutingProperties;
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.protocol.ChannelName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies the dual-key Lua route table eliminates the concurrent subscribe/unsubscribe
 * mis-deletion race and rolls back only the failing connection's own member.
 */
class ChannelInstanceRoutingRaceTest {

    @Test
    void concurrentSubscribeUnsubscribeStormNeverDeletesActiveSurvivorRoute() throws Exception {
        InMemoryRoutingRedisStore store = new InMemoryRoutingRedisStore();
        KafkaRoutingProperties config = new KafkaRoutingProperties();
        config.setInstanceTopicPool(List.of("rg.inst.0"));
        ChannelName channel = ChannelName.parse("session:race-test");

        try (TopicSlotClaimer claimer = new TopicSlotClaimer(store, config, "gw-1", true)) {
            claimer.claim();
            ChannelInstanceRoutingService routing = new ChannelInstanceRoutingService(store, claimer, "rg:route:");

            // Anchor survivor connection stays subscribed throughout the entire storm
            routing.register("conn-survivor", channel);

            int threads = 16;
            int iterationsPerThread = 200;
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            AtomicInteger routeMissingObserved = new AtomicInteger(0);

            for (int t = 0; t < threads; t++) {
                final int workerId = t;
                pool.execute(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < iterationsPerThread; i++) {
                            String connId = "conn-churn-" + workerId + "-" + i;
                            routing.register(connId, channel);
                            routing.deregister(connId, channel);
                            if (!routing.resolveTopics(channel).contains("rg.inst.0")) {
                                routeMissingObserved.incrementAndGet();
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }

            start.countDown();
            assertThat(done.await(15, TimeUnit.SECONDS)).isTrue();
            pool.shutdownNow();

            // Survivor route must NEVER disappear during 3,200 concurrent sub/unsub cycles
            assertThat(routeMissingObserved.get()).isZero();
            assertThat(routing.resolveTopics(channel)).containsExactly("rg.inst.0");

            // Only after the last survivor unsubscribes should the main route be removed
            routing.deregister("conn-survivor", channel);
            assertThat(routing.resolveTopics(channel)).isEmpty();
        }
    }

    @Test
    void partialRegisterFailureRollsBackOnlyOwnMemberWithoutHurtingSibling() {
        InMemoryRoutingRedisStore delegate = new InMemoryRoutingRedisStore();
        RoutingRedisStore failingMainAddStore = new RoutingRedisStore() {
            private boolean failMainAdd = false;

            @Override
            public boolean claimSlotIfAbsent(String key, String owner, long leaseMillis) {
                return delegate.claimSlotIfAbsent(key, owner, leaseMillis);
            }

            @Override
            public boolean renewSlotIfOwner(String key, String owner, long leaseMillis) {
                return delegate.renewSlotIfOwner(key, owner, leaseMillis);
            }

            @Override
            public boolean releaseSlotIfOwner(String key, String owner) {
                return delegate.releaseSlotIfOwner(key, owner);
            }

            @Override
            public String getSlotOwner(String key) {
                return delegate.getSlotOwner(key);
            }

            @Override
            public boolean sadd(String key, String member) {
                if (failMainAdd && !key.contains(":topic-replicas:")) {
                    throw new RuntimeException("simulated redis failure on main route SADD");
                }
                if (member.equals("gw-1::conn-failing")) {
                    failMainAdd = true;
                }
                return delegate.sadd(key, member);
            }

            @Override
            public boolean srem(String key, String member) {
                return delegate.srem(key, member);
            }

            @Override
            public Set<String> smembers(String key) {
                return delegate.smembers(key);
            }

            @Override
            public long releaseRouteReference(String replicaKey, String routeKey, String topic, String member) {
                return delegate.releaseRouteReference(replicaKey, routeKey, topic, member);
            }
        };

        KafkaRoutingProperties config = new KafkaRoutingProperties();
        config.setInstanceTopicPool(List.of("rg.inst.0"));
        ChannelName channel = ChannelName.parse("session:rollback-test");

        try (TopicSlotClaimer claimer = new TopicSlotClaimer(failingMainAddStore, config, "gw-1", true)) {
            claimer.claim();
            ChannelInstanceRoutingService routing = new ChannelInstanceRoutingService(
                    failingMainAddStore, claimer, "rg:route:");

            routing.register("conn-healthy", channel);

            assertThatThrownBy(() -> routing.register("conn-failing", channel))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("simulated redis failure");

            // Failing connection's replica member was rolled back; sibling remains intact
            Set<String> replicaMembers = delegate.smembers(routing.replicaKey(channel, "rg.inst.0"));
            assertThat(replicaMembers).containsExactly("gw-1::conn-healthy");
            assertThat(routing.resolveTopics(channel)).containsExactly("rg.inst.0");
        }
    }

    @Test
    void takeoverSweepPrunesZombieMembersFromCrashedNodeWithoutHurtingLiveSubscribers() {
        InMemoryRoutingRedisStore store = new InMemoryRoutingRedisStore();
        KafkaRoutingProperties config = new KafkaRoutingProperties();
        config.setInstanceTopicPool(List.of("rg.inst.0"));
        ChannelName zombieCh = ChannelName.parse("session:zombie-only");
        ChannelName sharedCh = ChannelName.parse("session:shared");

        TopicSlotClaimer crashedNode = new TopicSlotClaimer(store, config, "gw-dead", true);
        crashedNode.claim();
        ChannelInstanceRoutingService deadRouting = new ChannelInstanceRoutingService(store, crashedNode, "rg:route:");
        deadRouting.register("conn-dead-1", zombieCh);
        deadRouting.register("conn-dead-2", sharedCh);

        // Simulate kill -9: crashedNode never calls close()/deregister(); TTL expires after 30s
        store.advanceClockMillis(31_000);

        try (TopicSlotClaimer replacement = new TopicSlotClaimer(store, config, "gw-new", true)) {
            replacement.claim();
            ChannelInstanceRoutingService liveRouting = new ChannelInstanceRoutingService(store, replacement, "rg:route:");
            // Live subscriber joins sharedCh before sweep
            liveRouting.register("conn-live-1", sharedCh);

            int pruned = liveRouting.sweepStaleRoutesForClaimedTopic();
            assertThat(pruned).isEqualTo(2);
            // zombie-only channel route is completely reclaimed
            assertThat(liveRouting.resolveTopics(zombieCh)).isEmpty();
            // shared channel still routes to rg.inst.0 because conn-live-1 is alive
            assertThat(liveRouting.resolveTopics(sharedCh)).containsExactly("rg.inst.0");
            assertThat(store.smembers(liveRouting.replicaKey(sharedCh, "rg.inst.0")))
                    .containsExactly("gw-new::conn-live-1");
        } finally {
            crashedNode.close();
        }
    }

    @Test
    void localSubscriptionRegistryNeverOrphansSubscriberUnderConcurrentSwapStorm() throws Exception {
        SubscriptionRegistry registry = new SubscriptionRegistry();
        String channel = "ephemeral:bench:local-race";
        int rounds = 5_000;
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            String holder = "conn-a";
            String other = "conn-b";
            registry.subscribe(holder, channel);

            for (int r = 0; r < rounds; r++) {
                final String cur = holder;
                final String nxt = other;
                CountDownLatch go = new CountDownLatch(1);
                CountDownLatch done = new CountDownLatch(2);
                pool.execute(() -> {
                    try {
                        go.await();
                        registry.unsubscribe(cur, channel);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
                pool.execute(() -> {
                    try {
                        go.await();
                        registry.subscribe(nxt, channel);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
                go.countDown();
                assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(registry.findSubscribers(channel))
                        .as("round %d lost incoming subscriber %s", r, nxt)
                        .containsExactly(nxt);
                holder = nxt;
                other = cur;
            }
        } finally {
            pool.shutdownNow();
        }
    }
}

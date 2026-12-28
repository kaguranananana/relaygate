package io.relaygate.gateway.auth;

import io.relaygate.protocol.ChannelName;

/**
 * Authorizes whether an authenticated principal may subscribe to or publish on a channel.
 * Implementations must keep hot-path data frames free of synchronous database IO.
 */
public interface ChannelAccessAuthorizer {

    enum LocalDecision {
        ALLOWED,
        DENIED,
        CACHE_MISS
    }

    void assertAllowed(String userId, String role, ChannelName channel);

    /**
     * Single atomic non-blocking L1 lookup to avoid TOCTOU between cache check and enforcement
     * on Netty EventLoop threads.
     */
    default LocalDecision checkLocalCache(String userId, String role, ChannelName channel) {
        return LocalDecision.ALLOWED;
    }

    static ChannelAccessAuthorizer allowAll() {
        return (userId, role, channel) -> {
        };
    }
}

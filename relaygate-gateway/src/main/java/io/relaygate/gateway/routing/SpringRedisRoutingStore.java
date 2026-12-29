package io.relaygate.gateway.routing;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Set;

/**
 * Redis-backed {@link RoutingRedisStore} using atomic SET NX PX and owner/cardinality-verified Lua scripts.
 */
public class SpringRedisRoutingStore implements RoutingRedisStore {

    static final String RENEW_SLOT_LUA = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
              redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
              return 1
            end
            return 0
            """;

    static final String RELEASE_SLOT_LUA = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then
              return redis.call('DEL', KEYS[1])
            end
            return 0
            """;

    static final String RELEASE_ROUTE_REFERENCE_LUA = """
            local removed = redis.call('SREM', KEYS[1], ARGV[1])
            if removed == 0 then return 0 end
            if redis.call('SCARD', KEYS[1]) == 0 then
              redis.call('SREM', KEYS[2], ARGV[2])
              return 2
            end
            return 1
            """;

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<Long> renewSlotScript;
    private final DefaultRedisScript<Long> releaseSlotScript;
    private final DefaultRedisScript<Long> releaseRouteScript;

    public SpringRedisRoutingStore(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
        this.renewSlotScript = new DefaultRedisScript<>(RENEW_SLOT_LUA, Long.class);
        this.releaseSlotScript = new DefaultRedisScript<>(RELEASE_SLOT_LUA, Long.class);
        this.releaseRouteScript = new DefaultRedisScript<>(RELEASE_ROUTE_REFERENCE_LUA, Long.class);
    }

    @Override
    public boolean claimSlotIfAbsent(String key, String owner, long leaseMillis) {
        Boolean ok = redisTemplate.opsForValue().setIfAbsent(key, owner, Duration.ofMillis(leaseMillis));
        return Boolean.TRUE.equals(ok);
    }

    @Override
    public boolean renewSlotIfOwner(String key, String owner, long leaseMillis) {
        Long result = redisTemplate.execute(renewSlotScript, List.of(key), owner, String.valueOf(leaseMillis));
        return result != null && result == 1L;
    }

    @Override
    public boolean releaseSlotIfOwner(String key, String owner) {
        Long result = redisTemplate.execute(releaseSlotScript, List.of(key), owner);
        return result != null && result > 0L;
    }

    @Override
    public String getSlotOwner(String key) {
        return redisTemplate.opsForValue().get(key);
    }

    @Override
    public boolean sadd(String key, String member) {
        Long added = redisTemplate.opsForSet().add(key, member);
        return added != null && added > 0L;
    }

    @Override
    public boolean srem(String key, String member) {
        Long removed = redisTemplate.opsForSet().remove(key, member);
        return removed != null && removed > 0L;
    }

    @Override
    public Set<String> smembers(String key) {
        Set<String> members = redisTemplate.opsForSet().members(key);
        return members == null ? Collections.emptySet() : members;
    }

    @Override
    public long releaseRouteReference(String replicaKey, String routeKey, String topic, String member) {
        Long result = redisTemplate.execute(releaseRouteScript, List.of(replicaKey, routeKey), member, topic);
        return result == null ? 0L : result;
    }
}

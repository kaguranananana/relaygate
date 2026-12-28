package io.relaygate.gateway.core;

import io.relaygate.protocol.ChannelName;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Globally monotonic per-channel sequence generator backed by Redis Lua:
 * {@code next = max(prev + 1, epochMillis * 1000)}.
 * Prevents sequence regressions across gateway failovers and multi-instance fan-outs.
 */
public class RedisPerChannelSeqGenerator extends PerChannelSeqGenerator {

    private static final String NEXT_SEQ_LUA = """
            local prev = tonumber(redis.call('GET', KEYS[1]) or '0')
            local candidate = tonumber(ARGV[1])
            local nextSeq = prev + 1
            if candidate > nextSeq then nextSeq = candidate end
            redis.call('SET', KEYS[1], string.format('%.0f', nextSeq), 'PX', tonumber(ARGV[2]))
            return nextSeq
            """;

    private final StringRedisTemplate redisTemplate;
    private final String keyPrefix;
    private final long ttlMillis;
    private final DefaultRedisScript<Long> nextSeqScript;

    public RedisPerChannelSeqGenerator(StringRedisTemplate redisTemplate, String keyPrefix, long ttlMinutes) {
        this.redisTemplate = redisTemplate;
        this.keyPrefix = (keyPrefix == null || keyPrefix.isBlank()) ? "rg:seq:" : keyPrefix;
        this.ttlMillis = TimeUnit.MINUTES.toMillis(Math.max(10L, ttlMinutes));
        this.nextSeqScript = new DefaultRedisScript<>(NEXT_SEQ_LUA, Long.class);
    }

    @Override
    public long next(String channel) {
        String key = ChannelName.parse(channel).hashTaggedKey(keyPrefix);
        long candidate = System.currentTimeMillis() * 1_000L;
        Long result = redisTemplate.execute(
                nextSeqScript, List.of(key), String.valueOf(candidate), String.valueOf(ttlMillis));
        if (result == null) {
            return super.next(channel);
        }
        return result;
    }
}

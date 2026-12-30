package io.relaygate.gateway.buffer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.gateway.config.RingBufferProperties;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.GatewayTransportException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

/** Redis ZSet + Hash Ring Buffer with single-slot {@code {channel}} Hash Tag Lua scripts. */
public class RedisRingBufferService implements RingBufferService, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RedisRingBufferService.class);

    static final String APPEND_IF_ABSENT_LUA = """
            local existingSeq = redis.call('ZSCORE', KEYS[1], ARGV[1])
            if existingSeq then return {0, existingSeq, redis.call('ZCARD', KEYS[1])} end
            redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1])
            redis.call('HSET', KEYS[2], ARGV[1], ARGV[3])
            redis.call('PEXPIRE', KEYS[1], ARGV[4])
            redis.call('PEXPIRE', KEYS[2], ARGV[4])
            return {1, ARGV[2], redis.call('ZCARD', KEYS[1])}
            """;

    static final String TRIM_LUA = """
            local size = redis.call('ZCARD', KEYS[1])
            local overflow = size - tonumber(ARGV[1])
            if overflow <= 0 then return 0 end
            local trimCount = math.min(overflow, tonumber(ARGV[2]))
            local ids = redis.call('ZRANGE', KEYS[1], 0, trimCount - 1)
            if #ids == 0 then return 0 end
            redis.call('ZREMRANGEBYRANK', KEYS[1], 0, trimCount - 1)
            for i, id in ipairs(ids) do redis.call('HDEL', KEYS[2], id) end
            return #ids
            """;

    static final String UNLOCK_LUA = """
            if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
            return 0
            """;

    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> appendScript = new DefaultRedisScript<>(APPEND_IF_ABSENT_LUA, List.class);
    private final DefaultRedisScript<Long> trimScript = new DefaultRedisScript<>(TRIM_LUA, Long.class);
    private final DefaultRedisScript<Long> unlockScript = new DefaultRedisScript<>(UNLOCK_LUA, Long.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final RingBufferProperties config;
    private final GatewayMetrics metrics;
    private final ExecutorService trimExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "relaygate-ringbuffer-trim");
        t.setDaemon(true);
        return t;
    });
    private final Set<String> trimInFlight = ConcurrentHashMap.newKeySet();

    public RedisRingBufferService(StringRedisTemplate redisTemplate, ObjectMapper objectMapper, RingBufferProperties config) {
        this(redisTemplate, objectMapper, config, null);
    }

    public RedisRingBufferService(StringRedisTemplate redisTemplate, ObjectMapper objectMapper,
                                  RingBufferProperties config, GatewayMetrics metrics) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.config = config;
        this.metrics = metrics;
    }

    @Override
    public long append(ChannelName channel, RingBufferRecord record) {
        long start = System.nanoTime();
        List<?> result = redisTemplate.execute(appendScript, List.of(zsetKey(channel), bodyKey(channel)),
                record.messageId(), String.valueOf(record.seq()), serialize(record),
                String.valueOf(TimeUnit.MINUTES.toMillis(config.getKeyTtlMinutes())));
        if (metrics != null) metrics.recordRedisAppendNanos(System.nanoTime() - start);
        if (result == null || result.size() < 3) {
            throw GatewayTransportException.internal("unexpected null result from Redis ring buffer append", null);
        }
        boolean inserted = Long.parseLong(String.valueOf(result.get(0))) == 1L;
        long actualSeq = (long) Double.parseDouble(Objects.toString(result.get(1), "0"));
        long size = Long.parseLong(String.valueOf(result.get(2)));
        if (inserted && size > config.getMaxRecordsPerChannel() + config.getTrimTriggerThreshold()) {
            scheduleAsyncTrim(channel);
        }
        return actualSeq;
    }

    @Override
    public List<RingBufferRecord> replay(ChannelName channel, long lastSeq) {
        String zsetKey = zsetKey(channel);
        Set<ZSetOperations.TypedTuple<String>> earliestSet = redisTemplate.opsForZSet().rangeWithScores(zsetKey, 0, 0);
        if (earliestSet == null || earliestSet.isEmpty()) return Collections.emptyList();
        Double earliestScore = earliestSet.iterator().next().getScore();
        long earliestSeq = earliestScore == null ? 0L : earliestScore.longValue();
        if (lastSeq > 0 && lastSeq < earliestSeq) {
            throw GatewayTransportException.cursorExpired(channel.value(), lastSeq, earliestSeq);
        }
        Set<ZSetOperations.TypedTuple<String>> entries =
                redisTemplate.opsForZSet().rangeByScoreWithScores(zsetKey, lastSeq + 1.0d, Double.POSITIVE_INFINITY);
        if (entries == null || entries.isEmpty()) return Collections.emptyList();
        List<Object> ids = entries.stream().map(ZSetOperations.TypedTuple::getValue).filter(Objects::nonNull).<Object>map(s -> s).toList();
        if (ids.isEmpty()) return Collections.emptyList();
        List<Object> rawBodies = redisTemplate.opsForHash().multiGet(bodyKey(channel), ids);
        List<RingBufferRecord> records = new ArrayList<>(rawBodies.size());
        for (Object raw : rawBodies) {
            if (raw != null) records.add(deserialize(String.valueOf(raw)));
        }
        return records;
    }

    @Override
    public long latestSeq(ChannelName channel) {
        Set<ZSetOperations.TypedTuple<String>> latest = redisTemplate.opsForZSet().reverseRangeWithScores(zsetKey(channel), 0, 0);
        if (latest == null || latest.isEmpty()) return 0L;
        Double score = latest.iterator().next().getScore();
        return score == null ? 0L : score.longValue();
    }

    @Override public String storageType() { return "redis-zset-hash-lua"; }

    private void scheduleAsyncTrim(ChannelName channel) {
        if (!trimInFlight.add(channel.value())) return;
        trimExecutor.execute(() -> {
            try { trimWithLock(channel); }
            catch (Exception e) { log.warn("async ring buffer trim failed channel={}", channel.value(), e); }
            finally { trimInFlight.remove(channel.value()); }
        });
    }

    private void trimWithLock(ChannelName channel) {
        String lockKey = zsetKey(channel) + ":trim-lock";
        String owner = UUID.randomUUID().toString();
        if (!Boolean.TRUE.equals(redisTemplate.opsForValue().setIfAbsent(lockKey, owner, Duration.ofMillis(config.getTrimLockTtlMillis())))) return;
        try {
            long totalRemoved = 0L;
            while (true) {
                Long removed = redisTemplate.execute(trimScript, List.of(zsetKey(channel), bodyKey(channel)),
                        String.valueOf(config.getMaxRecordsPerChannel()), String.valueOf(config.getTrimBatchSize()));
                long batch = removed == null ? 0L : removed;
                totalRemoved += batch;
                if (batch < config.getTrimBatchSize()) break;
            }
            if (totalRemoved > 0) log.debug("trimmed ring buffer channel={} removed={}", channel.value(), totalRemoved);
        } finally {
            redisTemplate.execute(unlockScript, List.of(lockKey), owner);
        }
    }

    private String zsetKey(ChannelName channel) { return channel.hashTaggedKey(config.getKeyPrefix()); }
    private String bodyKey(ChannelName channel) { return zsetKey(channel) + ":body"; }

    private String serialize(RingBufferRecord record) {
        try { return objectMapper.writeValueAsString(record); }
        catch (JsonProcessingException e) { throw GatewayTransportException.internal("failed to serialize ring buffer record", e); }
    }

    private RingBufferRecord deserialize(String json) {
        try { return objectMapper.readValue(json, RingBufferRecord.class); }
        catch (Exception e) { throw GatewayTransportException.internal("failed to deserialize ring buffer record", e); }
    }

    @Override public void close() { trimExecutor.shutdownNow(); }
}

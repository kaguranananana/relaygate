package io.relaygate.gateway.auth;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.relaygate.gateway.config.ControlPlaneProperties;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.GatewayTransportException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/** L1 Caffeine -> L2 Redis -> Control HTTP ACL checker; transient 5xx/timeouts fail closed without negative caching. */
public class RedisBackedChannelAccessAuthorizer implements ChannelAccessAuthorizer {

    private static final Logger log = LoggerFactory.getLogger(RedisBackedChannelAccessAuthorizer.class);
    private static final String ALLOW = "1", DENY = "0";
    enum RemoteDecision { ALLOW, DENY, TRANSIENT_ERROR }

    private final StringRedisTemplate redisTemplate;
    private final ControlPlaneProperties properties;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;
    private final Cache<String, Boolean> localCache;

    public RedisBackedChannelAccessAuthorizer(StringRedisTemplate redisTemplate, ControlPlaneProperties properties, ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(properties.getHttpTimeoutMillis())).build();
        this.localCache = Caffeine.newBuilder().maximumSize(10_000)
                .expireAfterWrite(Duration.ofSeconds(Math.max(1L, properties.getAclCacheTtlSeconds()))).build();
    }

    @Override
    public LocalDecision checkLocalCache(String userId, String role, ChannelName channel) {
        if (!properties.isAclEnforced() || "admin".equalsIgnoreCase(role)) return LocalDecision.ALLOWED;
        if (userId == null || userId.isBlank() || "anonymous".equals(userId)) return LocalDecision.DENIED;
        Boolean local = localCache.getIfPresent(cacheKey(userId, channel));
        return local == null ? LocalDecision.CACHE_MISS : (local ? LocalDecision.ALLOWED : LocalDecision.DENIED);
    }

    @Override
    public void assertAllowed(String userId, String role, ChannelName channel) {
        LocalDecision fast = checkLocalCache(userId, role, channel);
        if (fast == LocalDecision.ALLOWED) return;
        if (fast == LocalDecision.DENIED) throw GatewayTransportException.unauthorized("access denied for channel " + channel.value());
        String key = cacheKey(userId, channel);
        String cached = readRedis(key);
        if (ALLOW.equals(cached)) { localCache.put(key, true); return; }
        if (DENY.equals(cached)) { localCache.put(key, false); throw GatewayTransportException.unauthorized("access denied for channel " + channel.value()); }
        RemoteDecision remote = fetchFromControlPlane(userId, channel);
        if (remote == RemoteDecision.TRANSIENT_ERROR) {
            throw GatewayTransportException.internal("control plane ACL lookup temporarily unavailable for " + channel.value(), null);
        }
        boolean allowed = (remote == RemoteDecision.ALLOW);
        writeRedis(key, allowed ? ALLOW : DENY);
        localCache.put(key, allowed);
        if (!allowed) throw GatewayTransportException.unauthorized("access denied for channel " + channel.value());
    }

    private String cacheKey(String userId, ChannelName ch) { return properties.getAclCachePrefix() + userId + ":" + ch.value(); }
    private String readRedis(String key) {
        if (redisTemplate == null) return null;
        try { return redisTemplate.opsForValue().get(key); } catch (Exception e) { log.warn("acl cache read failed key={}", key, e); return null; }
    }
    private void writeRedis(String key, String val) {
        if (redisTemplate == null) return;
        try { redisTemplate.opsForValue().set(key, val, Duration.ofSeconds(properties.getAclCacheTtlSeconds())); }
        catch (Exception e) { log.warn("acl cache write failed key={}", key, e); }
    }

    RemoteDecision fetchFromControlPlane(String userId, ChannelName channel) {
        String base = properties.getBaseUrl();
        if (base == null || base.isBlank()) return RemoteDecision.TRANSIENT_ERROR;
        String url = (base.endsWith("/") ? base.substring(0, base.length() - 1) : base)
                + "/internal/v1/acl/check?userId=" + URLEncoder.encode(userId, StandardCharsets.UTF_8)
                + "&channel=" + URLEncoder.encode(channel.value(), StandardCharsets.UTF_8);
        try {
            HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofMillis(properties.getHttpTimeoutMillis())).GET();
            if (properties.getInternalSecret() != null && !properties.getInternalSecret().isBlank()) {
                req.header("X-Internal-Secret", properties.getInternalSecret());
            }
            HttpResponse<String> resp = httpClient.send(req.build(), HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                log.warn("control plane acl check returned status={} userId={} channel={}", resp.statusCode(), userId, channel.value());
                return RemoteDecision.TRANSIENT_ERROR;
            }
            return objectMapper.readTree(resp.body()).path("allowed").asBoolean(false) ? RemoteDecision.ALLOW : RemoteDecision.DENY;
        } catch (Exception e) {
            log.warn("control plane acl check failed userId={} channel={}", userId, channel.value(), e);
            return RemoteDecision.TRANSIENT_ERROR;
        }
    }
}

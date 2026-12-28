package io.relaygate.gateway.auth;

import com.fasterxml.jackson.databind.JsonNode;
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
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Gateway-side channel ACL checker with two-tier non-DB lookup:
 * L1 in-process Caffeine cache -> L2 Redis side-cache -> cold Control Plane HTTP fallback.
 *
 * <p>Fail-closed without negative-cache poisoning: transient Control Plane 5xx/timeouts reject
 * the current request WITHOUT writing {@code DENY} into Redis or Caffeine.</p>
 */
public class RedisBackedChannelAccessAuthorizer implements ChannelAccessAuthorizer {

    private static final Logger log = LoggerFactory.getLogger(RedisBackedChannelAccessAuthorizer.class);
    private static final String ALLOW = "1";
    private static final String DENY = "0";

    enum RemoteDecision {
        ALLOW,
        DENY,
        TRANSIENT_ERROR
    }

    private final StringRedisTemplate redisTemplate;
    private final ControlPlaneProperties properties;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;
    private final Cache<String, Boolean> localCache;

    public RedisBackedChannelAccessAuthorizer(StringRedisTemplate redisTemplate,
                                              ControlPlaneProperties properties,
                                              ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(properties.getHttpTimeoutMillis()))
                .build();
        this.localCache = Caffeine.newBuilder()
                .maximumSize(10_000)
                .expireAfterWrite(Duration.ofSeconds(Math.max(1L, properties.getAclCacheTtlSeconds())))
                .build();
    }

    @Override
    public LocalDecision checkLocalCache(String userId, String role, ChannelName channel) {
        if (!properties.isAclEnforced() || "admin".equalsIgnoreCase(role)) {
            return LocalDecision.ALLOWED;
        }
        if (userId == null || userId.isBlank() || "anonymous".equals(userId)) {
            return LocalDecision.DENIED;
        }
        Boolean local = localCache.getIfPresent(cacheKey(userId, channel));
        if (local == null) {
            return LocalDecision.CACHE_MISS;
        }
        return local ? LocalDecision.ALLOWED : LocalDecision.DENIED;
    }

    @Override
    public void assertAllowed(String userId, String role, ChannelName channel) {
        LocalDecision fast = checkLocalCache(userId, role, channel);
        if (fast == LocalDecision.ALLOWED) {
            return;
        }
        if (fast == LocalDecision.DENIED) {
            throw GatewayTransportException.unauthorized("access denied for channel " + channel.value());
        }

        String key = cacheKey(userId, channel);
        String cached = readRedisCache(key);
        if (ALLOW.equals(cached)) {
            localCache.put(key, true);
            return;
        }
        if (DENY.equals(cached)) {
            localCache.put(key, false);
            throw GatewayTransportException.unauthorized("access denied for channel " + channel.value());
        }

        RemoteDecision remote = fetchFromControlPlane(userId, channel);
        if (remote == RemoteDecision.TRANSIENT_ERROR) {
            // Fail closed for this request, NEVER poison shared Redis or local cache.
            throw GatewayTransportException.internal(
                    "control plane ACL lookup temporarily unavailable for " + channel.value(), null);
        }
        boolean allowed = (remote == RemoteDecision.ALLOW);
        writeRedisCache(key, allowed ? ALLOW : DENY);
        localCache.put(key, allowed);
        if (!allowed) {
            throw GatewayTransportException.unauthorized("access denied for channel " + channel.value());
        }
    }

    private String cacheKey(String userId, ChannelName channel) {
        return properties.getAclCachePrefix() + userId + ":" + channel.value();
    }

    private String readRedisCache(String key) {
        if (redisTemplate == null) {
            return null;
        }
        try {
            return redisTemplate.opsForValue().get(key);
        } catch (Exception e) {
            log.warn("acl cache read failed key={}", key, e);
            return null;
        }
    }

    private void writeRedisCache(String key, String value) {
        if (redisTemplate == null) {
            return;
        }
        try {
            redisTemplate.opsForValue().set(key, value, Duration.ofSeconds(properties.getAclCacheTtlSeconds()));
        } catch (Exception e) {
            log.warn("acl cache write failed key={}", key, e);
        }
    }

    RemoteDecision fetchFromControlPlane(String userId, ChannelName channel) {
        String baseUrl = properties.getBaseUrl();
        if (baseUrl == null || baseUrl.isBlank()) {
            log.warn("control plane baseUrl not configured for ACL lookup");
            return RemoteDecision.TRANSIENT_ERROR;
        }
        String normalizedBase = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        String url = normalizedBase + "/internal/v1/acl/check?userId="
                + URLEncoder.encode(userId, StandardCharsets.UTF_8)
                + "&channel=" + URLEncoder.encode(channel.value(), StandardCharsets.UTF_8);
        try {
            HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofMillis(properties.getHttpTimeoutMillis()))
                    .GET();
            if (properties.getInternalSecret() != null && !properties.getInternalSecret().isBlank()) {
                reqBuilder.header("X-Internal-Secret", properties.getInternalSecret());
            }
            HttpResponse<String> response = httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                log.warn("control plane acl check returned status={} userId={} channel={}",
                        response.statusCode(), userId, channel.value());
                return RemoteDecision.TRANSIENT_ERROR;
            }
            JsonNode root = objectMapper.readTree(response.body());
            return root.path("allowed").asBoolean(false) ? RemoteDecision.ALLOW : RemoteDecision.DENY;
        } catch (Exception e) {
            log.warn("control plane acl check failed userId={} channel={}", userId, channel.value(), e);
            return RemoteDecision.TRANSIENT_ERROR;
        }
    }
}

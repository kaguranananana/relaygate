package io.relaygate.control.auth;

import io.relaygate.control.config.ControlProperties;
import io.relaygate.control.repo.ControlRepository;
import io.relaygate.protocol.ChannelName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Optional;

/**
 * Authoritative channel ownership evaluator backed by MySQL with Redis side-cache warming.
 */
@Service
public class ChannelAclService {

    private static final Logger log = LoggerFactory.getLogger(ChannelAclService.class);

    private final ControlRepository repository;
    private final ControlProperties properties;
    private final StringRedisTemplate redisTemplate;

    public ChannelAclService(ControlRepository repository,
                             ControlProperties properties,
                             ObjectProvider<StringRedisTemplate> redisTemplateProvider) {
        this.repository = repository;
        this.properties = properties;
        this.redisTemplate = redisTemplateProvider.getIfAvailable();
    }

    public boolean isAllowed(String userId, ChannelName channel) {
        if (userId == null || userId.isBlank()) {
            return false;
        }
        boolean allowed = switch (channel.namespace()) {
            case DAEMON, NODE -> repository.findDeviceOwner(channel.resourceId())
                    .map(userId::equals).orElse(false);
            case SESSION -> repository.findSessionOwner(channel.resourceId())
                    .map(userId::equals).orElse(false);
            case USER -> userId.equals(channel.resourceId());
            case EPHEMERAL -> userId.equals(channel.resourceId())
                    || channel.resourceId().startsWith(userId + ":");
        };
        cacheDecision(userId, channel, allowed);
        return allowed;
    }

    public void warmAllowCache(String userId, ChannelName channel) {
        cacheDecision(userId, channel, true);
    }

    private void cacheDecision(String userId, ChannelName channel, boolean allowed) {
        if (redisTemplate == null) {
            return;
        }
        String key = properties.getAclCachePrefix() + userId + ":" + channel.value();
        try {
            redisTemplate.opsForValue().set(
                    key,
                    allowed ? "1" : "0",
                    Duration.ofSeconds(Math.max(1L, properties.getAclCacheTtlSeconds())));
        } catch (Exception e) {
            log.warn("acl cache write skipped key={}", key, e);
        }
    }
}

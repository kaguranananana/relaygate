package io.relaygate.control.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.List;

@ConfigurationProperties(prefix = "relaygate.control")
public class ControlProperties {

    private String jwtSecret = "relaygate-dev-secret-key-change-me-in-production-32bytes";
    private String internalSecret = "relaygate-dev-internal-secret";
    private String adminSecret = "relaygate-dev-admin-secret";
    private String accessPasscode = "";
    private long tokenTtlSeconds = 86_400;
    private String aclCachePrefix = "rg:acl:";
    private long aclCacheTtlSeconds = 60;
    private int maxReplayLimit = 200;
    private final KafkaArchive kafkaArchive = new KafkaArchive();

    public String getJwtSecret() {
        return jwtSecret;
    }

    public void setJwtSecret(String jwtSecret) {
        this.jwtSecret = jwtSecret;
    }

    public String getInternalSecret() {
        return internalSecret;
    }

    public void setInternalSecret(String internalSecret) {
        this.internalSecret = internalSecret;
    }

    public String getAdminSecret() {
        return adminSecret;
    }

    public void setAdminSecret(String adminSecret) {
        this.adminSecret = adminSecret;
    }

    public String getAccessPasscode() {
        return accessPasscode;
    }

    public void setAccessPasscode(String accessPasscode) {
        this.accessPasscode = accessPasscode;
    }

    public long getTokenTtlSeconds() {
        return tokenTtlSeconds;
    }

    public void setTokenTtlSeconds(long tokenTtlSeconds) {
        this.tokenTtlSeconds = tokenTtlSeconds;
    }

    public String getAclCachePrefix() {
        return aclCachePrefix;
    }

    public void setAclCachePrefix(String aclCachePrefix) {
        this.aclCachePrefix = aclCachePrefix;
    }

    public long getAclCacheTtlSeconds() {
        return aclCacheTtlSeconds;
    }

    public void setAclCacheTtlSeconds(long aclCacheTtlSeconds) {
        this.aclCacheTtlSeconds = aclCacheTtlSeconds;
    }

    public int getMaxReplayLimit() {
        return maxReplayLimit;
    }

    public void setMaxReplayLimit(int maxReplayLimit) {
        this.maxReplayLimit = maxReplayLimit;
    }

    public KafkaArchive getKafkaArchive() {
        return kafkaArchive;
    }

    public static class KafkaArchive {
        private boolean enabled = false;
        private String bootstrapServers = "localhost:9092";
        private List<String> topics = new ArrayList<>(List.of("rg.inst.0", "rg.inst.1", "rg.inst.2"));
        private String groupId = "rg-control-archiver";
        private int maxPollRecords = 200;
        private int concurrency = 1;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getBootstrapServers() {
            return bootstrapServers;
        }

        public void setBootstrapServers(String bootstrapServers) {
            this.bootstrapServers = bootstrapServers;
        }

        public List<String> getTopics() {
            return topics;
        }

        public void setTopics(List<String> topics) {
            this.topics = (topics == null || topics.isEmpty())
                    ? new ArrayList<>(List.of("rg.inst.0", "rg.inst.1", "rg.inst.2"))
                    : new ArrayList<>(topics);
        }

        public String getGroupId() {
            return groupId;
        }

        public void setGroupId(String groupId) {
            this.groupId = groupId;
        }

        public int getMaxPollRecords() {
            return maxPollRecords;
        }

        public void setMaxPollRecords(int maxPollRecords) {
            this.maxPollRecords = Math.max(1, maxPollRecords);
        }

        public int getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(int concurrency) {
            this.concurrency = Math.max(1, concurrency);
        }
    }
}

package io.relaygate.control.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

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
}

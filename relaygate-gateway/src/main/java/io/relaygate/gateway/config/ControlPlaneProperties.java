package io.relaygate.gateway.config;

/**
 * Cold-path Control Plane integration and Redis ACL side-cache settings.
 */
public class ControlPlaneProperties {

    private String baseUrl = "";
    private boolean aclEnforced = false;
    private String internalSecret = "relaygate-dev-internal-secret";
    private String aclCachePrefix = "rg:acl:";
    private long aclCacheTtlSeconds = 60;
    private long httpTimeoutMillis = 1_500;

    public String getBaseUrl() {
        return baseUrl;
    }

    public void setBaseUrl(String baseUrl) {
        this.baseUrl = baseUrl;
    }

    public boolean isAclEnforced() {
        return aclEnforced;
    }

    public void setAclEnforced(boolean aclEnforced) {
        this.aclEnforced = aclEnforced;
    }

    public String getInternalSecret() {
        return internalSecret;
    }

    public void setInternalSecret(String internalSecret) {
        this.internalSecret = internalSecret;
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

    public long getHttpTimeoutMillis() {
        return httpTimeoutMillis;
    }

    public void setHttpTimeoutMillis(long httpTimeoutMillis) {
        this.httpTimeoutMillis = httpTimeoutMillis;
    }
}

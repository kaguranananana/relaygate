package io.relaygate.gateway.config;

/** Cold-path Control Plane integration and Redis ACL side-cache settings. */
public class ControlPlaneProperties {

    private String baseUrl = "";
    private boolean aclEnforced = false;
    private String internalSecret = "relaygate-dev-internal-secret";
    private String aclCachePrefix = "rg:acl:";
    private long aclCacheTtlSeconds = 60;
    private long httpTimeoutMillis = 1_500;

    public String getBaseUrl() { return baseUrl; }
    public void setBaseUrl(String v) { this.baseUrl = v; }
    public boolean isAclEnforced() { return aclEnforced; }
    public void setAclEnforced(boolean v) { this.aclEnforced = v; }
    public String getInternalSecret() { return internalSecret; }
    public void setInternalSecret(String v) { this.internalSecret = v; }
    public String getAclCachePrefix() { return aclCachePrefix; }
    public void setAclCachePrefix(String v) { this.aclCachePrefix = v; }
    public long getAclCacheTtlSeconds() { return aclCacheTtlSeconds; }
    public void setAclCacheTtlSeconds(long v) { this.aclCacheTtlSeconds = v; }
    public long getHttpTimeoutMillis() { return httpTimeoutMillis; }
    public void setHttpTimeoutMillis(long v) { this.httpTimeoutMillis = v; }
}

package io.relaygate.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

import java.util.Objects;

/**
 * Strongly-typed, immutable channel identifier enforcing structural invariants at construction time.
 *
 * <p>Key invariants:
 * <ul>
 *   <li>Format must be {@code <namespace>:<resourceId>} with a whitelisted {@link ChannelNamespace}.</li>
 *   <li>Must never contain '{' or '}' because Redis routing keys wrap the channel in a hash tag
 *       {@code {channel}} to guarantee single-slot execution of dual-key Lua scripts.</li>
 *   <li>Must not contain whitespace and length is bounded to 128 chars to prevent key abuse.</li>
 * </ul>
 */
public final class ChannelName {

    public static final int MAX_LENGTH = 128;

    private final ChannelNamespace namespace;
    private final String resourceId;
    private final String raw;

    private ChannelName(ChannelNamespace namespace, String resourceId, String raw) {
        this.namespace = namespace;
        this.resourceId = resourceId;
        this.raw = raw;
    }

    @JsonCreator
    public static ChannelName parse(String raw) {
        if (raw == null || raw.isBlank()) {
            throw GatewayTransportException.invalidChannel("channel must not be blank");
        }
        if (raw.length() > MAX_LENGTH) {
            throw GatewayTransportException.invalidChannel("channel length exceeds " + MAX_LENGTH + ": " + raw.length());
        }
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c == '{' || c == '}') {
                throw GatewayTransportException.invalidChannel(
                        "channel must not contain '{' or '}' (Redis hash tag invariant): " + raw);
            }
            if (Character.isWhitespace(c)) {
                throw GatewayTransportException.invalidChannel("channel must not contain whitespace: " + raw);
            }
        }
        int sep = raw.indexOf(':');
        if (sep <= 0 || sep == raw.length() - 1) {
            throw GatewayTransportException.invalidChannel("channel must match '<namespace>:<resourceId>': " + raw);
        }
        String prefix = raw.substring(0, sep);
        String resourceId = raw.substring(sep + 1);
        ChannelNamespace namespace = ChannelNamespace.fromPrefix(prefix)
                .orElseThrow(() -> GatewayTransportException.invalidChannel("unsupported channel namespace: " + prefix));
        return new ChannelName(namespace, resourceId, raw);
    }

    public static ChannelName of(ChannelNamespace namespace, String resourceId) {
        Objects.requireNonNull(namespace, "namespace must not be null");
        if (resourceId == null || resourceId.isBlank()) {
            throw GatewayTransportException.invalidChannel("resourceId must not be blank");
        }
        return parse(namespace.prefix() + ":" + resourceId);
    }

    public ChannelNamespace namespace() {
        return namespace;
    }

    public String resourceId() {
        return resourceId;
    }

    @JsonValue
    public String value() {
        return raw;
    }

    public boolean persistByDefault() {
        return namespace.persistByDefault();
    }

    /**
     * Wraps the channel inside a Redis hash tag so related keys (e.g. main route & replica refs,
     * ring buffer zset & body hash) always land on the same Redis Cluster / proxy slot.
     */
    public String hashTaggedKey(String prefix) {
        return prefix + "{" + raw + "}";
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ChannelName that)) {
            return false;
        }
        return raw.equals(that.raw);
    }

    @Override
    public int hashCode() {
        return raw.hashCode();
    }

    @Override
    public String toString() {
        return raw;
    }
}

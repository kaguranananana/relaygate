package io.relaygate.protocol;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Supported channel namespaces in RelayGate.
 *
 * <p>Gateway acts as a pure pipe and never inspects business payloads;
 * routing and default persistence semantics are determined solely by channel namespace.</p>
 */
public enum ChannelNamespace {
    /** Real-time agent session output stream and interaction events. */
    SESSION("session", true),
    /** Execution node / device level events (e.g. session created/updated on mac-01). */
    NODE("node", true),
    /** Directed control commands and wakeups targeting a specific agent daemon. */
    DAEMON("daemon", true),
    /** User-wide notifications across multiple devices. */
    USER("user", true),
    /** One-shot request/reply channels without Ring Buffer replay value. */
    EPHEMERAL("ephemeral", false);

    private static final Map<String, ChannelNamespace> BY_PREFIX = Arrays.stream(values())
            .collect(Collectors.toUnmodifiableMap(ChannelNamespace::prefix, Function.identity()));

    private final String prefix;
    private final boolean persistByDefault;

    ChannelNamespace(String prefix, boolean persistByDefault) {
        this.prefix = prefix;
        this.persistByDefault = persistByDefault;
    }

    public String prefix() {
        return prefix;
    }

    public boolean persistByDefault() {
        return persistByDefault;
    }

    public static Optional<ChannelNamespace> fromPrefix(String prefix) {
        return Optional.ofNullable(BY_PREFIX.get(prefix));
    }
}

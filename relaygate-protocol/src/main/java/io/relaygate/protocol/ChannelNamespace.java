package io.relaygate.protocol;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Supported channel namespaces defining default persistence semantics. */
public enum ChannelNamespace {
    SESSION("session", true),
    NODE("node", true),
    DAEMON("daemon", true),
    USER("user", true),
    EPHEMERAL("ephemeral", false);

    private static final Map<String, ChannelNamespace> BY_PREFIX = Arrays.stream(values())
            .collect(Collectors.toUnmodifiableMap(ChannelNamespace::prefix, Function.identity()));

    private final String prefix;
    private final boolean persistByDefault;

    ChannelNamespace(String prefix, boolean persistByDefault) {
        this.prefix = prefix;
        this.persistByDefault = persistByDefault;
    }

    public String prefix() { return prefix; }
    public boolean persistByDefault() { return persistByDefault; }
    public static Optional<ChannelNamespace> fromPrefix(String prefix) { return Optional.ofNullable(BY_PREFIX.get(prefix)); }
}

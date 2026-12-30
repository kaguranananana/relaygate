package io.relaygate.gateway.kafka;

/** Supported Gateway message bus topologies: single-node {@link #LOCAL} or two-hop {@link #KAFKA}. */
public enum BusMode {
    LOCAL,
    KAFKA;

    public static BusMode parse(String raw) {
        if (raw == null || raw.isBlank()) return LOCAL;
        return switch (raw.trim().toLowerCase()) {
            case "local" -> LOCAL;
            case "kafka" -> KAFKA;
            default -> throw new IllegalArgumentException(
                    "unsupported relaygate.bus-mode: " + raw + " (expected local or kafka)");
        };
    }

    public boolean usesKafka() { return this == KAFKA; }
    public boolean isTwoHop() { return this == KAFKA; }
}

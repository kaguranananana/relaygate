package io.relaygate.gateway.kafka;

/**
 * Supported Gateway message bus topologies:
 * <ul>
 *   <li>{@link #LOCAL}: single-node direct channel-affinity dispatch (zero Kafka dependency).</li>
 *   <li>{@link #KAFKA_BROADCAST}: per-instance consumer group broadcasting all bus frames (M3 baseline).</li>
 *   <li>{@link #KAFKA}: production two-hop precise routing via shared bus group + claimed instance topic.</li>
 * </ul>
 */
public enum BusMode {
    LOCAL,
    KAFKA_BROADCAST,
    KAFKA;

    public static BusMode parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return LOCAL;
        }
        return switch (raw.trim().toLowerCase()) {
            case "local" -> LOCAL;
            case "kafka-broadcast" -> KAFKA_BROADCAST;
            case "kafka" -> KAFKA;
            default -> throw new IllegalArgumentException(
                    "unsupported relaygate.bus-mode: " + raw + " (expected local, kafka-broadcast, or kafka)");
        };
    }

    public boolean usesKafka() {
        return this == KAFKA || this == KAFKA_BROADCAST;
    }

    public boolean isTwoHop() {
        return this == KAFKA;
    }
}

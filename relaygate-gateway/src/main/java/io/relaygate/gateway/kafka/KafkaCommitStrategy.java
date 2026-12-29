package io.relaygate.gateway.kafka;

/**
 * Offset commit strategy for Kafka consumers in {@code relaygate-gateway}.
 * <ul>
 *   <li>{@link #WATERMARK}: default batch listener with per-partition sliding contiguous offset
 *       watermark commits and high/low-watermark pause/resume backpressure.</li>
 *   <li>{@link #SPRING_ASYNC}: legacy record-level {@code AcknowledgingMessageListener} with
 *       Spring Kafka {@code asyncAcks=true} (rollback / benchmark baseline mode).</li>
 * </ul>
 */
public enum KafkaCommitStrategy {
    WATERMARK,
    SPRING_ASYNC;

    public static KafkaCommitStrategy parse(String raw) {
        if (raw == null || raw.isBlank()) {
            return WATERMARK;
        }
        return switch (raw.trim().toLowerCase()) {
            case "watermark" -> WATERMARK;
            case "spring-async", "spring_async" -> SPRING_ASYNC;
            default -> throw new IllegalArgumentException(
                    "unsupported relaygate.kafka.commit-strategy: " + raw
                            + " (expected watermark or spring-async)");
        };
    }

    public boolean isWatermark() {
        return this == WATERMARK;
    }
}

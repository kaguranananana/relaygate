package io.relaygate.control.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.control.config.ControlProperties;
import io.relaygate.control.repo.ControlRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.*;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Map;

/** Optional Kafka cold-archive consumer group (disabled by default when deploying without Kafka). */
@Configuration
@ConditionalOnProperty(prefix = "relaygate.control.kafka-archive", name = "enabled", havingValue = "true")
public class KafkaArchiveConfig {

    @Bean
    public KafkaEventArchiveConsumer kafkaEventArchiveConsumer(ControlRepository repository, ObjectMapper objectMapper) {
        return new KafkaEventArchiveConsumer(repository, objectMapper);
    }

    @Bean
    public ConcurrentMessageListenerContainer<String, String> controlKafkaArchiveContainer(
            ControlProperties properties, KafkaEventArchiveConsumer listener) {
        ControlProperties.KafkaArchive cfg = properties.getKafkaArchive();
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, cfg.getGroupId(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, cfg.getMaxPollRecords());
        ContainerProperties cp = new ContainerProperties(cfg.getTopics().toArray(new String[0]));
        cp.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        cp.setSyncCommits(true);
        cp.setMessageListener(listener);
        ConcurrentMessageListenerContainer<String, String> container =
                new ConcurrentMessageListenerContainer<>(new DefaultKafkaConsumerFactory<>(props), cp);
        container.setConcurrency(cfg.getConcurrency());
        container.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(1_000L, FixedBackOff.UNLIMITED_ATTEMPTS)));
        container.setAutoStartup(true);
        return container;
    }
}

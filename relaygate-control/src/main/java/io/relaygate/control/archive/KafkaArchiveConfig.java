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
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

/**
 * Wires the optional Kafka cold-archive consumer group in {@code relaygate-control}.
 * Disabled by default for lightweight local/personal deployments without Kafka.
 */
@Configuration
@ConditionalOnProperty(prefix = "relaygate.control.kafka-archive", name = "enabled", havingValue = "true")
public class KafkaArchiveConfig {

    @Bean
    public KafkaEventArchiveConsumer kafkaEventArchiveConsumer(ControlRepository repository,
                                                               ObjectMapper objectMapper) {
        return new KafkaEventArchiveConsumer(repository, objectMapper);
    }

    @Bean
    public ConcurrentMessageListenerContainer<String, String> controlKafkaArchiveContainer(
            ControlProperties properties,
            KafkaEventArchiveConsumer listener) {
        ControlProperties.KafkaArchive cfg = properties.getKafkaArchive();
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, cfg.getGroupId());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, cfg.getMaxPollRecords());

        String[] topics = cfg.getTopics().toArray(new String[0]);
        ContainerProperties containerProps = new ContainerProperties(topics);
        containerProps.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        containerProps.setSyncCommits(true);
        containerProps.setMessageListener(listener);

        DefaultKafkaConsumerFactory<String, String> factory = new DefaultKafkaConsumerFactory<>(props);
        ConcurrentMessageListenerContainer<String, String> container =
                new ConcurrentMessageListenerContainer<>(factory, containerProps);
        container.setConcurrency(cfg.getConcurrency());
        // Retry failed DB batch writes with backoff instead of skipping offsets on transient MySQL errors
        container.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(1_000L, FixedBackOff.UNLIMITED_ATTEMPTS)));
        container.setAutoStartup(true);
        return container;
    }
}

package io.relaygate.control.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.control.repo.ControlRepository;
import io.relaygate.protocol.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.BatchAcknowledgingMessageListener;
import org.springframework.kafka.support.Acknowledgment;

import java.util.*;

/** Cold-path Kafka archiver consuming sequenced persistent {@code DATA} frames from {@code rg.inst.*}. */
public class KafkaEventArchiveConsumer implements BatchAcknowledgingMessageListener<String, String> {

    private static final Logger log = LoggerFactory.getLogger(KafkaEventArchiveConsumer.class);
    private final ControlRepository repository;
    private final WSEnvelopeCodec codec;
    private final ObjectMapper objectMapper;

    public KafkaEventArchiveConsumer(ControlRepository repository, ObjectMapper objectMapper) {
        this.repository = repository;
        this.objectMapper = objectMapper;
        this.codec = new WSEnvelopeCodec(objectMapper);
    }

    @Override
    public void onMessage(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        if (records != null && !records.isEmpty()) {
            List<ControlRepository.ArchivedEvent> batch = new ArrayList<>(records.size());
            long now = System.currentTimeMillis();
            for (ConsumerRecord<String, String> record : records) {
                if (record == null || record.value() == null || record.value().isBlank()) continue;
                try {
                    WSEnvelope env = codec.decode(record.value());
                    if (env.getFrameType() != WSFrameType.DATA || env.getId() == null || env.getId().isBlank() || env.getSeq() == null) continue;
                    ChannelName ch = ChannelName.parse(env.getChannel());
                    if (!env.resolvePersist(ch)) continue;
                    String json = objectMapper.writeValueAsString(env.getPayload() == null ? Map.of() : env.getPayload());
                    batch.add(new ControlRepository.ArchivedEvent(ch.value(), env.getSeq(), env.getId(), env.getSenderId(),
                            json, env.getServerTimestamp() != null ? env.getServerTimestamp() : now));
                } catch (Exception e) {
                    log.warn("skipping invalid bus record topic={} offset={}", record.topic(), record.offset(), e);
                }
            }
            if (!batch.isEmpty()) repository.insertEventsIdempotently(batch);
        }
        if (ack != null) ack.acknowledge();
    }
}

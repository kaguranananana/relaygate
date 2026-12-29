package io.relaygate.control.archive;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.control.repo.ControlRepository;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import io.relaygate.protocol.WSFrameType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.BatchAcknowledgingMessageListener;
import org.springframework.kafka.support.Acknowledgment;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Cold-path Kafka archiver consuming Hop-1 sequenced persistent {@link WSFrameType#DATA} frames
 * from {@code rg.inst.*} under an independent consumer group ({@code rg-control-archiver}) and
 * batch-inserting them into MySQL via {@code INSERT IGNORE}.
 *
 * <p>Consuming post-Hop-1 instance topics preserves strict single-partition per-channel monotonic
 * sequencing (identical to Redis RingBuffer {@code seq}) while decoupling cold archive durability
 * from remote Daemon availability. Duplicate fan-outs across multiple instance topics are collapsed
 * idempotently by {@code UNIQUE (channel, message_id)}. Offsets are acknowledged only AFTER the
 * JDBC batch insert succeeds.</p>
 */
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
    public void onMessage(List<ConsumerRecord<String, String>> records, Acknowledgment acknowledgment) {
        if (records == null || records.isEmpty()) {
            ackSafely(acknowledgment);
            return;
        }
        List<ControlRepository.ArchivedEvent> batch = new ArrayList<>(records.size());
        long now = System.currentTimeMillis();
        for (ConsumerRecord<String, String> record : records) {
            if (record == null || record.value() == null || record.value().isBlank()) {
                continue;
            }
            WSEnvelope envelope;
            try {
                envelope = codec.decode(record.value());
            } catch (Exception e) {
                log.warn("skipping unreadable bus record topic={} partition={} offset={}",
                        record.topic(), record.partition(), record.offset(), e);
                continue;
            }
            if (envelope.getFrameType() != WSFrameType.DATA) {
                continue;
            }
            if (envelope.getId() == null || envelope.getId().isBlank() || envelope.getSeq() == null) {
                log.debug("skipping bus record missing id or seq topic={} offset={}", record.topic(), record.offset());
                continue;
            }
            ChannelName channel;
            try {
                channel = ChannelName.parse(envelope.getChannel());
            } catch (Exception e) {
                log.warn("skipping bus record with invalid channel={} offset={}", envelope.getChannel(), record.offset());
                continue;
            }
            if (!envelope.resolvePersist(channel)) {
                continue;
            }
            batch.add(new ControlRepository.ArchivedEvent(
                    channel.value(),
                    envelope.getSeq(),
                    envelope.getId(),
                    envelope.getSenderId(),
                    serializePayload(envelope.getPayload()),
                    envelope.getServerTimestamp() != null ? envelope.getServerTimestamp() : now));
        }
        if (!batch.isEmpty()) {
            repository.insertEventsIdempotently(batch);
        }
        ackSafely(acknowledgment);
    }

    private String serializePayload(Object payload) {
        try {
            return objectMapper.writeValueAsString(payload == null ? Map.of() : payload);
        } catch (Exception e) {
            return "{}";
        }
    }

    private static void ackSafely(Acknowledgment ack) {
        if (ack != null) {
            ack.acknowledge();
        }
    }
}

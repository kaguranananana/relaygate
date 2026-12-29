package io.relaygate.control;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.relaygate.control.archive.KafkaEventArchiveConsumer;
import io.relaygate.control.repo.ControlRepository;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import io.relaygate.protocol.WSFrameType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:rg_control_ka;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration,org.springframework.boot.autoconfigure.data.redis.RedisRepositoriesAutoConfiguration"
})
class KafkaEventArchiveConsumerTest {

    @Autowired
    private ControlRepository repository;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void archivesPersistentDataIdempotentlyAndSkipsEphemeralAndPoison() {
        KafkaEventArchiveConsumer consumer = new KafkaEventArchiveConsumer(repository, objectMapper);
        WSEnvelopeCodec codec = new WSEnvelopeCodec(objectMapper);

        WSEnvelope persistent1 = WSEnvelope.builder(WSFrameType.DATA)
                .id("ka-1").channel("session:ka-test").seq(101L).senderId("daemon:m1")
                .serverTimestamp(1_700_000_001L).payload(Map.of("delta", "hello")).build();
        WSEnvelope persistent2 = WSEnvelope.builder(WSFrameType.DATA)
                .id("ka-2").channel("session:ka-test").seq(102L).senderId("daemon:m1")
                .serverTimestamp(1_700_000_002L).payload(Map.of("delta", "world")).build();
        WSEnvelope ephemeral = WSEnvelope.builder(WSFrameType.DATA)
                .id("ka-eph").channel("session:ka-test").seq(103L).persist(false)
                .payload(Map.of("typing", true)).build();
        WSEnvelope ping = WSEnvelope.builder(WSFrameType.PING).build();

        List<ConsumerRecord<String, String>> batch = List.of(
                new ConsumerRecord<>("rg.bus", 0, 0L, "session:ka-test", codec.encode(persistent1)),
                new ConsumerRecord<>("rg.bus", 0, 1L, "session:ka-test", codec.encode(persistent2)),
                new ConsumerRecord<>("rg.bus", 0, 2L, "session:ka-test", codec.encode(ephemeral)),
                new ConsumerRecord<>("rg.bus", 0, 3L, "session:ka-test", codec.encode(ping)),
                new ConsumerRecord<>("rg.bus", 0, 4L, "session:ka-test", "{broken-json")
        );

        AtomicInteger acks = new AtomicInteger();
        consumer.onMessage(batch, acks::incrementAndGet);
        assertThat(acks.get()).isEqualTo(1);

        // Re-deliver same batch -> idempotent via INSERT IGNORE
        consumer.onMessage(batch, acks::incrementAndGet);
        assertThat(acks.get()).isEqualTo(2);

        List<ControlRepository.ArchivedEvent> stored = repository.queryEventsAfterSeq("session:ka-test", 0L, 10);
        assertThat(stored).extracting(ControlRepository.ArchivedEvent::messageId)
                .containsExactly("ka-1", "ka-2");
        assertThat(stored).extracting(ControlRepository.ArchivedEvent::seq)
                .containsExactly(101L, 102L);
    }

    @Test
    void doesNotAcknowledgeOffsetWhenDatabaseWriteFails() {
        ControlRepository failingRepo = new ControlRepository(null) {
            @Override
            public int insertEventsIdempotently(List<ArchivedEvent> events) {
                throw new RuntimeException("mysql connection lost");
            }
        };
        KafkaEventArchiveConsumer consumer = new KafkaEventArchiveConsumer(failingRepo, objectMapper);
        WSEnvelopeCodec codec = new WSEnvelopeCodec(objectMapper);

        WSEnvelope ev = WSEnvelope.builder(WSFrameType.DATA)
                .id("ka-fail-1").channel("session:ka-fail").seq(50L).payload(Map.of("x", 1)).build();
        List<ConsumerRecord<String, String>> batch = List.of(
                new ConsumerRecord<>("rg.bus", 0, 0L, "session:ka-fail", codec.encode(ev)));

        AtomicInteger acks = new AtomicInteger();
        assertThatThrownBy(() -> consumer.onMessage(batch, acks::incrementAndGet))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("mysql connection lost");
        assertThat(acks.get()).isZero();
    }
}

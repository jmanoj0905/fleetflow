package com.fleetflow.fleet;

import com.fleetflow.events.BookingConfirmed;
import com.fleetflow.events.EventEnvelope;
import com.fleetflow.fleet.repo.VehicleAvailabilityRepository;
import com.fleetflow.fleet.support.AbstractKafkaPostgresIT;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.LongSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.test.annotation.DirtiesContext;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * DirtiesContext(BEFORE_CLASS): when run in the same JVM as IdempotentConsumerIT
 * (e.g. -Dtest='*IT'), Spring caches application contexts by configuration and
 * would otherwise reuse IdempotentConsumerIT's already-running context, whose
 * @KafkaListener consumer (groupId "fleet-service", hardcoded, not overridable
 * per-test) is still live. A second consumer in the same group from this test's
 * own context would then contend for partition booking.events-0 and trigger a
 * rebalance, delaying delivery past the await window. Evicting the cached
 * context first guarantees exactly one "fleet-service" consumer is active
 * while this test runs.
 */
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.BEFORE_CLASS)
class BookingEventConsumeIT extends AbstractKafkaPostgresIT {

    @Autowired VehicleAvailabilityRepository repo;

    @Value("${fleet.kafka.topic}")
    String topic;

    /**
     * End-to-end proof that the real @KafkaListener (BookingEventConsumer) can
     * deserialize a genuine EventEnvelope<BookingConfirmed> off the wire — same
     * serialization shape booking-service's producer actually emits (LongSerializer
     * key, JsonSerializer value with the "type" header) — and that ProjectionService
     * applies it. Unlike IdempotentConsumerIT (which calls projection.apply directly),
     * this never touches ProjectionService in-process; it only publishes to Kafka.
     */
    @Test
    void realKafkaMessage_isConsumedAndProjected() {
        long vehicleId = 999L; // fresh id, distinct from IdempotentConsumerIT's vehicleId=7

        Map<String, Object> producerProps = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, LongSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class
        );
        var producerFactory = new DefaultKafkaProducerFactory<Long, Object>(producerProps);
        var kafkaTemplate = new KafkaTemplate<>(producerFactory);

        var payload = new BookingConfirmed(101, vehicleId,
                Instant.parse("2026-12-05T09:00:00Z"),
                Instant.parse("2026-12-05T11:00:00Z"));
        var envelope = EventEnvelope.of(payload);

        try {
            kafkaTemplate.send(topic, vehicleId, envelope).get(10, java.util.concurrent.TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new RuntimeException("producer send failed", e);
        }
        kafkaTemplate.flush();

        await().atMost(Duration.ofSeconds(20)).ignoreExceptions().untilAsserted(() -> {
            var va = repo.findById(vehicleId);
            assertThat(va).isPresent();
            assertThat(va.get().getActiveBookings()).isEqualTo(1);
            assertThat(va.get().getTotalConfirmed()).isEqualTo(1);
        });
    }
}

package com.fleetflow.booking;

import com.fleetflow.booking.service.BookingService;
import com.fleetflow.booking.support.AbstractKafkaPostgresIT;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.ConsumerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
class BookingEventPublishingIT extends AbstractKafkaPostgresIT {

    @Autowired BookingService service;
    @Autowired ConsumerFactory<Long, Object> consumerFactory;

    @Test
    void confirmedBooking_publishesEventKeyedByVehicle() {
        var booking = service.book(5, 42,
                Instant.parse("2026-11-01T10:00:00Z"),
                Instant.parse("2026-11-01T12:00:00Z"));

        try (var consumer = consumerFactory.createConsumer("test-grp", "test")) {
            consumer.subscribe(java.util.List.of("booking.events"));
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                var records = consumer.poll(Duration.ofMillis(500));
                boolean found = false;
                for (ConsumerRecord<Long, Object> r : records) {
                    if (r.key() != null && r.key() == 5L) found = true;
                }
                assertThat(found).isTrue();
            });
        }
    }
}

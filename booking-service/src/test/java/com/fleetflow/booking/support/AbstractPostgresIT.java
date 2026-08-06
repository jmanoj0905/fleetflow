package com.fleetflow.booking.support;

import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
public abstract class AbstractPostgresIT {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>("postgres:16");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        // No real broker in these slice tests: point at a stub address and fail
        // fast in the background rather than blocking/retrying for a long time.
        // KafkaAutoConfiguration stays enabled (not excluded) because
        // BookingEventPublisher now needs a KafkaTemplate bean to wire up;
        // any publish attempt here just fails async without affecting assertions.
        r.add("spring.kafka.bootstrap-servers", () -> "localhost:59092");
        r.add("spring.kafka.producer.properties.max.block.ms", () -> "1000");
    }
}

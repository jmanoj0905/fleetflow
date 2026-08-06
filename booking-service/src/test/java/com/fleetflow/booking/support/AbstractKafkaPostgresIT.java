package com.fleetflow.booking.support;

import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
// Consumer deserializer wiring below is test-only: booking-service has no
// runtime @KafkaListener, this exists solely so BookingEventPublishingIT's
// ConsumerFactory<Long, Object> can read back what BookingEventPublisher
// wrote. It is layered on top of application.yml (not replacing it) via
// @TestPropertySource, so main config stays untouched.
@TestPropertySource(properties = {
        "spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.LongDeserializer",
        "spring.kafka.consumer.value-deserializer=org.apache.kafka.common.serialization.StringDeserializer",
        "spring.kafka.consumer.auto-offset-reset=earliest"
})
public abstract class AbstractKafkaPostgresIT {

    @Container @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Container @ServiceConnection
    static ConfluentKafkaContainer kafka =
            new ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.8.0"));
}

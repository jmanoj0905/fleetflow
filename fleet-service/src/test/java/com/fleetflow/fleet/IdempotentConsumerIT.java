package com.fleetflow.fleet;

import com.fleetflow.events.BookingConfirmed;
import com.fleetflow.fleet.service.ProjectionService;
import com.fleetflow.fleet.repo.VehicleAvailabilityRepository;
import com.fleetflow.fleet.support.AbstractKafkaPostgresIT;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class IdempotentConsumerIT extends AbstractKafkaPostgresIT {

    @Autowired ProjectionService projection;
    @Autowired VehicleAvailabilityRepository repo;

    @Test
    void redeliveredEvent_doesNotDoubleCount() {
        UUID id = UUID.randomUUID();
        var event = new BookingConfirmed(1, 7,
                Instant.parse("2026-12-01T10:00:00Z"),
                Instant.parse("2026-12-01T12:00:00Z"));

        projection.apply(id, event);
        projection.apply(id, event); // redelivery, same eventId

        var va = repo.findById(7L).orElseThrow();
        assertThat(va.getTotalConfirmed()).isEqualTo(1);
        assertThat(va.getActiveBookings()).isEqualTo(1);
    }
}

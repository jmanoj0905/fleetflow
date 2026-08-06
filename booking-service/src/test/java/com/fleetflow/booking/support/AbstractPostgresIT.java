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
    // Different @TestPropertySource values (PESSIMISTIC vs EXCLUSION) force
    // Spring to cache separate application contexts, each with its own Hikari
    // pool (see booking-service application.yml maximum-pool-size). Multiple
    // ITs can therefore hold connections against this one container at the
    // same time, so raise Postgres' default max_connections (100) well above
    // what those pools can sum to.
    //
    // deadlock_timeout=100ms (default 1000ms): a burst of concurrent
    // EXCLUSION-locking inserts for the same vehicle/window produces a chain
    // of pairwise lock cycles on the GiST index, resolved one at a time by
    // Postgres' deadlock detector. That detector only fires after
    // deadlock_timeout per waiting backend, so with the default 1s timeout a
    // ~35-deadlock chain (observed under N=200) takes >30s of wall clock
    // purely to resolve -- independent of Hikari pool size, and long enough
    // to blow past both the test's per-request 30s wait and Hikari's
    // connection-timeout. Shortening the detector's polling interval in this
    // test-only Postgres keeps detection correct (deadlocks are still always
    // found) while keeping the resolution chain's wall-clock cost well inside
    // the test's window.
    static PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>("postgres:16")
                    .withCommand("postgres",
                            "-c", "max_connections=300",
                            "-c", "deadlock_timeout=100ms");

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

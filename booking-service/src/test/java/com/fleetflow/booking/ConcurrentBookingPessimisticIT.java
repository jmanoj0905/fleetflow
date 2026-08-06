package com.fleetflow.booking;

import com.fleetflow.booking.repo.ReservationRepository;
import com.fleetflow.booking.support.AbstractPostgresIT;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.*;
import org.springframework.test.context.TestPropertySource;
import org.springframework.web.client.RestClient;

import java.time.Instant;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = "booking.locking.strategy=PESSIMISTIC")
class ConcurrentBookingPessimisticIT extends AbstractPostgresIT {

    static final int N = 200;

    @LocalServerPort int port;
    @Autowired ReservationRepository repo;

    @Test
    void concurrentBookingsForSameVehicle_onlyOneSucceeds() throws Exception {
        RestClient client = RestClient.create("http://localhost:" + port);
        String body = """
            {"vehicleId":4,"customerId":%d,
             "from":"2026-10-02T10:00:00Z","to":"2026-10-02T12:00:00Z"}
            """;

        var ready = new CountDownLatch(N);
        var go = new CountDownLatch(1);
        var created = new AtomicInteger();
        var conflict = new AtomicInteger();
        var pool = Executors.newFixedThreadPool(N);
        var futures = new java.util.ArrayList<Future<?>>();

        for (int i = 0; i < N; i++) {
            final int customer = i;
            futures.add(pool.submit(() -> {
                ready.countDown();
                go.await();
                try {
                    var resp = client.post().uri("/api/v1/bookings")
                            .contentType(MediaType.APPLICATION_JSON)
                            .body(body.formatted(customer))
                            .retrieve().toBodilessEntity();
                    if (resp.getStatusCode() == HttpStatus.CREATED) created.incrementAndGet();
                } catch (org.springframework.web.client.HttpClientErrorException.Conflict c) {
                    conflict.incrementAndGet();
                }
                return null;
            }));
        }

        ready.await();          // all threads parked at the gate
        go.countDown();         // release simultaneously
        for (Future<?> f : futures) f.get(30, TimeUnit.SECONDS);
        pool.shutdown();

        assertThat(created.get()).isEqualTo(1);
        assertThat(conflict.get()).isEqualTo(N - 1);
        long confirmed = repo.findOverlapping(4,
                "2026-10-02T10:00:00Z", "2026-10-02T12:00:00Z").size();
        assertThat(confirmed).isEqualTo(1);
    }
}

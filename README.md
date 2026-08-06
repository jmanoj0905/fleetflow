# FleetFlow

FleetFlow is a vehicle rental reservation service built to solve one hard problem: **preventing double-booking of a vehicle under concurrent requests**. When many customers try to reserve the same vehicle for overlapping time windows at the same instant, exactly one reservation must win and everyone else must get a clean `409 Conflict` — never two confirmed bookings for the same vehicle at the same time. FleetFlow is a Java 21 / Spring Boot 3.5.6 Maven multi-module project (`common-events`, `booking-service`, `fleet-service`) that guarantees this correctness property under real concurrency, backed by PostgreSQL and Kafka.

## Architecture

```mermaid
flowchart LR
    client([HTTP client]) -->|POST /api/v1/bookings| booking[booking-service :8080]
    booking -->|reservation + exclusion constraint| pg[(PostgreSQL)]
    booking -->|booking.events keyed by vehicleId| kafka{{Kafka}}
    kafka --> fleet[fleet-service :8081]
    fleet -->|availability projection| fleetdb[(PostgreSQL)]
    fleet -->|GET /api/v1/fleet/vehicles| client
```

- **booking-service** (`:8080`) owns reservations, enforces no-overlap at the database level, and publishes booking lifecycle events to Kafka, keyed by `vehicleId`.
- **fleet-service** (`:8081`) consumes those events idempotently and maintains a read-optimized availability projection per vehicle.
- **common-events** holds the shared event contracts published/consumed across the two services.

## Running the stack

```bash
docker compose up -d --build
```

This brings up Postgres, Kafka, `booking-service`, and `fleet-service`. Wait for both services to report healthy:

```bash
until curl -sf localhost:8080/actuator/health >/dev/null; do sleep 2; done
until curl -sf localhost:8081/actuator/health >/dev/null; do sleep 2; done
```

Tear down with `docker compose down`.

## How double-booking is prevented

The core guarantee lives in a PostgreSQL **exclusion constraint** on the `reservation` table, which makes overlapping active bookings for the same vehicle physically impossible to insert, regardless of how many concurrent transactions race for the same slot:

```sql
CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE reservation (
    id           BIGSERIAL   PRIMARY KEY,
    vehicle_id   BIGINT      NOT NULL,
    customer_id  BIGINT      NOT NULL,
    period       TSTZRANGE   NOT NULL,
    status       VARCHAR(20) NOT NULL,
    version      BIGINT      NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT no_overlapping_active_booking
        EXCLUDE USING gist (vehicle_id WITH =, period WITH &&)
        WHERE (status = 'CONFIRMED')
);
```

`booking-service` supports two enforcement strategies, selectable via `booking.locking.strategy`:

| Strategy | Mechanism | Tradeoff |
| --- | --- | --- |
| `EXCLUSION` | Relies purely on the Postgres `EXCLUDE USING gist` constraint; a losing transaction gets a constraint-violation, mapped to `409`. | No explicit locking, scales well under contention, correctness enforced by the database itself even if application code has bugs. Requires `btree_gist` and careful mapping of the unique-violation SQLSTATE to a 409 response. |
| `PESSIMISTIC` | Takes an explicit row-level lock (`SELECT ... FOR UPDATE`) on the vehicle before checking for overlaps and inserting. | Easier to reason about in application code and portable to databases without exclusion constraints, but serializes all writers for a given vehicle and pays lock-wait latency under high contention. |

Both strategies are proven correct under real concurrency by integration tests that fire **N=200** simultaneous booking requests for the same vehicle and time window from a thread pool released by a shared latch (no artificial staggering). Result for both strategies:

```
created   = 1
conflict  = 199   (409 CONFLICT)
confirmed reservations in DB = 1
```

Exactly one booking wins, the other 199 all receive `409 Conflict`, and the database never contains more than one confirmed reservation for the overlapping window — proving the guarantee holds at the database layer independent of application-level races.

## Sample requests

First booking succeeds (`201 Created`):

```bash
curl -si -X POST localhost:8080/api/v1/bookings -H 'Content-Type: application/json' \
  -d '{"vehicleId":3,"customerId":1,"from":"2027-01-01T10:00:00Z","to":"2027-01-01T12:00:00Z"}'
# HTTP/1.1 201 Created
```

An overlapping booking for the same vehicle is rejected (`409 Conflict`):

```bash
curl -si -X POST localhost:8080/api/v1/bookings -H 'Content-Type: application/json' \
  -d '{"vehicleId":3,"customerId":2,"from":"2027-01-01T11:00:00Z","to":"2027-01-01T13:00:00Z"}'
# HTTP/1.1 409 Conflict
```

The projection on `fleet-service` reflects the confirmed booking shortly after (consumed asynchronously from Kafka):

```bash
curl -s localhost:8081/api/v1/fleet/vehicles
# vehicle 3 -> activeBookings: 1
```

## Build and test

```bash
mvn verify
```

Runs unit tests plus all `*IT` integration tests (Testcontainers-backed Postgres and Kafka, including the N=200 concurrency proofs for both locking strategies, event publishing, idempotent consumption, and the full HTTP API) via the Failsafe plugin. Docker must be running locally.

## API documentation

Each service exposes OpenAPI docs at `/v3/api-docs` and Swagger UI at `/swagger-ui.html` once running.

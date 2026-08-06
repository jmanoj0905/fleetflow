# FleetFlow — Vehicle Rental Reservation Service — Design

**Date:** 2026-08-06
**Status:** Approved

## Problem

A vehicle rental reservation backend. Customers reserve a vehicle for a time window.
The system must **never double-book a vehicle** for overlapping time windows — even
under concurrent requests — and must prove it with a test.

Two concurrent requests to book vehicle `V` for overlapping windows → exactly one
succeeds (`201`), the other gets `409 Conflict`. Always. No race window.

## Architecture

Standalone git repo `fleetflow`, own public GitHub remote
(`github.com/jmanoj0905/fleetflow`). Maven multi-module.

```
fleetflow/
├── pom.xml                     parent (Java 21, Spring Boot 3.3.x, dependency mgmt)
├── common-events/              shared event DTOs + schema version
├── booking-service/  :8080     REST, Postgres, Kafka producer
├── fleet-service/    :8081     Kafka consumer, availability projection
├── docker-compose.yml          postgres:16 + kafka (KRaft) + both services
├── .github/workflows/ci.yml    build + test on push
└── README.md
```

**Data flow:** client → `POST /api/v1/bookings` → booking-service writes reservation
(exclusion constraint enforces no-overlap) → commit → publish `BookingConfirmed` to
`booking.events` (keyed by `vehicle_id`) → fleet-service consumes idempotently →
updates per-vehicle availability projection + utilisation stats.

## Components

### common-events
`BookingEvent` record types: `BookingConfirmed`, `BookingCancelled`,
`BookingCompleted`. Each carries `eventId` (UUID), `schemaVersion` (int),
`vehicleId`, `bookingId`, `period`, `occurredAt`. JSON serialization.

### booking-service (:8080)
- Entity `Reservation`: `id`, `vehicleId`, `customerId`, `period` (TSTZRANGE),
  `status` (CONFIRMED/CANCELLED/COMPLETED), `@Version version`, `createdAt`.
  `@Version` optimistic lock covers the booking **modification** path.
- Flyway `V1__init.sql`:
  ```sql
  CREATE EXTENSION IF NOT EXISTS btree_gist;
  CREATE TABLE reservation (
      id          BIGSERIAL PRIMARY KEY,
      vehicle_id  BIGINT      NOT NULL,
      customer_id BIGINT      NOT NULL,
      period      TSTZRANGE   NOT NULL,
      status      VARCHAR(20) NOT NULL,
      version     BIGINT      NOT NULL DEFAULT 0,
      created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
      CONSTRAINT no_overlapping_active_booking
          EXCLUDE USING gist (vehicle_id WITH =, period WITH &&)
          WHERE (status = 'CONFIRMED')
  );
  ```
  `V2__seed_vehicles.sql`: seed a handful of vehicle ids for fleet reads.
- `BookingService` with config flag `booking.locking.strategy = EXCLUSION | PESSIMISTIC`:
  - **EXCLUSION** (default): insert; catch `DataIntegrityViolationException` →
    `ConflictException` → `409`. Correct at any isolation level, no app-level lock.
  - **PESSIMISTIC**: `SELECT ... FOR UPDATE` on vehicle row, overlap check, insert.
    Serialises writers per vehicle; simpler to explain, worse throughput.
- Endpoints:
  - `POST   /api/v1/bookings`             → 201 | 409 | 400
  - `GET    /api/v1/bookings/{id}`        → 200 | 404
  - `DELETE /api/v1/bookings/{id}`        → 204 (cancel, emits BookingCancelled)
  - `GET    /api/v1/vehicles/{id}/availability?from=&to=` → 200
- Kafka producer publishes **after commit** via `@TransactionalEventListener`
  (`AFTER_COMMIT`) using `KafkaTemplate`, keyed by `vehicleId`.
- `@RestControllerAdvice`: `ConflictException`→409, bean-validation→400,
  `NotFoundException`→404. `@Valid` request DTOs. Response DTOs only — never leak
  entities.

### fleet-service (:8081)
- `@KafkaListener` on `booking.events`.
- Idempotent consumer: `processed_event(event_id PRIMARY KEY)` table; skip if
  already processed → tolerant of at-least-once redelivery.
- `VehicleAvailability` projection + `utilisation` stats derived from events.
- Endpoints:
  - `GET /api/v1/fleet/vehicles`     → 200 (live availability from projection)
  - `GET /api/v1/fleet/utilisation`  → 200 (derived from consumed events)

Both services: Spring Boot Actuator health, springdoc-openapi Swagger UI.

## Kafka

- Topic `booking.events`, **3 partitions**, keyed by `vehicle_id` so per-vehicle
  events stay ordered within one partition.
- Event types: `BookingConfirmed`, `BookingCancelled`, `BookingCompleted`.
  JSON payload with `schemaVersion` field.
- KRaft mode (no Zookeeper).

## Testing (the proof)

- **`ConcurrentBookingTest`** — Testcontainers **real Postgres**. N = **200**
  threads, one `CountDownLatch` released simultaneously, all POST the same vehicle +
  overlapping window. Assert: exactly 1 → 201, 199 → 409, DB holds exactly 1
  CONFIRMED row. Run for **both** locking strategies.
- **Kafka idempotency test** — Testcontainers **real Kafka**. Publish an event,
  assert fleet projection updates; redeliver the same `eventId`, assert no
  double-count.
- Repository/service slice tests. JUnit 5 + AssertJ.
- No H2 / embedded — real Postgres + real Kafka via Testcontainers.

## Stack

- Java 21 (bytecode target; JDK 25 host), Spring Boot 3.3.x
- Spring Web, Spring Data JPA, Spring Kafka, Spring Validation, Actuator
- PostgreSQL 16 + Flyway (`V1__init.sql` … — never `ddl-auto: update`)
- Kafka (KRaft, no Zookeeper)
- JUnit 5, Testcontainers (Postgres + Kafka), AssertJ
- Docker + Docker Compose (whole stack up in one command)
- GitHub Actions: build + test on push
- springdoc-openapi (Swagger UI)

## Build order (shippable at each checkpoint)

1. Repo + parent pom + common-events + Compose (PG+Kafka) + 2 boot skeletons,
   health endpoints green.
2. Booking domain + Flyway + exclusion constraint + POST/GET.
3. ⭐ Concurrency test (N=200, both strategies) — done early.
4. Kafka producer + fleet consumer + projection + idempotency.
5. Global exception handler + DTOs + validation + OpenAPI.
6. Testcontainers suite + Actuator + README (Mermaid diagram, curl 201/409 samples).
7. Real commit history throughout; push to GitHub.

## README requirements

- One-paragraph problem statement leading with the double-booking problem.
- Architecture diagram (Mermaid).
- `docker compose up` → working system, stated explicitly.
- Section "How double-booking is prevented" — constraint SQL, tradeoff A vs B,
  concurrency test result.
- Sample `curl` calls showing the 201 and the 409.

## Constraints (non-negotiable)

- Real README, real per-checkpoint commit history — not one squashed commit.
- **Sole author** Manoj `<jmanoj0905@gmail.com>` — no co-author trailer on any commit.
- Runs from `docker compose up` on any machine.
- Two services done properly — not inflated to five.

## Out of scope (stretch, skipped)

- Transactional outbox pattern
- Redis cache on availability read path
- k6/JMeter load numbers

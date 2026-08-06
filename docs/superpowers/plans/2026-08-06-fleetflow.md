# FleetFlow Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A vehicle rental reservation backend (two Spring Boot microservices) that never double-books a vehicle for overlapping time windows, proven by a 200-thread concurrency test, with Kafka event-driven availability projection.

**Architecture:** Maven multi-module. `booking-service` owns reservations (Postgres, exclusion constraint over a time range prevents overlaps), publishes domain events to Kafka after commit. `fleet-service` consumes those events idempotently and maintains a per-vehicle availability projection. `common-events` holds the shared event records.

**Tech Stack:** Java 21, Spring Boot 3.5.6, Spring Web / Data JPA / Kafka / Validation / Actuator, PostgreSQL 16 + Flyway, Kafka (KRaft), JUnit 5 + Testcontainers (real Postgres + real Kafka) + AssertJ, Docker Compose, GitHub Actions, springdoc-openapi.

## Global Constraints

- Java source/target **21** (host JDK is 25 — compile with `<release>21</release>`).
- Spring Boot **3.5.6**; dependency versions come from the Spring Boot BOM — do not pin Testcontainers/Flyway/Kafka-client versions manually.
- **No SIXT reference anywhere** in any tracked file (code, comments, README, commit messages). This is a generic Java project.
- **Sole author** on every commit: Manoj `<jmanoj0905@gmail.com>`. **No `Co-Authored-By` trailer, no "Generated with" line.**
- Schema managed by **Flyway only** — `spring.jpa.hibernate.ddl-auto: validate`, never `update`/`create`.
- Real per-checkpoint commit history — one commit per task minimum, never one squashed commit.
- Tests use **real** Postgres + Kafka via Testcontainers — never H2 or embedded Kafka.
- DTOs in and out of controllers — never expose JPA entities as request/response bodies.
- Kafka topic `booking.events`, **3 partitions**, keyed by `vehicleId`.
- Concurrency test runs at **N = 200**.

---

## File Structure

```
fleetflow/
├── pom.xml                                  parent (packaging pom, modules, dep mgmt)
├── docker-compose.yml                       postgres + kafka + both services
├── README.md
├── .github/workflows/ci.yml
├── common-events/
│   ├── pom.xml
│   └── src/main/java/com/fleetflow/events/
│       ├── BookingEvent.java                sealed interface
│       ├── BookingConfirmed.java            record
│       ├── BookingCancelled.java            record
│       ├── BookingCompleted.java            record
│       └── EventEnvelope.java               eventId, schemaVersion, occurredAt wrapper
├── booking-service/
│   ├── pom.xml
│   ├── Dockerfile
│   └── src/
│       ├── main/java/com/fleetflow/booking/
│       │   ├── BookingServiceApplication.java
│       │   ├── domain/Reservation.java          @Entity, @Version
│       │   ├── domain/ReservationStatus.java     enum
│       │   ├── repo/ReservationRepository.java
│       │   ├── service/BookingService.java       strategy dispatch
│       │   ├── service/LockingStrategy.java       enum EXCLUSION|PESSIMISTIC
│       │   ├── service/BookingCreatedEvent.java   internal Spring app event
│       │   ├── web/BookingController.java
│       │   ├── web/VehicleAvailabilityController.java
│       │   ├── web/dto/CreateBookingRequest.java
│       │   ├── web/dto/BookingResponse.java
│       │   ├── web/dto/AvailabilityResponse.java
│       │   ├── web/GlobalExceptionHandler.java
│       │   ├── error/ConflictException.java
│       │   ├── error/NotFoundException.java
│       │   ├── kafka/BookingEventPublisher.java   @TransactionalEventListener
│       │   └── config/OpenApiConfig.java
│       ├── main/resources/
│       │   ├── application.yml
│       │   └── db/migration/
│       │       ├── V1__init.sql
│       │       └── V2__seed_vehicles.sql
│       └── test/java/com/fleetflow/booking/
│           ├── support/AbstractPostgresIT.java     Testcontainers base
│           ├── ConcurrentBookingExclusionIT.java   ⭐ N=200
│           ├── ConcurrentBookingPessimisticIT.java ⭐ N=200
│           ├── BookingControllerIT.java
│           └── BookingEventPublishingIT.java        Testcontainers Kafka
├── fleet-service/
│   ├── pom.xml
│   ├── Dockerfile
│   └── src/
│       ├── main/java/com/fleetflow/fleet/
│       │   ├── FleetServiceApplication.java
│       │   ├── domain/VehicleAvailability.java     @Entity projection
│       │   ├── domain/ProcessedEvent.java          @Entity dedupe (event_id PK)
│       │   ├── repo/VehicleAvailabilityRepository.java
│       │   ├── repo/ProcessedEventRepository.java
│       │   ├── kafka/BookingEventConsumer.java     @KafkaListener idempotent
│       │   ├── service/ProjectionService.java
│       │   ├── web/FleetController.java
│       │   ├── web/dto/VehicleView.java
│       │   ├── web/dto/UtilisationView.java
│       │   └── config/OpenApiConfig.java
│       ├── main/resources/
│       │   ├── application.yml
│       │   └── db/migration/V1__init.sql
│       └── test/java/com/fleetflow/fleet/
│           ├── support/AbstractKafkaPostgresIT.java
│           └── IdempotentConsumerIT.java            ⭐ redelivery no double-count
```

---

## Task 1: Repository scaffold + parent pom + common-events

**Files:**
- Create: `pom.xml` (parent)
- Create: `common-events/pom.xml`
- Create: `common-events/src/main/java/com/fleetflow/events/{BookingEvent,BookingConfirmed,BookingCancelled,BookingCompleted,EventEnvelope}.java`

**Interfaces:**
- Produces: `EventEnvelope<T extends BookingEvent>` record `(UUID eventId, int schemaVersion, Instant occurredAt, T payload)`; sealed `BookingEvent` permitting the three records; each record carries `long bookingId, long vehicleId, Instant periodStart, Instant periodEnd`.

- [ ] **Step 1: Parent pom**

Create `pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.5.6</version>
        <relativePath/>
    </parent>

    <groupId>com.fleetflow</groupId>
    <artifactId>fleetflow</artifactId>
    <version>0.1.0</version>
    <packaging>pom</packaging>
    <name>fleetflow</name>
    <description>Vehicle rental reservation service</description>

    <properties>
        <java.version>21</java.version>
        <maven.compiler.release>21</maven.compiler.release>
    </properties>

    <modules>
        <module>common-events</module>
        <module>booking-service</module>
        <module>fleet-service</module>
    </modules>
</project>
```

- [ ] **Step 2: common-events pom**

Create `common-events/pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <parent>
        <groupId>com.fleetflow</groupId>
        <artifactId>fleetflow</artifactId>
        <version>0.1.0</version>
    </parent>
    <artifactId>common-events</artifactId>
    <name>common-events</name>
</project>
```

- [ ] **Step 3: Event records**

Create `common-events/src/main/java/com/fleetflow/events/BookingEvent.java`:

```java
package com.fleetflow.events;

public sealed interface BookingEvent
        permits BookingConfirmed, BookingCancelled, BookingCompleted {
    long bookingId();
    long vehicleId();
}
```

Create `BookingConfirmed.java`:

```java
package com.fleetflow.events;

import java.time.Instant;

public record BookingConfirmed(long bookingId, long vehicleId,
                               Instant periodStart, Instant periodEnd)
        implements BookingEvent {}
```

Create `BookingCancelled.java`:

```java
package com.fleetflow.events;

public record BookingCancelled(long bookingId, long vehicleId)
        implements BookingEvent {}
```

Create `BookingCompleted.java`:

```java
package com.fleetflow.events;

public record BookingCompleted(long bookingId, long vehicleId)
        implements BookingEvent {}
```

Create `EventEnvelope.java`:

```java
package com.fleetflow.events;

import java.time.Instant;
import java.util.UUID;

public record EventEnvelope<T extends BookingEvent>(
        UUID eventId, int schemaVersion, Instant occurredAt, T payload) {

    public static final int CURRENT_SCHEMA_VERSION = 1;

    public static <T extends BookingEvent> EventEnvelope<T> of(T payload) {
        return new EventEnvelope<>(UUID.randomUUID(), CURRENT_SCHEMA_VERSION,
                Instant.now(), payload);
    }
}
```

- [ ] **Step 4: Build the module**

Run: `mvn -q -pl common-events -am compile`
Expected: BUILD SUCCESS.

- [ ] **Step 5: Commit**

```bash
git add pom.xml common-events
git commit -m "feat: parent pom and shared booking event records"
```

---

## Task 2: Two Boot skeletons + Compose (Postgres + Kafka) + green health

**Files:**
- Create: `booking-service/pom.xml`, `booking-service/src/main/java/com/fleetflow/booking/BookingServiceApplication.java`, `booking-service/src/main/resources/application.yml`
- Create: `fleet-service/pom.xml`, `fleet-service/src/main/java/com/fleetflow/fleet/FleetServiceApplication.java`, `fleet-service/src/main/resources/application.yml`
- Create: `docker-compose.yml`

**Interfaces:**
- Produces: booking-service on `:8080`, fleet-service on `:8081`; both expose `GET /actuator/health` → `{"status":"UP"}`. Compose services `postgres`, `kafka`, `booking-service`, `fleet-service`.

- [ ] **Step 1: booking-service pom**

Create `booking-service/pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <parent>
        <groupId>com.fleetflow</groupId>
        <artifactId>fleetflow</artifactId>
        <version>0.1.0</version>
    </parent>
    <artifactId>booking-service</artifactId>
    <name>booking-service</name>

    <dependencies>
        <dependency>
            <groupId>com.fleetflow</groupId>
            <artifactId>common-events</artifactId>
            <version>0.1.0</version>
        </dependency>
        <dependency><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-web</artifactId></dependency>
        <dependency><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-data-jpa</artifactId></dependency>
        <dependency><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-validation</artifactId></dependency>
        <dependency><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-actuator</artifactId></dependency>
        <dependency><groupId>org.springframework.kafka</groupId><artifactId>spring-kafka</artifactId></dependency>
        <dependency><groupId>org.flywaydb</groupId><artifactId>flyway-core</artifactId></dependency>
        <dependency><groupId>org.flywaydb</groupId><artifactId>flyway-database-postgresql</artifactId></dependency>
        <dependency><groupId>org.postgresql</groupId><artifactId>postgresql</artifactId><scope>runtime</scope></dependency>
        <dependency><groupId>org.springdoc</groupId><artifactId>springdoc-openapi-starter-webmvc-ui</artifactId><version>2.8.9</version></dependency>

        <dependency><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-test</artifactId><scope>test</scope></dependency>
        <dependency><groupId>org.springframework.kafka</groupId><artifactId>spring-kafka-test</artifactId><scope>test</scope></dependency>
        <dependency><groupId>org.testcontainers</groupId><artifactId>junit-jupiter</artifactId><scope>test</scope></dependency>
        <dependency><groupId>org.testcontainers</groupId><artifactId>postgresql</artifactId><scope>test</scope></dependency>
        <dependency><groupId>org.testcontainers</groupId><artifactId>kafka</artifactId><scope>test</scope></dependency>
        <dependency><groupId>org.awaitility</groupId><artifactId>awaitility</artifactId><scope>test</scope></dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin><groupId>org.springframework.boot</groupId><artifactId>spring-boot-maven-plugin</artifactId></plugin>
        </plugins>
    </build>
</project>
```

- [ ] **Step 2: booking-service application class + config**

Create `BookingServiceApplication.java`:

```java
package com.fleetflow.booking;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class BookingServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(BookingServiceApplication.class, args);
    }
}
```

Create `booking-service/src/main/resources/application.yml`:

```yaml
server:
  port: 8080
spring:
  application:
    name: booking-service
  datasource:
    url: ${SPRING_DATASOURCE_URL:jdbc:postgresql://localhost:5432/booking}
    username: ${SPRING_DATASOURCE_USERNAME:fleetflow}
    password: ${SPRING_DATASOURCE_PASSWORD:fleetflow}
  jpa:
    hibernate:
      ddl-auto: validate
    open-in-view: false
  flyway:
    enabled: true
  kafka:
    bootstrap-servers: ${SPRING_KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    producer:
      key-serializer: org.apache.kafka.common.serialization.LongSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics
booking:
  locking:
    strategy: EXCLUSION
  kafka:
    topic: booking.events
```

- [ ] **Step 3: fleet-service pom**

Create `fleet-service/pom.xml` — identical structure to booking-service pom but `<artifactId>fleet-service</artifactId>` / `<name>fleet-service</name>`, and **omit** `spring-boot-starter-validation` (not needed). Keep web, data-jpa, actuator, spring-kafka, flyway-core, flyway-database-postgresql, postgresql, springdoc (2.8.9), common-events, and the same test dependencies (starter-test, spring-kafka-test, testcontainers junit-jupiter/postgresql/kafka, awaitility). Same `spring-boot-maven-plugin` build block.

- [ ] **Step 4: fleet-service application class + config**

Create `FleetServiceApplication.java`:

```java
package com.fleetflow.fleet;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class FleetServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(FleetServiceApplication.class, args);
    }
}
```

Create `fleet-service/src/main/resources/application.yml`:

```yaml
server:
  port: 8081
spring:
  application:
    name: fleet-service
  datasource:
    url: ${SPRING_DATASOURCE_URL:jdbc:postgresql://localhost:5432/fleet}
    username: ${SPRING_DATASOURCE_USERNAME:fleetflow}
    password: ${SPRING_DATASOURCE_PASSWORD:fleetflow}
  jpa:
    hibernate:
      ddl-auto: validate
    open-in-view: false
  flyway:
    enabled: true
  kafka:
    bootstrap-servers: ${SPRING_KAFKA_BOOTSTRAP_SERVERS:localhost:9092}
    consumer:
      group-id: fleet-service
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.LongDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
    properties:
      spring.json.trusted.packages: "com.fleetflow.events"
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics
fleet:
  kafka:
    topic: booking.events
```

- [ ] **Step 5: docker-compose.yml**

Create `docker-compose.yml` (Postgres with two databases via init script is overkill — run two Postgres instances is also overkill; use one Postgres and two databases created by an init snippet). Use one Postgres, two logical DBs:

```yaml
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: fleetflow
      POSTGRES_PASSWORD: fleetflow
      POSTGRES_MULTIPLE_DATABASES: booking,fleet
    ports: ["5432:5432"]
    volumes:
      - ./docker/postgres-init.sh:/docker-entrypoint-initdb.d/init.sh:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U fleetflow"]
      interval: 5s
      timeout: 3s
      retries: 10

  kafka:
    image: apache/kafka:3.9.0
    ports: ["9092:9092"]
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
    healthcheck:
      test: ["CMD-SHELL", "/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 10

  booking-service:
    build: ./booking-service
    depends_on:
      postgres: { condition: service_healthy }
      kafka: { condition: service_healthy }
    environment:
      SPRING_DATASOURCE_URL: jdbc:postgresql://postgres:5432/booking
      SPRING_KAFKA_BOOTSTRAP_SERVERS: kafka:9092
    ports: ["8080:8080"]

  fleet-service:
    build: ./fleet-service
    depends_on:
      postgres: { condition: service_healthy }
      kafka: { condition: service_healthy }
    environment:
      SPRING_DATASOURCE_URL: jdbc:postgresql://postgres:5432/fleet
      SPRING_KAFKA_BOOTSTRAP_SERVERS: kafka:9092
    ports: ["8081:8081"]
```

Create `docker/postgres-init.sh`:

```bash
#!/bin/bash
set -e
for db in $(echo "$POSTGRES_MULTIPLE_DATABASES" | tr ',' ' '); do
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" <<-EOSQL
    SELECT 'CREATE DATABASE $db' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '$db')\gexec
EOSQL
done
```

Make it executable: `chmod +x docker/postgres-init.sh`.

- [ ] **Step 6: Build both services**

Run: `mvn -q compile`
Expected: BUILD SUCCESS for all three modules.

Note: full app boot needs Postgres+Kafka; the compile step is the checkpoint here. Health is verified in Task 3 once a schema exists (`ddl-auto: validate` requires the Flyway table). Defer runtime health check to after Task 3.

- [ ] **Step 7: Commit**

```bash
git add booking-service fleet-service docker-compose.yml docker/
git commit -m "feat: two Spring Boot service skeletons and docker-compose stack"
```

---

## Task 3: Booking domain + Flyway schema + exclusion constraint + POST/GET

**Files:**
- Create: `booking-service/src/main/resources/db/migration/V1__init.sql`, `V2__seed_vehicles.sql`
- Create: `domain/Reservation.java`, `domain/ReservationStatus.java`, `repo/ReservationRepository.java`
- Create: `service/LockingStrategy.java`, `service/BookingService.java`
- Create: `web/dto/CreateBookingRequest.java`, `web/dto/BookingResponse.java`, `web/BookingController.java`
- Create: `error/ConflictException.java`, `error/NotFoundException.java`
- Create: `test/support/AbstractPostgresIT.java`, `test/BookingControllerIT.java`

**Interfaces:**
- Produces: `BookingService.book(long vehicleId, long customerId, Instant from, Instant to) -> Reservation` throwing `ConflictException` on overlap; `BookingService.get(long id) -> Reservation` throwing `NotFoundException`; `BookingService.cancel(long id)`. `Reservation` fields: `id, vehicleId, customerId, status, periodStart, periodEnd, version`. REST: `POST /api/v1/bookings` (201 `BookingResponse` / 409 / 400), `GET /api/v1/bookings/{id}` (200/404).

- [ ] **Step 1: Flyway V1 (exclusion constraint)**

Create `booking-service/src/main/resources/db/migration/V1__init.sql`:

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

CREATE INDEX idx_reservation_vehicle ON reservation (vehicle_id);
```

Create `V2__seed_vehicles.sql`:

```sql
-- Vehicles are implicit (referenced by id). Seed a fixed fleet for availability reads.
CREATE TABLE vehicle (
    id     BIGINT PRIMARY KEY,
    make   VARCHAR(50) NOT NULL,
    model  VARCHAR(50) NOT NULL
);

INSERT INTO vehicle (id, make, model) VALUES
    (1, 'Toyota', 'Corolla'),
    (2, 'BMW', '3 Series'),
    (3, 'Tesla', 'Model 3'),
    (4, 'Ford', 'Focus'),
    (5, 'Audi', 'A4');
```

- [ ] **Step 2: Entity + enum + repository**

Create `domain/ReservationStatus.java`:

```java
package com.fleetflow.booking.domain;

public enum ReservationStatus { CONFIRMED, CANCELLED, COMPLETED }
```

Create `domain/Reservation.java`. The `period` TSTZRANGE column is written/read as a raw string (`["2026-01-01 00:00+00","2026-01-02 00:00+00")`); map it with `columnDefinition = "tstzrange"` and Hibernate's `@JdbcTypeCode(SqlTypes.OTHER)` on a `String` field, with `Instant` start/end exposed via transient accessors. Simplest robust mapping:

```java
package com.fleetflow.booking.domain;

import jakarta.persistence.*;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.time.format.DateTimeFormatter;

@Entity
@Table(name = "reservation")
public class Reservation {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "vehicle_id", nullable = false)
    private Long vehicleId;

    @Column(name = "customer_id", nullable = false)
    private Long customerId;

    @Column(name = "period", columnDefinition = "tstzrange", nullable = false)
    @JdbcTypeCode(SqlTypes.OTHER)
    private String period;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    private ReservationStatus status;

    @Version
    @Column(name = "version", nullable = false)
    private Long version;

    @Column(name = "created_at", insertable = false, updatable = false)
    private Instant createdAt;

    protected Reservation() { }

    public Reservation(Long vehicleId, Long customerId, Instant start, Instant end,
                       ReservationStatus status) {
        this.vehicleId = vehicleId;
        this.customerId = customerId;
        this.period = toRange(start, end);
        this.status = status;
    }

    private static String toRange(Instant start, Instant end) {
        DateTimeFormatter f = DateTimeFormatter.ISO_INSTANT;
        return "[\"" + f.format(start) + "\",\"" + f.format(end) + "\")";
    }

    public Long getId() { return id; }
    public Long getVehicleId() { return vehicleId; }
    public Long getCustomerId() { return customerId; }
    public String getPeriod() { return period; }
    public ReservationStatus getStatus() { return status; }
    public void setStatus(ReservationStatus status) { this.status = status; }
    public Long getVersion() { return version; }
    public Instant getCreatedAt() { return createdAt; }
}
```

Create `repo/ReservationRepository.java`:

```java
package com.fleetflow.booking.repo;

import com.fleetflow.booking.domain.Reservation;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface ReservationRepository extends JpaRepository<Reservation, Long> {

    @Query(value = """
            SELECT * FROM reservation
            WHERE vehicle_id = :vehicleId
              AND status = 'CONFIRMED'
              AND period && tstzrange(:startTs, :endTs, '[)')
            """, nativeQuery = true)
    List<Reservation> findOverlapping(@Param("vehicleId") long vehicleId,
                                      @Param("startTs") String startTs,
                                      @Param("endTs") String endTs);

    // Pessimistic path: lock the vehicle row to serialise writers per vehicle.
    @Query(value = "SELECT id FROM vehicle WHERE id = :vehicleId FOR UPDATE",
           nativeQuery = true)
    Long lockVehicle(@Param("vehicleId") long vehicleId);
}
```

- [ ] **Step 3: Errors + strategy enum**

Create `error/ConflictException.java`:

```java
package com.fleetflow.booking.error;

public class ConflictException extends RuntimeException {
    public ConflictException(String message) { super(message); }
}
```

Create `error/NotFoundException.java`:

```java
package com.fleetflow.booking.error;

public class NotFoundException extends RuntimeException {
    public NotFoundException(String message) { super(message); }
}
```

Create `service/LockingStrategy.java`:

```java
package com.fleetflow.booking.service;

public enum LockingStrategy { EXCLUSION, PESSIMISTIC }
```

- [ ] **Step 4: Write the failing controller integration test**

Create `test/support/AbstractPostgresIT.java`:

```java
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
        // Kafka is stubbed off in slice tests that don't need it.
        r.add("spring.kafka.bootstrap-servers", () -> "localhost:59092");
        r.add("spring.autoconfigure.exclude",
                () -> "org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration");
    }
}
```

Create `test/BookingControllerIT.java`:

```java
package com.fleetflow.booking;

import com.fleetflow.booking.support.AbstractPostgresIT;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
class BookingControllerIT extends AbstractPostgresIT {

    @Autowired MockMvc mvc;

    @Test
    void createBooking_returns201_thenGetReturns200() throws Exception {
        String body = """
            {"vehicleId":1,"customerId":10,
             "from":"2026-09-01T10:00:00Z","to":"2026-09-01T12:00:00Z"}
            """;
        String location = mvc.perform(post("/api/v1/bookings")
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("CONFIRMED"))
                .andReturn().getResponse().getHeader("Location");

        mvc.perform(get(location))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.vehicleId").value(1));
    }

    @Test
    void overlappingBooking_returns409() throws Exception {
        String a = """
            {"vehicleId":2,"customerId":10,
             "from":"2026-09-02T10:00:00Z","to":"2026-09-02T12:00:00Z"}
            """;
        String b = """
            {"vehicleId":2,"customerId":11,
             "from":"2026-09-02T11:00:00Z","to":"2026-09-02T13:00:00Z"}
            """;
        mvc.perform(post("/api/v1/bookings").contentType(MediaType.APPLICATION_JSON).content(a))
                .andExpect(status().isCreated());
        mvc.perform(post("/api/v1/bookings").contentType(MediaType.APPLICATION_JSON).content(b))
                .andExpect(status().isConflict());
    }

    @Test
    void missingBooking_returns404() throws Exception {
        mvc.perform(get("/api/v1/bookings/999999")).andExpect(status().isNotFound());
    }
}
```

- [ ] **Step 5: Run the test — verify it fails**

Run: `mvn -q -pl booking-service test -Dtest=BookingControllerIT`
Expected: FAIL — controller/service beans not present (compilation or 404s).

- [ ] **Step 6: DTOs**

Create `web/dto/CreateBookingRequest.java`:

```java
package com.fleetflow.booking.web.dto;

import jakarta.validation.constraints.NotNull;
import java.time.Instant;

public record CreateBookingRequest(
        @NotNull Long vehicleId,
        @NotNull Long customerId,
        @NotNull Instant from,
        @NotNull Instant to) { }
```

Create `web/dto/BookingResponse.java`:

```java
package com.fleetflow.booking.web.dto;

import com.fleetflow.booking.domain.Reservation;
import java.time.Instant;

public record BookingResponse(long id, long vehicleId, long customerId,
                              String status, Instant createdAt) {
    public static BookingResponse from(Reservation r) {
        return new BookingResponse(r.getId(), r.getVehicleId(), r.getCustomerId(),
                r.getStatus().name(), r.getCreatedAt());
    }
}
```

- [ ] **Step 7: Booking service (both strategies)**

Create `service/BookingService.java`:

```java
package com.fleetflow.booking.service;

import com.fleetflow.booking.domain.Reservation;
import com.fleetflow.booking.domain.ReservationStatus;
import com.fleetflow.booking.error.ConflictException;
import com.fleetflow.booking.error.NotFoundException;
import com.fleetflow.booking.repo.ReservationRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.format.DateTimeFormatter;

@Service
public class BookingService {

    private final ReservationRepository repo;
    private final LockingStrategy strategy;

    public BookingService(ReservationRepository repo,
                          @Value("${booking.locking.strategy:EXCLUSION}") LockingStrategy strategy) {
        this.repo = repo;
        this.strategy = strategy;
    }

    @Transactional
    public Reservation book(long vehicleId, long customerId, Instant from, Instant to) {
        if (!from.isBefore(to)) {
            throw new IllegalArgumentException("from must be before to");
        }
        if (strategy == LockingStrategy.PESSIMISTIC) {
            repo.lockVehicle(vehicleId); // serialise writers for this vehicle
            String s = DateTimeFormatter.ISO_INSTANT.format(from);
            String e = DateTimeFormatter.ISO_INSTANT.format(to);
            if (!repo.findOverlapping(vehicleId, s, e).isEmpty()) {
                throw new ConflictException("Vehicle already booked for that window");
            }
        }
        Reservation r = new Reservation(vehicleId, customerId, from, to,
                ReservationStatus.CONFIRMED);
        try {
            return repo.saveAndFlush(r);
        } catch (DataIntegrityViolationException ex) {
            // EXCLUSION strategy: the exclusion constraint rejected the overlap.
            throw new ConflictException("Vehicle already booked for that window");
        }
    }

    @Transactional(readOnly = true)
    public Reservation get(long id) {
        return repo.findById(id)
                .orElseThrow(() -> new NotFoundException("Booking " + id + " not found"));
    }

    @Transactional
    public Reservation cancel(long id) {
        Reservation r = get(id);
        r.setStatus(ReservationStatus.CANCELLED);
        return repo.save(r);
    }
}
```

- [ ] **Step 8: Controller + exception handler**

Create `web/BookingController.java`:

```java
package com.fleetflow.booking.web;

import com.fleetflow.booking.domain.Reservation;
import com.fleetflow.booking.service.BookingService;
import com.fleetflow.booking.web.dto.BookingResponse;
import com.fleetflow.booking.web.dto.CreateBookingRequest;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;

@RestController
@RequestMapping("/api/v1/bookings")
public class BookingController {

    private final BookingService service;

    public BookingController(BookingService service) { this.service = service; }

    @PostMapping
    public ResponseEntity<BookingResponse> create(@Valid @RequestBody CreateBookingRequest req) {
        Reservation r = service.book(req.vehicleId(), req.customerId(), req.from(), req.to());
        return ResponseEntity.created(URI.create("/api/v1/bookings/" + r.getId()))
                .body(BookingResponse.from(r));
    }

    @GetMapping("/{id}")
    public BookingResponse get(@PathVariable long id) {
        return BookingResponse.from(service.get(id));
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> cancel(@PathVariable long id) {
        service.cancel(id);
        return ResponseEntity.noContent().build();
    }
}
```

Create `web/GlobalExceptionHandler.java`:

```java
package com.fleetflow.booking.web;

import com.fleetflow.booking.error.ConflictException;
import com.fleetflow.booking.error.NotFoundException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(ConflictException.class)
    public ProblemDetail conflict(ConflictException ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, ex.getMessage());
    }

    @ExceptionHandler(NotFoundException.class)
    public ProblemDetail notFound(NotFoundException ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
    }

    @ExceptionHandler({MethodArgumentNotValidException.class, IllegalArgumentException.class})
    public ProblemDetail badRequest(Exception ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, ex.getMessage());
    }
}
```

- [ ] **Step 9: Run the test — verify it passes**

Run: `mvn -q -pl booking-service test -Dtest=BookingControllerIT`
Expected: PASS (all 3 methods).

- [ ] **Step 10: Verify runtime health (deferred from Task 2)**

Run: `docker compose up -d postgres kafka && mvn -q -pl booking-service spring-boot:run &` then after startup `curl -s localhost:8080/actuator/health`
Expected: `{"status":"UP"}`. Stop the app afterward.

- [ ] **Step 11: Commit**

```bash
git add booking-service
git commit -m "feat: booking domain, exclusion-constraint schema, POST/GET endpoints"
```

---

## Task 4: ⭐ Concurrency test (N=200, both strategies)

**Files:**
- Create: `test/ConcurrentBookingExclusionIT.java`, `test/ConcurrentBookingPessimisticIT.java`

**Interfaces:**
- Consumes: `POST /api/v1/bookings`, `BookingService`, `ReservationRepository`.
- Produces: proof artifact — exactly 1 success, 199 conflicts, 1 CONFIRMED row, for each strategy.

- [ ] **Step 1: Write the exclusion-strategy concurrency test**

Create `test/ConcurrentBookingExclusionIT.java`:

```java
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
@TestPropertySource(properties = "booking.locking.strategy=EXCLUSION")
class ConcurrentBookingExclusionIT extends AbstractPostgresIT {

    static final int N = 200;

    @LocalServerPort int port;
    @Autowired ReservationRepository repo;

    @Test
    void concurrentBookingsForSameVehicle_onlyOneSucceeds() throws Exception {
        RestClient client = RestClient.create("http://localhost:" + port);
        String body = """
            {"vehicleId":3,"customerId":%d,
             "from":"2026-10-01T10:00:00Z","to":"2026-10-01T12:00:00Z"}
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
        long confirmed = repo.findOverlapping(3,
                "2026-10-01T10:00:00Z", "2026-10-01T12:00:00Z").size();
        assertThat(confirmed).isEqualTo(1);
    }
}
```

- [ ] **Step 2: Run it — expect PASS**

Run: `mvn -q -pl booking-service test -Dtest=ConcurrentBookingExclusionIT`
Expected: PASS. If `created > 1`, the constraint or flush timing is wrong — stop and investigate (do not weaken the assertion).

- [ ] **Step 3: Pessimistic variant**

Create `test/ConcurrentBookingPessimisticIT.java` — identical to Step 1 but class named `ConcurrentBookingPessimisticIT`, `@TestPropertySource(properties = "booking.locking.strategy=PESSIMISTIC")`, and use `vehicleId:4` and a distinct window (`2026-10-02T10:00:00Z`/`12:00:00Z`) so the two tests never collide if run together.

- [ ] **Step 4: Run it — expect PASS**

Run: `mvn -q -pl booking-service test -Dtest=ConcurrentBookingPessimisticIT`
Expected: PASS — exactly 1 created, 199 conflict.

- [ ] **Step 5: Commit**

```bash
git add booking-service/src/test
git commit -m "test: prove single-winner under 200 concurrent bookings (both strategies)"
```

---

## Task 5: Kafka producer (publish after commit)

**Files:**
- Create: `service/BookingCreatedEvent.java`, `kafka/BookingEventPublisher.java`
- Modify: `service/BookingService.java` (publish internal Spring event on confirm/cancel)
- Create: `test/support/AbstractKafkaPostgresIT.java`, `test/BookingEventPublishingIT.java`

**Interfaces:**
- Consumes: `EventEnvelope`, `BookingConfirmed`, `BookingCancelled` from common-events.
- Produces: after a committed booking, one record on topic `booking.events`, key = `vehicleId` (Long), value = `EventEnvelope<BookingConfirmed>` JSON.

- [ ] **Step 1: Internal domain event**

Create `service/BookingCreatedEvent.java`:

```java
package com.fleetflow.booking.service;

import com.fleetflow.events.BookingEvent;

/** Internal Spring application event; relayed to Kafka only after commit. */
public record BookingCreatedEvent(BookingEvent payload) { }
```

- [ ] **Step 2: Publish internal event from the service**

Modify `service/BookingService.java`: inject `ApplicationEventPublisher events` via the constructor. In `book(...)`, after a successful `saveAndFlush`, call
`events.publishEvent(new BookingCreatedEvent(new BookingConfirmed(r.getId(), r.getVehicleId(), from, to)));`
In `cancel(...)`, after save, publish `new BookingCreatedEvent(new BookingCancelled(r.getId(), r.getVehicleId()))`. Import `com.fleetflow.events.BookingConfirmed` / `BookingCancelled` and `org.springframework.context.ApplicationEventPublisher`.

- [ ] **Step 3: Kafka publisher listening after commit**

Create `kafka/BookingEventPublisher.java`:

```java
package com.fleetflow.booking.kafka;

import com.fleetflow.booking.service.BookingCreatedEvent;
import com.fleetflow.events.EventEnvelope;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

@Component
public class BookingEventPublisher {

    private final KafkaTemplate<Long, Object> kafka;
    private final String topic;

    public BookingEventPublisher(KafkaTemplate<Long, Object> kafka,
                                 @Value("${booking.kafka.topic}") String topic) {
        this.kafka = kafka;
        this.topic = topic;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onBookingCreated(BookingCreatedEvent event) {
        var envelope = EventEnvelope.of(event.payload());
        kafka.send(topic, event.payload().vehicleId(), envelope);
    }
}
```

- [ ] **Step 4: Topic with 3 partitions**

Create `config/KafkaTopicConfig.java` in booking-service:

```java
package com.fleetflow.booking.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {
    @Bean
    NewTopic bookingEvents(@Value("${booking.kafka.topic}") String topic) {
        return TopicBuilder.name(topic).partitions(3).replicas(1).build();
    }
}
```

- [ ] **Step 5: Write the failing publishing test**

Create `test/support/AbstractKafkaPostgresIT.java`:

```java
package com.fleetflow.booking.support;

import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
public abstract class AbstractKafkaPostgresIT {

    @Container @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16");

    @Container @ServiceConnection
    static KafkaContainer kafka =
            new KafkaContainer(DockerImageName.parse("apache/kafka:3.9.0"));
}
```

Create `test/BookingEventPublishingIT.java`:

```java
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
```

- [ ] **Step 6: Run it — verify pass**

Run: `mvn -q -pl booking-service test -Dtest=BookingEventPublishingIT`
Expected: PASS — record observed with key 5.

- [ ] **Step 7: Commit**

```bash
git add booking-service
git commit -m "feat: publish booking domain events to Kafka after commit"
```

---

## Task 6: fleet-service — idempotent consumer + availability projection + read API

**Files:**
- Create: `fleet-service/src/main/resources/db/migration/V1__init.sql`
- Create: `domain/VehicleAvailability.java`, `domain/ProcessedEvent.java`, `repo/VehicleAvailabilityRepository.java`, `repo/ProcessedEventRepository.java`
- Create: `service/ProjectionService.java`, `kafka/BookingEventConsumer.java`
- Create: `web/dto/VehicleView.java`, `web/dto/UtilisationView.java`, `web/FleetController.java`
- Create: `test/support/AbstractKafkaPostgresIT.java`, `test/IdempotentConsumerIT.java`

**Interfaces:**
- Consumes: `EventEnvelope<BookingEvent>` JSON from `booking.events`, key = vehicleId (Long).
- Produces: `GET /api/v1/fleet/vehicles` → `List<VehicleView>(long vehicleId, long activeBookings)`; `GET /api/v1/fleet/utilisation` → `List<UtilisationView>(long vehicleId, long totalConfirmed, long totalCancelled)`.

- [ ] **Step 1: Flyway schema**

Create `fleet-service/src/main/resources/db/migration/V1__init.sql`:

```sql
CREATE TABLE vehicle_availability (
    vehicle_id       BIGINT PRIMARY KEY,
    active_bookings  BIGINT NOT NULL DEFAULT 0,
    total_confirmed  BIGINT NOT NULL DEFAULT 0,
    total_cancelled  BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE processed_event (
    event_id     UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

- [ ] **Step 2: Entities + repositories**

Create `domain/VehicleAvailability.java` (`@Entity`, `@Id vehicleId`, `activeBookings`, `totalConfirmed`, `totalCancelled`, all `long`, with getters/setters and a no-arg + `(long vehicleId)` constructor). Create `domain/ProcessedEvent.java` (`@Entity`, `@Id UUID eventId`). Create `repo/VehicleAvailabilityRepository extends JpaRepository<VehicleAvailability, Long>` and `repo/ProcessedEventRepository extends JpaRepository<ProcessedEvent, UUID>`.

- [ ] **Step 3: Projection service**

Create `service/ProjectionService.java`:

```java
package com.fleetflow.fleet.service;

import com.fleetflow.events.*;
import com.fleetflow.fleet.domain.ProcessedEvent;
import com.fleetflow.fleet.domain.VehicleAvailability;
import com.fleetflow.fleet.repo.ProcessedEventRepository;
import com.fleetflow.fleet.repo.VehicleAvailabilityRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class ProjectionService {

    private final VehicleAvailabilityRepository availability;
    private final ProcessedEventRepository processed;

    public ProjectionService(VehicleAvailabilityRepository availability,
                             ProcessedEventRepository processed) {
        this.availability = availability;
        this.processed = processed;
    }

    /** Idempotent: dedupes on eventId so at-least-once redelivery is safe. */
    @Transactional
    public void apply(UUID eventId, BookingEvent event) {
        if (processed.existsById(eventId)) {
            return;
        }
        var va = availability.findById(event.vehicleId())
                .orElseGet(() -> new VehicleAvailability(event.vehicleId()));
        switch (event) {
            case BookingConfirmed c -> {
                va.setActiveBookings(va.getActiveBookings() + 1);
                va.setTotalConfirmed(va.getTotalConfirmed() + 1);
            }
            case BookingCancelled c -> {
                va.setActiveBookings(Math.max(0, va.getActiveBookings() - 1));
                va.setTotalCancelled(va.getTotalCancelled() + 1);
            }
            case BookingCompleted c ->
                    va.setActiveBookings(Math.max(0, va.getActiveBookings() - 1));
        }
        availability.save(va);
        processed.save(new ProcessedEvent(eventId));
    }
}
```

- [ ] **Step 4: Kafka consumer**

Create `kafka/BookingEventConsumer.java`:

```java
package com.fleetflow.fleet.kafka;

import com.fleetflow.events.BookingEvent;
import com.fleetflow.events.EventEnvelope;
import com.fleetflow.fleet.service.ProjectionService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class BookingEventConsumer {

    private final ProjectionService projection;

    public BookingEventConsumer(ProjectionService projection) {
        this.projection = projection;
    }

    @KafkaListener(topics = "${fleet.kafka.topic}", groupId = "fleet-service")
    public void onEvent(EventEnvelope<BookingEvent> envelope) {
        projection.apply(envelope.eventId(), envelope.payload());
    }
}
```

Note: JsonDeserializer needs the concrete type. Configure default type via `spring.kafka.consumer.properties.spring.json.value.default.type=com.fleetflow.events.EventEnvelope` in `application.yml`, and ensure polymorphic payload deserialization works by adding `@JsonTypeInfo`/`@JsonSubTypes` to `BookingEvent` in common-events (Step 4a).

- [ ] **Step 4a: Add Jackson polymorphic typing to BookingEvent**

Modify `common-events/.../BookingEvent.java` to annotate the sealed interface:

```java
package com.fleetflow.events;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
    @JsonSubTypes.Type(value = BookingConfirmed.class, name = "BookingConfirmed"),
    @JsonSubTypes.Type(value = BookingCancelled.class, name = "BookingCancelled"),
    @JsonSubTypes.Type(value = BookingCompleted.class, name = "BookingCompleted")
})
public sealed interface BookingEvent
        permits BookingConfirmed, BookingCancelled, BookingCompleted {
    long bookingId();
    long vehicleId();
}
```

Add `com.fasterxml.jackson.core:jackson-annotations` dependency to `common-events/pom.xml` (version from BOM). Then add to `fleet-service` `application.yml` under `spring.kafka.consumer.properties`: `spring.json.value.default.type: com.fleetflow.events.EventEnvelope`. Re-run booking-service `BookingEventPublishingIT` after this change to confirm the producer still serializes cleanly.

- [ ] **Step 5: Read API**

Create `web/dto/VehicleView.java` (`record VehicleView(long vehicleId, long activeBookings)`), `web/dto/UtilisationView.java` (`record UtilisationView(long vehicleId, long totalConfirmed, long totalCancelled)`), and `web/FleetController.java`:

```java
package com.fleetflow.fleet.web;

import com.fleetflow.fleet.repo.VehicleAvailabilityRepository;
import com.fleetflow.fleet.web.dto.UtilisationView;
import com.fleetflow.fleet.web.dto.VehicleView;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/v1/fleet")
public class FleetController {

    private final VehicleAvailabilityRepository repo;

    public FleetController(VehicleAvailabilityRepository repo) { this.repo = repo; }

    @GetMapping("/vehicles")
    public List<VehicleView> vehicles() {
        return repo.findAll().stream()
                .map(v -> new VehicleView(v.getVehicleId(), v.getActiveBookings()))
                .toList();
    }

    @GetMapping("/utilisation")
    public List<UtilisationView> utilisation() {
        return repo.findAll().stream()
                .map(v -> new UtilisationView(v.getVehicleId(),
                        v.getTotalConfirmed(), v.getTotalCancelled()))
                .toList();
    }
}
```

- [ ] **Step 6: Write the failing idempotency test**

Create `fleet-service` `test/support/AbstractKafkaPostgresIT.java` (same shape as booking-service's Kafka base — Postgres + Kafka Testcontainers with `@ServiceConnection`). Create `test/IdempotentConsumerIT.java`:

```java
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
```

- [ ] **Step 7: Run it — verify pass**

Run: `mvn -q -pl fleet-service test -Dtest=IdempotentConsumerIT`
Expected: PASS — counts stay at 1 despite double apply.

- [ ] **Step 8: Commit**

```bash
git add fleet-service common-events
git commit -m "feat: fleet-service idempotent consumer and availability projection"
```

---

## Task 7: Availability endpoint on booking-service + OpenAPI + end-to-end wiring

**Files:**
- Create: `web/dto/AvailabilityResponse.java`, `web/VehicleAvailabilityController.java` (booking-service)
- Create: `config/OpenApiConfig.java` in both services

**Interfaces:**
- Produces: `GET /api/v1/vehicles/{id}/availability?from=&to=` → `AvailabilityResponse(long vehicleId, Instant from, Instant to, boolean available)`.

- [ ] **Step 1: Write failing availability test**

Add to `BookingControllerIT.java` a test: book vehicle 1 for a window, then `GET /api/v1/vehicles/1/availability?from=...&to=...` overlapping that window → `available:false`; a non-overlapping window → `available:true`.

```java
@Test
void availabilityReflectsBookings() throws Exception {
    String body = """
        {"vehicleId":1,"customerId":10,
         "from":"2026-09-10T10:00:00Z","to":"2026-09-10T12:00:00Z"}
        """;
    mvc.perform(post("/api/v1/bookings").contentType(MediaType.APPLICATION_JSON).content(body))
            .andExpect(status().isCreated());
    mvc.perform(get("/api/v1/vehicles/1/availability")
                    .param("from","2026-09-10T11:00:00Z").param("to","2026-09-10T13:00:00Z"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.available").value(false));
    mvc.perform(get("/api/v1/vehicles/1/availability")
                    .param("from","2026-09-11T10:00:00Z").param("to","2026-09-11T12:00:00Z"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.available").value(true));
}
```

- [ ] **Step 2: Run — verify fail (404, no endpoint)**

Run: `mvn -q -pl booking-service test -Dtest=BookingControllerIT#availabilityReflectsBookings`
Expected: FAIL.

- [ ] **Step 3: Implement availability endpoint**

Create `web/dto/AvailabilityResponse.java`:

```java
package com.fleetflow.booking.web.dto;

import java.time.Instant;

public record AvailabilityResponse(long vehicleId, Instant from, Instant to,
                                   boolean available) { }
```

Create `web/VehicleAvailabilityController.java`:

```java
package com.fleetflow.booking.web;

import com.fleetflow.booking.repo.ReservationRepository;
import com.fleetflow.booking.web.dto.AvailabilityResponse;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.time.format.DateTimeFormatter;

@RestController
@RequestMapping("/api/v1/vehicles")
public class VehicleAvailabilityController {

    private final ReservationRepository repo;

    public VehicleAvailabilityController(ReservationRepository repo) { this.repo = repo; }

    @GetMapping("/{id}/availability")
    public AvailabilityResponse availability(
            @PathVariable long id,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to) {
        String s = DateTimeFormatter.ISO_INSTANT.format(from);
        String e = DateTimeFormatter.ISO_INSTANT.format(to);
        boolean free = repo.findOverlapping(id, s, e).isEmpty();
        return new AvailabilityResponse(id, from, to, free);
    }
}
```

- [ ] **Step 4: Run — verify pass**

Run: `mvn -q -pl booking-service test -Dtest=BookingControllerIT`
Expected: PASS.

- [ ] **Step 5: OpenAPI config both services**

Create `config/OpenApiConfig.java` in booking-service (and an analogous one in fleet-service, package `com.fleetflow.fleet.config`):

```java
package com.fleetflow.booking.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {
    @Bean
    OpenAPI api() {
        return new OpenAPI().info(new Info()
                .title("FleetFlow booking-service")
                .version("v1")
                .description("Vehicle rental reservations with double-booking prevention"));
    }
}
```

- [ ] **Step 6: Commit**

```bash
git add booking-service fleet-service
git commit -m "feat: availability endpoint and OpenAPI docs"
```

---

## Task 8: Dockerfiles + full-stack smoke + README + CI

**Files:**
- Create: `booking-service/Dockerfile`, `fleet-service/Dockerfile`
- Create: `.github/workflows/ci.yml`
- Create: `README.md`

**Interfaces:**
- Produces: `docker compose up` brings the full stack green; CI builds + tests on push.

- [ ] **Step 1: Dockerfiles (multi-stage)**

Create `booking-service/Dockerfile`:

```dockerfile
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY common-events/pom.xml common-events/pom.xml
COPY booking-service/pom.xml booking-service/pom.xml
COPY fleet-service/pom.xml fleet-service/pom.xml
RUN mvn -q -pl common-events,booking-service -am -o dependency:go-offline || true
COPY common-events common-events
COPY booking-service booking-service
RUN mvn -q -pl booking-service -am -DskipTests package

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /src/booking-service/target/booking-service-0.1.0.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java","-jar","app.jar"]
```

Note: build context must be the repo root. In `docker-compose.yml`, change each service's build to:
```yaml
    build:
      context: .
      dockerfile: booking-service/Dockerfile
```
(and `fleet-service/Dockerfile` respectively). Update Task 2's compose accordingly. Create `fleet-service/Dockerfile` analogously (fleet-service artifact, port 8081).

- [ ] **Step 2: Full-stack smoke test (manual)**

Run:
```bash
docker compose up -d --build
# wait for health
until curl -sf localhost:8080/actuator/health >/dev/null; do sleep 2; done
until curl -sf localhost:8081/actuator/health >/dev/null; do sleep 2; done
# create a booking
curl -si -X POST localhost:8080/api/v1/bookings -H 'Content-Type: application/json' \
  -d '{"vehicleId":3,"customerId":1,"from":"2027-01-01T10:00:00Z","to":"2027-01-01T12:00:00Z"}'
# duplicate → 409
curl -si -X POST localhost:8080/api/v1/bookings -H 'Content-Type: application/json' \
  -d '{"vehicleId":3,"customerId":2,"from":"2027-01-01T11:00:00Z","to":"2027-01-01T13:00:00Z"}'
# projection updated on fleet-service
sleep 3 && curl -s localhost:8081/api/v1/fleet/vehicles
```
Expected: first POST 201, second 409, fleet vehicles shows vehicle 3 with `activeBookings:1`. Then `docker compose down`.

- [ ] **Step 3: GitHub Actions CI**

Create `.github/workflows/ci.yml`:

```yaml
name: build
on:
  push:
  pull_request:
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-java@v4
        with:
          distribution: temurin
          java-version: '21'
          cache: maven
      - name: Build and test
        run: mvn -B verify
```

Note: Testcontainers needs Docker, which is available on `ubuntu-latest` runners by default.

- [ ] **Step 4: README**

Create `README.md` with: one-paragraph problem statement leading with double-booking; Mermaid architecture diagram; `docker compose up` instructions; a **"How double-booking is prevented"** section containing the exclusion-constraint SQL, the EXCLUSION-vs-PESSIMISTIC tradeoff, and the N=200 concurrency-test result; sample `curl` calls showing 201 and 409. Mermaid diagram:

````markdown
```mermaid
flowchart LR
    client([HTTP client]) -->|POST /api/v1/bookings| booking[booking-service :8080]
    booking -->|reservation + exclusion constraint| pg[(PostgreSQL)]
    booking -->|booking.events keyed by vehicleId| kafka{{Kafka}}
    kafka --> fleet[fleet-service :8081]
    fleet -->|availability projection| fleetdb[(PostgreSQL)]
    fleet -->|GET /api/v1/fleet/vehicles| client
```
````

- [ ] **Step 5: Full build + test gate**

Run: `mvn -q verify`
Expected: BUILD SUCCESS, all IT tests green (Docker must be running for Testcontainers).

- [ ] **Step 6: Commit**

```bash
git add Dockerfile booking-service/Dockerfile fleet-service/Dockerfile .github README.md docker-compose.yml
git commit -m "feat: dockerfiles, github actions ci, and project readme"
```

---

## Task 9: Publish to GitHub + parent-repo ignore

**Files:**
- Modify: parent `CSE-Projects` `.gitignore` (add `My-Projects/FleetFlow/`)

- [ ] **Step 1: Create the remote and push**

Run:
```bash
gh repo create fleetflow --public --source=. --remote=origin \
  --description "Vehicle rental reservation service — double-booking prevention with a Postgres exclusion constraint, proven under 200 concurrent requests; event-driven availability projection over Kafka." \
  --push
```
Expected: repo at `github.com/jmanoj0905/fleetflow`, `main` pushed.

- [ ] **Step 2: Prevent the parent monorepo from tracking FleetFlow**

The parent repo (`CSE-Projects`) already treats `FleetFlow/` as an untracked nested repo. Add an ignore in the parent so it stays out (same pattern as KAIROS). From the parent repo root, append `My-Projects/FleetFlow/` to its `.gitignore`. Do NOT commit anything else in the parent. (This step touches the parent repo — confirm with the user before committing there.)

- [ ] **Step 3: Verify authorship of the whole history**

Run: `git log --format='%an <%ae> | %s'`
Expected: every line `Manoj <jmanoj0905@gmail.com>`, no `Co-Authored-By`, no "Generated with" trailers.

---

## Self-Review Notes

- **Spec coverage:** exclusion constraint (T3), pessimistic lock + `@Version` (T3 entity + service), N=200 test both strategies (T4), Kafka keyed by vehicleId + 3 partitions (T5), idempotent consumer (T6), Testcontainers real PG+Kafka (T3/T5/T6), DTOs + `@RestControllerAdvice` (T3), availability + fleet endpoints (T6/T7), OpenAPI (T7), Actuator (T2), Compose one-command (T2/T8), CI (T8), README with required sections (T8), sole-author history + GitHub publish (all commits + T9). Stretch (outbox/redis/load) intentionally omitted per spec.
- **Author rule** enforced at every commit step (no co-author trailer) and audited in T9 Step 3.
- **No SIXT** anywhere in tracked files; the local brief is gitignored.

package com.fleetflow.booking.domain;

import jakarta.persistence.*;
import org.hibernate.annotations.Generated;
import org.hibernate.annotations.JdbcType;
import org.hibernate.generator.EventType;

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
    @JdbcType(TstzRangeJdbcType.class)
    private String period;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    private ReservationStatus status;

    @Version
    @Column(name = "version", nullable = false)
    private Long version;

    @Generated(event = EventType.INSERT)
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

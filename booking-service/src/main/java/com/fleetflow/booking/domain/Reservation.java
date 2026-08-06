package com.fleetflow.booking.domain;

import jakarta.persistence.*;
import org.hibernate.annotations.JdbcType;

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

    public Instant getPeriodStart() {
        if (period == null) return null;
        // Format: ["<start>","<end>")
        // Extract substring between first pair of quotes
        int start = period.indexOf('"') + 1;
        int end = period.indexOf('"', start);
        return Instant.parse(period.substring(start, end));
    }

    public Instant getPeriodEnd() {
        if (period == null) return null;
        // Format: ["<start>","<end>")
        // Extract substring between second pair of quotes
        int firstQuote = period.indexOf('"');
        int secondQuote = period.indexOf('"', firstQuote + 1);
        int thirdQuote = period.indexOf('"', secondQuote + 1);
        int fourthQuote = period.indexOf('"', thirdQuote + 1);
        return Instant.parse(period.substring(thirdQuote + 1, fourthQuote));
    }
}

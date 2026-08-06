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

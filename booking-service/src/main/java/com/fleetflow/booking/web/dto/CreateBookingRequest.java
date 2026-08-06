package com.fleetflow.booking.web.dto;

import jakarta.validation.constraints.NotNull;
import java.time.Instant;

public record CreateBookingRequest(
        @NotNull Long vehicleId,
        @NotNull Long customerId,
        @NotNull Instant from,
        @NotNull Instant to) { }

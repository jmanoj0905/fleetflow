package com.fleetflow.booking.web.dto;

import java.time.Instant;

public record AvailabilityResponse(long vehicleId, Instant from, Instant to,
                                   boolean available) { }

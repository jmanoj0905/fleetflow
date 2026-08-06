package com.fleetflow.events;

import java.time.Instant;

public record BookingConfirmed(long bookingId, long vehicleId,
                               Instant periodStart, Instant periodEnd)
        implements BookingEvent {}

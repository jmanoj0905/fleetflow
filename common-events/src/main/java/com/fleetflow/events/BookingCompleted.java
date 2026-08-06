package com.fleetflow.events;

public record BookingCompleted(long bookingId, long vehicleId)
        implements BookingEvent {}

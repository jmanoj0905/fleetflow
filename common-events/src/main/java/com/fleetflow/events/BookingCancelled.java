package com.fleetflow.events;

public record BookingCancelled(long bookingId, long vehicleId)
        implements BookingEvent {}

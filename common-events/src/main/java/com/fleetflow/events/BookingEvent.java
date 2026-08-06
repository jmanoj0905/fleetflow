package com.fleetflow.events;

public sealed interface BookingEvent
        permits BookingConfirmed, BookingCancelled, BookingCompleted {
    long bookingId();
    long vehicleId();
}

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

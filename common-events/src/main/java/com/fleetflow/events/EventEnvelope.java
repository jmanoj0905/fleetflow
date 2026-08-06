package com.fleetflow.events;

import java.time.Instant;
import java.util.UUID;

public record EventEnvelope<T extends BookingEvent>(
        UUID eventId, int schemaVersion, Instant occurredAt, T payload) {

    public static final int CURRENT_SCHEMA_VERSION = 1;

    public static <T extends BookingEvent> EventEnvelope<T> of(T payload) {
        return new EventEnvelope<>(UUID.randomUUID(), CURRENT_SCHEMA_VERSION,
                Instant.now(), payload);
    }
}

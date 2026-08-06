package com.fleetflow.booking.service;

import com.fleetflow.events.BookingEvent;

/** Internal Spring application event; relayed to Kafka only after commit. */
public record BookingCreatedEvent(BookingEvent payload) { }

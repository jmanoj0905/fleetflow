package com.fleetflow.fleet.kafka;

import com.fleetflow.events.BookingEvent;
import com.fleetflow.events.EventEnvelope;
import com.fleetflow.fleet.service.ProjectionService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class BookingEventConsumer {

    private final ProjectionService projection;

    public BookingEventConsumer(ProjectionService projection) {
        this.projection = projection;
    }

    @KafkaListener(topics = "${fleet.kafka.topic}", groupId = "fleet-service")
    public void onEvent(EventEnvelope<BookingEvent> envelope) {
        projection.apply(envelope.eventId(), envelope.payload());
    }
}

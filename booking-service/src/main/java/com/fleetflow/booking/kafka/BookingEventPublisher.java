package com.fleetflow.booking.kafka;

import com.fleetflow.booking.service.BookingCreatedEvent;
import com.fleetflow.events.EventEnvelope;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

@Component
public class BookingEventPublisher {

    private final KafkaTemplate<Long, Object> kafka;
    private final String topic;

    public BookingEventPublisher(KafkaTemplate<Long, Object> kafka,
                                 @Value("${booking.kafka.topic}") String topic) {
        this.kafka = kafka;
        this.topic = topic;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onBookingCreated(BookingCreatedEvent event) {
        var envelope = EventEnvelope.of(event.payload());
        kafka.send(topic, event.payload().vehicleId(), envelope);
    }
}

package com.fleetflow.fleet.service;

import com.fleetflow.events.BookingCancelled;
import com.fleetflow.events.BookingCompleted;
import com.fleetflow.events.BookingConfirmed;
import com.fleetflow.events.BookingEvent;
import com.fleetflow.fleet.domain.ProcessedEvent;
import com.fleetflow.fleet.domain.VehicleAvailability;
import com.fleetflow.fleet.repo.ProcessedEventRepository;
import com.fleetflow.fleet.repo.VehicleAvailabilityRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class ProjectionService {

    private final VehicleAvailabilityRepository availability;
    private final ProcessedEventRepository processed;

    public ProjectionService(VehicleAvailabilityRepository availability,
                             ProcessedEventRepository processed) {
        this.availability = availability;
        this.processed = processed;
    }

    /** Idempotent: dedupes on eventId so at-least-once redelivery is safe. */
    @Transactional
    public void apply(UUID eventId, BookingEvent event) {
        if (processed.existsById(eventId)) {
            return;
        }
        var va = availability.findById(event.vehicleId())
                .orElseGet(() -> new VehicleAvailability(event.vehicleId()));
        switch (event) {
            case BookingConfirmed c -> {
                va.setActiveBookings(va.getActiveBookings() + 1);
                va.setTotalConfirmed(va.getTotalConfirmed() + 1);
            }
            case BookingCancelled c -> {
                va.setActiveBookings(Math.max(0, va.getActiveBookings() - 1));
                va.setTotalCancelled(va.getTotalCancelled() + 1);
            }
            case BookingCompleted c ->
                    va.setActiveBookings(Math.max(0, va.getActiveBookings() - 1));
        }
        availability.save(va);
        processed.save(new ProcessedEvent(eventId));
    }
}

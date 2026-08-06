package com.fleetflow.booking.service;

import com.fleetflow.booking.domain.Reservation;
import com.fleetflow.booking.domain.ReservationStatus;
import com.fleetflow.booking.error.ConflictException;
import com.fleetflow.booking.error.NotFoundException;
import com.fleetflow.booking.repo.ReservationRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.format.DateTimeFormatter;

@Service
public class BookingService {

    private final ReservationRepository repo;
    private final LockingStrategy strategy;

    public BookingService(ReservationRepository repo,
                          @Value("${booking.locking.strategy:EXCLUSION}") LockingStrategy strategy) {
        this.repo = repo;
        this.strategy = strategy;
    }

    @Transactional
    public Reservation book(long vehicleId, long customerId, Instant from, Instant to) {
        if (!from.isBefore(to)) {
            throw new IllegalArgumentException("from must be before to");
        }
        if (strategy == LockingStrategy.PESSIMISTIC) {
            repo.lockVehicle(vehicleId); // serialise writers for this vehicle
            String s = DateTimeFormatter.ISO_INSTANT.format(from);
            String e = DateTimeFormatter.ISO_INSTANT.format(to);
            if (!repo.findOverlapping(vehicleId, s, e).isEmpty()) {
                throw new ConflictException("Vehicle already booked for that window");
            }
        }
        Reservation r = new Reservation(vehicleId, customerId, from, to,
                ReservationStatus.CONFIRMED);
        try {
            return repo.saveAndFlush(r);
        } catch (DataIntegrityViolationException ex) {
            // EXCLUSION strategy: the exclusion constraint rejected the overlap.
            throw new ConflictException("Vehicle already booked for that window");
        }
    }

    @Transactional(readOnly = true)
    public Reservation get(long id) {
        return repo.findById(id)
                .orElseThrow(() -> new NotFoundException("Booking " + id + " not found"));
    }

    @Transactional
    public Reservation cancel(long id) {
        Reservation r = get(id);
        r.setStatus(ReservationStatus.CANCELLED);
        return repo.save(r);
    }
}

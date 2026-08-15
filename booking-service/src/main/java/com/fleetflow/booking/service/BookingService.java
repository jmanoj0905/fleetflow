package com.fleetflow.booking.service;

import com.fleetflow.booking.domain.Reservation;
import com.fleetflow.booking.domain.ReservationStatus;
import com.fleetflow.booking.error.ConflictException;
import com.fleetflow.booking.error.NotFoundException;
import com.fleetflow.booking.repo.ReservationRepository;
import com.fleetflow.events.BookingCancelled;
import com.fleetflow.events.BookingConfirmed;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

@Service
public class BookingService {

    private final ReservationRepository repo;
    private final ApplicationEventPublisher events;

    public BookingService(ReservationRepository repo, ApplicationEventPublisher events) {
        this.repo = repo;
        this.events = events;
    }

    @Transactional
    public Reservation book(long vehicleId, long customerId, Instant from, Instant to) {
        if (!from.isBefore(to)) {
            throw new IllegalArgumentException("from must be before to");
        }
        Reservation r = new Reservation(vehicleId, customerId, from, to,
                ReservationStatus.CONFIRMED);
        try {
            Reservation saved = repo.saveAndFlush(r);
            events.publishEvent(new BookingCreatedEvent(
                    new BookingConfirmed(saved.getId(), saved.getVehicleId(), from, to)));
            return saved;
        } catch (DataIntegrityViolationException ex) {
            // The exclusion constraint rejected the overlap.
            throw new ConflictException("Vehicle already booked for that window");
        } catch (ConcurrencyFailureException ex) {
            // Postgres can raise 40P01 "deadlock detected ... while checking
            // exclusion constraint" when two overlapping inserts race, which
            // Spring maps to CannotAcquireLockException (a
            // ConcurrencyFailureException), not DataIntegrityViolationException.
            // A deadlock during the exclusion check means a competing
            // overlapping booking won the race, so this is semantically a
            // conflict too.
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
        Reservation saved = repo.save(r);
        events.publishEvent(new BookingCreatedEvent(
                new BookingCancelled(saved.getId(), saved.getVehicleId())));
        return saved;
    }
}

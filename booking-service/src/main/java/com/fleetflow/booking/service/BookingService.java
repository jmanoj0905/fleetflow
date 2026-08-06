package com.fleetflow.booking.service;

import com.fleetflow.booking.domain.Reservation;
import com.fleetflow.booking.domain.ReservationStatus;
import com.fleetflow.booking.error.ConflictException;
import com.fleetflow.booking.error.NotFoundException;
import com.fleetflow.booking.repo.ReservationRepository;
import com.fleetflow.events.BookingCancelled;
import com.fleetflow.events.BookingConfirmed;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.format.DateTimeFormatter;

@Service
public class BookingService {

    private final ReservationRepository repo;
    private final LockingStrategy strategy;
    private final ApplicationEventPublisher events;

    public BookingService(ReservationRepository repo,
                          @Value("${booking.locking.strategy:EXCLUSION}") LockingStrategy strategy,
                          ApplicationEventPublisher events) {
        this.repo = repo;
        this.strategy = strategy;
        this.events = events;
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
            Reservation saved = repo.saveAndFlush(r);
            events.publishEvent(new BookingCreatedEvent(
                    new BookingConfirmed(saved.getId(), saved.getVehicleId(), from, to)));
            return saved;
        } catch (DataIntegrityViolationException ex) {
            // EXCLUSION strategy: the exclusion constraint rejected the overlap.
            throw new ConflictException("Vehicle already booked for that window");
        } catch (ConcurrencyFailureException ex) {
            // EXCLUSION strategy only: Postgres can raise 40P01 "deadlock
            // detected ... while checking exclusion constraint" when two
            // overlapping inserts race, which Spring maps to
            // CannotAcquireLockException (a ConcurrencyFailureException), not
            // DataIntegrityViolationException. A deadlock during the exclusion
            // check means a competing overlapping booking won the race, so
            // this is semantically a conflict too. Under PESSIMISTIC, writers
            // are already serialised by repo.lockVehicle(), so a
            // ConcurrencyFailureException here is an unrelated transient
            // failure, not a booking conflict — let it propagate.
            if (strategy == LockingStrategy.PESSIMISTIC) {
                throw ex;
            }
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

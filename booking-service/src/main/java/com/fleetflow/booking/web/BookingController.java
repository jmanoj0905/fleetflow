package com.fleetflow.booking.web;

import com.fleetflow.booking.domain.Reservation;
import com.fleetflow.booking.service.BookingService;
import com.fleetflow.booking.web.dto.BookingResponse;
import com.fleetflow.booking.web.dto.CreateBookingRequest;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;

@RestController
@RequestMapping("/api/v1/bookings")
public class BookingController {

    private final BookingService service;

    public BookingController(BookingService service) { this.service = service; }

    @PostMapping
    public ResponseEntity<BookingResponse> create(@Valid @RequestBody CreateBookingRequest req) {
        Reservation r = service.book(req.vehicleId(), req.customerId(), req.from(), req.to());
        return ResponseEntity.created(URI.create("/api/v1/bookings/" + r.getId()))
                .body(BookingResponse.from(r));
    }

    @GetMapping("/{id}")
    public BookingResponse get(@PathVariable long id) {
        return BookingResponse.from(service.get(id));
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> cancel(@PathVariable long id) {
        service.cancel(id);
        return ResponseEntity.noContent().build();
    }
}

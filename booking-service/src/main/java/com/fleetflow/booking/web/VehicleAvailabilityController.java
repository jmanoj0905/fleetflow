package com.fleetflow.booking.web;

import com.fleetflow.booking.repo.ReservationRepository;
import com.fleetflow.booking.web.dto.AvailabilityResponse;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.time.format.DateTimeFormatter;

@RestController
@RequestMapping("/api/v1/vehicles")
public class VehicleAvailabilityController {

    private final ReservationRepository repo;

    public VehicleAvailabilityController(ReservationRepository repo) { this.repo = repo; }

    @GetMapping("/{id}/availability")
    public AvailabilityResponse availability(
            @PathVariable long id,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to) {
        String s = DateTimeFormatter.ISO_INSTANT.format(from);
        String e = DateTimeFormatter.ISO_INSTANT.format(to);
        boolean free = repo.findOverlapping(id, s, e).isEmpty();
        return new AvailabilityResponse(id, from, to, free);
    }
}

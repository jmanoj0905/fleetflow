package com.fleetflow.fleet.web;

import com.fleetflow.fleet.repo.VehicleAvailabilityRepository;
import com.fleetflow.fleet.web.dto.UtilisationView;
import com.fleetflow.fleet.web.dto.VehicleView;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/v1/fleet")
public class FleetController {

    private final VehicleAvailabilityRepository repo;

    public FleetController(VehicleAvailabilityRepository repo) { this.repo = repo; }

    @GetMapping("/vehicles")
    public List<VehicleView> vehicles() {
        return repo.findAll().stream()
                .map(v -> new VehicleView(v.getVehicleId(), v.getActiveBookings()))
                .toList();
    }

    @GetMapping("/utilisation")
    public List<UtilisationView> utilisation() {
        return repo.findAll().stream()
                .map(v -> new UtilisationView(v.getVehicleId(),
                        v.getTotalConfirmed(), v.getTotalCancelled()))
                .toList();
    }
}

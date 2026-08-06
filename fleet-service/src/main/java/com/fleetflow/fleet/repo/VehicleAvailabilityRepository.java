package com.fleetflow.fleet.repo;

import com.fleetflow.fleet.domain.VehicleAvailability;
import org.springframework.data.jpa.repository.JpaRepository;

public interface VehicleAvailabilityRepository extends JpaRepository<VehicleAvailability, Long> {
}

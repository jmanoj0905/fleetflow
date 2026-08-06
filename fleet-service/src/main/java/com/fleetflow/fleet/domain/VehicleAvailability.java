package com.fleetflow.fleet.domain;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;

@Entity
public class VehicleAvailability {

    @Id
    private long vehicleId;

    private long activeBookings;
    private long totalConfirmed;
    private long totalCancelled;

    public VehicleAvailability() {
    }

    public VehicleAvailability(long vehicleId) {
        this.vehicleId = vehicleId;
    }

    public long getVehicleId() {
        return vehicleId;
    }

    public void setVehicleId(long vehicleId) {
        this.vehicleId = vehicleId;
    }

    public long getActiveBookings() {
        return activeBookings;
    }

    public void setActiveBookings(long activeBookings) {
        this.activeBookings = activeBookings;
    }

    public long getTotalConfirmed() {
        return totalConfirmed;
    }

    public void setTotalConfirmed(long totalConfirmed) {
        this.totalConfirmed = totalConfirmed;
    }

    public long getTotalCancelled() {
        return totalCancelled;
    }

    public void setTotalCancelled(long totalCancelled) {
        this.totalCancelled = totalCancelled;
    }
}

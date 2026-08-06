package com.fleetflow.booking.repo;

import com.fleetflow.booking.domain.Reservation;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface ReservationRepository extends JpaRepository<Reservation, Long> {

    @Query(value = """
            SELECT * FROM reservation
            WHERE vehicle_id = :vehicleId
              AND status = 'CONFIRMED'
              AND period && tstzrange(CAST(:startTs AS timestamptz), CAST(:endTs AS timestamptz), '[)')
            """, nativeQuery = true)
    List<Reservation> findOverlapping(@Param("vehicleId") long vehicleId,
                                      @Param("startTs") String startTs,
                                      @Param("endTs") String endTs);

    // Pessimistic path: lock the vehicle row to serialise writers per vehicle.
    @Query(value = "SELECT id FROM vehicle WHERE id = :vehicleId FOR UPDATE",
           nativeQuery = true)
    Long lockVehicle(@Param("vehicleId") long vehicleId);
}

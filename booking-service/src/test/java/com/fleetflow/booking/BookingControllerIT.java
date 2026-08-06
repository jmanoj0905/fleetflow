package com.fleetflow.booking;

import com.fleetflow.booking.support.AbstractPostgresIT;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
class BookingControllerIT extends AbstractPostgresIT {

    @Autowired MockMvc mvc;

    @Test
    void createBooking_returns201_thenGetReturns200() throws Exception {
        String body = """
            {"vehicleId":1,"customerId":10,
             "from":"2026-09-01T10:00:00Z","to":"2026-09-01T12:00:00Z"}
            """;
        String location = mvc.perform(post("/api/v1/bookings")
                        .contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("CONFIRMED"))
                .andExpect(jsonPath("$.createdAt").isNotEmpty())
                .andReturn().getResponse().getHeader("Location");

        mvc.perform(get(location))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.vehicleId").value(1));
    }

    @Test
    void overlappingBooking_returns409() throws Exception {
        String a = """
            {"vehicleId":2,"customerId":10,
             "from":"2026-09-02T10:00:00Z","to":"2026-09-02T12:00:00Z"}
            """;
        String b = """
            {"vehicleId":2,"customerId":11,
             "from":"2026-09-02T11:00:00Z","to":"2026-09-02T13:00:00Z"}
            """;
        mvc.perform(post("/api/v1/bookings").contentType(MediaType.APPLICATION_JSON).content(a))
                .andExpect(status().isCreated());
        mvc.perform(post("/api/v1/bookings").contentType(MediaType.APPLICATION_JSON).content(b))
                .andExpect(status().isConflict());
    }

    @Test
    void missingBooking_returns404() throws Exception {
        mvc.perform(get("/api/v1/bookings/999999")).andExpect(status().isNotFound());
    }

    @Test
    void availabilityReflectsBookings() throws Exception {
        String body = """
            {"vehicleId":1,"customerId":10,
             "from":"2026-09-10T10:00:00Z","to":"2026-09-10T12:00:00Z"}
            """;
        mvc.perform(post("/api/v1/bookings").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isCreated());
        mvc.perform(get("/api/v1/vehicles/1/availability")
                        .param("from","2026-09-10T11:00:00Z").param("to","2026-09-10T13:00:00Z"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.available").value(false));
        mvc.perform(get("/api/v1/vehicles/1/availability")
                        .param("from","2026-09-11T10:00:00Z").param("to","2026-09-11T12:00:00Z"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.available").value(true));
    }
}

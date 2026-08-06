CREATE TABLE vehicle_availability (
    vehicle_id       BIGINT PRIMARY KEY,
    active_bookings  BIGINT NOT NULL DEFAULT 0,
    total_confirmed  BIGINT NOT NULL DEFAULT 0,
    total_cancelled  BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE processed_event (
    event_id     UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

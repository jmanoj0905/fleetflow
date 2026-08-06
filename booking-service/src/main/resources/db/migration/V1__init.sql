CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE reservation (
    id           BIGSERIAL   PRIMARY KEY,
    vehicle_id   BIGINT      NOT NULL,
    customer_id  BIGINT      NOT NULL,
    period       TSTZRANGE   NOT NULL,
    status       VARCHAR(20) NOT NULL,
    version      BIGINT      NOT NULL DEFAULT 0,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT no_overlapping_active_booking
        EXCLUDE USING gist (vehicle_id WITH =, period WITH &&)
        WHERE (status = 'CONFIRMED')
);

CREATE INDEX idx_reservation_vehicle ON reservation (vehicle_id);

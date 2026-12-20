-- Fleet source table. Contains personal data (GDPR): name, phone, license.
\connect fleet

CREATE TABLE drivers (
    driver_id      INTEGER PRIMARY KEY,
    full_name      TEXT        NOT NULL,
    phone          TEXT        NOT NULL,
    license_number TEXT        NOT NULL UNIQUE,
    vehicle_type   TEXT        NOT NULL,
    status         TEXT        NOT NULL,  -- active | off_duty | suspended
    home_borough   TEXT,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Debezium needs the full previous row in update/delete events.
ALTER TABLE drivers REPLICA IDENTITY FULL;

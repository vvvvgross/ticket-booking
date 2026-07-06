CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE events (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name        TEXT NOT NULL,
    venue       TEXT NOT NULL,
    starts_at   TIMESTAMPTZ NOT NULL,
    total_seats INT NOT NULL CHECK (total_seats > 0),
    description TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE seats (
    id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id UUID NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    row_num  INT NOT NULL CHECK (row_num > 0),
    number   INT NOT NULL CHECK (number > 0),
    status   TEXT NOT NULL DEFAULT 'available'
             CHECK (status IN ('available', 'held', 'sold')),
    UNIQUE (event_id, row_num, number),
    UNIQUE (event_id, id)
);

CREATE INDEX idx_seats_event_id ON seats(event_id);
CREATE INDEX idx_seats_event_status ON seats(event_id, status);

CREATE TABLE bookings (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id        TEXT NOT NULL,
    event_id       UUID NOT NULL,
    seat_id        UUID NOT NULL,
    status         TEXT NOT NULL DEFAULT 'pending'
                   CHECK (status IN (
                       'pending',
                       'confirmed',
                       'expired',
                       'failed',
                       'failed_seat_taken',
                       'failed_invalid_seat',
                       'failed_hold_expired'
                   )),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at     TIMESTAMPTZ,
    confirmed_at   TIMESTAMPTZ,
    failure_reason TEXT,
    CONSTRAINT bookings_event_seat_fk
        FOREIGN KEY (event_id, seat_id)
        REFERENCES seats(event_id, id)
);

CREATE UNIQUE INDEX idx_bookings_seat_active
    ON bookings(seat_id)
    WHERE status IN ('pending', 'confirmed');

CREATE INDEX idx_bookings_user_id ON bookings(user_id);
CREATE INDEX idx_bookings_status ON bookings(status);
CREATE INDEX idx_bookings_expires_at ON bookings(expires_at) WHERE status = 'pending';
CREATE INDEX idx_bookings_event_seat ON bookings(event_id, seat_id);

-- Seed demo event with 100 seats (10 rows x 10 seats)
INSERT INTO events (id, name, venue, starts_at, total_seats, description)
VALUES (
    'a0000000-0000-4000-8000-000000000001',
    'Rock Festival 2026',
    'Olympic Stadium',
    NOW() + INTERVAL '30 days',
    100,
    'Demo event for load testing — 100 seats, thundering herd simulation'
);

INSERT INTO seats (event_id, row_num, number, status)
SELECT
    'a0000000-0000-4000-8000-000000000001',
    row_num,
    seat_num,
    'available'
FROM generate_series(1, 10) AS row_num
CROSS JOIN generate_series(1, 10) AS seat_num;

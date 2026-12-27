-- One row per seat. A seat is held while held_until is in the future.
CREATE TABLE IF NOT EXISTS seats (
    event_id   integer     NOT NULL,
    seat_id    text        NOT NULL,
    hold_id    uuid,
    held_until timestamptz,
    PRIMARY KEY (event_id, seat_id),
    CHECK ((hold_id IS NULL) = (held_until IS NULL))
);

CREATE INDEX IF NOT EXISTS seats_hold_id ON seats (hold_id);

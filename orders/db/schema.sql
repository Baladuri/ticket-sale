-- One order per hold: ordering the same hold twice returns the first order.
CREATE TABLE IF NOT EXISTS orders (
    order_id       uuid        PRIMARY KEY,
    hold_id        uuid        NOT NULL UNIQUE,
    event_id       integer     NOT NULL,
    seat_ids       text[]      NOT NULL,
    payment_method text        NOT NULL,
    amount_cents   integer     NOT NULL,
    status         text        NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now()
);

-- Messages waiting to be sent to Kafka, saved in the same transaction as the change they announce.
CREATE TABLE IF NOT EXISTS outbox (
    id         bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic      text        NOT NULL,
    key        text        NOT NULL,
    payload    text        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    sent_at    timestamptz
);

CREATE INDEX IF NOT EXISTS outbox_unsent ON outbox (id) WHERE sent_at IS NULL;

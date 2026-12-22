CREATE TABLE IF NOT EXISTS users (
    id            uuid PRIMARY KEY,
    role          text NOT NULL CHECK (role IN ('customer','restaurant','rider','admin')),
    name          text NOT NULL,
    email         text UNIQUE,
    password_hash text,
    lat           double precision,
    lng           double precision,
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS riders (
    id        uuid PRIMARY KEY REFERENCES users(id),
    capacity  int  NOT NULL DEFAULT 2 CHECK (capacity >= 1),
    -- load = accepted-and-undelivered orders + pending offers (reserved slots)
    load      int  NOT NULL DEFAULT 0,
    last_lat  double precision,
    last_lng  double precision,
    last_seen timestamptz,
    CONSTRAINT rider_load_within_capacity CHECK (load >= 0 AND load <= capacity)
);

CREATE TABLE IF NOT EXISTS orders (
    id               uuid PRIMARY KEY,
    customer_id      uuid NOT NULL REFERENCES users(id),
    restaurant_id    uuid NOT NULL REFERENCES users(id),
    rider_id         uuid REFERENCES riders(id),
    status           text NOT NULL CHECK (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
    payment_status   text NOT NULL DEFAULT 'PENDING' CHECK (payment_status IN ('PENDING','PAID','FAILED','REFUND_DUE')),
    total            numeric(12,2) NOT NULL DEFAULT 0,
    items            jsonb NOT NULL DEFAULT '[]'::jsonb,
    notes            text,
    pickup_lat       double precision NOT NULL,
    pickup_lng       double precision NOT NULL,
    dest_lat         double precision NOT NULL,
    dest_lng         double precision NOT NULL,
    cancel_reason    text,
    dispatch_attempts int NOT NULL DEFAULT 0,
    next_dispatch_at timestamptz NOT NULL DEFAULT now(),
    delay_reason     text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    accepted_at      timestamptz,
    ready_at         timestamptz,
    assigned_at      timestamptz,
    picked_up_at     timestamptz,
    delivered_at     timestamptz,
    cancelled_at     timestamptz
);
CREATE INDEX IF NOT EXISTS ix_orders_customer ON orders(customer_id, created_at DESC);
CREATE INDEX IF NOT EXISTS ix_orders_restaurant ON orders(restaurant_id, created_at DESC);
CREATE INDEX IF NOT EXISTS ix_orders_rider ON orders(rider_id) WHERE rider_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_orders_dispatchable ON orders(next_dispatch_at)
    WHERE status = 'READY' AND rider_id IS NULL;

CREATE TABLE IF NOT EXISTS order_events (
    id          bigserial PRIMARY KEY,
    order_id    uuid NOT NULL REFERENCES orders(id),
    type        text NOT NULL,
    from_status text,
    to_status   text,
    actor_id    uuid,
    meta        jsonb NOT NULL DEFAULT '{}'::jsonb,
    at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_order_events_order ON order_events(order_id, id);

CREATE TABLE IF NOT EXISTS offers (
    id           uuid PRIMARY KEY,
    order_id     uuid NOT NULL REFERENCES orders(id),
    rider_id     uuid NOT NULL REFERENCES riders(id),
    status       text NOT NULL CHECK (status IN ('PENDING','ACCEPTED','EXPIRED','REJECTED','CANCELLED')),
    distance_m   double precision,
    created_at   timestamptz NOT NULL DEFAULT now(),
    expires_at   timestamptz NOT NULL,
    responded_at timestamptz
);
-- Database-level guarantees: at most one live offer and at most one winner per order.
CREATE UNIQUE INDEX IF NOT EXISTS uq_offer_pending_per_order  ON offers(order_id) WHERE status = 'PENDING';
CREATE UNIQUE INDEX IF NOT EXISTS uq_offer_accepted_per_order ON offers(order_id) WHERE status = 'ACCEPTED';
CREATE INDEX IF NOT EXISTS ix_offers_rider_pending ON offers(rider_id) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS ix_offers_expiry ON offers(expires_at) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS ix_offers_order ON offers(order_id, created_at);

CREATE TABLE IF NOT EXISTS payment_events (
    id          text PRIMARY KEY,
    order_id    uuid,
    amount      numeric(12,2),
    type        text NOT NULL,
    outcome     text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    user_id      uuid NOT NULL,
    key          text NOT NULL,
    request_hash text NOT NULL,
    order_id     uuid NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, key)
);

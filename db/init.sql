-- TicketRush schema for CockroachDB.
-- Applied by the db-init service — every statement is idempotent.
--
-- NOTE ON INLINE INDEXES: all secondary indexes are declared inside the
-- CREATE TABLE statements. This host (WSL2) runs the cluster with an
-- elevated --max-offset=4s to absorb VM clock drift; that shrinks the
-- lease-renewal runway that replica_range_lease.go (checkRequestTime-
-- RLocked) grants to future-dated writes. Separate CREATE INDEX
-- statements are timestamped into the future by CRDB (schema-lease
-- drain) and get rejected on this host, while index creation inlined
-- into CREATE TABLE commits at the current timestamp and passes.

CREATE DATABASE IF NOT EXISTS ticket_rush;
SET DATABASE = ticket_rush;

-- ----------------------------------------------------------------
-- events: the ticket inventory. `available` is the hot row that every
-- purchase transaction updates — the contention point of the system.
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS events (
  event_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  slug           STRING NOT NULL UNIQUE,
  name           STRING NOT NULL,
  kind           STRING NOT NULL CHECK (kind IN ('CONCERT', 'FESTIVAL')),
  venue          STRING NOT NULL,
  starts_at      TIMESTAMPTZ NOT NULL,
  price          DECIMAL(10,2) NOT NULL CHECK (price > 0),
  total_capacity INT NOT NULL CHECK (total_capacity > 0),
  available      INT NOT NULL CHECK (available >= 0),
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ----------------------------------------------------------------
-- orders: one row per purchase that reserved stock.
-- PRIMARY KEY (event_id, order_id) clusters an event's orders together
-- (one range per event); a hash-sharded index on order_id spreads point
-- lookups across 16 pre-split ranges. All secondary indexes are inline
-- (see the note at the top of this file).
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS orders (
  event_id        UUID NOT NULL,
  order_id        UUID NOT NULL DEFAULT gen_random_uuid(),
  user_id         STRING NOT NULL,
  quantity        INT NOT NULL CHECK (quantity > 0),
  total_price     DECIMAL(10,2) NOT NULL,
  status          STRING NOT NULL DEFAULT 'PENDING_PAYMENT',
  client_order_id STRING NOT NULL,
  placed_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at      TIMESTAMPTZ NOT NULL,
  paid_at         TIMESTAMPTZ,
  PRIMARY KEY (event_id, order_id),
  CONSTRAINT order_status CHECK (status IN ('PENDING_PAYMENT', 'CONFIRMED', 'CANCELLED', 'EXPIRED')),
  UNIQUE INDEX idx_orders_client_order_id (client_order_id),
  INDEX idx_orders_pending_expiry (expires_at) WHERE status = 'PENDING_PAYMENT',
  INDEX idx_orders_order_id_hash (order_id) USING HASH WITH (bucket_count = 16)
);

-- ----------------------------------------------------------------
-- payments: written by the orders service inside the same transaction
-- in which it applies a PaymentResult (the payment service itself is
-- deliberately stateless — it simulates an external PSP).
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS payments (
  payment_id   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id     UUID NOT NULL UNIQUE,
  event_id     UUID NOT NULL,
  status       STRING NOT NULL CHECK (status IN ('SUCCEEDED', 'FAILED')),
  attempt      INT NOT NULL DEFAULT 1,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ----------------------------------------------------------------
-- outbox: transactional outbox. Events are committed atomically with
-- the state change that produced them; a publisher loop drains them
-- to Kafka. Crash between publish and mark → duplicate event, which
-- downstream consumers tolerate (at-least-once + idempotent handlers).
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS outbox (
  id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  topic        STRING NOT NULL,
  key          STRING NOT NULL,
  payload      BYTES NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ,
  INDEX idx_outbox_unpublished (created_at) WHERE published_at IS NULL
);

-- ----------------------------------------------------------------
-- notifications_log: owned by the notifications service.
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS notifications_log (
  notification_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id        UUID NOT NULL,
  kind            STRING NOT NULL,
  message         STRING NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  INDEX idx_notifications_order (order_id),
  UNIQUE INDEX idx_notifications_order_kind (order_id, kind)
);

-- ----------------------------------------------------------------
-- sales_rollup: per-event, per-minute aggregates owned by the
-- analytics service (event-carried state, no joins against orders).
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS sales_rollup (
  event_id      UUID NOT NULL,
  bucket_ts     TIMESTAMPTZ NOT NULL,
  orders_placed INT NOT NULL DEFAULT 0,
  tickets_sold  INT NOT NULL DEFAULT 0,
  revenue       DECIMAL(16,2) NOT NULL DEFAULT 0,
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (event_id, bucket_ts)
);

-- ----------------------------------------------------------------
-- analytics_dedup: idempotency gate for the analytics consumer. The
-- (order_id, kind) row commits in the SAME transaction as the rollup
-- upsert, so a redelivered message counts nothing (same pattern as
-- the notifications consumer's dedup insert).
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS analytics_dedup (
  order_id UUID NOT NULL,
  kind     STRING NOT NULL,
  PRIMARY KEY (order_id, kind)
);

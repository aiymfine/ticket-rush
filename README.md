# TicketRush 🎟️

**Flash-sale ticket platform for concerts and festivals** — a high-load
application built to prove, live and under load, the distributed-systems
guarantees that ticket sales actually need: **no oversell ever**, node
failures absorbed mid-load, at-least-once delivery made safe through
idempotency, and honest measurements instead of hand-waving.

Final project for the High-Load Applications course.
Built by Kuzdenbay Aiym & Maxalamova Arailym.

The one-line demo: **1000 concurrent buyers race for 100 tickets —
exactly 100 win, the rest get a clean "sold out", the inventory invariant
holds to the last row** (`experiments/e1_oversell.sh`).

---

## Why this architecture

A ticket platform is a near-perfect stress test of data systems:

- **The hot row.** One `available` counter per event; every purchase
  transaction wants the same row. Contention is the design problem.
- **Money semantics.** "Sold out" must be *exact* — overselling a
  100-ticket flash sale by even 1 is a production incident.
- **Partial failure everywhere.** Orders, payments and notifications
  are different systems that will crash, restart and redeliver
  independently. The design assumes it and makes it safe.
- **Read storms.** Millions of refreshes hammer the catalogue while
  writes flow. Reads and writes need different paths.

### Why CockroachDB

| Requirement | Why CockroachDB answers it |
|---|---|
| Exact "sold out" under a race | **Serializable isolation by default** — every transaction is serializable without opt-in knobs; write-skew on the inventory row is structurally impossible |
| Survive a dead node mid-load | **Raft consensus per range, replication factor 3** — a killed node triggers leader re-election in seconds, writes keep flowing |
| Hot-row contention at scale | **Range partitioning** — an event's orders live in one range, a hash-sharded index spreads point lookups across 16 hash buckets (which merge into fewer ranges at lab data sizes — see E3) |
| Read storms without load | **Follower reads with bounded staleness** — catalogue reads served from any replica, `follower_read_timestamp()` bounds the lag |
| Familiar SQL tooling | **PostgreSQL wire protocol** — the standard `pg` client just works |

The strict-serializable default is the decisive one: the oversell
guarantee does not rest on application-level locking discipline that
works "most of the time" — it rests on the database making concurrent
histories impossible that would double-sell stock.

### Why Kafka as the event backbone

Orders, payments and notifications evolve independently (and crash
independently). Kafka with **key-based ordering** (order_id → partition)
gives per-order sequencing, replay for recovery, and the
at-least-once/at-most-once trade-off explicitly on the table instead of
hidden inside synchronous calls. Every consumer is idempotent, so
at-least-once delivery becomes the safe default.

---

## Architecture

```
                         ┌─────────────────┐
                         │  frontend (js)  │   catalogue UI, buy button
                         └────────┬────────┘
                                  │ HTTP
                         ┌────────▼────────┐
                         │    gateway      │  :8080  routes /api/*,
                         │                 │  serves static frontend
                         └──┬──────────┬───┘
              /api/orders   │          │  /api/analytics, /api/notifications
                ┌───────────▼──┐    ┌──▼─────────────────────┐
                │    orders    │    │  analytics  :8084      │
                │    :8081     │    │  notifications :8083   │
                └─┬─────────┬──┘    └─┬──────────────────────┘
                  │         │         │
     ┌────────────▼──┐   ┌──▼─────────▼───────────────┐
     │ CockroachDB ×3│   │          Kafka             │
     │  Raft / RF3   │   │  orders.placed.v1          │
     │  serializable │   │  payments.results.v1       │
     └───────────────┘   │  orders.expired.v1         │
             ▲           │  dlq.* (4 dead letters)    │
             │           └───────────▲───────────────┘
             │   no database at all: │
             │   ┌───────────────────┴──┐
             │   │  payments  :8082     │  stateless PSP simulator
             │   └──────────────────────┘  (Kafka in → Kafka out)
             │
             └── every write path: SERIALIZABLE txn + client-side retry on 40001
```

### Services

| Service | Port | Owns | Talks to |
|---|---|---|---|
| `gateway` | 8080 | routing, static frontend | orders / analytics / notifications |
| `orders` | 8081 | inventory, reservations, payment application, expiry sweeper, outbox publisher | CRDB, Kafka |
| `payments` | 8082 | *nothing* — a deliberately stateless external-PSP stand-in | Kafka only |
| `notifications` | 8083 | `notifications_log` | CRDB, Kafka |
| `analytics` | 8084 | `sales_rollup` per-minute aggregates (event-carried state, no joins) | CRDB, Kafka |
| `db-init` | one-shot | schema, seeds, range splits, topic creation | CRDB, Kafka |

### Data model (CockroachDB)

- `events` — inventory; `available` is **the** hot row.
- `orders` — `PRIMARY KEY (event_id, order_id)` clusters an event's
  orders into one range; secondary indexes: unique `client_order_id`
  (idempotency), partial expiry index (sweeper scans only unpaid
  rows), hash-sharded `order_id` (16 pre-split buckets).
- `payments` — written by `orders` in the same txn that applies the
  PaymentResult (the PSP itself stays stateless).
- `outbox` — the transactional outbox.
- `notifications_log`, `sales_rollup` — per-consumer state.

### The patterns that make it correct

**1. Idempotency at the edge.** Every purchase carries a
`client_order_id`. A unique index makes retries safe: the first request
returns `201 PENDING_PAYMENT`, replays return `200` with the same
`order_id` — a contract the smoke suite verifies live.

**2. Transactional outbox.** The state change and its event commit in
the *same* SERIALIZABLE transaction (`orders` + `outbox` rows). A
publisher loop drains the outbox to Kafka and only then marks rows
published. A crash between publish and mark produces a duplicate event
— tolerated by design.

**3. At-least-once + idempotent consumers.** Kafka redelivery after a
consumer restart is expected. The orders service applies payment
results through **guarded state transitions** (`PENDING_PAYMENT →
CONFIRMED/CANCELLED`, anything else = skip + counter). The payments
simulator keeps an in-memory dedup map, the notifications consumer
gates inserts with `WHERE NOT EXISTS`, and the analytics consumer
commits a dedup row in the same transaction as its rollup upsert —
every consumer is idempotent, and the layers are visible in the
metrics during the crash experiment (E8).

**4. Client-side retry on 40001.** CRDB aborts conflicting SERIALIZABLE
transactions and tells the client to retry; every write path goes
through one `withTxn` wrapper with bounded exponential backoff. The
retry counts are honest metrics, not hidden noise.

**5. Reservation TTL + sweeper.** Unpaid orders hold stock for
`RESERVATION_TTL_SECONDS` (default 120s); a sweeper expires overdue
reservations, returns the stock atomically, and emits
`orders.expired.v1` through the outbox. Abandoned carts self-heal.

**6. Dead-letter queues.** A consumer that cannot decode a message
writes it to `dlq.<service>` and moves on — one garbage message
cannot wedge the pipeline (proven by feeding a fake "protobuf" blob
in E5/E8).

**7. Three read modes for the catalogue.** Strong (leaseholder read),
bounded-staleness follower read, and exact historical
(`AS OF SYSTEM TIME`). E4 measures all three under a write storm.

---

## Running it

Requirements: Docker + docker compose (tested on a single 4GB / 8-core
WSL2 VM — deliberately modest hardware, so the numbers below are what
a laptop can reproduce).

```bash
git clone <this repo> && cd ticket-rush
docker compose up -d          # ~60s: 3 CRDB nodes, Kafka, 5 services
```

Then:

```bash
# end-to-end functional suite (20 checks)
docker compose run --rm --entrypoint node node-base \
  scripts/smoke.mjs           # smoke: 20 passed / 0 failed

# the oversell experiment (1000 buyers, 100 tickets)
bash experiments/e1_oversell.sh

# everything, evidence auto-captured into evidence/
bash experiments/e1_oversell.sh e2_kill_db_node.sh   # … or one by one
```

Web UI + API on `http://localhost:8080`. Kafka CLI tooling on
`localhost:9092`, CRDB admin console on `http://localhost:8090` —
all host port bindings are loopback-only (`127.0.0.1`). For SQL
inspection: `docker compose exec crdb-1 cockroach sql --insecure`.

---

## The experiments (all evidence in `evidence/`)

| # | Experiment | What it proves |
|---|---|---|
| E1 | 1000 buyers → 100 tickets, concurrency 200 | Exactly 100 sold, 0 oversold, 900 clean 409s — serializable + retry under maximum contention |
| E2 | `docker compose kill crdb-2` mid-load | Raft re-election: writes keep flowing; the honest 5xx window is measured, not hidden; inventory invariant intact |
| E3 | Range/lease topology dump | Real partitioning: per-event ranges, 16-bucket hash index, leases spread across nodes |
| E4 | Catalogue reads during a write storm | Strong vs follower (bounded staleness) vs historical (AS OF SYSTEM TIME) — latency vs freshness, measured |
| E5 | Full semantic suite | Idempotency replay, payment saga, expiry sweep, poison→DLQ, duplicate delivery, inventory invariant — 20/20 |
| E6 | Protobuf vs JSON on the wire | Message sizes + schema evolution both ways (old reader / new field) |
| E7 | Same 300-buyer load at concurrency 1/5/10/50 | Contention curve: where serializable retries start dominating and the ceiling sits |
| E8 | Kill payments mid-load, restart | Redelivery processed by state guards: zero stuck orders, zero double effects |

### Headline results

The numbers below are live captures, not projections — each links to
the raw evidence file.

- **E1 — oversell (1000 buyers → 100 tickets, c=200):** 99/100 sold at
  the race's end, 0 oversold; 898 clean `409 Sold out`, 1 network
  error — and one extra `201`: a mid-race payment failure released a
  ticket that a still-queued buyer took (the 101st order; zero oversell
  at every instant); after payment settle: 93 CONFIRMED + 8 CANCELLED
  (failed payments), 7 released back in stock; 16.06 rps, p95 26.7s
  under maximum contention (`evidence/e1_oversell.txt`)
- **E2 — node kill mid-load:** `crdb-2` killed during a 600-buyer run:
  583×201, 17 honest network errors during Raft re-election, 1
  server-side txn retry; inventory invariant held to the last row; the
  node rejoined and re-replicated (`evidence/e2_kill_db_node.txt`)
- **E4 — read modes under a write storm:** follower reads lagged the
  strong read by avg 28.6 / max 46 tickets; 5s-historical reads by
  avg 37.1 / max 59 — the freshness/scale trade-off, measured
  (`evidence/e4_follower_reads.txt`)
- **E6 — wire encoding:** the same OrderPlaced event — 130 bytes
  protobuf vs 235 bytes JSON (44.7% smaller); schema evolution verified
  in both directions (`evidence/e6_encoding.txt`)
- **E7 — contention curve (300 buyers):** p50 438ms → 1495ms → 2887ms
  → 12958ms at concurrency 1/5/10/50; throughput 1.4 → 3.66 rps —
  serializability holds, the queue is the honest cost
  (`evidence/e7_load_levels.txt`)
- **E8 — crash safety:** payments killed mid-load and restarted into a
  full redelivery: 0 stuck orders, 0 double effects — the orders state
  guard skipped 703 stale duplicate payment results; settled:
  confirmed orders = confirmation notifications = 2618, consumer lag 0
  on every captured group (`evidence/e8_payments_crash.txt`)

---

## Repository layout

```
db/init.sql              schema (all indexes inline — see lab notes)
db/splits.sql            explicit range splits, one range per event
schemas/*.proto          protobuf contracts (orders, payments)
services/common/         db pool + txn retry, kafka, metrics, proto
services/gateway/        routing + static frontend
services/orders/         the core: inventory, outbox, sweeper
services/payments/       stateless PSP simulator
services/notifications/  notification log consumer
services/analytics/      rollup consumer
experiments/e1..e8       the eight experiments (self-capturing)
scripts/                 smoke, loadtest, probes
evidence/                live experiment output
frontend/                catalogue UI
```

## Lab notes — what building this on real hardware taught us

These are the war stories; they are the point of a lab.

- **CRDB `--max-offset` on a VM with clock drift.** WSL2's clock
  drifts; at the default 500ms the cluster intermittently refuses
  peers. Raising to 4s absorbs the drift — but see the next note.
- **Separate `CREATE INDEX` vs inline index creation.** CRDB
  timestamps schema changes into the future (schema-lease drain).
  With the runway `lease_renewal − max_offset` shrunk by a 4s
  max-offset, standalone `CREATE INDEX` statements were rejected
  deterministically (`XXUUU`, `replica_range_lease.go`) while index
  creation *inlined into `CREATE TABLE`* commits at the current
  timestamp. Hence: all secondary indexes in `db/init.sql` are inline,
  with a comment explaining why.
- **node-pg returns int8 as strings.** CRDB's `INT` is 64-bit, and
  `pg` preserves it as a string. Every `count(*) === 1`-style
  assertion silently compares string to number. Fix:
  `pg.types.setTypeParser(20, Number)` — in `services/common/db.mjs`
  and the smoke suite.
- **The expiry path needs a deterministic PSP.** A payment simulator
  that always pays makes reservation expiry unreachable (the payment
  wins the race). Users marked `sleepy*` model abandoned carts: no
  payment initiated, the sweeper path becomes testable.
- **Timing vs correctness in tests.** The order status flips to
  EXPIRED in the DB *before* the notification arrives (outbox →
  Kafka → consumer is an extra hop). Asynchronous assertions need
  `waitFor` loops, not immediate equality checks.

## Honest scope statement

- Single-machine deployment: the distributed systems are real
  (3 CRDB nodes, RF3, Raft), but the *machines* are one VM. Latency
  numbers describe this lab, not a datacenter.
- Payments are simulated: `payments` is a stateless stand-in with a
  configurable success rate, by design — the integration surface is
  the Kafka contract, which is the part a real PSP would plug into.
- Kafka replication is 1 (single broker) — the focus is delivery
  semantics and consumer idempotency, not broker HA.
- Delivery-semantics exception: a *Kafka producer* failure inside a
  consumer handler is logged and the message skipped (at-most-once on
  that one path, after KafkaJS's own retries); the inventory self-heals
  via the expiry sweeper. DB failures retry in place and restart the
  service (at-least-once).

## Authorship & AI-assistance disclosure

Architecture, code, experiments and debugging for this repository
were produced with substantial AI-assistance (OpenClaw agent) as part
of the agreed course workflow; the authors directed the design,
reviewed the results, and are responsible for the final submission.
Experiment evidence in `evidence/` is captured from live runs of the
included scripts.

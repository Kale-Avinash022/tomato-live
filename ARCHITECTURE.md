# Architecture

```
            HTTP                                   Redis                         Postgres
 customer ─────────► Order API ──────────────► (cache + pub/sub) ◄──┐        (source of truth)
 restaurant ────────► /api/orders, /status ─────────────────────────┼──────► users, riders, orders,
 rider ─pings 5s────► /api/riders/:id/location ──► GEO + last-seen ─┤         offers, order_events,
 provider ─webhook──► /api/payments/webhook ─────────────────────────┼──────► payment_events, idempotency
                                                                     │
 READY ──► LPUSH dispatch:queue ──► dispatch workers (x4) ───────────┤ reserve slot + create offer (1 txn)
            sweeper (1 s): expire offers, offline riders,            │
                           requeue stuck orders, flush locations ────┘
 customer ◄── SSE /api/orders/:id/track ◄── event hub ◄── Redis pub/sub `evt:order:*`
```

One deployable (`app/main.py`) with modules: `routers/` (HTTP), `services/orders.py` (state machine, idempotency),
`services/dispatch.py` (workers, offers, sweepers), `services/locations.py` (ingestion), `services/events.py`
(realtime hub), `services/payments.py`, `services/support.py` (AI). Workers run as asyncio tasks in the same
process, but all state lives in Postgres/Redis, so several instances can run side by side.

## How double assignment is prevented

Defence in depth: each layer would stop it on its own.

1. **Partial unique indexes** on `offers`: one `PENDING` offer per order and one `ACCEPTED` offer per order. The
   database refuses a second winner even if application code is wrong.
2. **Atomic capacity reservation**: `UPDATE riders SET load = load + 1 WHERE id = $1 AND load < capacity RETURNING load`.
   Concurrent workers competing for a rider's last slot serialise on the row lock; the loser's `WHERE` re-evaluates
   and fails. `load` counts accepted orders **plus pending offers**, so a rider is never offered more than they can
   carry. A `CHECK (load <= capacity)` constraint backs it up.
3. **Row locks in one fixed order** (order -> offer -> rider) everywhere, so there are no lock cycles; the rare
   deadlock is retried.
4. **`FOR UPDATE SKIP LOCKED`** on the order in dispatch: if another worker is already offering this order, skip it.
5. **Accept re-validates under the order lock**: offer still `PENDING`, `expires_at > now()` (database clock), order
   still `READY` and unassigned. Accept is idempotent for the same rider.

## What happens when a rider accepts after the timeout

An offer lives 30 s (`expires_at` is set from the database clock). Accept compares `expires_at <= now()` itself,
so the answer does not depend on the sweeper having run yet: the rider gets **409 `OFFER_EXPIRED`** and nothing
changes. Meanwhile the sweeper (every second) marks the offer `EXPIRED`, gives the rider their slot back with
`load = load - 1`, and re-queues the order, which is then offered to the next nearest rider (excluding riders
already tried in the last 90 s). If the first rider accepted a millisecond *before* expiry, they hold the order lock
first and win; the sweeper's update then matches no `PENDING` row. One winner either way.

## How location writes scale

- The hot path is **one pipelined Redis round trip** (`GEOADD`, `ZADD last-seen`, `SADD dirty`, `SMEMBERS orders`)
  with **no SQL**. `GEOADD` is O(log N); 10,000 riders pinging every 5 s is about 2,000 writes/s, well within one
  Redis instance.
- Nearest-rider search is `GEOSEARCH ... BYRADIUS ... ASC COUNT n`, then filtered by last-seen.
- Postgres only gets the **last known position, in batches**: a sweeper drains the `dirty` set every 10 s into a
  single `UPDATE ... FROM unnest(...)`. That is write-behind: Postgres load is O(riders / 10 s), not O(pings).
- **Offline detection**: a rider silent for 60 s is dropped from the GEO index and last-seen set by the sweeper, and
  dispatch also filters on last-seen directly, so correctness never depends on sweeper timing.
- For tracking, a ping only touches the (at most `capacity`) active orders of that rider: it computes the ETA from
  cached order metadata in Redis and publishes. Viewers cost nothing on the write path.
- Next step for scale: shard the GEO key by city/geohash prefix and keep a sampled location history (partitioned table
  or stream) for replay.

## Realtime tracking and ETA

Each process has one Redis `PSUBSCRIBE evt:order:*` listener that fans messages out to per-connection asyncio queues
(slow consumers drop the oldest message, since the newest state is what matters). The SSE handler subscribes before
sending the snapshot so no event is missed. ETA = haversine distance x road factor / average speed, by stage:
rider -> restaurant + handover + restaurant -> customer before pickup, rider -> customer after pickup, plus a
preparation estimate before READY. Every ping and a 10 s timer refresh it.

## Idempotency and payments

- Order creation inserts `(user_id, Idempotency-Key)` and the order in one transaction using `ON CONFLICT DO NOTHING`.
  A concurrent duplicate blocks on the unique index until the first commits, then returns the same order. The same key
  with a different body is `409 IDEMPOTENCY_KEY_REUSED`.
- Webhook: HMAC-SHA256 over `"<t>.<raw body>"` using the exact received bytes, constant-time compare, 5-minute
  timestamp window (replay protection). The event `id` is the primary key of `payment_events`, so processing is
  idempotent even under concurrent delivery. Underpayment is recorded but does not accept the order. Payment success
  moves PLACED -> ACCEPTED in the same transaction.

## AI support

Tools read real data scoped to the caller (customers see only their own orders). The default "rules brain" selects the
tools from the question and fills a template from their results; an optional LLM brain (any OpenAI-compatible API)
uses function calling, and its answer is discarded in favour of the rules brain if it names a status or order id that no tool returned.

## Trade-offs and next steps

- Workers share the API process for a single deployable. Splitting them into their own service is a config change.
- Offers go to one rider at a time (simple, fair); a parallel "broadcast to top 3" mode would cut assignment latency.
- Not done: rider reassignment when an *assigned* rider goes offline before pickup, location history for replay,
  surge-aware pricing/assignment, a frontend map.

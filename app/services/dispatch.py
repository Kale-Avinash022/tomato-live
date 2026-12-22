"""Dispatch: queue worker, offers, accept/reject, expiry and offline sweeping.

Concurrency model (the part the walkthrough asks about)
------------------------------------------------------
* Every mutation takes row locks in the same order: order -> offer -> rider. No lock cycles.
* An order has at most one PENDING offer and at most one ACCEPTED offer, enforced by *partial unique
  indexes*, so even a buggy worker cannot create two winners.
* A rider slot is reserved with one atomic statement
      UPDATE riders SET load = load + 1 WHERE id = $1 AND load < capacity
  and `load <= capacity` is also a CHECK constraint. Pending offers count against capacity, so a rider
  can never be handed more offers than they can carry.
* Dispatch for an order runs under `SELECT ... FOR UPDATE SKIP LOCKED`: if another worker is already on
  it, we just skip.
* Accept re-checks everything under the order's row lock and compares expires_at with the DB clock.
"""
import asyncio
import logging
import time
import uuid

import asyncpg

from ..config import settings
from ..errors import ApiError, conflict, not_found
from ..geo import haversine_m
from ..infra import DISPATCH_QUEUE, GEO_KEY, SEEN_KEY, infra, rider_orders_key
from . import orders as order_svc

log = logging.getLogger("tomato.dispatch")


# ---------------------------------------------------------------- candidate search
async def find_candidates(lat: float, lng: float, radius_m: float, limit: int = 60) -> list[tuple[str, float]]:
    """Nearest-first riders inside radius that pinged within the offline window."""
    r = infra.redis
    found = await r.geosearch(GEO_KEY, longitude=lng, latitude=lat, radius=radius_m, unit="m", sort="ASC", count=limit, withdist=True)
    if not found:
        return []
    ids = [f[0] for f in found]
    seen = await r.zmscore(SEEN_KEY, ids)
    cutoff = time.time() - settings.offline_after_s
    return [(f[0], float(f[1])) for f, s in zip(found, seen) if s is not None and s >= cutoff]


async def _prefer_batchable(conn, order, cands: list[tuple[str, float]]) -> list[tuple[str, float]]:
    """Bonus: riders already carrying an order from (almost) the same restaurant to (almost) the same area
    go first, so two orders share one trip. Everyone else keeps nearest-first order."""
    if not settings.batching_enabled or not cands:
        return cands
    rows = await conn.fetch(
        """SELECT rider_id, pickup_lat, pickup_lng, dest_lat, dest_lng FROM orders
           WHERE rider_id = ANY($1::uuid[]) AND status IN ('READY','PICKED_UP')""",
        [c[0] for c in cands],
    )
    batchable = set()
    for rw in rows:
        # still waiting at the restaurant (not yet picked up) is what makes batching possible
        if haversine_m(order["pickup_lat"], order["pickup_lng"], rw["pickup_lat"], rw["pickup_lng"]) <= settings.batch_pickup_m and \
           haversine_m(order["dest_lat"], order["dest_lng"], rw["dest_lat"], rw["dest_lng"]) <= settings.batch_drop_m:
            batchable.add(str(rw["rider_id"]))
    if not batchable:
        return cands
    return [c for c in cands if c[0] in batchable] + [c for c in cands if c[0] not in batchable]


# ---------------------------------------------------------------- dispatch one order
async def dispatch_order(order_id: str) -> str | None:
    """Try to create ONE pending offer for a READY, unassigned order. Returns rider id or None."""
    async with infra.pool.acquire() as conn:
        async with conn.transaction():
            order = await conn.fetchrow(
                "SELECT id, status, rider_id, pickup_lat, pickup_lng, dest_lat, dest_lng, dispatch_attempts FROM orders WHERE id=$1 FOR UPDATE SKIP LOCKED",
                order_id,
            )
            if order is None or order["status"] != "READY" or order["rider_id"] is not None:
                return None
            if await conn.fetchval("SELECT 1 FROM offers WHERE order_id=$1 AND status='PENDING'", order_id):
                return None
            recent = {
                str(r["rider_id"])
                for r in await conn.fetch(
                    "SELECT rider_id FROM offers WHERE order_id=$1 AND created_at > now() - make_interval(secs => $2)",
                    order_id, float(settings.retry_same_rider_after_s))
            }
            # radius grows with every failed attempt so a sparse area still gets served
            radius = min(settings.dispatch_max_radius_m, settings.dispatch_radius_m * (1 + 0.5 * order["dispatch_attempts"]))
            cands = [c for c in await find_candidates(order["pickup_lat"], order["pickup_lng"], radius) if c[0] not in recent]
            cands = await _prefer_batchable(conn, order, cands)

            chosen = None
            for rider_id, dist in cands:
                # atomic capacity reservation: only one of N competing workers can take the last slot
                got = await conn.fetchval("UPDATE riders SET load = load + 1 WHERE id=$1 AND load < capacity RETURNING load", rider_id)
                if got is None:
                    continue
                offer_id = str(uuid.uuid4())
                await conn.execute(
                    """INSERT INTO offers(id, order_id, rider_id, status, distance_m, expires_at)
                       VALUES ($1,$2,$3,'PENDING',$4, now() + make_interval(secs => $5))""",
                    offer_id, order_id, rider_id, dist, float(settings.offer_ttl_s),
                )
                await order_svc.add_event(conn, order_id, "OFFER_SENT", meta={"rider_id": rider_id, "offer_id": offer_id, "distance_m": round(dist)})
                chosen = rider_id
                break

            await conn.execute(
                "UPDATE orders SET dispatch_attempts = dispatch_attempts + 1, next_dispatch_at = now() + make_interval(secs => $2) WHERE id=$1",
                order_id, settings.dispatch_retry_s,
            )
            return chosen


# ---------------------------------------------------------------- accept / reject
async def accept_offer(rider_id: str, offer_id: str) -> dict:
    async with infra.pool.acquire() as conn:
        async with conn.transaction():
            peek = await conn.fetchrow("SELECT order_id, rider_id FROM offers WHERE id=$1", offer_id)
            if not peek or str(peek["rider_id"]) != rider_id:
                raise not_found("Offer")
            # lock order first, then the offer: same order as every other code path
            order = await conn.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", peek["order_id"])
            offer = await conn.fetchrow("SELECT *, (expires_at <= now()) AS is_expired FROM offers WHERE id=$1 FOR UPDATE", offer_id)

            if offer["status"] == "ACCEPTED":  # idempotent retry by the same rider
                return {"offer_id": offer_id, "order_id": str(order["id"]), "status": "ACCEPTED", "already_accepted": True}
            if offer["status"] != "PENDING" or offer["is_expired"]:
                raise conflict("OFFER_EXPIRED", "This offer has expired or was withdrawn; the order may have moved on to another rider",
                               {"offer_status": "EXPIRED" if offer["status"] == "PENDING" else offer["status"]})
            if order["status"] != "READY" or order["rider_id"] is not None:
                await conn.execute("UPDATE offers SET status='CANCELLED', responded_at=now() WHERE id=$1", offer_id)
                await conn.execute("UPDATE riders SET load=load-1 WHERE id=$1", rider_id)
                raise conflict("ORDER_UNAVAILABLE", f"Order is no longer available (status {order['status']})")

            await conn.execute("UPDATE offers SET status='ACCEPTED', responded_at=now() WHERE id=$1", offer_id)
            new = await conn.fetchrow(
                "UPDATE orders SET rider_id=$2, assigned_at=now(), updated_at=now() WHERE id=$1 RETURNING *", order["id"], rider_id)
            await order_svc.add_event(conn, order["id"], "RIDER_ASSIGNED", actor_id=rider_id, meta={"offer_id": offer_id})
    await infra.redis.sadd(rider_orders_key(rider_id), str(order["id"]))
    await order_svc.emit_status(new, {"type": "rider_assigned"})
    return {"offer_id": offer_id, "order_id": str(order["id"]), "status": "ACCEPTED", "already_accepted": False}


async def reject_offer(rider_id: str, offer_id: str) -> dict:
    async with infra.pool.acquire() as conn:
        async with conn.transaction():
            offer = await conn.fetchrow("SELECT id, order_id, rider_id, status FROM offers WHERE id=$1 FOR UPDATE", offer_id)
            if not offer or str(offer["rider_id"]) != rider_id:
                raise not_found("Offer")
            if offer["status"] == "REJECTED":
                return {"offer_id": offer_id, "status": "REJECTED"}
            if offer["status"] != "PENDING":
                raise conflict("OFFER_NOT_PENDING", f"Offer is {offer['status']}")
            await conn.execute("UPDATE offers SET status='REJECTED', responded_at=now() WHERE id=$1", offer_id)
            await conn.execute("UPDATE riders SET load=load-1 WHERE id=$1", rider_id)
            await order_svc.add_event(conn, offer["order_id"], "OFFER_REJECTED", actor_id=rider_id)
    await order_svc.enqueue_dispatch(str(offer["order_id"]))
    return {"offer_id": offer_id, "status": "REJECTED"}


# ---------------------------------------------------------------- sweepers
async def expire_offers(where_extra: str = "", args: tuple = ()) -> int:
    """Expire timed-out offers, release the reserved rider slots and re-queue the orders."""
    async with infra.pool.acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch(
                f"""UPDATE offers SET status='EXPIRED', responded_at=now()
                    WHERE status='PENDING' AND (expires_at <= now() {where_extra}) RETURNING order_id, rider_id""",
                *args,
            )
            per_rider: dict[str, int] = {}
            for r in rows:
                per_rider[str(r["rider_id"])] = per_rider.get(str(r["rider_id"]), 0) + 1
            for rid in sorted(per_rider):  # sorted => consistent lock order between concurrent sweepers
                await conn.execute("UPDATE riders SET load = load - $2 WHERE id=$1", rid, per_rider[rid])
            for r in rows:
                await order_svc.add_event(conn, r["order_id"], "OFFER_EXPIRED", meta={"rider_id": str(r["rider_id"])})
    for r in rows:
        await order_svc.enqueue_dispatch(str(r["order_id"]))
    return len(rows)


async def requeue_stuck_orders() -> int:
    """READY + unassigned + no live offer => (re)enqueue. Also recovers after a restart or a lost queue item."""
    rows = await infra.pool.fetch(
        """UPDATE orders SET next_dispatch_at = now() + make_interval(secs => $1)
           WHERE id IN (
               SELECT o.id FROM orders o
               WHERE o.status='READY' AND o.rider_id IS NULL AND o.next_dispatch_at <= now()
                 AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id=o.id AND f.status='PENDING')
               ORDER BY o.next_dispatch_at LIMIT 500 FOR UPDATE SKIP LOCKED)
           RETURNING id""",
        settings.dispatch_retry_s,
    )
    if rows:
        await infra.redis.lpush(DISPATCH_QUEUE, *[str(r["id"]) for r in rows])
    return len(rows)


async def sweep_offline_riders() -> int:
    """Riders silent for > offline_after_s leave the geo index; their un-accepted offers are released."""
    r = infra.redis
    cutoff = time.time() - settings.offline_after_s
    stale = await r.zrangebyscore(SEEN_KEY, "-inf", cutoff, start=0, num=1000)
    if not stale:
        return 0
    pipe = r.pipeline(transaction=False)
    pipe.zrem(SEEN_KEY, *stale)
    pipe.zrem(GEO_KEY, *stale)
    await pipe.execute()
    await expire_offers("OR rider_id = ANY($1::uuid[])", (stale,))
    log.info("marked %d riders offline", len(stale))
    return len(stale)


# ---------------------------------------------------------------- background loops
async def _worker(n: int) -> None:
    r = infra.redis
    while True:
        try:
            item = await r.brpop(DISPATCH_QUEUE, timeout=1)
            if not item:
                continue
            order_id = item[1]
            try:
                await dispatch_order(order_id)
            except (asyncpg.exceptions.DeadlockDetectedError, asyncpg.exceptions.SerializationError):
                await r.lpush(DISPATCH_QUEUE, order_id)
            except asyncpg.exceptions.DataError:
                log.warning("dropping malformed order id %r", order_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("dispatch worker %d error", n)
            await asyncio.sleep(0.5)


async def _sweeper() -> None:
    from .locations import flush_dirty_locations

    last_flush = 0.0
    while True:
        try:
            await expire_offers()
            await sweep_offline_riders()
            await requeue_stuck_orders()
            if time.time() - last_flush >= settings.location_flush_interval_s:
                last_flush = time.time()
                await flush_dirty_locations()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("sweeper error")
        await asyncio.sleep(settings.sweep_interval_s)


def start_background() -> list[asyncio.Task]:
    tasks = [asyncio.create_task(_worker(i), name=f"dispatch-worker-{i}") for i in range(settings.dispatch_workers)]
    tasks.append(asyncio.create_task(_sweeper(), name="sweeper"))
    return tasks

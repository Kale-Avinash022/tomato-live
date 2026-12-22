"""Orders: creation (idempotent), the state machine, serialisation and access control."""
import hashlib
import json
import logging
import time
import uuid

from ..config import settings
from ..errors import ApiError, conflict, forbidden, not_found, validation
from ..geo import compute_eta_seconds
from ..infra import DISPATCH_QUEUE, infra, order_channel, order_meta_key, publish, rider_orders_key
from ..security import Principal

log = logging.getLogger("tomato.orders")

STATUSES = ("PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED")
TERMINAL = {"DELIVERED", "CANCELLED"}

# The only legal transitions. Everything else is rejected with 409 ILLEGAL_TRANSITION.
LEGAL = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}
# Who may cancel from which state (customers can no longer cancel once food is ready).
CUSTOMER_CAN_CANCEL_FROM = {"PLACED", "ACCEPTED"}


# ---------------------------------------------------------------- serialisation
def _f(v):
    return float(v) if v is not None else None


def order_row_to_dict(row, rider_pos=None) -> dict:
    eta = None
    if row["status"] not in ("CANCELLED",):
        eta = compute_eta_seconds(
            row["status"],
            rider_pos,
            (row["pickup_lat"], row["pickup_lng"]),
            (row["dest_lat"], row["dest_lng"]),
            row["rider_id"] is not None,
        )
    return {
        "id": str(row["id"]),
        "status": row["status"],
        "total": _f(row["total"]),
        "payment_status": row["payment_status"],
        "customer_id": str(row["customer_id"]),
        "restaurant_id": str(row["restaurant_id"]),
        "rider_id": str(row["rider_id"]) if row["rider_id"] else None,
        "items": row["items"],
        "notes": row["notes"],
        "pickup": {"lat": row["pickup_lat"], "lng": row["pickup_lng"]},
        "delivery": {"lat": row["dest_lat"], "lng": row["dest_lng"]},
        "rider": {"id": str(row["rider_id"]), "lat": rider_pos[0], "lng": rider_pos[1]} if row["rider_id"] and rider_pos else None,
        "eta_seconds": eta,
        "cancel_reason": row["cancel_reason"],
        "created_at": row["created_at"].isoformat(),
        "updated_at": row["updated_at"].isoformat(),
    }


async def load_order(order_id: str, conn=None):
    c = conn or infra.pool
    return await c.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)


async def can_view(row, p: Principal) -> bool:
    if p.role == "admin":
        return True
    if p.role == "customer":
        return str(row["customer_id"]) == p.id
    if p.role == "restaurant":
        return str(row["restaurant_id"]) == p.id
    if p.role == "rider":
        if row["rider_id"] and str(row["rider_id"]) == p.id:
            return True
        return bool(await infra.pool.fetchval("SELECT 1 FROM offers WHERE order_id=$1 AND rider_id=$2 LIMIT 1", row["id"], p.id))
    return False


async def get_order_for(order_id: str, p: Principal):
    row = await load_order(order_id)
    if not row or not await can_view(row, p):
        # Same answer for "does not exist" and "not yours": do not leak existence.
        raise not_found("Order")
    return row


# ---------------------------------------------------------------- redis meta cache
async def write_meta(row) -> None:
    key = order_meta_key(str(row["id"]))
    mapping = {
        "status": row["status"],
        "rider_id": str(row["rider_id"]) if row["rider_id"] else "",
        "plat": row["pickup_lat"], "plng": row["pickup_lng"],
        "dlat": row["dest_lat"], "dlng": row["dest_lng"],
        "customer_id": str(row["customer_id"]), "restaurant_id": str(row["restaurant_id"]),
    }
    pipe = infra.redis.pipeline(transaction=False)
    pipe.hset(key, mapping=mapping)
    pipe.expire(key, 3 * 24 * 3600 if row["status"] not in TERMINAL else 3600)
    await pipe.execute()


async def add_event(conn, order_id, type_, from_status=None, to_status=None, actor_id=None, meta=None) -> None:
    await conn.execute(
        "INSERT INTO order_events(order_id, type, from_status, to_status, actor_id, meta) VALUES ($1,$2,$3,$4,$5,$6)",
        order_id, type_, from_status, to_status, actor_id, meta or {},
    )


async def enqueue_dispatch(order_id: str) -> None:
    await infra.redis.lpush(DISPATCH_QUEUE, str(order_id))


async def emit_status(row, extra: dict | None = None) -> None:
    """Refresh the tracking cache and push a status event to subscribers."""
    from .locations import rider_position

    await write_meta(row)
    pos = None
    if row["rider_id"]:
        rp = await rider_position(str(row["rider_id"]))
        pos = (rp[0], rp[1]) if rp else None
    payload = {
        "type": "status",
        "order_id": str(row["id"]),
        "status": row["status"],
        "rider": {"id": str(row["rider_id"]), "lat": pos[0], "lng": pos[1]} if row["rider_id"] and pos else (
            {"id": str(row["rider_id"])} if row["rider_id"] else None),
        "eta_seconds": compute_eta_seconds(
            row["status"], pos, (row["pickup_lat"], row["pickup_lng"]), (row["dest_lat"], row["dest_lng"]), row["rider_id"] is not None
        ) if row["status"] != "CANCELLED" else None,
        "ts": time.time(),
    }
    if extra:
        payload.update(extra)
    await publish(order_channel(str(row["id"])), payload)


# ---------------------------------------------------------------- creation
def normalise_items(items) -> tuple[list[dict], float | None]:
    out, total, priced = [], 0.0, True
    for it in items:
        d = {"name": it.name or it.item_id or "item", "quantity": it.quantity, "price": it.price}
        out.append(d)
        if it.price is None:
            priced = False
        else:
            total += it.price * it.quantity
    return out, (round(total, 2) if priced and out else None)


async def create_order(p: Principal, body, idem_key: str | None):
    items, items_total = normalise_items(body.items)
    total = items_total if items_total is not None else (body.total if body.total is not None else 0.0)
    if not items and not total:
        raise validation("Order needs at least one item or a positive total")

    async with infra.pool.acquire() as conn:
        restaurant = await conn.fetchrow("SELECT id, lat, lng FROM users WHERE id=$1 AND role='restaurant'", body.restaurant_id)
        if not restaurant or restaurant["lat"] is None:
            raise validation("Unknown restaurant_id", [{"field": "restaurant_id", "message": "no such restaurant"}])
        dest = body.delivery_point()
        if dest is None:
            u = await conn.fetchrow("SELECT lat, lng FROM users WHERE id=$1", p.id)
            if u and u["lat"] is not None:
                dest = (u["lat"], u["lng"])
        if dest is None:
            raise validation("Delivery location is required", [{"field": "delivery", "message": "lat/lng required"}])

        request_hash = hashlib.sha256(
            json.dumps({"r": body.restaurant_id, "i": items, "t": total, "d": dest}, sort_keys=True).encode()
        ).hexdigest()

        order_id = str(uuid.uuid4())
        async with conn.transaction():
            if idem_key:
                inserted = await conn.fetchval(
                    """INSERT INTO idempotency_keys(user_id, key, request_hash, order_id) VALUES ($1,$2,$3,$4)
                       ON CONFLICT (user_id, key) DO NOTHING RETURNING order_id""",
                    p.id, idem_key, request_hash, order_id,
                )
                if inserted is None:
                    # A concurrent request with the same key blocked on the unique index until the first
                    # one committed, so the row is visible now.
                    prev = await conn.fetchrow("SELECT order_id, request_hash FROM idempotency_keys WHERE user_id=$1 AND key=$2", p.id, idem_key)
                    if prev["request_hash"] != request_hash:
                        raise conflict("IDEMPOTENCY_KEY_REUSED", "This Idempotency-Key was already used with a different request body")
                    return await load_order(prev["order_id"], conn), True
            await conn.execute(
                """INSERT INTO orders(id, customer_id, restaurant_id, status, total, items, notes,
                                      pickup_lat, pickup_lng, dest_lat, dest_lng)
                   VALUES ($1,$2,$3,'PLACED',$4,$5,$6,$7,$8,$9,$10)""",
                order_id, p.id, body.restaurant_id, total, items, body.notes,
                restaurant["lat"], restaurant["lng"], dest[0], dest[1],
            )
            await add_event(conn, order_id, "ORDER_PLACED", None, "PLACED", p.id, {"total": total})
        row = await load_order(order_id, conn)
    await write_meta(row)
    await emit_status(row)
    return row, False


# ---------------------------------------------------------------- transitions
def _authorise(target: str, row, p: Principal) -> None:
    uid = p.id
    if p.role == "admin":
        return
    if target in ("ACCEPTED", "READY"):
        if p.role == "restaurant" and str(row["restaurant_id"]) == uid:
            return
    elif target == "PICKED_UP":
        if p.role == "rider" and row["rider_id"] and str(row["rider_id"]) == uid:
            return
        if p.role == "restaurant" and str(row["restaurant_id"]) == uid:
            return
    elif target == "DELIVERED":
        if p.role == "rider" and row["rider_id"] and str(row["rider_id"]) == uid:
            return
    elif target == "CANCELLED":
        if p.role == "customer" and str(row["customer_id"]) == uid:
            return
        if p.role == "restaurant" and str(row["restaurant_id"]) == uid:
            return
    raise forbidden(f"Role '{p.role}' may not move this order to {target}")


async def transition(order_id: str, target: str, p: Principal, reason: str | None = None, system: bool = False):
    """Apply a status change atomically. Returns the updated row."""
    side_effects = []
    async with infra.pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
            if not row or (not system and not await _can_touch(row, p)):
                raise not_found("Order")
            current = row["status"]

            # A restaurant confirming an order that payment already auto-accepted is a harmless no-op.
            if target == "ACCEPTED" and current == "ACCEPTED":
                if not system:
                    _authorise(target, row, p)
                return row

            # Legality is checked BEFORE permissions: an impossible move is a 409 for everyone who can see the order.
            if target not in LEGAL[current]:
                raise conflict("ILLEGAL_TRANSITION", f"Cannot move order from {current} to {target}",
                               {"from": current, "to": target, "allowed": sorted(LEGAL[current])})
            if not system:
                _authorise(target, row, p)
            if target == "CANCELLED" and p.role == "customer" and not system and current not in CUSTOMER_CAN_CANCEL_FROM:
                raise conflict("CANCELLATION_NOT_ALLOWED", f"Customers cannot cancel an order that is {current}",
                               {"from": current})
            if target == "ACCEPTED" and row["payment_status"] != "PAID":
                raise ApiError(402, "PAYMENT_REQUIRED", "Order cannot be accepted before payment succeeds",
                               {"payment_status": row["payment_status"]})
            if target == "PICKED_UP" and not row["rider_id"]:
                raise conflict("NO_RIDER_ASSIGNED", "A rider must accept the delivery before pickup")

            sets = ["status=$2", "updated_at=now()"]
            args = [order_id, target]
            ts_col = {"ACCEPTED": "accepted_at", "READY": "ready_at", "PICKED_UP": "picked_up_at",
                      "DELIVERED": "delivered_at", "CANCELLED": "cancelled_at"}[target]
            sets.append(f"{ts_col}=now()")
            if target == "READY":
                sets.append("next_dispatch_at=now() + interval '2 seconds'")
            if target == "CANCELLED":
                args.append(reason)
                sets.append(f"cancel_reason=${len(args)}")
                if row["payment_status"] == "PAID":
                    sets.append("payment_status='REFUND_DUE'")
            new = await conn.fetchrow(f"UPDATE orders SET {', '.join(sets)} WHERE id=$1 RETURNING *", *args)
            await add_event(conn, order_id, "STATUS_CHANGED", current, target, None if system else p.id, {"reason": reason} if reason else {})

            if target == "CANCELLED":
                # free everything this order was holding: pending offer + rider slot
                released = await conn.fetch(
                    "UPDATE offers SET status='CANCELLED', responded_at=now() WHERE order_id=$1 AND status='PENDING' RETURNING rider_id", order_id)
                for r in released:
                    await conn.execute("UPDATE riders SET load=load-1 WHERE id=$1", r["rider_id"])
                if row["rider_id"]:
                    await conn.execute("UPDATE riders SET load=load-1 WHERE id=$1", row["rider_id"])
                    side_effects.append(("rider_done", str(row["rider_id"]), order_id))
            elif target == "DELIVERED":
                await conn.execute("UPDATE riders SET load=load-1 WHERE id=$1", row["rider_id"])
                side_effects.append(("rider_done", str(row["rider_id"]), order_id))
            elif target == "READY":
                side_effects.append(("dispatch", order_id))

    for fx in side_effects:
        if fx[0] == "rider_done":
            await infra.redis.srem(rider_orders_key(fx[1]), fx[2])
        elif fx[0] == "dispatch":
            await enqueue_dispatch(fx[1])
    await emit_status(new)
    return new


async def _can_touch(row, p: Principal) -> bool:
    """Existence check for transition callers: hides orders the caller has nothing to do with."""
    if p.role == "admin":
        return True
    if p.role == "customer":
        return str(row["customer_id"]) == p.id
    if p.role == "restaurant":
        return str(row["restaurant_id"]) == p.id
    if p.role == "rider":
        return bool(row["rider_id"]) and str(row["rider_id"]) == p.id
    return False

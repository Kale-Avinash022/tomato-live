import random
import uuid

from fastapi import APIRouter, Depends

from ..config import settings
from ..errors import not_found
from ..infra import GEO_KEY, SEEN_KEY, infra
from ..schemas import EvalActorsIn
from ..security import Principal, create_token, require_roles
import time

router = APIRouter(tags=["system"])


@router.get("/health", summary="Liveness + dependency check")
async def health():
    await infra.pool.fetchval("SELECT 1")
    await infra.redis.ping()
    return {"status": "ok"}


@router.get("/api/admin/stats", summary="Counts by order status and rider load")
async def stats(p: Principal = Depends(require_roles("admin"))):
    by_status = await infra.pool.fetch("SELECT status, count(*) n FROM orders GROUP BY status")
    riders = await infra.pool.fetchrow("SELECT count(*) n, coalesce(sum(load),0) load, coalesce(sum(capacity),0) cap FROM riders")
    online = await infra.redis.zcount(SEEN_KEY, time.time() - settings.offline_after_s, "+inf")
    return {"orders_by_status": {r["status"]: r["n"] for r in by_status},
            "riders": {"total": riders["n"], "online": online, "load": riders["load"], "capacity": riders["cap"]}}


def _jitter(lat, lng, radius_m):
    import math
    r = radius_m * math.sqrt(random.random())
    a = random.random() * 2 * math.pi
    return lat + (r * math.cos(a)) / 111_320, lng + (r * math.sin(a)) / (111_320 * math.cos(math.radians(lat)))


@router.post("/api/eval/actors", summary="TEST HOOK: create riders / restaurants / customers with tokens (needs ENABLE_EVAL_HOOKS=true)")
async def eval_actors(body: EvalActorsIn):
    if not settings.enable_eval_hooks:
        raise not_found("Resource")
    lat, lng = body.near.lat, body.near.lng
    users, riders, out = [], [], {"riders": [], "restaurants": [], "customers": []}
    tag = uuid.uuid4().hex[:6]
    for i in range(body.riders):
        uid = str(uuid.uuid4()); la, ln = _jitter(lat, lng, 1500)
        users.append((uid, "rider", f"rider-{tag}-{i}", la, ln)); riders.append((uid, body.rider_capacity, la, ln))
        out["riders"].append({"id": uid, "token": create_token(uid, "rider"), "capacity": body.rider_capacity})
    for i in range(body.restaurants):
        uid = str(uuid.uuid4()); la, ln = _jitter(lat, lng, 1200)
        users.append((uid, "restaurant", f"restaurant-{tag}-{i}", la, ln))
        out["restaurants"].append({"id": uid, "token": create_token(uid, "restaurant")})
    for i in range(body.customers):
        uid = str(uuid.uuid4()); la, ln = _jitter(lat, lng, 3000)
        users.append((uid, "customer", f"customer-{tag}-{i}", la, ln))
        out["customers"].append({"id": uid, "token": create_token(uid, "customer")})
    async with infra.pool.acquire() as conn:
        async with conn.transaction():
            await conn.executemany("INSERT INTO users(id, role, name, lat, lng) VALUES ($1,$2,$3,$4,$5)", users)
            if riders:
                await conn.executemany("INSERT INTO riders(id, capacity, last_lat, last_lng, last_seen) VALUES ($1,$2,$3,$4,now())", riders)
    if riders:  # new riders start online at their spawn point
        now = time.time()
        pipe = infra.redis.pipeline(transaction=False)
        for uid, _cap, la, ln in riders:
            pipe.geoadd(GEO_KEY, (ln, la, uid))
            pipe.zadd(SEEN_KEY, {uid: now})
        await pipe.execute()
    return out

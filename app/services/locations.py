"""Rider location ingestion.

Hot path = one pipelined Redis round trip (GEOADD + ZADD + SADD + SMEMBERS) - no SQL.
Postgres only gets the *last known* position, written in batches by `flush_dirty_locations`.
"""
import json
import logging
import time

from ..config import settings
from ..geo import compute_eta_seconds
from ..infra import DIRTY_KEY, GEO_KEY, SEEN_KEY, infra, order_channel, order_meta_key, rider_orders_key

log = logging.getLogger("tomato.locations")


async def record_ping(rider_id: str, lat: float, lng: float) -> int:
    r = infra.redis
    now = time.time()
    pipe = r.pipeline(transaction=False)
    pipe.geoadd(GEO_KEY, (lng, lat, rider_id))
    pipe.zadd(SEEN_KEY, {rider_id: now})
    pipe.sadd(DIRTY_KEY, rider_id)
    pipe.smembers(rider_orders_key(rider_id))
    res = await pipe.execute()
    order_ids = list(res[-1])
    if order_ids:
        await _publish_location(rider_id, lat, lng, now, order_ids)
    return len(order_ids)


async def _publish_location(rider_id, lat, lng, now, order_ids) -> None:
    r = infra.redis
    pipe = r.pipeline(transaction=False)
    for oid in order_ids:
        pipe.hgetall(order_meta_key(oid))
    metas = await pipe.execute()
    pipe = r.pipeline(transaction=False)
    for oid, m in zip(order_ids, metas):
        if not m:
            continue
        eta = compute_eta_seconds(
            m["status"], (lat, lng), (float(m["plat"]), float(m["plng"])), (float(m["dlat"]), float(m["dlng"])), True
        )
        payload = {
            "type": "location",
            "order_id": oid,
            "status": m["status"],
            "rider": {"id": rider_id, "lat": lat, "lng": lng},
            "eta_seconds": eta,
            "eta_at": int(now + eta) if eta is not None else None,
            "ts": now,
        }
        pipe.publish(order_channel(oid), json.dumps(payload))
    await pipe.execute()


async def rider_position(rider_id: str):
    """(lat, lng, last_seen_epoch) from Redis, or None if the rider has never pinged / was swept."""
    r = infra.redis
    pipe = r.pipeline(transaction=False)
    pipe.geopos(GEO_KEY, rider_id)
    pipe.zscore(SEEN_KEY, rider_id)
    pos, seen = await pipe.execute()
    if not pos or pos[0] is None or seen is None:
        return None
    return pos[0][1], pos[0][0], float(seen)


def is_online(last_seen: float | None) -> bool:
    return last_seen is not None and (time.time() - last_seen) <= settings.offline_after_s


async def flush_dirty_locations(batch: int = 1000) -> int:
    """Write-behind: persist last known positions to Postgres in one UNNEST statement."""
    r = infra.redis
    ids = await r.spop(DIRTY_KEY, batch)
    if not ids:
        return 0
    pipe = r.pipeline(transaction=False)
    pipe.geopos(GEO_KEY, *ids)
    pipe.zmscore(SEEN_KEY, ids)
    pos, seen = await pipe.execute()
    rows = [(i, p[1], p[0], s) for i, p, s in zip(ids, pos, seen) if p is not None and s is not None]
    if rows:
        await infra.pool.execute(
            """UPDATE riders r SET last_lat = v.lat, last_lng = v.lng, last_seen = to_timestamp(v.seen)
               FROM unnest($1::uuid[], $2::float8[], $3::float8[], $4::float8[]) AS v(id, lat, lng, seen)
               WHERE r.id = v.id""",
            [x[0] for x in rows], [x[1] for x in rows], [x[2] for x in rows], [x[3] for x in rows],
        )
    return len(rows)

"""Shared connections (Postgres pool + Redis) and the Redis key names used across modules."""
import asyncio
import json
from pathlib import Path

import asyncpg
import redis.asyncio as aioredis

from .config import settings

# ---- Redis key names -------------------------------------------------------
GEO_KEY = "riders:geo"          # GEOADD: members are rider ids
SEEN_KEY = "riders:seen"        # ZSET rider id -> last ping (unix seconds); powers offline detection
DIRTY_KEY = "riders:dirty"      # SET of riders whose last position still has to be flushed to Postgres
DISPATCH_QUEUE = "dispatch:queue"  # LIST of order ids waiting for the dispatch worker


def rider_orders_key(rider_id: str) -> str:
    return f"rider:{rider_id}:orders"   # SET of the rider's active order ids


def order_meta_key(order_id: str) -> str:
    return f"order:{order_id}:meta"     # HASH: cached routing/status data for tracking


def order_channel(order_id: str) -> str:
    return f"evt:order:{order_id}"      # pub/sub channel for tracking events


class Infra:
    pool: asyncpg.Pool
    redis: aioredis.Redis


infra = Infra()


async def _init_conn(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")
    await conn.set_type_codec("json", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def connect() -> None:
    infra.pool = await asyncpg.create_pool(
        settings.database_url, min_size=2, max_size=settings.db_pool_max, init=_init_conn, command_timeout=30
    )
    infra.redis = aioredis.from_url(settings.redis_url, decode_responses=True, max_connections=100)
    await infra.redis.ping()
    schema = (Path(__file__).parent / "schema.sql").read_text()
    async with infra.pool.acquire() as conn:
        # Several workers may boot at once: serialise schema creation.
        await conn.execute("SELECT pg_advisory_lock(727001)")
        try:
            await conn.execute(schema)
        finally:
            await conn.execute("SELECT pg_advisory_unlock(727001)")


async def disconnect() -> None:
    await infra.redis.aclose()
    await infra.pool.close()


async def publish(channel: str, payload: dict) -> None:
    try:
        await infra.redis.publish(channel, json.dumps(payload, default=str))
    except Exception:  # realtime is best-effort, never fail a write because of it
        pass

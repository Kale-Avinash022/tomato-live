"""Integration tests run the REAL app (uvicorn in a thread) against a real Postgres + Redis.

Needs Postgres and Redis running (docker compose up -d). Uses its own database `tomato_test` and Redis db 1.
Short timers (offer TTL 4s, offline after 5s) keep the time-based tests fast.
"""
import asyncio
import os
import threading
import time

import asyncpg
import httpx
import pytest

PG_ADMIN = os.getenv("TEST_PG_ADMIN_URL", "postgresql://postgres:postgres@127.0.0.1:5432/postgres")
TEST_DB_URL = os.getenv("TEST_DATABASE_URL", PG_ADMIN.rsplit("/", 1)[0] + "/tomato_test")
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL", "redis://127.0.0.1:6379/1")
PORT = 8765
BASE = f"http://127.0.0.1:{PORT}"

os.environ.update({
    "DATABASE_URL": TEST_DB_URL, "REDIS_URL": TEST_REDIS_URL, "ENABLE_EVAL_HOOKS": "true",
    "OFFER_TTL_SECONDS": "4", "RIDER_OFFLINE_AFTER_SECONDS": "5", "SWEEP_INTERVAL_SECONDS": "0.5",
    "DISPATCH_RETRY_SECONDS": "0.5", "WEBHOOK_SECRET": "whsec_aiopen_r2_test", "RATE_LIMIT_ORDERS_PER_MIN": "100000",
})


async def _reset_db():
    admin = await asyncpg.connect(PG_ADMIN)
    await admin.execute("DROP DATABASE IF EXISTS tomato_test WITH (FORCE)")
    await admin.execute("CREATE DATABASE tomato_test")
    await admin.close()


@pytest.fixture(scope="session", autouse=True)
def server():
    asyncio.run(_reset_db())
    import redis

    redis.Redis.from_url(TEST_REDIS_URL).flushdb()
    import uvicorn
    from app.main import app

    srv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=PORT, log_level="warning"))
    th = threading.Thread(target=srv.run, daemon=True)
    th.start()
    for _ in range(100):
        try:
            if httpx.get(f"{BASE}/health", timeout=1).status_code == 200:
                break
        except Exception:
            time.sleep(0.1)
    else:
        raise RuntimeError("server did not start")
    yield
    srv.should_exit = True
    th.join(timeout=5)


@pytest.fixture()
def http():
    with httpx.Client(base_url=BASE, timeout=20) as c:
        yield c


def db(sql: str, *args):
    async def run():
        conn = await asyncpg.connect(TEST_DB_URL)
        try:
            return await conn.fetch(sql, *args)
        finally:
            await conn.close()

    return asyncio.run(run())

import logging
import uuid
from contextlib import asynccontextmanager

from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse

from . import infra as infra_mod
from .config import settings
from .errors import install_error_handlers
from .infra import infra
from .routers import auth, orders, payments, riders, support, system, tracking
from .security import hash_password_sync
from .services import dispatch
from .services.events import hub

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("tomato")


async def _seed_admin() -> None:
    import asyncio

    exists = await infra.pool.fetchval("SELECT 1 FROM users WHERE email=$1", settings.admin_email)
    if exists:
        return
    pw = await asyncio.to_thread(hash_password_sync, settings.admin_password)
    await infra.pool.execute(
        "INSERT INTO users(id, role, name, email, password_hash) VALUES ($1,'admin','Admin',$2,$3) ON CONFLICT DO NOTHING",
        str(uuid.uuid4()), settings.admin_email, pw)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await infra_mod.connect()
    await _seed_admin()
    hub.start()
    tasks = dispatch.start_background()   # dispatch workers + sweeper live in-process; all state is in PG/Redis
    log.info("started: %d dispatch workers, eval hooks=%s", settings.dispatch_workers, settings.enable_eval_hooks)
    try:
        yield
    finally:
        for t in tasks:
            t.cancel()
        await hub.stop()
        await infra_mod.disconnect()


app = FastAPI(
    title="Tomato Live",
    version="1.0.0",
    description="Order dispatch and live tracking backend. Auth: `Authorization: Bearer <JWT>` (get one from /api/auth/login "
                "or, on test deployments, /api/eval/actors).",
    lifespan=lifespan,
    docs_url="/docs",
    openapi_url="/openapi.json",
)
install_error_handlers(app)


@app.middleware("http")
async def request_id(request: Request, call_next):
    request.state.request_id = request.headers.get("x-request-id") or uuid.uuid4().hex[:12]
    response = await call_next(request)
    response.headers["X-Request-ID"] = request.state.request_id
    return response


for r in (auth.router, orders.router, tracking.router, riders.router, payments.router, support.router, system.router):
    app.include_router(r)


@app.get("/demo", include_in_schema=False)
async def demo():
    """Single-page demo console that drives the API (handy for showing the system working)."""
    return FileResponse(Path(__file__).parent / "static" / "demo.html")

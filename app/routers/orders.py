from fastapi import APIRouter, Depends, Header, Response

from ..config import settings
from ..errors import parse_uuid
from ..infra import infra
from ..ratelimit import rate_limit
from ..schemas import OrderIn, StatusIn
from ..security import Principal, current_principal, require_roles
from ..services import orders as svc
from ..services.locations import rider_position

router = APIRouter(prefix="/api/orders", tags=["orders"])


async def _out(row) -> dict:
    pos = None
    if row["rider_id"]:
        rp = await rider_position(str(row["rider_id"]))
        pos = (rp[0], rp[1]) if rp else None
    return svc.order_row_to_dict(row, pos)


@router.post("", status_code=201, summary="Create an order (send an Idempotency-Key header to make retries safe)")
async def create_order(
    body: OrderIn,
    response: Response,
    p: Principal = Depends(require_roles("customer", "admin")),
    _rl=Depends(rate_limit("orders", lambda: settings.rl_orders)),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key", max_length=200),
):
    row, replay = await svc.create_order(p, body, idempotency_key)
    if replay:
        response.headers["Idempotent-Replay"] = "true"
    return await _out(row)


@router.get("", summary="List my orders (admin: all)")
async def list_orders(limit: int = 20, p: Principal = Depends(current_principal)):
    limit = max(1, min(limit, 100))
    col = {"customer": "customer_id", "restaurant": "restaurant_id", "rider": "rider_id"}.get(p.role)
    if col:
        rows = await infra.pool.fetch(f"SELECT * FROM orders WHERE {col}=$1 ORDER BY created_at DESC LIMIT $2", p.id, limit)
    else:
        rows = await infra.pool.fetch("SELECT * FROM orders ORDER BY created_at DESC LIMIT $1", limit)
    return {"orders": [svc.order_row_to_dict(r) for r in rows]}


@router.get("/{order_id}", summary="Get one order")
async def get_order(order_id: str, p: Principal = Depends(current_principal)):
    row = await svc.get_order_for(parse_uuid(order_id, "Order"), p)
    return await _out(row)


@router.post("/{order_id}/status", summary="Move an order to a new status (state machine enforced)")
async def set_status(order_id: str, body: StatusIn, p: Principal = Depends(current_principal)):
    row = await svc.transition(parse_uuid(order_id, "Order"), body.status, p, body.reason)
    return await _out(row)


@router.get("/{order_id}/timeline", summary="Event history of an order")
async def timeline(order_id: str, p: Principal = Depends(current_principal)):
    row = await svc.get_order_for(parse_uuid(order_id, "Order"), p)
    ev = await infra.pool.fetch("SELECT type, from_status, to_status, meta, at FROM order_events WHERE order_id=$1 ORDER BY id", row["id"])
    return {"order_id": str(row["id"]), "events": [
        {"type": e["type"], "from": e["from_status"], "to": e["to_status"], "meta": e["meta"], "at": e["at"].isoformat()} for e in ev]}


@router.post("/{order_id}/pay", summary="Mock payment provider: sends a correctly signed webhook for this order")
async def mock_pay(order_id: str, p: Principal = Depends(require_roles("customer", "admin"))):
    from ..services import payments

    row = await svc.get_order_for(parse_uuid(order_id, "Order"), p)
    body, _sig = payments.build_mock_event(str(row["id"]), float(row["total"]))
    return await payments.process_event(body)

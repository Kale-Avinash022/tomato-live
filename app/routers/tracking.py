import asyncio
import json

from fastapi import APIRouter, Query, Request
from fastapi.responses import StreamingResponse

from ..errors import parse_uuid, unauthorized
from ..infra import infra, order_meta_key
from ..geo import compute_eta_seconds
from ..security import decode_token
from ..services import orders as svc
from ..services.events import hub
from ..services.locations import rider_position

router = APIRouter(prefix="/api/orders", tags=["tracking"])


def _sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data, default=str)}\n\n"


async def snapshot(order_id: str) -> dict:
    row = await svc.load_order(order_id)
    pos = None
    if row["rider_id"]:
        rp = await rider_position(str(row["rider_id"]))
        pos = (rp[0], rp[1]) if rp else None
    eta = None if row["status"] == "CANCELLED" else compute_eta_seconds(
        row["status"], pos, (row["pickup_lat"], row["pickup_lng"]), (row["dest_lat"], row["dest_lng"]), row["rider_id"] is not None)
    return {
        "type": "snapshot", "order_id": order_id, "status": row["status"],
        "rider": ({"id": str(row["rider_id"]), "lat": pos[0], "lng": pos[1]} if pos else
                  ({"id": str(row["rider_id"])} if row["rider_id"] else None)),
        "eta_seconds": eta, "delivery": {"lat": row["dest_lat"], "lng": row["dest_lng"]},
        "pickup": {"lat": row["pickup_lat"], "lng": row["pickup_lng"]},
    }


@router.get("/{order_id}/track", summary="Server-Sent Events stream: snapshot, status, rider_assigned, location and eta events")
async def track(request: Request, order_id: str, token: str | None = Query(default=None, description="JWT, for EventSource clients that cannot set headers")):
    auth = request.headers.get("authorization", "")
    raw = auth[7:] if auth.lower().startswith("bearer ") else token
    if not raw:
        raise unauthorized("Missing bearer token (or ?token=)")
    p = decode_token(raw)
    oid = parse_uuid(order_id, "Order")
    await svc.get_order_for(oid, p)

    async def stream():
        q = hub.subscribe(oid)  # subscribe first so nothing between snapshot and loop is missed
        try:
            first = await snapshot(oid)
            yield _sse("snapshot", first)
            if first["status"] in svc.TERMINAL:
                return
            while True:
                try:
                    ev = await asyncio.wait_for(q.get(), timeout=10)
                except asyncio.TimeoutError:
                    snap = await snapshot(oid)
                    snap["type"] = "eta"
                    yield _sse("eta", snap)  # periodic ETA refresh doubles as keep-alive
                    continue
                yield _sse(ev.get("type", "update"), ev)
                if ev.get("type") == "status" and ev.get("status") in svc.TERMINAL:
                    return
        finally:
            hub.unsubscribe(oid, q)

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no", "Connection": "keep-alive"})

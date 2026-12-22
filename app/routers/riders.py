from fastapi import APIRouter, Depends

from ..config import settings
from ..errors import forbidden, not_found, parse_uuid
from ..infra import infra
from ..ratelimit import rate_limit
from ..schemas import LocationIn
from ..security import Principal, current_principal
from ..services import dispatch
from ..services.locations import is_online, record_ping, rider_position

router = APIRouter(prefix="/api/riders", tags=["riders"])


def _own(rider_id: str, p: Principal) -> str:
    rid = parse_uuid(rider_id, "Rider")
    if p.role == "admin" or (p.role == "rider" and p.id == rid):
        return rid
    raise forbidden("Riders can only act on their own account")


@router.post("/{rider_id}/location", summary="Location ping (every ~5s). Silent for 60s => offline")
async def location(rider_id: str, body: LocationIn, p: Principal = Depends(current_principal),
                   _rl=Depends(rate_limit("ping", lambda: settings.rl_location))):
    rid = _own(rider_id, p)
    active = await record_ping(rid, body.lat, body.lng)
    return {"ok": True, "online": True, "active_orders": active}


@router.get("/{rider_id}", summary="Rider status (online is computed from the last ping)")
async def get_rider(rider_id: str, p: Principal = Depends(current_principal)):
    rid = _own(rider_id, p)
    row = await infra.pool.fetchrow("SELECT id, capacity, load FROM riders WHERE id=$1", rid)
    if not row:
        raise not_found("Rider")
    pos = await rider_position(rid)
    return {"id": rid, "capacity": row["capacity"], "load": row["load"],
            "online": bool(pos and is_online(pos[2])),
            "location": {"lat": pos[0], "lng": pos[1]} if pos else None,
            "seconds_since_last_ping": int(__import__("time").time() - pos[2]) if pos else None}


@router.get("/{rider_id}/offers", summary="Pending offers for this rider")
async def offers(rider_id: str, p: Principal = Depends(current_principal)):
    rid = _own(rider_id, p)
    rows = await infra.pool.fetch(
        """SELECT f.id, f.order_id, f.distance_m, f.expires_at, o.pickup_lat, o.pickup_lng, o.dest_lat, o.dest_lng, o.total
           FROM offers f JOIN orders o ON o.id = f.order_id
           WHERE f.rider_id=$1 AND f.status='PENDING' AND f.expires_at > now() ORDER BY f.created_at""", rid)
    return {"offers": [{
        "offer_id": str(r["id"]), "order_id": str(r["order_id"]), "distance_m": round(r["distance_m"] or 0),
        "expires_at": r["expires_at"].isoformat(), "total": float(r["total"]),
        "pickup": {"lat": r["pickup_lat"], "lng": r["pickup_lng"]}, "delivery": {"lat": r["dest_lat"], "lng": r["dest_lng"]},
    } for r in rows]}


@router.post("/{rider_id}/offers/{offer_id}/accept", summary="Accept an offer (409 OFFER_EXPIRED after the 30s window)")
async def accept(rider_id: str, offer_id: str, p: Principal = Depends(current_principal)):
    rid = _own(rider_id, p)
    return await dispatch.accept_offer(rid, parse_uuid(offer_id, "Offer"))


@router.post("/{rider_id}/offers/{offer_id}/reject", summary="Decline an offer; it moves to the next rider immediately")
async def reject(rider_id: str, offer_id: str, p: Principal = Depends(current_principal)):
    rid = _own(rider_id, p)
    return await dispatch.reject_offer(rid, parse_uuid(offer_id, "Offer"))

"""Payments: signed webhook verification, idempotent processing, and a mock provider."""
import hashlib
import hmac
import json
import time
import uuid
from decimal import Decimal

from ..config import settings
from ..errors import ApiError, validation
from ..infra import infra
from . import orders as order_svc


def sign(raw_body: bytes, t: int | None = None, secret: str | None = None) -> str:
    t = int(t if t is not None else time.time())
    mac = hmac.new((secret or settings.webhook_secret).encode(), f"{t}.".encode() + raw_body, hashlib.sha256).hexdigest()
    return f"t={t},v1={mac}"


def verify_signature(header: str | None, raw_body: bytes) -> None:
    """Raises 401 for anything forged / malformed / outside the replay window."""
    if not header:
        raise ApiError(401, "INVALID_SIGNATURE", "Missing X-Signature header")
    parts = {}
    sigs = []
    for piece in header.split(","):
        k, _, v = piece.strip().partition("=")
        if k == "v1":
            sigs.append(v)
        else:
            parts[k] = v
    try:
        t = int(parts["t"])
    except (KeyError, ValueError):
        raise ApiError(401, "INVALID_SIGNATURE", "Malformed X-Signature header")
    expected = hmac.new(settings.webhook_secret.encode(), f"{t}.".encode() + raw_body, hashlib.sha256).hexdigest()
    if not any(hmac.compare_digest(expected, s) for s in sigs):
        raise ApiError(401, "INVALID_SIGNATURE", "Signature does not match payload")
    # Checked after the HMAC so an attacker learns nothing without a valid signature.
    if abs(time.time() - t) > settings.webhook_tolerance_s:
        raise ApiError(401, "STALE_SIGNATURE", f"Timestamp outside the {settings.webhook_tolerance_s}s tolerance (possible replay)")


async def process_event(raw_body: bytes) -> dict:
    try:
        event = json.loads(raw_body)
        event_id = str(event["id"])
        etype = str(event["type"])
        data = event.get("data") or {}
    except Exception:
        raise validation("Webhook body must be JSON with id, type and data")

    if etype != "payment.succeeded":
        # Unknown / other events are acknowledged (2xx) so the provider stops retrying, but change nothing.
        await infra.pool.execute(
            "INSERT INTO payment_events(id, order_id, type, outcome) VALUES ($1,NULL,$2,'IGNORED') ON CONFLICT (id) DO NOTHING", event_id, etype)
        return {"received": True, "outcome": "IGNORED"}

    try:
        order_id = str(uuid.UUID(str(data["order_id"])))
        amount = Decimal(str(data["amount"]))
    except Exception:
        raise validation("data.order_id (uuid) and data.amount (number) are required")

    async with infra.pool.acquire() as conn:
        async with conn.transaction():
            # The primary key on event id makes processing idempotent even under concurrent deliveries.
            first = await conn.fetchval(
                "INSERT INTO payment_events(id, order_id, amount, type, outcome) VALUES ($1,$2,$3,$4,'PROCESSING') "
                "ON CONFLICT (id) DO NOTHING RETURNING id", event_id, order_id, amount, etype)
            if first is None:
                return {"received": True, "outcome": "DUPLICATE", "duplicate": True}

            order = await conn.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
            if order is None:
                await conn.execute("UPDATE payment_events SET outcome='UNKNOWN_ORDER' WHERE id=$1", event_id)
                outcome, new = "UNKNOWN_ORDER", None
            else:
                total = order["total"]
                # accept the exact amount, or the same amount expressed in minor units (paise/cents)
                amount_ok = amount >= total or (total > 0 and amount == total * 100)
                if not amount_ok:
                    await conn.execute("UPDATE payment_events SET outcome='AMOUNT_MISMATCH' WHERE id=$1", event_id)
                    outcome, new = "AMOUNT_MISMATCH", None
                elif order["status"] == "CANCELLED":
                    await conn.execute("UPDATE orders SET payment_status='REFUND_DUE', updated_at=now() WHERE id=$1", order_id)
                    await conn.execute("UPDATE payment_events SET outcome='REFUND_DUE' WHERE id=$1", event_id)
                    outcome, new = "REFUND_DUE", None
                elif order["payment_status"] == "PAID":
                    await conn.execute("UPDATE payment_events SET outcome='ALREADY_PAID' WHERE id=$1", event_id)
                    outcome, new = "ALREADY_PAID", None
                else:
                    # Payment is what accepts the order: PLACED -> ACCEPTED in the same transaction.
                    new_status = "ACCEPTED" if order["status"] == "PLACED" else order["status"]
                    new = await conn.fetchrow(
                        """UPDATE orders SET payment_status='PAID', status=$2, updated_at=now(),
                                  accepted_at = CASE WHEN $2 = 'ACCEPTED' AND status = 'PLACED' THEN now() ELSE accepted_at END
                           WHERE id=$1 RETURNING *""", order_id, new_status)
                    await order_svc.add_event(conn, order_id, "PAYMENT_SUCCEEDED", order["status"], new_status, None,
                                              {"event_id": event_id, "amount": str(amount)})
                    await conn.execute("UPDATE payment_events SET outcome='PAID' WHERE id=$1", event_id)
                    outcome = "PAID"
    if new is not None:
        await order_svc.emit_status(new)
    return {"received": True, "outcome": outcome, "order_id": order_id}


# ---- mock provider: builds and signs an event exactly like a real provider would -------------------
def build_mock_event(order_id: str, amount: float, event_id: str | None = None) -> tuple[bytes, str]:
    body = json.dumps({"id": event_id or f"evt_{uuid.uuid4().hex[:16]}", "type": "payment.succeeded",
                       "data": {"order_id": order_id, "amount": amount}}, separators=(",", ":")).encode()
    return body, sign(body)

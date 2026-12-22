"""AI support: grounded answers via tool calls + delay classification for ops.

Every fact in an answer comes from a tool that reads the database / Redis. Two interchangeable "brains":

* LLM brain (optional): any OpenAI-compatible chat API with function calling. The model may only
  use tool results; the final text is then checked by `check_grounding` and discarded if it names a
  status that differs from the real one.
* Rules brain (default, no key needed): picks the same tools from the question and fills a template
  from the tool results. It is also the fallback whenever the LLM fails or is ungrounded.
"""
import json
import logging
import re
import time
import uuid
from datetime import datetime, timezone

import httpx

from ..config import settings
from ..geo import compute_eta_seconds
from ..infra import infra
from ..security import Principal
from . import orders as order_svc
from .locations import is_online, rider_position

log = logging.getLogger("tomato.support")

UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
STATUS_WORDS = ("PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED")

DELAY_REASONS = {
    "ON_TRACK": "Nothing is delayed.",
    "AWAITING_PAYMENT": "Payment has not been confirmed yet, so the restaurant has not been asked to start.",
    "KITCHEN_PREP": "The restaurant is preparing the food.",
    "KITCHEN_PREP_DELAY": "The restaurant is taking longer than usual to prepare the food.",
    "DISPATCHING": "The food is ready and we are finding a rider.",
    "AWAITING_RIDER_ACCEPTANCE": "A rider has been offered the delivery and we are waiting for them to accept.",
    "NO_RIDER_AVAILABLE": "No rider nearby has been able to take this order yet; we keep widening the search.",
    "RIDER_NOT_ACCEPTING": "Nearby riders were offered the order but did not accept in time.",
    "RIDER_TO_PICKUP": "A rider has accepted and is heading to the restaurant.",
    "RIDER_SLOW_TO_PICKUP": "The rider has taken longer than expected to reach the restaurant.",
    "RIDER_OFFLINE": "The assigned rider's app has stopped sending location updates.",
    "IN_TRANSIT": "The rider is on the way to you.",
    "IN_TRANSIT_SLOW": "The delivery is taking longer than the original estimate.",
    "DELIVERED": "The order has been delivered.",
    "CANCELLED": "The order was cancelled.",
}
DELAYED_REASONS = {"KITCHEN_PREP_DELAY", "NO_RIDER_AVAILABLE", "RIDER_NOT_ACCEPTING", "RIDER_SLOW_TO_PICKUP",
                   "RIDER_OFFLINE", "IN_TRANSIT_SLOW", "AWAITING_PAYMENT_DELAY"}


def _age(ts) -> int:
    return int((datetime.now(timezone.utc) - ts).total_seconds()) if ts else 0


# =============================================================== tools (read-only, scoped to the caller)
async def _scoped_order(order_id: str, p: Principal):
    try:
        order_id = str(uuid.UUID(order_id))
    except Exception:
        return None
    row = await order_svc.load_order(order_id)
    if row is None or not await order_svc.can_view(row, p):
        return None
    return row


async def tool_get_order(args: dict, p: Principal) -> dict:
    row = await _scoped_order(str(args.get("order_id", "")), p)
    if row is None:
        return {"found": False, "error": "No order with that id exists for this account."}
    pos = None
    rider_online = None
    if row["rider_id"]:
        rp = await rider_position(str(row["rider_id"]))
        if rp:
            pos = (rp[0], rp[1])
            rider_online = is_online(rp[2])
        else:
            rider_online = False
    eta = None if row["status"] == "CANCELLED" else compute_eta_seconds(
        row["status"], pos, (row["pickup_lat"], row["pickup_lng"]), (row["dest_lat"], row["dest_lng"]), row["rider_id"] is not None)
    return {
        "found": True, "order_id": str(row["id"]), "status": row["status"], "payment_status": row["payment_status"],
        "total": float(row["total"]), "rider_assigned": row["rider_id"] is not None, "rider_online": rider_online,
        "eta_minutes": round(eta / 60) if eta is not None else None,
        "placed_seconds_ago": _age(row["created_at"]),
        "seconds_in_current_stage": _age(_stage_ts(row)),
    }


def _stage_ts(row):
    return {
        "PLACED": row["created_at"], "ACCEPTED": row["accepted_at"], "READY": row["assigned_at"] or row["ready_at"],
        "PICKED_UP": row["picked_up_at"], "DELIVERED": row["delivered_at"], "CANCELLED": row["cancelled_at"],
    }[row["status"]] or row["updated_at"]


async def tool_get_rider_location(args: dict, p: Principal) -> dict:
    row = await _scoped_order(str(args.get("order_id", "")), p)
    if row is None:
        return {"found": False, "error": "No order with that id exists for this account."}
    if not row["rider_id"]:
        return {"found": True, "rider_assigned": False}
    rp = await rider_position(str(row["rider_id"]))
    if not rp:
        return {"found": True, "rider_assigned": True, "location_known": False}
    return {"found": True, "rider_assigned": True, "location_known": True, "lat": rp[0], "lng": rp[1],
            "seconds_since_last_update": int(time.time() - rp[2]), "rider_online": is_online(rp[2])}


async def tool_get_order_timeline(args: dict, p: Principal) -> dict:
    row = await _scoped_order(str(args.get("order_id", "")), p)
    if row is None:
        return {"found": False, "error": "No order with that id exists for this account."}
    ev = await infra.pool.fetch("SELECT type, from_status, to_status, at FROM order_events WHERE order_id=$1 ORDER BY id", row["id"])
    return {"found": True, "events": [{"type": e["type"], "from": e["from_status"], "to": e["to_status"], "at": e["at"].isoformat()} for e in ev]}


async def classify_row(row) -> dict:
    """Pure function of order data: why is (or isn't) this order late?"""
    status = row["status"]
    stage_age = _age(_stage_ts(row))
    evidence = {"status": status, "seconds_in_stage": stage_age}
    reason = "ON_TRACK"

    if status == "PLACED":
        reason = "AWAITING_PAYMENT"
    elif status == "ACCEPTED":
        reason = "KITCHEN_PREP_DELAY" if stage_age > settings.sla_prep_s else "KITCHEN_PREP"
    elif status == "READY" and row["rider_id"] is None:
        offers = await infra.pool.fetch("SELECT status FROM offers WHERE order_id=$1", row["id"])
        evidence["offers"] = {s: sum(1 for o in offers if o["status"] == s) for s in {o["status"] for o in offers}}
        evidence["dispatch_attempts"] = row["dispatch_attempts"]
        if any(o["status"] == "PENDING" for o in offers):
            reason = "AWAITING_RIDER_ACCEPTANCE"
        elif any(o["status"] in ("EXPIRED", "REJECTED") for o in offers):
            reason = "RIDER_NOT_ACCEPTING" if stage_age > settings.sla_assign_s else "DISPATCHING"
        elif row["dispatch_attempts"] > 0:
            reason = "NO_RIDER_AVAILABLE"
        else:
            reason = "DISPATCHING"
        if reason == "DISPATCHING" and stage_age > settings.sla_assign_s:
            reason = "NO_RIDER_AVAILABLE"
    elif status == "READY":
        rp = await rider_position(str(row["rider_id"]))
        online = bool(rp and is_online(rp[2]))
        evidence["rider_online"] = online
        if not online:
            reason = "RIDER_OFFLINE"
        else:
            reason = "RIDER_SLOW_TO_PICKUP" if stage_age > settings.sla_pickup_s else "RIDER_TO_PICKUP"
    elif status == "PICKED_UP":
        rp = await rider_position(str(row["rider_id"])) if row["rider_id"] else None
        if rp and not is_online(rp[2]):
            reason = "RIDER_OFFLINE"
        else:
            expected = compute_eta_seconds("PICKED_UP", None, (row["pickup_lat"], row["pickup_lng"]),
                                           (row["dest_lat"], row["dest_lng"]), True) or 0
            evidence["expected_transit_seconds"] = int(expected)
            reason = "IN_TRANSIT_SLOW" if stage_age > expected + settings.sla_transit_slack_s else "IN_TRANSIT"
    elif status == "DELIVERED":
        reason = "DELIVERED"
    elif status == "CANCELLED":
        reason = "CANCELLED"

    return {"reason": reason, "is_delayed": reason in DELAYED_REASONS, "explanation": DELAY_REASONS[reason], "evidence": evidence}


async def tool_classify_delay(args: dict, p: Principal) -> dict:
    row = await _scoped_order(str(args.get("order_id", "")), p)
    if row is None:
        return {"found": False, "error": "No order with that id exists for this account."}
    c = await classify_row(row)
    await infra.pool.execute("UPDATE orders SET delay_reason=$2 WHERE id=$1", row["id"], c["reason"])
    return {"found": True, "order_id": str(row["id"]), "status": row["status"], **c}


async def tool_list_my_recent_orders(args: dict, p: Principal) -> dict:
    if p.role == "customer":
        rows = await infra.pool.fetch("SELECT id, status, total, created_at FROM orders WHERE customer_id=$1 ORDER BY created_at DESC LIMIT 5", p.id)
    elif p.role == "restaurant":
        rows = await infra.pool.fetch("SELECT id, status, total, created_at FROM orders WHERE restaurant_id=$1 ORDER BY created_at DESC LIMIT 5", p.id)
    else:
        rows = await infra.pool.fetch("SELECT id, status, total, created_at FROM orders ORDER BY created_at DESC LIMIT 5")
    return {"orders": [{"order_id": str(r["id"]), "status": r["status"], "total": float(r["total"]), "placed_at": r["created_at"].isoformat()} for r in rows]}


TOOLS = {
    "get_order": tool_get_order,
    "get_rider_location": tool_get_rider_location,
    "get_order_timeline": tool_get_order_timeline,
    "classify_delay": tool_classify_delay,
    "list_my_recent_orders": tool_list_my_recent_orders,
}

TOOL_SPECS = [
    {"type": "function", "function": {"name": n, "description": d, "parameters": {
        "type": "object", "properties": ({"order_id": {"type": "string"}} if needs else {}), "required": (["order_id"] if needs else [])}}}
    for n, d, needs in [
        ("get_order", "Current status, payment status, ETA and rider info for an order.", True),
        ("get_rider_location", "Latest rider position and freshness for an order.", True),
        ("get_order_timeline", "Chronological list of events for an order.", True),
        ("classify_delay", "Classify the reason an order is late (or confirm it is on track).", True),
        ("list_my_recent_orders", "The caller's most recent orders. Use when the user gave no order id.", False),
    ]
]


# =============================================================== the two brains
def _intent(question: str) -> str:
    q = question.lower()
    if re.search(r"\b(late|delay|delayed|slow|why|taking (so )?long|stuck|still waiting|hasn.?t arrived)\b", q):
        return "delay"
    return "status"


def _fmt_eta(minutes) -> str:
    return "" if minutes is None else f" Estimated arrival in about {max(1, minutes)} min."


async def rules_brain(question: str, order_id: str | None, p: Principal, trace: list) -> tuple[str, str | None]:
    async def call(name, args):
        res = await TOOLS[name](args, p)
        trace.append({"tool": name, "args": args, "result": res})
        return res

    if not order_id:
        m = UUID_RE.search(question)
        if m:
            order_id = m.group(0)
    if not order_id:
        recent = await call("list_my_recent_orders", {})
        if not recent["orders"]:
            return "I couldn't find any orders on your account, so I can't say where an order is. If you have an order id, send it and I'll look it up.", None
        order_id = recent["orders"][0]["order_id"]

    info = await call("get_order", {"order_id": order_id})
    if not info.get("found"):
        return f"I couldn't find an order with id {order_id} on your account, so I won't guess its status. Please double-check the id.", None
    oid, status = info["order_id"], info["status"]

    if _intent(question) == "status":
        loc = await call("get_rider_location", {"order_id": oid}) if info["rider_assigned"] else None
        parts = [f"Order {oid} is currently {status}."]
        if status == "PLACED":
            parts.append("Payment is confirmed." if info["payment_status"] == "PAID" else "We're waiting for the payment to be confirmed before the restaurant starts.")
        elif status == "ACCEPTED":
            parts.append("The restaurant is preparing your food.")
        elif status == "READY":
            parts.append("Your food is ready and a rider is on the way to pick it up." if info["rider_assigned"] else "Your food is ready and we're assigning a rider.")
        elif status == "PICKED_UP":
            parts.append("Your rider has picked it up and is heading to you.")
        elif status == "DELIVERED":
            parts.append("It has been delivered.")
        elif status == "CANCELLED":
            parts.append("It was cancelled.")
        if loc and loc.get("location_known"):
            parts.append(f"The rider was last seen {loc['seconds_since_last_update']}s ago at ({loc['lat']:.5f}, {loc['lng']:.5f}).")
        if status not in ("DELIVERED", "CANCELLED"):
            parts.append(_fmt_eta(info["eta_minutes"]).strip())
        return " ".join(x for x in parts if x), oid

    c = await call("classify_delay", {"order_id": oid})
    head = f"Order {oid} is currently {status}."
    if status in ("DELIVERED", "CANCELLED"):
        return f"{head} {c['explanation']}", oid
    verdict = "It is running late." if c["is_delayed"] else "It is not behind schedule right now."
    return f"{head} {verdict} Reason: {c['explanation']} (category: {c['reason']}).{_fmt_eta(info['eta_minutes'])}", oid


SYSTEM_PROMPT = (
    "You are Tomato's delivery support assistant. You MUST use the tools to look up facts; never answer from memory. "
    "Only state order statuses, times, riders or reasons that appear in tool results. If a tool says the order was not found, "
    "say so and do not guess. The status values are exactly: PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED. "
    "Quote the order id and the exact current status. For 'why is it late' call classify_delay. Keep answers under 4 sentences."
)


async def llm_brain(question: str, order_id: str | None, p: Principal, trace: list) -> str | None:
    if not settings.llm_api_key:
        return None
    user = question if not order_id else f"{question}\n(order_id: {order_id})"
    messages = [{"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": user}]
    async with httpx.AsyncClient(timeout=20) as client:
        for _ in range(5):
            resp = await client.post(
                f"{settings.llm_base_url.rstrip('/')}/chat/completions",
                headers={"Authorization": f"Bearer {settings.llm_api_key}"},
                json={"model": settings.llm_model, "messages": messages, "tools": TOOL_SPECS, "temperature": 0},
            )
            resp.raise_for_status()
            msg = resp.json()["choices"][0]["message"]
            calls = msg.get("tool_calls")
            if not calls:
                return msg.get("content")
            messages.append(msg)
            for tc in calls:
                name = tc["function"]["name"]
                args = json.loads(tc["function"].get("arguments") or "{}")
                result = await TOOLS[name](args, p) if name in TOOLS else {"error": "unknown tool"}
                trace.append({"tool": name, "args": args, "result": result})
                messages.append({"role": "tool", "tool_call_id": tc["id"], "content": json.dumps(result, default=str)})
    return None


def check_grounding(answer: str, trace: list) -> bool:
    """Reject an LLM answer that names a status/order id no tool returned."""
    real_statuses = {t["result"].get("status") for t in trace if isinstance(t["result"], dict) and t["result"].get("status")}
    real_ids = {t["result"].get("order_id") for t in trace if isinstance(t["result"], dict) and t["result"].get("order_id")}
    for o in trace:
        for x in (o["result"].get("orders") or []) if isinstance(o["result"], dict) else []:
            real_statuses.add(x["status"])
            real_ids.add(x["order_id"])
    if not trace:
        return False
    mentioned = {w for w in STATUS_WORDS if re.search(rf"\b{w}\b", answer)}
    if real_statuses and not mentioned <= real_statuses:
        return False
    return all(i.lower() in {r.lower() for r in real_ids} for i in UUID_RE.findall(answer))


async def ask(question: str, order_id: str | None, p: Principal) -> dict:
    trace: list = []
    source, answer, resolved = "rules", None, None
    if settings.llm_api_key:
        try:
            answer = await llm_brain(question, order_id, p, trace)
            if answer and check_grounding(answer, trace):
                source = "llm"
            else:
                answer = None
        except Exception as e:
            log.warning("LLM brain failed (%s); using rules brain", e)
            answer = None
        if answer is None:
            trace = []
    if answer is None:
        answer, resolved = await rules_brain(question, order_id, p, trace)
    facts = next((t["result"] for t in reversed(trace) if t["tool"] == "get_order" and t["result"].get("found")), None)
    delay = next((t["result"] for t in reversed(trace) if t["tool"] == "classify_delay" and t["result"].get("found")), None)
    return {
        "answer": answer,
        "order_id": (facts or {}).get("order_id") or resolved,
        "status": (facts or {}).get("status"),
        "delay": {"reason": delay["reason"], "is_delayed": delay["is_delayed"], "explanation": delay["explanation"]} if delay else None,
        "grounded_in": [{"tool": t["tool"], "args": t["args"]} for t in trace],
        "source": source,
    }

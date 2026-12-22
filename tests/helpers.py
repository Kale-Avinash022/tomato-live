import hashlib
import hmac
import json
import time
import uuid

import httpx

from .conftest import BASE

SECRET = "whsec_aiopen_r2_test"
NEAR = {"lat": 21.1458, "lng": 79.0882}


def H(tok, **extra):
    return {"Authorization": f"Bearer {tok}", **extra}


def sign(raw: bytes, t=None, secret=SECRET):
    t = int(t if t is not None else time.time())
    return f"t={t},v1=" + hmac.new(secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()


_area = iter(range(1, 1000))


def actors(c, riders=0, restaurants=1, customers=1, capacity=2):
    # every test gets its own city block (~35 km apart) so riders left online by earlier tests
    # can never be offered this test's orders
    near = {"lat": NEAR["lat"] + 0.3 * next(_area) % 60, "lng": NEAR["lng"]}
    r = c.post("/api/eval/actors", json={"riders": riders, "restaurants": restaurants, "customers": customers,
                                          "near": near, "rider_capacity": capacity})
    assert r.status_code == 200, r.text
    out = r.json()
    out["near"] = near
    return out


def new_order(c, cust, rest, key=None, price=100.0):
    h = H(cust["token"], **({"Idempotency-Key": key} if key else {}))
    r = c.post("/api/orders", headers=h, json={
        "restaurant_id": rest["id"], "items": [{"name": "x", "qty": 1, "price": price}],
        "delivery": {"lat": 21.15, "lng": 79.09}})
    assert r.status_code == 201, r.text
    return r.json()


def pay(c, order, event_id=None):
    raw = json.dumps({"id": event_id or f"evt_{uuid.uuid4().hex}", "type": "payment.succeeded",
                      "data": {"order_id": order["id"], "amount": order["total"]}}).encode()
    return c.post("/api/payments/webhook", content=raw, headers={"X-Signature": sign(raw)})


def set_status(c, order_id, tok, status):
    return c.post(f"/api/orders/{order_id}/status", headers=H(tok), json={"status": status})


def ready_order(c, cust, rest):
    o = new_order(c, cust, rest)
    assert pay(c, o).status_code == 200
    assert set_status(c, o["id"], rest["token"], "READY").status_code == 200
    return o


def offers(c, rider):
    return c.get(f"/api/riders/{rider['id']}/offers", headers=H(rider["token"])).json()["offers"]


def wait_for(fn, timeout=10, step=0.2):
    end = time.time() + timeout
    while time.time() < end:
        v = fn()
        if v:
            return v
        time.sleep(step)
    return fn()

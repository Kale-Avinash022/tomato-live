import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from .conftest import db
from .helpers import H, actors, new_order, pay, set_status, sign


def test_error_format_and_auth(http):
    r = http.post("/api/orders", json={})
    assert r.status_code == 401 and r.json()["error"]["code"] == "UNAUTHORIZED"
    a = actors(http)
    r = http.post("/api/orders", headers=H(a["customers"][0]["token"]), json={"restaurant_id": a["restaurants"][0]["id"]})
    assert r.status_code == 422
    err = r.json()["error"]
    assert err["code"] == "VALIDATION_ERROR" and err["request_id"]
    # a customer cannot act as a restaurant
    o = new_order(http, a["customers"][0], a["restaurants"][0])
    assert set_status(http, o["id"], a["customers"][0]["token"], "READY").status_code in (403, 409)
    assert http.get("/docs").status_code == 200


def test_illegal_transitions_rejected(http):
    a = actors(http); cust, rest = a["customers"][0], a["restaurants"][0]
    o = new_order(http, cust, rest)
    assert o["status"] == "PLACED"
    for bad in ("READY", "PICKED_UP", "DELIVERED"):
        r = set_status(http, o["id"], rest["token"], bad)
        assert r.status_code == 409 and r.json()["error"]["code"] == "ILLEGAL_TRANSITION", (bad, r.text)
    assert set_status(http, o["id"], rest["token"], "ACCEPTED").status_code == 402  # unpaid
    assert pay(http, o).status_code == 200
    assert http.get(f"/api/orders/{o['id']}", headers=H(cust["token"])).json()["status"] == "ACCEPTED"
    assert set_status(http, o["id"], rest["token"], "PLACED").status_code == 409
    assert set_status(http, o["id"], rest["token"], "READY").status_code == 200
    assert set_status(http, o["id"], cust["token"], "CANCELLED").status_code == 409  # too late for the customer
    assert set_status(http, o["id"], rest["token"], "PICKED_UP").status_code == 409  # no rider yet
    assert set_status(http, o["id"], rest["token"], "CANCELLED").status_code == 200
    assert set_status(http, o["id"], rest["token"], "READY").status_code == 409      # terminal


def test_idempotent_create_under_concurrency(http):
    a = actors(http); cust, rest = a["customers"][0], a["restaurants"][0]
    key = f"key-{uuid.uuid4()}"
    with ThreadPoolExecutor(20) as ex:
        res = list(ex.map(lambda _: new_order(http, cust, rest, key=key), range(20)))
    assert len({r["id"] for r in res}) == 1
    n = db("SELECT count(*) c FROM orders WHERE customer_id=$1", cust["id"])[0]["c"]
    assert n == 1
    # same key, different body => 409
    r = http.post("/api/orders", headers=H(cust["token"], **{"Idempotency-Key": key}),
                  json={"restaurant_id": rest["id"], "items": [{"name": "other", "qty": 3, "price": 9}], "delivery": {"lat": 21.1, "lng": 79.0}})
    assert r.status_code == 409 and r.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"


def test_webhook_forged_stale_replayed(http):
    a = actors(http); cust, rest = a["customers"][0], a["restaurants"][0]
    o = new_order(http, cust, rest)
    raw = json.dumps({"id": "evt_" + uuid.uuid4().hex, "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": o["total"]}}).encode()
    post = lambda sig, body=raw: http.post("/api/payments/webhook", content=body, headers={"X-Signature": sig} if sig else {})
    assert post(None).status_code == 401
    assert post(sign(raw, secret="wrong")).status_code == 401
    assert post(sign(raw, t=time.time() - 3600)).status_code == 401           # replay of an old capture
    tampered = raw.replace(b'"amount": ', b'"amount": 1')
    assert post(sign(raw), tampered).status_code == 401                      # body changed after signing
    assert http.get(f"/api/orders/{o['id']}", headers=H(cust["token"])).json()["status"] == "PLACED"
    good = post(sign(raw))
    assert good.status_code == 200 and good.json()["outcome"] == "PAID"
    again = post(sign(raw))
    assert again.status_code == 200 and again.json()["duplicate"] is True
    assert db("SELECT count(*) c FROM order_events WHERE order_id=$1 AND type='PAYMENT_SUCCEEDED'", uuid.UUID(o["id"]))[0]["c"] == 1
    # underpayment does not accept the order
    o2 = new_order(http, cust, rest, price=500)
    raw2 = json.dumps({"id": "evt_" + uuid.uuid4().hex, "type": "payment.succeeded", "data": {"order_id": o2["id"], "amount": 1}}).encode()
    assert post(sign(raw2), raw2).json()["outcome"] == "AMOUNT_MISMATCH"
    assert http.get(f"/api/orders/{o2['id']}", headers=H(cust["token"])).json()["status"] == "PLACED"

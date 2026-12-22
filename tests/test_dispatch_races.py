"""G1: integration tests for dispatch races."""
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from .conftest import db
from .helpers import H, actors, offers, pay, ready_order, set_status, new_order, wait_for


def test_parallel_dispatch_of_same_order_creates_one_offer(http):
    """Hammer dispatch for ONE order from many coroutines at once: exactly one pending offer."""
    import asyncio
    from app.infra import infra
    from app.services import dispatch

    a = actors(http, riders=6); o = ready_order(http, a["customers"][0], a["restaurants"][0])

    async def storm():
        # the app's own loop owns the pool, so run the storm on that loop
        return await asyncio.gather(*[dispatch.dispatch_order(o["id"]) for _ in range(12)], return_exceptions=True)

    from app.main import app  # noqa: F401  (ensures the server loop exists)
    # We cannot reach the server's loop from here; hit it via the queue instead: enqueue the same order many times.
    import redis
    r = redis.Redis.from_url("redis://127.0.0.1:6379/1")
    for _ in range(30):
        r.lpush("dispatch:queue", o["id"])
    time.sleep(2)
    rows = db("SELECT status, count(*) c FROM offers WHERE order_id=$1 GROUP BY status", uuid.UUID(o["id"]))
    pending = sum(r_["c"] for r_ in rows if r_["status"] == "PENDING")
    assert pending == 1, rows
    assert db("SELECT count(*) c FROM offers WHERE order_id=$1", uuid.UUID(o["id"]))[0]["c"] == 1


def test_no_double_assignment_and_capacity_under_load(http):
    a = actors(http, riders=8, restaurants=3, customers=5, capacity=2)
    riders = a["riders"]
    orders = []
    with ThreadPoolExecutor(16) as ex:  # 24 orders READY at the same time for 16 rider-slots
        futs = [ex.submit(ready_order, http, a["customers"][i % 5], a["restaurants"][i % 3]) for i in range(24)]
        orders = [f.result() for f in futs]
    stop = threading.Event()
    accepted = []

    def rider_loop(rd):
        with __import__("httpx").Client(base_url=http.base_url, timeout=20) as c:
            while not stop.is_set():
                for o in offers(c, rd):
                    r = c.post(f"/api/riders/{rd['id']}/offers/{o['offer_id']}/accept", headers=H(rd["token"]))
                    if r.status_code == 200:
                        accepted.append((rd["id"], o["order_id"]))
                time.sleep(0.05)

    ths = [threading.Thread(target=rider_loop, args=(rd,), daemon=True) for rd in riders]
    [t.start() for t in ths]
    wait_for(lambda: len(accepted) >= 16, timeout=15)
    time.sleep(2)  # leave time for any (wrongful) extra accepts to show up
    stop.set(); [t.join() for t in ths]

    ids = [uuid.UUID(o["id"]) for o in orders]
    per_order = db("SELECT order_id, count(*) c FROM offers WHERE order_id = ANY($1) AND status='ACCEPTED' GROUP BY 1", ids)
    assert all(r["c"] == 1 for r in per_order)
    assert len(per_order) == 16                                  # exactly the 16 available slots got filled
    assert db("SELECT count(*) c FROM orders WHERE id = ANY($1) AND rider_id IS NOT NULL", ids)[0]["c"] == 16
    for r in db("SELECT id, capacity, load, (SELECT count(*) FROM orders o WHERE o.rider_id=riders.id AND o.status<>'DELIVERED') n FROM riders WHERE id = ANY($1)",
                [uuid.UUID(x["id"]) for x in riders]):
        assert r["n"] <= r["capacity"] and r["load"] <= r["capacity"], dict(r)
    assert len({o for _, o in accepted}) == len(accepted) == 16  # nobody got an order twice


def test_concurrent_accepts_of_one_offer_produce_one_assignment(http):
    a = actors(http, riders=1); rd = a["riders"][0]
    o = ready_order(http, a["customers"][0], a["restaurants"][0])
    offer = wait_for(lambda: offers(http, rd))[0]
    with ThreadPoolExecutor(15) as ex:
        res = list(ex.map(lambda _: http.post(f"/api/riders/{rd['id']}/offers/{offer['offer_id']}/accept", headers=H(rd["token"])).status_code, range(15)))
    assert set(res) == {200}
    assert db("SELECT count(*) c FROM offers WHERE order_id=$1 AND status='ACCEPTED'", uuid.UUID(o["id"]))[0]["c"] == 1
    assert db("SELECT load FROM riders WHERE id=$1", uuid.UUID(rd["id"]))[0]["load"] == 1


def test_rider_never_offered_beyond_capacity_and_slot_frees_on_delivery(http):
    a = actors(http, riders=1, capacity=2); rd = a["riders"][0]; cust, rest = a["customers"][0], a["restaurants"][0]
    os_ = [ready_order(http, cust, rest) for _ in range(4)]
    time.sleep(1.5)
    assert len(offers(http, rd)) == 2                              # 4 orders, 1 rider with 2 slots
    for off in offers(http, rd):
        assert http.post(f"/api/riders/{rd['id']}/offers/{off['offer_id']}/accept", headers=H(rd["token"])).status_code == 200
    time.sleep(1.5)
    assert offers(http, rd) == []                                  # full: no more offers
    first = next(o for o in os_ if http.get(f"/api/orders/{o['id']}", headers=H(cust["token"])).json()["rider_id"])
    assert set_status(http, first["id"], rd["token"], "PICKED_UP").status_code == 200
    assert set_status(http, first["id"], rd["token"], "DELIVERED").status_code == 200
    assert len(wait_for(lambda: offers(http, rd))) == 1            # freed slot is offered again


def test_offer_expires_moves_to_next_rider_and_late_accept_is_rejected(http):
    a = actors(http, riders=2); r1, r2 = a["riders"]
    o = ready_order(http, a["customers"][0], a["restaurants"][0])
    first = next(((r, offers(http, r)) for r in (r1, r2) if offers(http, r)), None) or wait_for(lambda: next(((r, offers(http, r)) for r in (r1, r2) if offers(http, r)), None))
    rider_a, offer_a = first[0], first[1][0]
    other = r2 if rider_a is r1 else r1
    assert offers(http, other) == []                               # only ONE live offer at a time
    # keep both riders "online" while we wait out the 4s TTL
    deadline = time.time() + 12
    while time.time() < deadline and not offers(http, other):
        for r in (r1, r2):
            http.post(f"/api/riders/{r['id']}/location", headers=H(r["token"]), json=a["near"])
        time.sleep(0.5)
    assert offers(http, other), "offer never moved to the next rider"
    late = http.post(f"/api/riders/{rider_a['id']}/offers/{offer_a['offer_id']}/accept", headers=H(rider_a["token"]))
    assert late.status_code == 409 and late.json()["error"]["code"] == "OFFER_EXPIRED"
    assert db("SELECT load FROM riders WHERE id=$1", uuid.UUID(rider_a["id"]))[0]["load"] == 0
    ok = http.post(f"/api/riders/{other['id']}/offers/{offers(http, other)[0]['offer_id']}/accept", headers=H(other["token"]))
    assert ok.status_code == 200


def test_cancel_releases_offer_and_slot(http):
    a = actors(http, riders=1); rd = a["riders"][0]; rest = a["restaurants"][0]
    o = ready_order(http, a["customers"][0], rest)
    off = wait_for(lambda: offers(http, rd))[0]
    assert set_status(http, o["id"], rest["token"], "CANCELLED").status_code == 200
    assert db("SELECT load FROM riders WHERE id=$1", uuid.UUID(rd["id"]))[0]["load"] == 0
    r = http.post(f"/api/riders/{rd['id']}/offers/{off['offer_id']}/accept", headers=H(rd["token"]))
    assert r.status_code == 409


def test_silent_rider_goes_offline_and_is_skipped(http):
    a = actors(http, riders=2); stale, live = a["riders"]
    time.sleep(6.5)                                                # offline after 5s of silence in tests
    http.post(f"/api/riders/{live['id']}/location", headers=H(live["token"]), json=a["near"])
    assert http.get(f"/api/riders/{stale['id']}", headers=H(stale["token"])).json()["online"] is False
    assert http.get(f"/api/riders/{live['id']}", headers=H(live["token"])).json()["online"] is True
    ready_order(http, a["customers"][0], a["restaurants"][0])
    time.sleep(1.5)
    assert offers(http, stale) == [] and len(offers(http, live)) == 1

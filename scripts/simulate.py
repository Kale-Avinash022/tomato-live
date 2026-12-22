"""Load simulator: N moving riders + M orders, then asserts the dispatch invariants.

    python scripts/simulate.py --base http://localhost:8000 --riders 100 --orders 300 --seconds 120

Needs the server started with ENABLE_EVAL_HOOKS=true. Uses the public API only (plus the signed webhook).
"""
import argparse
import asyncio
import hashlib
import hmac
import json
import random
import time
from collections import Counter

import httpx

SECRET = "whsec_aiopen_r2_test"
CENTER = (21.1458, 79.0882)


def sig(raw: bytes) -> str:
    t = int(time.time())
    return f"t={t},v1=" + hmac.new(SECRET.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()


def H(tok):
    return {"Authorization": f"Bearer {tok}"}


async def main(a):
    limits = httpx.Limits(max_connections=200)
    async with httpx.AsyncClient(base_url=a.base, timeout=30, limits=limits) as c:
        actors = (await c.post("/api/eval/actors", json={
            "riders": a.riders, "restaurants": 10, "customers": 20,
            "near": {"lat": CENTER[0], "lng": CENTER[1]}, "rider_capacity": a.capacity})).json()
        riders, rests, custs = actors["riders"], actors["restaurants"], actors["customers"]
        stop = asyncio.Event()
        stats = Counter()
        accepted_by_order: dict[str, list[str]] = {}
        order_ids: list[str] = []
        pos = {r["id"]: [CENTER[0] + random.uniform(-.01, .01), CENTER[1] + random.uniform(-.01, .01)] for r in riders}
        active: dict[str, set] = {r["id"]: set() for r in riders}
        max_active = Counter()

        async def rider_loop(r):
            last_ping = 0
            while not stop.is_set():
                now = time.time()
                if now - last_ping >= 5:
                    pos[r["id"]][0] += random.uniform(-.0003, .0003)
                    pos[r["id"]][1] += random.uniform(-.0003, .0003)
                    await c.post(f"/api/riders/{r['id']}/location", headers=H(r["token"]), json={"lat": pos[r["id"]][0], "lng": pos[r["id"]][1]})
                    last_ping = now
                resp = await c.get(f"/api/riders/{r['id']}/offers", headers=H(r["token"]))
                for o in resp.json().get("offers", []):
                    ar = await c.post(f"/api/riders/{r['id']}/offers/{o['offer_id']}/accept", headers=H(r["token"]))
                    if ar.status_code == 200:
                        stats["accepted"] += 1
                        accepted_by_order.setdefault(o["order_id"], []).append(r["id"])
                        active[r["id"]].add(o["order_id"])
                        max_active[r["id"]] = max(max_active[r["id"]], len(active[r["id"]]))
                        asyncio.create_task(finish(r, o["order_id"]))
                    else:
                        stats[f"accept_{ar.status_code}"] += 1
                await asyncio.sleep(1)

        async def finish(r, oid):
            await asyncio.sleep(random.uniform(3, 8))
            for st in ("PICKED_UP", "DELIVERED"):
                if st == "DELIVERED":
                    active[r["id"]].discard(oid)  # the slot frees server-side the moment DELIVERED is processed
                x = await c.post(f"/api/orders/{oid}/status", headers=H(r["token"]), json={"status": st})
                if x.status_code != 200:
                    stats[f"{st}_{x.status_code}"] += 1
                await asyncio.sleep(random.uniform(1, 3))
            stats["delivered"] += 1

        async def place(i):
            cu, rs = random.choice(custs), random.choice(rests)
            body = {"restaurant_id": rs["id"], "items": [{"name": "meal", "qty": 1, "price": 199}],
                    "delivery": {"lat": CENTER[0] + random.uniform(-.02, .02), "lng": CENTER[1] + random.uniform(-.02, .02)}}
            r = await c.post("/api/orders", headers={**H(cu["token"]), "Idempotency-Key": f"sim-{time.time()}-{i}"}, json=body)
            oid = r.json()["id"]
            order_ids.append(oid)
            raw = json.dumps({"id": f"evt_sim_{oid}", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 199}}).encode()
            await c.post("/api/payments/webhook", content=raw, headers={"X-Signature": sig(raw)})
            await asyncio.sleep(random.uniform(1, 4))  # kitchen prep
            await c.post(f"/api/orders/{oid}/status", headers=H(rs["token"]), json={"status": "READY"})
            stats["ready"] += 1

        rider_tasks = [asyncio.create_task(rider_loop(r)) for r in riders]
        t0 = time.time()
        placers = []
        for i in range(a.orders):
            placers.append(asyncio.create_task(place(i)))
            await asyncio.sleep(a.seconds * 0.8 / a.orders)
        await asyncio.gather(*placers)
        print(f"all {a.orders} orders placed+ready after {time.time() - t0:.0f}s, draining...")
        deadline = time.time() + a.seconds
        while time.time() < deadline and stats["delivered"] < a.orders:
            await asyncio.sleep(2)
        stop.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)

        # ---- invariants -------------------------------------------------------------------------
        dupes = {o: rs for o, rs in accepted_by_order.items() if len(set(rs)) > 1 or len(rs) > 1}
        over = {r: n for r, n in max_active.items() if n > a.capacity}
        print(f"stats: {dict(stats)}")
        print(f"orders accepted by a rider: {len(accepted_by_order)}/{a.orders}; delivered: {stats['delivered']}")
        print(f"DOUBLE ASSIGNMENTS: {len(dupes)}   RIDERS OVER CAPACITY: {len(over)}")
        s = (await c.post("/api/auth/login", json={"email": "admin@tomato.test", "password": "admin-change-me"}))
        if s.status_code == 200:
            print("server stats:", (await c.get("/api/admin/stats", headers=H(s.json()["access_token"]))).json())
        assert not dupes and not over, "invariant violated"
        print("OK: zero double assignment, zero capacity violations")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8000")
    ap.add_argument("--riders", type=int, default=100)
    ap.add_argument("--orders", type=int, default=200)
    ap.add_argument("--capacity", type=int, default=2)
    ap.add_argument("--seconds", type=int, default=120)
    asyncio.run(main(ap.parse_args()))

#!/usr/bin/env python3
"""
Tomato evaluation & load simulator (Python stdlib only — no pip installs required).

Usage:
  python scripts/simulator.py --base-url http://localhost:8080 --orders 20 --riders 10 --customers 10 --restaurants 2
  python scripts/simulator.py --base-url http://localhost:8080 --orders 300 --riders 100 --customers 200 --restaurants 10 --duration 120
"""
import argparse
import concurrent.futures
import hashlib
import hmac
import json
import os
import threading
import time
import urllib.error
import urllib.request
import uuid


def http_json(method: str, url: str, payload=None, headers=None, raw_body: bytes = None, timeout: int = 15):
    hdrs = {"Accept": "application/json", "User-Agent": "TomatoSimulator/1.0"}
    if headers:
        hdrs.update(headers)
    data = raw_body
    if data is None and payload is not None:
        data = json.dumps(payload).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            latency_ms = (time.perf_counter() - t0) * 1000.0
            return resp.status, (json.loads(body) if body else {}), latency_ms
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8")
        latency_ms = (time.perf_counter() - t0) * 1000.0
        try:
            parsed = json.loads(body) if body else {}
        except Exception:
            parsed = {"raw": body}
        return e.code, parsed, latency_ms


def sign_webhook(secret: str, raw_body: bytes) -> str:
    ts = str(int(time.time()))
    digest = hmac.new(secret.encode("utf-8"), ts.encode("utf-8") + b"." + raw_body, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


def percentile(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, int(round((p / 100.0) * (len(s) - 1))))
    return s[idx]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8080")
    parser.add_argument("--webhook-secret", default=os.environ.get("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test"))
    parser.add_argument("--orders", type=int, default=20)
    parser.add_argument("--riders", type=int, default=10)
    parser.add_argument("--restaurants", type=int, default=2)
    parser.add_argument("--customers", type=int, default=10)
    parser.add_argument("--rider-capacity", type=int, default=2)
    parser.add_argument("--duration", type=float, default=20.0)
    parser.add_argument("--lat", type=float, default=30.7046)
    parser.add_argument("--lng", type=float, default=76.7179)
    args = parser.parse_args()

    base = args.base_url.rstrip("/")
    print(f"Provisioning actors on {base} ...")
    status, actors, ms = http_json("POST", f"{base}/api/eval/actors", {
        "riders": args.riders,
        "restaurants": args.restaurants,
        "customers": args.customers,
        "near": {"lat": args.lat, "lng": args.lng},
        "rider_capacity": args.rider_capacity,
    })
    if status not in (200, 201):
        raise SystemExit(f"Actor provisioning failed: HTTP {status} {actors}")

    riders = actors["riders"]
    restaurants = actors["restaurants"]
    customers = actors["customers"]
    print(f"Provisioned {len(riders)} riders, {len(restaurants)} restaurants, {len(customers)} customers in {ms:.0f} ms")

    stop_event = threading.Event()
    lock = threading.Lock()
    stats = {
        "orders_created": 0,
        "orders_ready": 0,
        "orders_delivered": 0,
        "offers_accepted": 0,
        "errors": 0,
        "create_latencies": [],
        "offer_latencies": [],
        "order_ready_ts": {},
        "order_meta": {},
    }

    def move_toward(curr, target, step=0.0012):
        lat, lng = curr
        tlat, tlng = target
        dlat, dlng = tlat - lat, tlng - lng
        dist = (dlat * dlat + dlng * dlng) ** 0.5
        if dist <= step or dist == 0:
            return (tlat, tlng)
        return (lat + (dlat / dist) * step, lng + (dlng / dist) * step)

    def rider_worker(idx, rider):
        rid = rider["id"]
        token = rider["token"]
        capacity = rider.get("capacity", args.rider_capacity)
        auth = {"Authorization": f"Bearer {token}"}
        active_orders = []
        pos = (args.lat + ((idx % 10) * 0.0003), args.lng + ((idx // 10) * 0.0003))
        last_ping = 0.0
        while not stop_event.is_set():
            now = time.time()
            if now - last_ping >= 5.0:
                if active_orders:
                    meta = stats["order_meta"].get(active_orders[0])
                    if meta:
                        pos = move_toward(pos, meta["target"])
                st, _, _ = http_json("POST", f"{base}/api/riders/{rid}/location",
                                     {"lat": round(pos[0], 6), "lng": round(pos[1], 6)}, auth)
                if st >= 400:
                    with lock:
                        stats["errors"] += 1
                last_ping = now

            st, data, _ = http_json("GET", f"{base}/api/riders/{rid}/offers", headers=auth)
            if st == 200:
                for off in data.get("offers", []):
                    offer_id = off["offer_id"]
                    order_id = off["order_id"]
                    ast, _, _ = http_json("POST", f"{base}/api/riders/{rid}/offers/{offer_id}/accept", headers=auth)
                    if ast == 200:
                        with lock:
                            stats["offers_accepted"] += 1
                            rdy = stats["order_ready_ts"].get(order_id)
                            if rdy:
                                stats["offer_latencies"].append((time.time() - rdy) * 1000.0)
                            assigned = stats.setdefault("order_assignments", {}).setdefault(order_id, set())
                            assigned.add(rid)
                            active_orders.append(order_id)
                            if len(active_orders) > capacity:
                                stats["capacity_violations"] = stats.get("capacity_violations", 0) + 1
            if active_orders:
                oid = active_orders[0]
                meta = stats["order_meta"].get(oid)
                if meta and not meta.get("picked_up"):
                    pos = move_toward(pos, meta["pickup"], step=0.003)
                    pst, _, _ = http_json("POST", f"{base}/api/orders/{oid}/status", {"status": "PICKED_UP"}, auth)
                    if pst == 200:
                        meta["picked_up"] = True
                        meta["target"] = meta["drop"]
                elif meta and meta.get("picked_up"):
                    pos = move_toward(pos, meta["drop"], step=0.004)
                    http_json("POST", f"{base}/api/riders/{rid}/location",
                              {"lat": round(pos[0], 6), "lng": round(pos[1], 6)}, auth)
                    time.sleep(0.3)
                    dst, _, _ = http_json("POST", f"{base}/api/orders/{oid}/status", {"status": "DELIVERED"}, auth)
                    if dst == 200:
                        with lock:
                            stats["orders_delivered"] += 1
                        active_orders.pop(0)
            time.sleep(0.4)

    def place_one_order(i):
        cust = customers[i % len(customers)]
        rest = restaurants[i % len(restaurants)]
        cust_auth = {"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"sim-{uuid.uuid4()}"}
        rest_auth = {"Authorization": f"Bearer {rest['token']}"}

        st, order, create_ms = http_json("POST", f"{base}/api/orders", {
            "restaurant_id": rest["id"],
            "total": 250.00,
            "delivery_location": {"lat": args.lat + 0.01, "lng": args.lng + 0.01},
        }, cust_auth)
        if st not in (200, 201):
            with lock:
                stats["errors"] += 1
            return
        oid = order["id"]
        pickup_loc = order.get("pickup_location") or {"lat": args.lat, "lng": args.lng}
        drop_loc = order.get("delivery_location") or {"lat": args.lat + 0.01, "lng": args.lng + 0.01}
        with lock:
            stats["orders_created"] += 1
            stats["create_latencies"].append(create_ms)
            stats["order_meta"][oid] = {
                "pickup": (float(pickup_loc["lat"]), float(pickup_loc["lng"])),
                "drop": (float(drop_loc["lat"]), float(drop_loc["lng"])),
                "target": (float(pickup_loc["lat"]), float(pickup_loc["lng"])),
                "picked_up": False,
            }

        wh_payload = json.dumps({
            "id": f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": oid, "amount": 250.00},
        }).encode("utf-8")
        wh_sig = sign_webhook(args.webhook_secret, wh_payload)
        wst, _, _ = http_json("POST", f"{base}/api/payments/webhook",
                              raw_body=wh_payload,
                              headers={"Content-Type": "application/json", "X-Signature": wh_sig})
        if wst != 200:
            with lock:
                stats["errors"] += 1
            return

        ast, _, _ = http_json("POST", f"{base}/api/orders/{oid}/status", {"status": "ACCEPTED"}, rest_auth)
        if ast != 200:
            with lock:
                stats["errors"] += 1
            return

        rst, _, _ = http_json("POST", f"{base}/api/orders/{oid}/status", {"status": "READY"}, rest_auth)
        if rst == 200:
            with lock:
                stats["orders_ready"] += 1
                stats["order_ready_ts"][oid] = time.time()
        else:
            with lock:
                stats["errors"] += 1

    rider_threads = [threading.Thread(target=rider_worker, args=(i, r), daemon=True) for i, r in enumerate(riders)]
    for t in rider_threads:
        t.start()

    delay_between = args.duration / max(1, args.orders)
    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        futures = []
        for i in range(args.orders):
            futures.append(pool.submit(place_one_order, i))
            time.sleep(delay_between)
        concurrent.futures.wait(futures)

    # Allow remaining offers/deliveries to drain
    deadline = time.time() + 45.0
    while time.time() < deadline:
        with lock:
            if stats["orders_delivered"] >= stats["orders_ready"]:
                break
        time.sleep(0.5)

    stop_event.set()
    for t in rider_threads:
        t.join(timeout=2.0)

    dup_assignments = sum(1 for s in stats.get("order_assignments", {}).values() if len(s) > 1)
    print("\n=== Simulation Summary ===")
    print(f"Orders created:        {stats['orders_created']}")
    print(f"Orders ready:          {stats['orders_ready']}")
    print(f"Offers accepted:       {stats['offers_accepted']}")
    print(f"Orders delivered:      {stats['orders_delivered']}")
    print(f"Duplicate assignments: {dup_assignments}")
    print(f"Capacity violations:   {stats.get('capacity_violations', 0)}")
    print(f"Errors:                {stats['errors']}")
    print(f"Create p95 ms:         {percentile(stats['create_latencies'], 95):.1f}")
    print(f"Offer->Accept p95:     {percentile(stats['offer_latencies'], 95):.1f} ms")


if __name__ == "__main__":
    main()

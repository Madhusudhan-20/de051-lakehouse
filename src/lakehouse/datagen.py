"""Synthetic Consumer Goods data generator (no real customer data).

Writes files into <landing>/<source>/ exactly as an ERP extract (CSV) and a logistics
event feed (JSON lines) would land them. Each scenario is deterministic (fixed seed).

Scenarios
  baseline               D1 + D2: normal rows, late arrivals, updates, duplicates, malformed values
  fault_schema_drift     D3 orders: `quantity` renamed to `qty_units`, new column `promo_code`
  fault_duplicate_batch  D2 orders file re-sent under a new name (same content)
  fault_delayed_file     D3 orders arrive but the D3 shipments file does not
"""
import csv
import json
import os
import random
import shutil
from datetime import datetime, timedelta

D1, D2, D3 = datetime(2026, 12, 16), datetime(2026, 12, 17), datetime(2026, 12, 18)
REGIONS = ["NORTH", "SOUTH", "EAST", "WEST", "CENTRAL"]
CHANNELS = ["RETAIL", "ECOM", "WHOLESALE"]
CATEGORIES = {
    "Beverages": ["AquaFresh", "Zing"], "Snacks": ["Crunchy", "Munchly"], "Personal Care": ["Glow", "PureSkin"],
    "Home Care": ["Sparkle", "CleanCo"], "Dairy": ["MooFarm", "Creamy"],
}
ORDER_COLS = ["order_id", "order_line", "order_ts", "customer_id", "product_sku", "region", "quantity",
              "unit_price", "currency", "channel", "updated_ts"]


def _ts(d: datetime) -> str:
    return d.strftime("%Y-%m-%dT%H:%M:%S")


def products(seed=7):
    rnd = random.Random(seed)
    rows, n = [], 1
    for cat, brands in CATEGORIES.items():
        for b in brands:
            for _ in range(2 if cat != "Dairy" else 3):
                rows.append({"product_sku": f"SKU-{n:04d}", "product_name": f"{b} {cat.split()[0]} {n}",
                             "category": cat, "brand": b, "list_price": f"{rnd.uniform(20, 450):.2f}"})
                n += 1
    return rows


def _order_lines(day: datetime, n_orders: int, rnd: random.Random, skus, prices, start=1):
    rows = []
    for i in range(start, start + n_orders):
        oid = f"SO-{day:%Y%m%d}-{i:05d}"
        ots = day + timedelta(minutes=rnd.randint(0, 23 * 60))
        region, channel, cust = rnd.choice(REGIONS), rnd.choice(CHANNELS), f"CUST-{rnd.randint(1, 900):05d}"
        for line in range(1, rnd.randint(1, 3) + 1):
            sku = rnd.choice(skus)
            qty = rnd.randint(1, 40) * (10 if channel == "WHOLESALE" else 1)
            price = float(prices[sku]) * rnd.uniform(0.85, 1.0)
            rows.append({"order_id": oid, "order_line": str(line), "order_ts": _ts(ots), "customer_id": cust,
                         "product_sku": sku, "region": region, "quantity": str(qty), "unit_price": f"{price:.2f}",
                         "currency": "INR", "channel": channel,
                         "updated_ts": _ts(ots + timedelta(minutes=rnd.randint(1, 90)))})
    return rows


def _corrupt(rows, rnd, n_each=2):
    """Inject realistic malformed values; returns list of (order_id, defect) for the README/test evidence."""
    defects = []
    picks = rnd.sample(range(len(rows)), n_each * 5)
    kinds = ["neg_qty", "bad_price", "no_customer", "bad_region", "bad_ts"]
    for k, idx in enumerate(picks):
        r, kind = rows[idx], kinds[k % 5]
        if kind == "neg_qty":
            r["quantity"] = "-5"
        elif kind == "bad_price":
            r["unit_price"] = "12.5O"
        elif kind == "no_customer":
            r["customer_id"] = ""
        elif kind == "bad_region":
            r["region"] = "NRTH"
        else:
            r["order_ts"] = "2026-13-45T25:61:00"
        defects.append((r["order_id"], r["order_line"], kind))
    return defects


def _shipments(order_rows, rnd, day, start_ev=1):
    by_order = {}
    for r in order_rows:
        try:
            by_order.setdefault(r["order_id"], 0)
            by_order[r["order_id"]] += max(int(r["quantity"]), 0)
        except ValueError:
            pass
    events, ev = [], start_ev
    for oid, qty in by_order.items():
        if rnd.random() > 0.85:
            continue  # not yet picked
        t = day + timedelta(hours=rnd.randint(4, 20))
        shipped = qty if rnd.random() > 0.1 else max(qty - rnd.randint(1, max(qty // 3, 1)), 0)  # 10% partial
        stages = ["PICKED", "SHIPPED"] + (["DELIVERED"] if rnd.random() > 0.3 else [])
        wh, carrier = f"WH-{rnd.randint(1, 4):02d}", rnd.choice(["BlueDart", "Delhivery", "EcomX"])
        for s in stages:
            t += timedelta(hours=rnd.randint(2, 18))
            events.append({"event_id": f"EV-{day:%Y%m%d}-{ev:06d}", "order_id": oid, "event_type": s,
                           "event_ts": _ts(t), "warehouse_id": wh, "carrier": carrier,
                           "qty_shipped": shipped if s != "PICKED" else qty})
            ev += 1
    return events


def _write_csv(path, rows, cols):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def _write_jsonl(path, events, raw_lines=()):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        for e in events:
            f.write(json.dumps(e) + "\n")
        for line in raw_lines:
            f.write(line + "\n")


def baseline_profile() -> dict:
    """Generate the baseline scenario into a temp dir and measure a 'normal' batch per source
    (row count and revenue). Used to calibrate the synthetic history of the anomaly model."""
    import tempfile
    with tempfile.TemporaryDirectory() as tmp:
        generate(tmp, "baseline")
        prof = {"orders": {"rows": [], "revenue": []}, "shipments": {"rows": [], "revenue": []}}
        for name in sorted(os.listdir(os.path.join(tmp, "orders"))):
            with open(os.path.join(tmp, "orders", name), encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
            rev = 0.0
            for r in rows:
                try:
                    q, p = int(r["quantity"]), float(r["unit_price"])
                    rev += q * p if q > 0 else 0
                except (ValueError, TypeError):
                    pass
            prof["orders"]["rows"].append(len(rows))
            prof["orders"]["revenue"].append(rev)
        for name in sorted(os.listdir(os.path.join(tmp, "shipments"))):
            with open(os.path.join(tmp, "shipments", name), encoding="utf-8") as f:
                prof["shipments"]["rows"].append(sum(1 for _ in f))
    return {s: {"row_count": sum(v["rows"]) / len(v["rows"]),
                "revenue": (sum(v["revenue"]) / len(v["revenue"])) if v["revenue"] else 0.0}
            for s, v in prof.items()}


def generate(landing: str, scenario: str = "baseline", seed: int = 42) -> dict:
    """Write the files for one scenario. Returns a manifest of what was written and injected."""
    rnd = random.Random(seed)
    prods = products()
    skus = [p["product_sku"] for p in prods]
    prices = {p["product_sku"]: p["list_price"] for p in prods}
    out = {"scenario": scenario, "files": [], "injected": []}

    def p(src, name):
        return os.path.join(landing, src, name)

    if scenario == "baseline":
        _write_csv(p("products", "products_20261216.csv"), prods, list(prods[0].keys()))
        out["files"].append("products/products_20261216.csv")

        d1 = _order_lines(D1, 160, rnd, skus, prices)
        out["injected"] += [("orders_20261216.csv",) + d for d in _corrupt(d1, rnd)]
        dups = [dict(r) for r in rnd.sample(d1, 5)]
        out["injected"] += [("orders_20261216.csv", r["order_id"], r["order_line"], "exact_duplicate") for r in dups]
        _write_csv(p("orders", "orders_20261216.csv"), d1 + dups, ORDER_COLS)
        s1 = _shipments(d1, rnd, D1)
        _write_jsonl(p("shipments", "shipments_20261216.jsonl"), s1 + s1[:3])  # 3 replayed events
        out["injected"].append(("shipments_20261216.jsonl", "-", "-", "3 replayed events"))

        d2 = _order_lines(D2, 170, rnd, skus, prices)
        late = _order_lines(D2 - timedelta(days=3), 12, rnd, skus, prices, start=900)  # late arrivals
        updates = []
        for r in rnd.sample([x for x in d1 if x["quantity"].lstrip("-").isdigit()], 10):  # corrected orders
            u = dict(r)
            u["quantity"] = str(abs(int(u["quantity"])) + 3)
            u["updated_ts"] = _ts(D2 + timedelta(hours=2))
            updates.append(u)
        out["injected"] += [("orders_20261217.csv",) + d for d in _corrupt(d2, rnd, n_each=1)]
        out["injected"] += [("orders_20261217.csv", r["order_id"], r["order_line"], "late_arrival") for r in late[:3]]
        out["injected"] += [("orders_20261217.csv", r["order_id"], r["order_line"], "update") for r in updates[:3]]
        _write_csv(p("orders", "orders_20261217.csv"), d2 + late + updates, ORDER_COLS)
        s2 = _shipments(d2 + late, rnd, D2, start_ev=1)
        s2[0]["event_type"] = "SHIPED"  # invalid enum
        _write_jsonl(p("shipments", "shipments_20261217.jsonl"), s2,
                     raw_lines=['{"event_id": "EV-20261217-999999", "order_id": "SO-2026'])  # truncated line
        out["injected"].append(("shipments_20261217.jsonl", "-", "-", "invalid event_type + truncated JSON line"))
        out["files"] += ["orders/orders_20261216.csv", "shipments/shipments_20261216.jsonl",
                         "orders/orders_20261217.csv", "shipments/shipments_20261217.jsonl"]

    elif scenario == "fault_schema_drift":
        d3 = _order_lines(D3, 150, rnd, skus, prices)
        cols = [c if c != "quantity" else "qty_units" for c in ORDER_COLS] + ["promo_code"]
        rows = []
        for r in d3:
            r = dict(r)
            r["qty_units"] = r.pop("quantity")
            r["promo_code"] = rnd.choice(["", "", "XMAS10", "NY26"])
            rows.append(r)
        _write_csv(p("orders", "orders_20261218.csv"), rows, cols)
        _write_jsonl(p("shipments", "shipments_20261218.jsonl"), _shipments(d3, rnd, D3))
        out["files"] += ["orders/orders_20261218.csv", "shipments/shipments_20261218.jsonl"]
        out["injected"].append(("orders_20261218.csv", "*", "*", "quantity renamed to qty_units; promo_code added"))

    elif scenario == "fault_duplicate_batch":
        src = p("orders", "orders_20261217.csv")
        dst = p("orders", "orders_20261217_resend.csv")
        shutil.copyfile(src, dst)
        out["files"].append("orders/orders_20261217_resend.csv")
        out["injected"].append(("orders_20261217_resend.csv", "*", "*", "byte-identical resend of D2 batch"))

    elif scenario == "fault_delayed_file":
        d3 = _order_lines(D3, 150, rnd, skus, prices)
        _write_csv(p("orders", "orders_20261218.csv"), d3, ORDER_COLS)
        out["files"].append("orders/orders_20261218.csv")
        out["injected"].append(("shipments_20261218.jsonl", "*", "*", "file withheld (late dependency)"))
    else:
        raise ValueError(f"unknown scenario {scenario}")
    return out

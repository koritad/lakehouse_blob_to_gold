#!/usr/bin/env python3
"""Generate mock commodity price feeds for the blob-to-gold PoC.

Mirrors a common commodity-desk shape: one data provider dropping CSV files for
both the Agriculture and Oil desks. Files are written locally; upload them to
the UC volume landing zone with scripts/upload_batch.sh.

Deliberately seeds a few bad rows so the SDP expectations have something to
catch (negative prices, null delivery dates, implausible outliers).
"""

import argparse
import csv
import random
from datetime import date, datetime, timedelta
from pathlib import Path

AGRI_PRODUCTS = ["WHEAT", "CORN", "SOYBEAN", "RAPESEED", "BARLEY"]
OIL_PRODUCTS = ["BRENT", "WTI", "GASOIL", "NAPHTHA", "JETFUEL"]

# Rough price bands per product so the mock data looks plausible per desk.
PRICE_BANDS = {
    "WHEAT": (180, 260), "CORN": (160, 230), "SOYBEAN": (380, 520),
    "RAPESEED": (400, 550), "BARLEY": (150, 220),
    "BRENT": (65, 95), "WTI": (60, 92), "GASOIL": (600, 850),
    "NAPHTHA": (450, 700), "JETFUEL": (620, 900),
}

HUBS = {
    "agriculture": ["MATIF", "CBOT", "EURONEXT"],
    "oil": ["ICE", "NYMEX", "PLATTS"],
}


def make_rows(desk: str, batch_ts: datetime, n: int, seed_bad: bool) -> list[dict]:
    products = AGRI_PRODUCTS if desk == "agriculture" else OIL_PRODUCTS
    hubs = HUBS[desk]
    rows = []

    for i in range(n):
        product = random.choice(products)
        low, high = PRICE_BANDS[product]
        trade_date = batch_ts.date()
        delivery = trade_date + timedelta(days=random.choice([30, 60, 90, 180]))

        rows.append({
            "trade_id": f"{desk[:3].upper()}-{batch_ts:%Y%m%d%H%M}-{i:05d}",
            "trade_date": trade_date.isoformat(),
            "delivery_date": delivery.isoformat(),
            "product_code": product,
            "hub": random.choice(hubs),
            "currency": "EUR" if desk == "agriculture" else "USD",
            "price": round(random.uniform(low, high), 2),
            "volume_lots": random.randint(1, 250),
            "counterparty": f"CP{random.randint(1000, 1099)}",
            "provider": "ACME_MARKETDATA",
        })

    if seed_bad and rows:
        # Negative price -> expectation DROP ROW
        rows[0]["price"] = -12.50
        # Missing delivery date -> expectation FAIL UPDATE (quarantine variant warns)
        if len(rows) > 1:
            rows[1]["delivery_date"] = ""
        # Implausible outlier -> expectation warn only
        if len(rows) > 2:
            rows[2]["price"] = 99999.99
        # Zero volume -> expectation DROP ROW
        if len(rows) > 3:
            rows[3]["volume_lots"] = 0

    return rows


def write_batch(outdir: Path, desk: str, batch_ts: datetime, rows: list[dict]) -> Path:
    dest = outdir / desk
    dest.mkdir(parents=True, exist_ok=True)
    path = dest / f"{desk}_prices_{batch_ts:%Y%m%d_%H%M%S}.csv"
    with path.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    return path


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--outdir", default="/tmp/blob_to_gold_landing", type=Path)
    ap.add_argument("--batches", type=int, default=3,
                    help="number of file batches per desk (simulates arrivals over time)")
    ap.add_argument("--rows", type=int, default=500, help="rows per file")
    ap.add_argument("--clean", action="store_true",
                    help="generate without the deliberate bad rows")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    random.seed(args.seed)
    base = datetime.combine(date.today(), datetime.min.time()).replace(hour=6)

    written = []
    for desk in ("agriculture", "oil"):
        for b in range(args.batches):
            ts = base + timedelta(hours=b * 4)
            rows = make_rows(desk, ts, args.rows, seed_bad=not args.clean)
            written.append(write_batch(args.outdir, desk, ts, rows))

    print(f"Wrote {len(written)} files under {args.outdir}")
    for p in written:
        print(f"  {p}")


if __name__ == "__main__":
    main()

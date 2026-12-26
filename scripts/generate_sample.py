"""Generate the bundled SAMPLE dataset (deterministic, synthetic).

The sample mimics the AEMO aggregated price-and-demand file format so the
pipeline can be demonstrated offline. Values are invented for illustration
— they are NOT AEMO data and must never be quoted as market results.

Deliberate features, to exercise the pipeline rules:
* 30-minute intervals for 3 days, two regions (NSW1, VIC1);
* a negative-price midday period (valid in the NEM);
* an evening price spike above the $300/MWh flag threshold;
* one duplicated interval with a revised price (AEMO revises prices),
  which deduplication must collapse keeping the latest value.
"""

from __future__ import annotations

import csv
import math
from datetime import datetime, timedelta
from pathlib import Path

START = datetime(2024, 1, 15, 0, 0)  # NEM time; 48 half-hours per day
DAYS = 3
INTERVALS_PER_DAY = 48
REGIONS = {"NSW1": (8200.0, 95.0), "VIC1": (6100.0, 88.0)}  # base demand MW, base RRP


def rows_for(region: str, base_demand: float, base_price: float) -> list[dict]:
    rows = []
    for step in range(DAYS * INTERVALS_PER_DAY):
        ts = START + timedelta(minutes=30 * step)
        hour = ts.hour + ts.minute / 60
        # Daily demand shape: overnight trough, evening peak.
        demand = base_demand * (0.78 + 0.28 * math.exp(-((hour - 18.5) ** 2) / 8))
        price = base_price * (0.7 + 0.9 * math.exp(-((hour - 18.5) ** 2) / 6))
        if ts.day == 16 and 11 <= hour <= 14:
            price = -25.0  # solar-driven negative prices: valid, keep them
        if ts.day == 17 and hour == 18.5:
            price = 1450.0  # evening spike: flag, do not drop
        rows.append(
            {
                "REGION": region,
                "SETTLEMENTDATE": ts.strftime("%Y/%m/%d %H:%M:%S"),
                "TOTALDEMAND": f"{demand:.2f}",
                "RRP": f"{price:.2f}",
                "PERIODTYPE": "TRADE",
            }
        )
    # A revised copy of one interval, as AEMO publishes after review.
    revised = dict(rows[10])
    revised["RRP"] = f"{float(revised['RRP']) + 12.50:.2f}"
    rows.append(revised)
    return rows


def main() -> None:
    out_dir = Path(__file__).resolve().parent.parent / "data" / "sample"
    out_dir.mkdir(parents=True, exist_ok=True)
    for region, (demand, price) in REGIONS.items():
        path = out_dir / f"SAMPLE_PRICE_AND_DEMAND_202401_{region}.csv"
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(
                handle,
                fieldnames=["REGION", "SETTLEMENTDATE", "TOTALDEMAND", "RRP",
                            "PERIODTYPE"],
            )
            writer.writeheader()
            writer.writerows(rows_for(region, demand, price))
        print(f"wrote {path}")


if __name__ == "__main__":
    main()

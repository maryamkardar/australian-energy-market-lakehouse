"""Core, dependency-free transformation logic.

Everything in this module is pure Python (standard library only) so it can
be unit-tested without Java, Spark or a network connection. The PySpark
pipeline in :mod:`nem_lakehouse.spark_pipeline` implements the same rules
at scale; the offline sample pipeline in :mod:`nem_lakehouse.cli` uses
these functions directly.

Business rules encoded here (see README "Engineering decisions"):

* Natural key of an interval row is ``(region, settlement_date)``.
* AEMO may revise prices after first publication, so when the same key
  arrives again the **latest** copy wins (idempotent re-ingestion).
* Negative RRP values are valid market outcomes, not errors.
* Prices at/above the spike threshold are flagged, not removed.
* Settlement timestamps are NEM time: fixed UTC+10, no daylight saving.
"""

from __future__ import annotations

import csv
import io
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from .config import NEM_UTC_OFFSET_HOURS, REGIONS

NEM_TZ = timezone(timedelta(hours=NEM_UTC_OFFSET_HOURS), name="NEM")

# AEMO timestamp format in the aggregated CSVs, e.g. 2024/01/15 00:05:00
_AEMO_TS_FORMATS = ("%Y/%m/%d %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S")


@dataclass(frozen=True)
class IntervalRecord:
    """One settlement interval for one NEM region (silver-layer grain)."""

    region: str
    settlement_date: datetime  # timezone-aware, NEM time (UTC+10)
    total_demand_mw: float
    rrp_aud_per_mwh: float
    period_type: str = "TRADE"

    @property
    def key(self) -> tuple[str, datetime]:
        return (self.region, self.settlement_date)

    def is_spike(self, threshold: float) -> bool:
        return self.rrp_aud_per_mwh >= threshold

    @property
    def is_negative_price(self) -> bool:
        return self.rrp_aud_per_mwh < 0


def parse_settlement_date(raw: str) -> datetime:
    """Parse an AEMO settlement timestamp as NEM time (fixed UTC+10)."""
    text = raw.strip()
    for fmt in _AEMO_TS_FORMATS:
        try:
            naive = datetime.strptime(text, fmt)
        except ValueError:
            continue
        return naive.replace(tzinfo=NEM_TZ)
    raise ValueError(f"Unrecognised settlement date format: {raw!r}")


def parse_row(row: dict[str, str]) -> IntervalRecord:
    """Parse one raw AEMO CSV row (REGION, SETTLEMENTDATE, TOTALDEMAND,
    RRP, PERIODTYPE) into an :class:`IntervalRecord`."""
    region = row["REGION"].strip().upper()
    if region not in REGIONS:
        raise ValueError(f"Unknown NEM region {region!r}")
    return IntervalRecord(
        region=region,
        settlement_date=parse_settlement_date(row["SETTLEMENTDATE"]),
        total_demand_mw=float(row["TOTALDEMAND"]),
        rrp_aud_per_mwh=float(row["RRP"]),
        period_type=(row.get("PERIODTYPE") or "TRADE").strip(),
    )


def parse_csv_text(text: str) -> list[IntervalRecord]:
    """Parse the full text of one AEMO price-and-demand CSV."""
    reader = csv.DictReader(io.StringIO(text))
    return [parse_row(row) for row in reader if row.get("REGION")]


def deduplicate(records: Iterable[IntervalRecord]) -> list[IntervalRecord]:
    """Collapse duplicate ``(region, settlement_date)`` keys, keeping the
    last-seen record.

    AEMO revises prices after publication, and monthly files are
    re-downloaded as they accumulate, so re-ingesting the same month must
    be idempotent and revisions must overwrite earlier values.
    """
    by_key: dict[tuple[str, datetime], IntervalRecord] = {}
    for record in records:
        by_key[record.key] = record
    return sorted(by_key.values(), key=lambda r: (r.region, r.settlement_date))


@dataclass(frozen=True)
class DailySummary:
    """Gold-layer daily aggregate for one region."""

    region: str
    settlement_day: str  # ISO date in NEM time
    interval_count: int
    avg_rrp: float
    demand_weighted_rrp: float
    min_rrp: float
    max_rrp: float
    avg_demand_mw: float
    peak_demand_mw: float
    spike_intervals: int
    negative_price_intervals: int


def daily_summaries(
    records: Iterable[IntervalRecord], spike_threshold: float
) -> list[DailySummary]:
    """Aggregate interval records to one row per region per NEM day."""
    groups: dict[tuple[str, str], list[IntervalRecord]] = {}
    for record in records:
        day = record.settlement_date.date().isoformat()
        groups.setdefault((record.region, day), []).append(record)

    summaries: list[DailySummary] = []
    for (region, day), rows in sorted(groups.items()):
        total_demand = sum(r.total_demand_mw for r in rows)
        demand_weighted = (
            sum(r.rrp_aud_per_mwh * r.total_demand_mw for r in rows) / total_demand
            if total_demand
            else 0.0
        )
        summaries.append(
            DailySummary(
                region=region,
                settlement_day=day,
                interval_count=len(rows),
                avg_rrp=sum(r.rrp_aud_per_mwh for r in rows) / len(rows),
                demand_weighted_rrp=demand_weighted,
                min_rrp=min(r.rrp_aud_per_mwh for r in rows),
                max_rrp=max(r.rrp_aud_per_mwh for r in rows),
                avg_demand_mw=total_demand / len(rows),
                peak_demand_mw=max(r.total_demand_mw for r in rows),
                spike_intervals=sum(1 for r in rows if r.is_spike(spike_threshold)),
                negative_price_intervals=sum(1 for r in rows if r.is_negative_price),
            )
        )
    return summaries


def silver_rows(
    records: Iterable[IntervalRecord], spike_threshold: float
) -> Iterator[dict[str, object]]:
    """Yield silver-layer rows (dicts) with quality/flag columns added."""
    for r in records:
        yield {
            "region": r.region,
            "settlement_date": r.settlement_date.isoformat(),
            "settlement_day": r.settlement_date.date().isoformat(),
            "total_demand_mw": r.total_demand_mw,
            "rrp_aud_per_mwh": r.rrp_aud_per_mwh,
            "period_type": r.period_type,
            "is_price_spike": r.is_spike(spike_threshold),
            "is_negative_price": r.is_negative_price,
        }

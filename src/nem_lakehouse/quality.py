"""Data-quality checks for silver-layer interval records.

Checks return a report instead of raising, so the pipeline can fail the
run (Airflow) or just warn (local sample) depending on severity. Rules are
informed by how the NEM actually behaves: negative prices are legitimate,
but demand is never negative and a region-day should have a complete set
of settlement intervals.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass, field

from .config import REGIONS
from .core import IntervalRecord

# 5-minute settlement => 288 intervals per region-day. The bundled sample
# data uses 30-minute intervals (48/day), so completeness is configurable.
INTERVALS_PER_DAY_5MIN = 288


@dataclass
class QualityReport:
    row_count: int
    regions: list[str]
    duplicate_keys: int
    negative_demand_rows: int
    negative_price_rows: int  # informational: valid in the NEM
    spike_rows: int  # informational: flagged, not an error
    incomplete_region_days: list[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        """Hard failures only: duplicates or impossible demand values."""
        return self.duplicate_keys == 0 and self.negative_demand_rows == 0

    def to_dict(self) -> dict[str, object]:
        data = asdict(self)
        data["passed"] = self.passed
        return data


def run_checks(
    records: list[IntervalRecord],
    spike_threshold: float,
    expected_intervals_per_day: int = INTERVALS_PER_DAY_5MIN,
) -> QualityReport:
    keys = Counter(r.key for r in records)
    per_day = Counter(
        (r.region, r.settlement_date.date().isoformat()) for r in records
    )
    incomplete = sorted(
        f"{region} {day}: {count}/{expected_intervals_per_day} intervals"
        for (region, day), count in per_day.items()
        if count != expected_intervals_per_day
    )
    return QualityReport(
        row_count=len(records),
        regions=sorted({r.region for r in records} & set(REGIONS)),
        duplicate_keys=sum(1 for count in keys.values() if count > 1),
        negative_demand_rows=sum(1 for r in records if r.total_demand_mw < 0),
        negative_price_rows=sum(1 for r in records if r.is_negative_price),
        spike_rows=sum(1 for r in records if r.is_spike(spike_threshold)),
        incomplete_region_days=incomplete,
    )

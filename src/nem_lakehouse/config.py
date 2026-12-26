"""Configuration for the AEMO NEM lakehouse pipeline.

All settings can be overridden with environment variables so the same code
runs locally, in Docker, in Airflow, or (later) on Databricks/Azure without
code changes. No credentials are needed: AEMO publishes this data publicly.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

# AEMO aggregated price-and-demand files, one CSV per region per month:
#   PRICE_AND_DEMAND_YYYYMM_<REGION>.CSV
# Verified against AEMO's aggregated-data page (see README "Data source").
DEFAULT_BASE_URL = "https://www.aemo.com.au/aemo/data/nem/priceanddemand"

REGIONS: tuple[str, ...] = ("NSW1", "QLD1", "SA1", "TAS1", "VIC1")

# NEM time is fixed UTC+10 (Australian Eastern Standard Time) all year.
# The NEM does not observe daylight saving, so settlement timestamps must
# never be converted with a DST-aware local timezone.
NEM_UTC_OFFSET_HOURS = 10

# A 5-minute regional reference price (RRP) at or above this level
# ($/MWh) is flagged as a price spike. Negative prices are valid in the
# NEM (they occur with high renewable output) and are flagged separately,
# never dropped.
DEFAULT_SPIKE_THRESHOLD = 300.0


@dataclass(frozen=True)
class Settings:
    """Runtime settings, populated from the environment by :func:`load`."""

    base_url: str = DEFAULT_BASE_URL
    data_dir: Path = Path("data")
    spike_threshold: float = DEFAULT_SPIKE_THRESHOLD
    regions: tuple[str, ...] = field(default=REGIONS)

    @property
    def bronze_dir(self) -> Path:
        return self.data_dir / "bronze"

    @property
    def silver_dir(self) -> Path:
        return self.data_dir / "silver"

    @property
    def gold_dir(self) -> Path:
        return self.data_dir / "gold"


def load() -> Settings:
    """Build settings from environment variables (all optional)."""
    regions_env = os.environ.get("NEM_REGIONS", "")
    regions = (
        tuple(r.strip().upper() for r in regions_env.split(",") if r.strip())
        or REGIONS
    )
    return Settings(
        base_url=os.environ.get("AEMO_BASE_URL", DEFAULT_BASE_URL).rstrip("/"),
        data_dir=Path(os.environ.get("NEM_DATA_DIR", "data")),
        spike_threshold=float(
            os.environ.get("NEM_SPIKE_THRESHOLD", DEFAULT_SPIKE_THRESHOLD)
        ),
        regions=regions,
    )


def month_filename(year: int, month: int, region: str) -> str:
    """Return the AEMO filename for one region-month, e.g.
    ``PRICE_AND_DEMAND_202401_NSW1.csv``."""
    region = region.upper()
    if region not in REGIONS:
        raise ValueError(f"Unknown NEM region {region!r}; expected one of {REGIONS}")
    if not 1 <= month <= 12:
        raise ValueError(f"month must be 1-12, got {month}")
    return f"PRICE_AND_DEMAND_{year:04d}{month:02d}_{region}.csv"


def month_url(base_url: str, year: int, month: int, region: str) -> str:
    """Build the download URL for one region-month file."""
    return f"{base_url.rstrip('/')}/{month_filename(year, month, region)}"

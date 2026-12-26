"""Download AEMO monthly price-and-demand CSVs into the bronze layer.

Bronze keeps the raw file exactly as published, plus ingestion metadata in
the filename path (region/year/month), so any silver/gold result can be
traced back to the source file. Downloads are idempotent: re-running for
the same month overwrites the bronze copy with AEMO's latest revision.
"""

from __future__ import annotations

import urllib.request
from pathlib import Path

from .config import Settings, month_filename, month_url

USER_AGENT = "australian-energy-market-lakehouse/0.1 (portfolio project)"


def bronze_path(settings: Settings, year: int, month: int, region: str) -> Path:
    return (
        settings.bronze_dir
        / f"region={region.upper()}"
        / f"year={year:04d}"
        / f"month={month:02d}"
        / month_filename(year, month, region)
    )


def download_month(
    settings: Settings, year: int, month: int, region: str, timeout: int = 60
) -> Path:
    """Download one region-month CSV to bronze and return its path."""
    url = month_url(settings.base_url, year, month, region)
    destination = bronze_path(settings, year, month, region)
    destination.parent.mkdir(parents=True, exist_ok=True)

    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        payload = response.read()

    # Write atomically so a failed download never leaves a partial file
    # that a later run would mistake for a complete bronze copy.
    tmp = destination.with_suffix(".csv.part")
    tmp.write_bytes(payload)
    tmp.replace(destination)
    return destination


def download_range(
    settings: Settings, year: int, months: list[int], regions: list[str]
) -> list[Path]:
    """Download several region-months; returns the bronze paths written."""
    return [
        download_month(settings, year, month, region)
        for month in months
        for region in regions
    ]

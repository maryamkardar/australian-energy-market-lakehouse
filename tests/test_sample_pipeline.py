"""End-to-end test of the offline sample pipeline (stdlib only)."""

import csv
import json
from pathlib import Path

from nem_lakehouse import cli, config

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def test_run_sample_produces_silver_gold_and_quality(tmp_path):
    settings = config.Settings(data_dir=tmp_path)
    result = cli.run_sample(settings, PROJECT_ROOT / "data" / "sample")

    # 2 regions x 3 days x 48 intervals, plus 1 revised duplicate each.
    assert result["bronze_rows"] == 2 * (3 * 48 + 1)
    assert result["silver_rows"] == 2 * 3 * 48  # duplicates collapsed
    assert result["gold_rows"] == 2 * 3  # one row per region-day
    assert result["quality_passed"] is True

    with Path(result["gold_path"]).open(newline="", encoding="utf-8") as handle:
        gold = list(csv.DictReader(handle))
    assert {row["region"] for row in gold} == {"NSW1", "VIC1"}
    assert sum(int(row["spike_intervals"]) for row in gold) == 2
    assert sum(int(row["negative_price_intervals"]) for row in gold) > 0

    report = json.loads(Path(result["quality_report"]).read_text(encoding="utf-8"))
    assert "SAMPLE" in report["source"]  # outputs labelled as sample-derived

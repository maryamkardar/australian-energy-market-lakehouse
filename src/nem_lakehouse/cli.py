"""Command-line entrypoint.

Examples
--------
Offline demo on the bundled sample data (no network, no Spark)::

    python -m nem_lakehouse run-sample

Download real AEMO data for one month, then run the Spark pipeline::

    python -m nem_lakehouse download --year 2024 --months 1 --regions NSW1 VIC1
    python -m nem_lakehouse run-spark
"""

from __future__ import annotations

import argparse
import csv
import dataclasses
import json
import sys
from pathlib import Path

from . import config, core, ingest, quality

SAMPLE_INTERVALS_PER_DAY = 48  # bundled sample uses 30-minute intervals


def _write_csv(path: Path, rows: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def run_sample(settings: config.Settings, sample_dir: Path) -> dict[str, object]:
    """Run bronze -> silver -> gold over the bundled sample CSVs.

    Uses only the standard library, so anyone can reproduce the demo.
    Outputs are clearly labelled as sample-derived.
    """
    sample_files = sorted(sample_dir.glob("*.csv"))
    if not sample_files:
        raise FileNotFoundError(f"No sample CSVs found in {sample_dir}")

    records: list[core.IntervalRecord] = []
    for path in sample_files:
        records.extend(core.parse_csv_text(path.read_text(encoding="utf-8")))

    silver_records = core.deduplicate(records)
    report = quality.run_checks(
        silver_records,
        settings.spike_threshold,
        expected_intervals_per_day=SAMPLE_INTERVALS_PER_DAY,
    )

    silver_path = settings.silver_dir / "sample_nem_intervals.csv"
    _write_csv(
        silver_path,
        list(core.silver_rows(silver_records, settings.spike_threshold)),
    )

    gold_rows = [
        dataclasses.asdict(summary)
        for summary in core.daily_summaries(silver_records, settings.spike_threshold)
    ]
    gold_path = settings.gold_dir / "sample_daily_region_summary.csv"
    _write_csv(gold_path, gold_rows)

    report_path = settings.gold_dir / "sample_quality_report.json"
    report_path.write_text(
        json.dumps(
            {"source": "bundled SAMPLE data (not AEMO results)", **report.to_dict()},
            indent=2,
        ),
        encoding="utf-8",
    )
    return {
        "sample_files": [p.name for p in sample_files],
        "bronze_rows": len(records),
        "silver_rows": len(silver_records),
        "gold_rows": len(gold_rows),
        "silver_path": str(silver_path),
        "gold_path": str(gold_path),
        "quality_report": str(report_path),
        "quality_passed": report.passed,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="nem-lakehouse", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    sample = sub.add_parser("run-sample", help="offline demo on bundled sample data")
    sample.add_argument("--sample-dir", type=Path, default=Path("data/sample"))

    download = sub.add_parser("download", help="download AEMO CSVs to bronze")
    download.add_argument("--year", type=int, required=True)
    download.add_argument("--months", type=int, nargs="+", required=True)
    download.add_argument("--regions", nargs="+", default=list(config.REGIONS))

    sub.add_parser("run-spark", help="run the PySpark bronze->silver->gold pipeline")

    args = parser.parse_args(argv)
    settings = config.load()

    if args.command == "run-sample":
        result = run_sample(settings, args.sample_dir)
    elif args.command == "download":
        paths = ingest.download_range(settings, args.year, args.months, args.regions)
        result = {"downloaded": [str(p) for p in paths]}
    else:  # run-spark, imported lazily so sample mode needs no Spark
        from . import spark_pipeline

        result = spark_pipeline.run(settings)

    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

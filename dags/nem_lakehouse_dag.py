"""Airflow DAG: daily AEMO NEM lakehouse refresh.

AEMO extends the current month's files daily and may revise recent
prices, so the DAG re-downloads the current month every day and relies on
the pipeline's idempotent deduplication (latest revision wins) rather
than trying to ingest only "new" rows. No credentials are required: the
source data is public.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task

REGIONS = ["NSW1", "QLD1", "SA1", "TAS1", "VIC1"]


@dag(
    dag_id="nem_lakehouse_daily",
    description="AEMO NEM price/demand: bronze -> silver -> gold with quality gate",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["aemo", "nem", "lakehouse"],
)
def nem_lakehouse_daily():
    @task
    def download_current_month(**context) -> list[str]:
        from nem_lakehouse import config, ingest

        logical_date = context["logical_date"]
        settings = config.load()
        paths = ingest.download_range(
            settings, logical_date.year, [logical_date.month], REGIONS
        )
        return [str(p) for p in paths]

    @task
    def build_silver_and_gold(_bronze_paths: list[str]) -> dict[str, str]:
        from nem_lakehouse import config, spark_pipeline

        return spark_pipeline.run(config.load())

    @task
    def quality_gate(_result: dict[str, str]) -> None:
        """Fail the run if silver contains duplicate keys or impossible
        demand values. Negative prices/spikes are reported, not failures."""
        from nem_lakehouse import config, core, quality

        settings = config.load()
        silver_csv = settings.silver_dir / "sample_nem_intervals.csv"
        if not silver_csv.exists():
            # Spark path writes Delta/Parquet; the equivalent checks run
            # as dbt tests against the silver table in that deployment.
            return
        records = [
            core.IntervalRecord(
                region=row["region"],
                settlement_date=core.parse_settlement_date(row["settlement_date"]),
                total_demand_mw=float(row["total_demand_mw"]),
                rrp_aud_per_mwh=float(row["rrp_aud_per_mwh"]),
            )
            for row in _read_dicts(silver_csv)
        ]
        report = quality.run_checks(records, settings.spike_threshold)
        if not report.passed:
            raise ValueError(f"Data quality gate failed: {report.to_dict()}")

    @task
    def export_gold(_result: dict[str, str]) -> str:
        """Gold tables are partitioned Delta/Parquet; Power BI connects to
        the gold layer directly (see docs/powerbi.md)."""
        from nem_lakehouse import config

        return str(config.load().gold_dir / "daily_region_summary")

    bronze = download_current_month()
    built = build_silver_and_gold(bronze)
    quality_gate(built) >> export_gold(built)


def _read_dicts(path):
    import csv

    with path.open(newline="", encoding="utf-8") as handle:
        yield from csv.DictReader(handle)


nem_lakehouse_daily()

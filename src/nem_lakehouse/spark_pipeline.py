"""PySpark bronze -> silver -> gold pipeline.

Spark is imported lazily inside functions so the rest of the package (and
the unit tests) work on machines without Java/Spark. The transformations
mirror :mod:`nem_lakehouse.core` exactly; the difference is scale.

Storage format: Delta Lake when ``delta-spark`` is installed (the
Databricks-ready path), otherwise Parquet. Both are partitioned by
region and settlement day so downstream queries prune efficiently.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from .config import Settings

if TYPE_CHECKING:  # pragma: no cover - typing only
    from pyspark.sql import DataFrame, SparkSession

BRONZE_SCHEMA_HINT = (
    "REGION STRING, SETTLEMENTDATE STRING, TOTALDEMAND DOUBLE, "
    "RRP DOUBLE, PERIODTYPE STRING"
)


def get_spark(app_name: str = "australian-energy-market-lakehouse") -> SparkSession:
    """Create a local Spark session (on Databricks, use the provided one)."""
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name)
        # NEM time is fixed UTC+10 with no daylight saving. Pinning the
        # session timezone prevents silent hour shifts in summer.
        .config("spark.sql.session.timeZone", "Etc/GMT-10")
        .config("spark.sql.shuffle.partitions", "8")
    )
    try:
        from delta import configure_spark_with_delta_pip

        return configure_spark_with_delta_pip(builder).getOrCreate()
    except ImportError:
        return builder.getOrCreate()


def _table_format(spark: SparkSession) -> str:
    """Prefer Delta Lake; fall back to Parquet for plain local runs."""
    extensions = spark.conf.get("spark.sql.extensions", "")
    return "delta" if "DeltaSparkSessionExtension" in extensions else "parquet"


def read_bronze(spark: SparkSession, bronze_dir: Path) -> DataFrame:
    """Read raw AEMO CSVs from bronze with an explicit schema.

    An explicit schema (instead of inference) makes schema drift fail
    loudly at ingestion rather than silently changing column types.
    """
    return (
        spark.read.option("header", True)
        .schema(BRONZE_SCHEMA_HINT)
        .csv(str(bronze_dir / "**" / "*.csv"))
        .withColumn("_source_file", _input_file_name())
    )


def _input_file_name():
    from pyspark.sql import functions as F

    return F.input_file_name()


def to_silver(bronze: DataFrame, spike_threshold: float) -> DataFrame:
    """Clean, type, flag and deduplicate bronze rows.

    Deduplication keeps the row from the most recently ingested file for
    each (region, settlement_date) key, so AEMO price revisions overwrite
    earlier values and re-running a month is idempotent.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    typed = bronze.select(
        F.upper(F.trim(F.col("REGION"))).alias("region"),
        F.to_timestamp(F.col("SETTLEMENTDATE"), "yyyy/MM/dd HH:mm:ss").alias(
            "settlement_date"
        ),
        F.col("TOTALDEMAND").alias("total_demand_mw"),
        F.col("RRP").alias("rrp_aud_per_mwh"),
        F.coalesce(F.col("PERIODTYPE"), F.lit("TRADE")).alias("period_type"),
        F.col("_source_file"),
    ).where(F.col("settlement_date").isNotNull())

    latest = Window.partitionBy("region", "settlement_date").orderBy(
        F.col("_source_file").desc()
    )
    deduped = (
        typed.withColumn("_rn", F.row_number().over(latest))
        .where(F.col("_rn") == 1)
        .drop("_rn", "_source_file")
    )

    return deduped.withColumns(
        {
            "settlement_day": F.to_date(F.col("settlement_date")),
            # Negative prices are valid NEM outcomes: flag, never drop.
            "is_negative_price": F.col("rrp_aud_per_mwh") < 0,
            "is_price_spike": F.col("rrp_aud_per_mwh") >= F.lit(spike_threshold),
        }
    )


def to_gold_daily(silver: DataFrame) -> DataFrame:
    """Daily gold aggregate: one row per region per NEM day.

    Includes the demand-weighted average price, which is the economically
    meaningful average for a market (a simple average overweights
    low-demand overnight intervals).
    """
    from pyspark.sql import functions as F

    return (
        silver.groupBy("region", "settlement_day")
        .agg(
            F.count("*").alias("interval_count"),
            F.avg("rrp_aud_per_mwh").alias("avg_rrp"),
            (
                F.sum(F.col("rrp_aud_per_mwh") * F.col("total_demand_mw"))
                / F.sum("total_demand_mw")
            ).alias("demand_weighted_rrp"),
            F.min("rrp_aud_per_mwh").alias("min_rrp"),
            F.max("rrp_aud_per_mwh").alias("max_rrp"),
            F.avg("total_demand_mw").alias("avg_demand_mw"),
            F.max("total_demand_mw").alias("peak_demand_mw"),
            F.sum(F.col("is_price_spike").cast("int")).alias("spike_intervals"),
            F.sum(F.col("is_negative_price").cast("int")).alias(
                "negative_price_intervals"
            ),
        )
        .orderBy("region", "settlement_day")
    )


def write_table(df: DataFrame, path: Path, fmt: str) -> None:
    """Overwrite a partitioned lakehouse table (idempotent full refresh
    per partition set; see README for the incremental-merge path)."""
    (
        df.write.format(fmt)
        .mode("overwrite")
        .partitionBy("region", "settlement_day")
        .save(str(path))
    )


def run(settings: Settings) -> dict[str, str]:
    """Run bronze -> silver -> gold over everything currently in bronze."""
    spark = get_spark()
    fmt = _table_format(spark)
    try:
        silver = to_silver(read_bronze(spark, settings.bronze_dir),
                           settings.spike_threshold)
        silver_path = settings.silver_dir / "nem_intervals"
        write_table(silver, silver_path, fmt)

        gold = to_gold_daily(silver)
        gold_path = settings.gold_dir / "daily_region_summary"
        write_table(gold, gold_path, fmt)
        return {"format": fmt, "silver": str(silver_path), "gold": str(gold_path)}
    finally:
        spark.stop()

# Architecture notes

## Layers

- **Bronze** — raw AEMO CSVs exactly as published, partitioned by
  `region/year/month`. Never edited; any result can be rebuilt from
  bronze. Downloads write atomically (`.part` then rename) so a failed
  transfer cannot leave a partial file that looks complete.
- **Silver** — typed, deduplicated interval records at the grain
  `(region, settlement_date)`, with `is_price_spike` and
  `is_negative_price` flags. The same rules exist twice by design: pure
  Python (`core.py`, unit-tested, powers the offline sample) and PySpark
  (`spark_pipeline.py`, for scale). Keeping the rules identical is what
  makes the sample demo a faithful miniature of the real pipeline.
- **Gold** — daily region summaries for BI, plus SQL analytics
  (rolling averages, spikes, regional spreads) and dbt models with
  schema tests over the same tables.

## Why re-download the whole month daily?

AEMO extends the current month's file every day and revises recent
prices (prices become final on the second business day of the following
month). Ingesting only "new" rows would freeze provisional prices
forever. Re-downloading plus deduplication with latest-revision-wins
makes the pipeline idempotent: running it twice, or backfilling a
month, converges to the same silver table.

## Time handling

NEM settlement time is fixed UTC+10 all year — the market does not
observe daylight saving. The Python core attaches a fixed-offset
timezone; the Spark session pins `spark.sql.session.timeZone` to
`Etc/GMT-10`. Using a DST-aware zone such as `Australia/Sydney` would
silently shift summer intervals by an hour.

## Storage format

Delta Lake when `delta-spark` is available (ACID merges, time travel,
schema enforcement — the Databricks-ready path), Parquet otherwise.
Tables are partitioned by `region` and `settlement_day`, matching the
dominant query pattern (one region over a date range).

## Orchestration and quality gate

Airflow runs download → Spark build → quality gate → export daily.
The quality gate fails the run on duplicate keys or negative demand.
Negative prices and spikes are reported but never fail the run: they
are genuine market behaviour. dbt schema tests (unique, not_null,
accepted region values) guard the modelled layer.

## Migration path to Databricks/Azure (not yet done)

1. Land bronze files in ADLS Gen2 / Unity Catalog volumes instead of
   local disk; the ingestion code only needs a different `NEM_DATA_DIR`
   equivalent (object-store path).
2. Run `spark_pipeline.py` as a Databricks job; Delta becomes the
   default format and silver updates become `MERGE` upserts on
   `(region, settlement_date)` instead of partition overwrites.
3. Point dbt at Databricks SQL; models and tests are unchanged.
4. Power BI connects to the gold Delta tables via Databricks SQL or
   Microsoft Fabric.

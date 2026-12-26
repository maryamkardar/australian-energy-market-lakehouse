# Australian Energy Market Lakehouse

[![CI](https://github.com/maryamkardar/australian-energy-market-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/maryamkardar/australian-energy-market-lakehouse/actions/workflows/ci.yml)

An end-to-end data engineering project that ingests public electricity
price and demand data from the Australian Energy Market Operator (AEMO),
models it as a bronze/silver/gold lakehouse, and serves analytics-ready
tables for SQL, dbt and Power BI.

**Stack:** Python · PySpark · Delta Lake / Parquet · SQL · dbt (DuckDB) ·
Apache Airflow · Docker · GitHub Actions · Power BI-ready gold layer

## Why this project

I am a petroleum reservoir engineer with 19+ years of experience who has
moved into data engineering for the energy sector. Production and market
data fail in ways that are easy to miss unless you understand what the
numbers mean physically and commercially. This pipeline applies that
perspective to Australia's National Electricity Market (NEM):

- **Negative prices are kept and flagged**, not deleted — they are a real
  signal of high renewable output, not data errors.
- **Price spikes are flagged, not smoothed away** — they are the market
  events operators and retailers most need to explain.
- **The headline price is demand-weighted**, because a simple average
  overweights low-demand overnight intervals.
- **Revised prices overwrite earlier values**, because AEMO reviews and
  adjusts prices after first publication.

## Architecture

```mermaid
flowchart LR
    A[AEMO aggregated<br/>price & demand CSVs] -->|download, idempotent| B[(Bronze<br/>raw files by region/year/month)]
    B -->|PySpark: type, dedup, flag| C[(Silver<br/>nem_intervals)]
    C -->|aggregate| D[(Gold<br/>daily_region_summary)]
    C --> E[SQL analytics<br/>sql/]
    C --> F[dbt models + tests<br/>dbt/]
    D --> G[Power BI<br/>docs/powerbi.md]
    H[Airflow DAG<br/>daily] -.orchestrates.-> A
    H -.quality gate.-> C
```

| Layer | Grain | Contents |
| --- | --- | --- |
| Bronze | One file per region-month | Raw AEMO CSVs, exactly as published |
| Silver | One row per region × settlement interval | Typed, deduplicated, spike/negative-price flags |
| Gold | One row per region × day | Demand-weighted price, peak demand, spike/negative counts |

## Data source

AEMO publishes aggregated price and demand data for the NEM as simple
CSVs, one file per region per month, named
`PRICE_AND_DEMAND_YYYYMM_<REGION>.CSV` for regions `NSW1`, `QLD1`,
`SA1`, `TAS1`, `VIC1`, with columns
`REGION, SETTLEMENTDATE, TOTALDEMAND, RRP, PERIODTYPE`.
See AEMO's [aggregated price and demand data](https://www.aemo.com.au/energy-systems/electricity/national-electricity-market-nem/data-nem/aggregated-data)
page. The download base URL is configurable (`AEMO_BASE_URL`) in case
AEMO moves the directory.

> **Sample data:** `data/sample/` contains small synthetic files in the
> same format so the pipeline can be demonstrated offline. They are
> clearly labelled `SAMPLE_...` and are **not** AEMO data or results.

## Engineering decisions

- **Idempotent incremental load.** AEMO extends the current month's file
  daily, so the pipeline re-downloads the month and deduplicates on the
  natural key `(region, settlement_date)`. Running twice, or
  backfilling, converges to the same silver table.
- **Late/revised prices.** AEMO may adjust prices after publication
  (final on the second business day of the following month), so the
  latest copy of an interval wins.
- **NEM time.** Settlement timestamps are fixed UTC+10 with no daylight
  saving. The code pins this explicitly; using a DST-aware timezone
  would silently shift summer intervals by an hour.
- **Quality gate.** Duplicate keys and negative demand fail the run.
  Negative prices and spikes are reported, never treated as errors.
  Completeness is checked against 288 five-minute intervals per day.
- **Explicit schema.** Bronze is read with a declared schema so source
  drift fails loudly instead of silently changing types.
- **Testable core.** Transformation rules live in pure Python
  (`src/nem_lakehouse/core.py`) with unit tests that need no Java or
  Spark; the PySpark job implements the identical rules at scale.

## How to run

### Offline sample (no network, no Spark, standard library only)

```bash
PYTHONPATH=src python3 -m nem_lakehouse run-sample
# or: make sample
```

Writes `data/silver/sample_nem_intervals.csv`,
`data/gold/sample_daily_region_summary.csv` and
`data/gold/sample_quality_report.json` (all labelled as sample-derived).

### Real AEMO data + PySpark

```bash
pip install -e ".[spark]"          # requires Java 17
PYTHONPATH=src python3 -m nem_lakehouse download \
    --year 2024 --months 1 2 --regions NSW1 VIC1
PYTHONPATH=src python3 -m nem_lakehouse run-spark
```

Silver/gold are written as Delta Lake when `delta-spark` is installed,
otherwise Parquet, partitioned by region and settlement day.

### Tests and lint

```bash
pip install pytest ruff
pytest -q
ruff check src tests dags scripts
```

### dbt, Airflow, Docker

```bash
pip install -e ".[dbt]"
cp dbt/profiles.yml.example ~/.dbt/profiles.yml   # adjust path if needed
cd dbt && dbt build        # staging + mart models with schema tests

docker compose up app      # offline sample pipeline in a container
docker compose up airflow  # local Airflow with the daily DAG (demo only)
```

## SQL analytics

`sql/` contains DuckDB-compatible queries over the silver/gold tables:
daily summary with demand-weighted price, rolling 7-day averages
(window functions), price-spike analysis, regional spread versus the
NEM average, and monthly demand-weighted prices with month-on-month
change (`LAG`).

## Project structure

```text
src/nem_lakehouse/   config, ingestion, core rules, quality, Spark job, CLI
tests/               pytest unit + sample end-to-end tests (no JVM needed)
sql/                 analytics queries (window functions, weighted prices)
dbt/                 staging + mart models, schema tests, profile example
dags/                Airflow daily DAG with quality gate
data/sample/         synthetic SAMPLE data for the offline demo
docs/                architecture notes, Power BI spec, interview points
scripts/             deterministic sample-data generator
.github/workflows/   CI: ruff + pytest + sample smoke test
```

## Limitations and next steps

- **Runs locally today.** The design is Databricks-ready (Delta Lake,
  partitioned tables, environment-driven config), and
  `docs/architecture.md` documents the Azure/Databricks migration path,
  but I have not yet run this on a cloud platform and do not claim
  production cloud experience.
- Silver updates currently overwrite partitions; the next step is Delta
  `MERGE` upserts on `(region, settlement_date)`.
- Aggregated regional data only; unit-level dispatch/SCADA data would
  enable generator-level analysis.
- CI runs the pure-Python tests and sample pipeline; adding a Spark job
  to CI (with a JDK) is a planned improvement.
- Power BI model is specified in `docs/powerbi.md`; publishing the
  dashboard against real gold data is next.

## Author

**Maryam Kardar** — petroleum reservoir engineer (19+ years) turned data
engineer, focused on pipelines for oil, gas and electricity market data.
Python, SQL, PySpark, Hadoop, Airflow, Docker, Power BI.
GitHub: [github.com/maryamkardar](https://github.com/maryamkardar)

## Licence

MIT — see [LICENSE](LICENSE). Source data © AEMO, used under AEMO's
copyright permissions; this repository does not redistribute AEMO data.

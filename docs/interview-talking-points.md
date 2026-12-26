# Interview talking points

Questions this project is designed to let Maryam answer with evidence.
Prepare a two-minute spoken answer for each, in your own words.

## Design decisions

1. **Why bronze/silver/gold?** What belongs in each layer, and what
   breaks if you skip silver?
2. **How is the pipeline idempotent?** What happens if the DAG runs
   twice, or a month is backfilled? (Re-download + dedup on
   `(region, settlement_date)`, latest revision wins.)
3. **Why re-download the whole month every day** instead of only new
   rows? (AEMO extends the file daily and revises provisional prices;
   prices are final on the second business day of the next month.)
4. **How do you handle late/revised data?** Where would a Delta
   `MERGE` replace the current partition overwrite?
5. **Why is NEM time a trap?** (Fixed UTC+10, no daylight saving;
   `Australia/Sydney` would shift summer data by an hour.)

## Data quality

6. **Which values look like errors but are not?** (Negative prices and
   spikes are real market outcomes — flag them, never drop them.)
7. **What does your quality gate fail on, and what does it only
   report?** (Duplicates and negative demand fail; spikes/negative
   prices are informational; completeness = 288 intervals/day.)
8. **How do dbt tests complement the Python checks?** (unique,
   not_null, accepted region values at the modelled layer.)

## SQL / analytics

9. **Why demand-weighted average price** instead of a simple average?
   Walk through `sql/01_daily_summary.sql`.
10. **Explain the rolling 7-day window** in
    `sql/02_rolling_7day_price.sql`: partitioning, frame, ROWS vs RANGE.
11. **How would you find each region's worst spike day?** (Window
    functions / RANK — see `sql/03_price_spikes.sql`.)

## Spark / scale

12. **Where does Spark actually help here**, given one month is small?
    (Backfilling years × 5 regions, joining dispatch/unit-level data,
    and the same code path as Databricks.)
13. **Why an explicit schema** instead of inference? (Schema drift
    fails loudly at ingestion.)
14. **Partitioning choice**: why `region` + `settlement_day`? What
    query pattern does it serve, and when would it hurt (small files)?

## Honest limits (say these before they ask)

15. This runs locally; the Databricks/Azure path is designed and
    documented but **not yet production experience**. The migration
    steps are in `docs/architecture.md`.
16. The bundled sample data is synthetic and labelled as such; real
    runs download AEMO's public files.
17. Next steps you would take with more time: Delta MERGE upserts,
    incremental month handling, unit-level dispatch data, CI running
    the Spark job, and a published Power BI dashboard.

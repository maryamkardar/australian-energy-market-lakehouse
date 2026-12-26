# Power BI layer

The gold layer is designed to be consumed directly by Power BI. No
dashboard file or screenshot is committed yet — this document specifies
the model so the dashboard can be built (and reviewed) against a stable
contract.

## Tables

### `daily_region_summary` (gold, one row per region-day)

| Column | Type | Notes |
| --- | --- | --- |
| `region` | text | NSW1, QLD1, SA1, TAS1, VIC1 |
| `settlement_day` | date | NEM time (UTC+10, no daylight saving) |
| `interval_count` | integer | 288 at 5-minute settlement |
| `avg_rrp` | decimal | Simple average price, $/MWh |
| `demand_weighted_rrp` | decimal | Headline price metric, $/MWh |
| `min_rrp` / `max_rrp` | decimal | Daily price range |
| `avg_demand_mw` / `peak_demand_mw` | decimal | Demand level and daily peak |
| `spike_intervals` | integer | Intervals at/above the spike threshold |
| `negative_price_intervals` | integer | Intervals below $0/MWh |

### `nem_intervals` (silver, one row per region-interval)

Use for drill-through: interval-level price/demand with
`is_price_spike` and `is_negative_price` flags.

Add a standard date dimension and a small region dimension
(region, state name) in Power BI; keep measures in a dedicated table.

## Measures (DAX examples)

```dax
Demand-Weighted Price =
DIVIDE (
    SUMX (
        daily_region_summary,
        daily_region_summary[demand_weighted_rrp]
            * daily_region_summary[avg_demand_mw]
    ),
    SUM ( daily_region_summary[avg_demand_mw] )
)

Spike Days =
CALCULATE (
    DISTINCTCOUNT ( daily_region_summary[settlement_day] ),
    daily_region_summary[spike_intervals] > 0
)

Negative Price Share % =
DIVIDE (
    SUM ( daily_region_summary[negative_price_intervals] ),
    SUM ( daily_region_summary[interval_count] )
)

Rolling 7D Price =
AVERAGEX (
    DATESINPERIOD (
        'Date'[Date],
        MAX ( 'Date'[Date] ),
        -7,
        DAY
    ),
    [Demand-Weighted Price]
)
```

## Dashboard pages

1. **Market overview** — demand-weighted price by region (line, 7-day
   rolling), peak demand, spike-day count, negative-price share.
2. **Regional comparison** — price spread versus the NEM average,
   small multiples per region.
3. **Price spikes** — spike intervals by region/month, worst days table
   with drill-through to silver interval detail.
4. **Data quality** — interval completeness per region-day, revision
   counts, last successful pipeline run.

## Connection notes

- Local: connect Power BI Desktop to the gold CSV/Parquet export or the
  DuckDB file produced by the dbt models.
- Production path: the same gold tables in Delta Lake, queried through
  Databricks SQL / Fabric with DirectQuery or scheduled import.

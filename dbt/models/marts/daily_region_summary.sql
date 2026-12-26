-- Mart: daily gold summary per region (Power BI source table).
-- Demand-weighted price is the headline metric; see sql/01_daily_summary.sql
-- for the same logic outside dbt.

select
    region,
    settlement_day,
    count(*)                                            as interval_count,
    avg(rrp_aud_per_mwh)                                as avg_rrp,
    sum(rrp_aud_per_mwh * total_demand_mw)
        / sum(total_demand_mw)                          as demand_weighted_rrp,
    min(rrp_aud_per_mwh)                                as min_rrp,
    max(rrp_aud_per_mwh)                                as max_rrp,
    avg(total_demand_mw)                                as avg_demand_mw,
    max(total_demand_mw)                                as peak_demand_mw,
    sum(case when is_price_spike then 1 else 0 end)     as spike_intervals,
    sum(case when is_negative_price then 1 else 0 end)  as negative_price_intervals
from {{ ref('stg_nem_intervals') }}
group by region, settlement_day

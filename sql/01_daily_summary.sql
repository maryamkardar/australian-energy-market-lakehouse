-- Gold: daily summary per region (DuckDB / standard SQL).
-- Input: silver table `nem_intervals` (see README for the schema).
-- The demand-weighted price is the economically meaningful average:
-- a simple AVG overweights low-demand overnight intervals.

SELECT
    region,
    settlement_day,
    COUNT(*)                                            AS interval_count,
    AVG(rrp_aud_per_mwh)                                AS avg_rrp,
    SUM(rrp_aud_per_mwh * total_demand_mw)
        / SUM(total_demand_mw)                          AS demand_weighted_rrp,
    MIN(rrp_aud_per_mwh)                                AS min_rrp,
    MAX(rrp_aud_per_mwh)                                AS max_rrp,
    AVG(total_demand_mw)                                AS avg_demand_mw,
    MAX(total_demand_mw)                                AS peak_demand_mw,
    SUM(CASE WHEN is_price_spike THEN 1 ELSE 0 END)     AS spike_intervals,
    SUM(CASE WHEN is_negative_price THEN 1 ELSE 0 END)  AS negative_price_intervals
FROM nem_intervals
GROUP BY region, settlement_day
ORDER BY region, settlement_day;

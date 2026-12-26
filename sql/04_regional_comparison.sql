-- Regional comparison: each region versus the NEM-wide daily average.
-- Interconnector constraints can decouple regional prices, so the spread
-- against the NEM average is a useful first diagnostic.

WITH nem_daily AS (
    SELECT
        settlement_day,
        SUM(demand_weighted_rrp * avg_demand_mw) / SUM(avg_demand_mw)
            AS nem_demand_weighted_rrp
    FROM daily_region_summary
    GROUP BY settlement_day
)
SELECT
    d.region,
    d.settlement_day,
    d.demand_weighted_rrp,
    n.nem_demand_weighted_rrp,
    d.demand_weighted_rrp - n.nem_demand_weighted_rrp AS spread_vs_nem,
    d.peak_demand_mw,
    d.negative_price_intervals,
    -- Share of the day spent at negative prices (renewables indicator).
    ROUND(100.0 * d.negative_price_intervals / d.interval_count, 1)
        AS pct_intervals_negative
FROM daily_region_summary d
JOIN nem_daily n USING (settlement_day)
ORDER BY d.settlement_day, d.region;

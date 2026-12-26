-- Rolling 7-day average price per region (window function).
-- Input: gold table `daily_region_summary`.
-- The frame is defined in ROWS because the gold grain is one row per
-- region-day; PARTITION BY keeps each region's window independent.

SELECT
    region,
    settlement_day,
    demand_weighted_rrp,
    AVG(demand_weighted_rrp) OVER (
        PARTITION BY region
        ORDER BY settlement_day
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS rolling_7d_demand_weighted_rrp,
    AVG(peak_demand_mw) OVER (
        PARTITION BY region
        ORDER BY settlement_day
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS rolling_7d_peak_demand_mw
FROM daily_region_summary
ORDER BY region, settlement_day;

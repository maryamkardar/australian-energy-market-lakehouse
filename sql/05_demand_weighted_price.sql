-- Monthly demand-weighted price by region, with month-on-month change
-- (LAG window function). This is the figure closest to what retailers
-- and large customers effectively pay for energy in each region.

WITH monthly AS (
    SELECT
        region,
        DATE_TRUNC('month', settlement_day)             AS settlement_month,
        SUM(rrp_aud_per_mwh * total_demand_mw)
            / SUM(total_demand_mw)                      AS demand_weighted_rrp,
        AVG(rrp_aud_per_mwh)                            AS simple_avg_rrp,
        MAX(total_demand_mw)                            AS peak_demand_mw
    FROM nem_intervals
    GROUP BY region, DATE_TRUNC('month', settlement_day)
)
SELECT
    region,
    settlement_month,
    demand_weighted_rrp,
    simple_avg_rrp,
    peak_demand_mw,
    demand_weighted_rrp
        - LAG(demand_weighted_rrp) OVER (
            PARTITION BY region ORDER BY settlement_month
          )                                             AS mom_change_aud_per_mwh
FROM monthly
ORDER BY region, settlement_month;

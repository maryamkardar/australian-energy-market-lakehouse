-- Price-spike analysis: how often, how high, and at what demand level.
-- Spikes are flagged in silver (is_price_spike) rather than filtered out,
-- because in the NEM they are real market events, not data errors.

WITH spikes AS (
    SELECT *
    FROM nem_intervals
    WHERE is_price_spike
)
SELECT
    region,
    COUNT(*)                                   AS spike_intervals,
    COUNT(DISTINCT settlement_day)             AS days_with_spikes,
    AVG(rrp_aud_per_mwh)                       AS avg_spike_rrp,
    MAX(rrp_aud_per_mwh)                       AS max_rrp,
    AVG(total_demand_mw)                       AS avg_demand_during_spikes_mw,
    -- Rank each region's worst spike day for follow-up investigation.
    RANK() OVER (ORDER BY COUNT(*) DESC)       AS spike_frequency_rank
FROM spikes
GROUP BY region
ORDER BY spike_intervals DESC;

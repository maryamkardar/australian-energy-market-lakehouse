-- Staging: typed, renamed silver intervals.
-- Source is the silver export produced by the Spark (or sample) pipeline.
-- In production this reads the silver Delta table instead of a CSV.

with source as (
    select * from read_csv_auto('../data/silver/sample_nem_intervals.csv')
),

renamed as (
    select
        cast(region as varchar)                as region,
        cast(settlement_date as timestamp)     as settlement_date,
        cast(settlement_day as date)           as settlement_day,
        cast(total_demand_mw as double)        as total_demand_mw,
        cast(rrp_aud_per_mwh as double)        as rrp_aud_per_mwh,
        cast(period_type as varchar)           as period_type,
        cast(is_price_spike as boolean)        as is_price_spike,
        cast(is_negative_price as boolean)     as is_negative_price,
        -- Surrogate key at the silver grain: one row per region-interval.
        region || '|' || cast(settlement_date as varchar) as interval_key
    from source
)

select * from renamed

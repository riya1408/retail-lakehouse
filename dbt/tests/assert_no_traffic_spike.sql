-- Anomaly ceiling: flag any day whose views are more than N times a normal day.
-- "Normal day" = the median of daily views (the median ignores a few extreme days,
-- unlike the average). N comes from the var max_spike_ratio (default 3).
-- Severity warn: a spike might be real (a sale) or a bug (duplicate load, bot traffic),
-- so a person should look, but it should not block the pipeline.
{{ config(severity='warn') }}

with daily as (
    select event_date, views
    from {{ ref('gold_daily_metrics') }}
),

normal as (
    select percentile_approx(views, 0.5) as median_views
    from daily
)

select
    daily.event_date,
    daily.views,
    normal.median_views,
    round(daily.views / normal.median_views, 2) as spike_ratio
from daily
cross join normal
where daily.views > {{ var('max_spike_ratio', 3) }} * normal.median_views

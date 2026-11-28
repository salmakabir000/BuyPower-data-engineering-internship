{{ config(materialized='table') }}
-- @description: Events per month, built from the daily counts rather than the raw events, so it is a third step after the raw data.
-- @column month_start: First day of the month
-- @column events: Total events in the month
-- @column active_days: Number of days in the month that had any events
-- @column avg_events_per_active_day: Average events on the days that had activity
SELECT
    date_trunc('month', event_date)::date AS month_start,
    sum(events) AS events,
    count(DISTINCT event_date) AS active_days,
    round(sum(events)::numeric / count(DISTINCT event_date), 1) AS avg_events_per_active_day
FROM {{ ref('daily_event_counts') }}
GROUP BY date_trunc('month', event_date)::date
ORDER BY month_start

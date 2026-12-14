-- @description: Events per day and event type, ready for charts. Events without an event type are counted as 'unknown'.
-- @column event_date: The calendar day
-- @column day_name: Monday, Tuesday, ...
-- @column is_weekend: True for Saturday and Sunday
-- @column event_type_name: Kind of event
-- @column events: How many happened that day
SELECT
    d.full_date AS event_date,
    d.day_name,
    d.is_weekend,
    COALESCE(t.event_type_name, 'unknown') AS event_type_name,
    count(*) AS events
FROM "dev_analytics_staging"."stg_events" AS e
JOIN "dev_analytics_staging"."stg_dates" AS d ON d.date_sk = e.date_sk
LEFT JOIN "dev_analytics_staging"."stg_event_types" AS t ON t.event_type_sk = e.event_type_sk
GROUP BY d.full_date, d.day_name, d.is_weekend, COALESCE(t.event_type_name, 'unknown')

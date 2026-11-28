{{ config(materialized='table') }}
-- @description: Events per day and event type, for charts. Joins the date dimension straight from the warehouse.
-- @column event_date: The calendar day
-- @column day_of_week: 1 = Monday ... 7 = Sunday
-- @column event_type: Kind of event
-- @column events: How many happened that day
SELECT
    d.full_date AS event_date,
    d.day_of_week,
    t.event_type,
    count(*) AS events
FROM {{ ref('stg_events') }} AS e
JOIN {{ source('demo_wh', 'dim_date') }} AS d ON d.date_sk = e.date_sk
JOIN {{ ref('stg_event_types') }} AS t ON t.event_type_sk = e.event_type_sk
GROUP BY d.full_date, d.day_of_week, t.event_type

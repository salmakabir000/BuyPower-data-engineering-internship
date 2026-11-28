{{ config(materialized='view') }}
-- @description: What share of all events each event type makes up. A view over the daily counts, so it is always current with them.
-- @column event_type_name: Kind of event
-- @column events: Total number of events of this kind
-- @column share_pct: Percentage of all events
SELECT
    event_type_name,
    sum(events) AS events,
    round(100.0 * sum(events) / sum(sum(events)) OVER (), 2) AS share_pct
FROM {{ ref('daily_event_counts') }}
GROUP BY event_type_name
ORDER BY events DESC

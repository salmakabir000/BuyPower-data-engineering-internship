{{ config(materialized='view') }}
-- @description: The ten most active actors. Reads from actor_event_summary, so it sits two steps after the raw data.
-- @column login: GitHub username
-- @column total_events: Number of events
-- @column repos_touched: Number of different repositories
SELECT login, total_events, repos_touched
FROM {{ ref('actor_event_summary') }}
ORDER BY total_events DESC, login
LIMIT 10

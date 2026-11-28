{{ config(materialized='view') }}
-- @description: The twenty most active actors, from actor_event_summary.
-- @column login: GitHub username
-- @column display_name: Name to show
-- @column total_events: Number of events
-- @column repos_touched: Number of different repositories
-- @column active_days: Number of different days active
SELECT login, display_name, total_events, repos_touched, active_days
FROM {{ ref('actor_event_summary') }}
ORDER BY total_events DESC, login
LIMIT 20

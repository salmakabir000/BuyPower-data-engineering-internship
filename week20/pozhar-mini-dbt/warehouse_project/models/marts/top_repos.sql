{{ config(materialized='view') }}
-- @description: The twenty busiest repositories, from repo_activity.
-- @column repo_name: Full repository name
-- @column owner: Owning organisation or user
-- @column total_events: Number of events
-- @column distinct_actors: Number of different people active in it
-- @column active_days: Number of different days with activity
SELECT repo_name, owner, total_events, distinct_actors, active_days
FROM {{ ref('repo_activity') }}
ORDER BY total_events DESC, repo_name
LIMIT 20

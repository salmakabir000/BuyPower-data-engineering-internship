{{ config(materialized='table') }}
-- @description: One row per actor: how active they are, how widely, and when. A table, because two other models read from it.
-- @column actor_sk: Warehouse key for the actor
-- @column login: GitHub username
-- @column display_name: Name to show
-- @column total_events: Number of events the actor produced
-- @column repos_touched: Number of different repositories they were active in
-- @column event_types_used: Number of different kinds of event they produced
-- @column active_days: Number of different days they were active
-- @column first_event_at: Their earliest event
-- @column last_event_at: Their most recent event
SELECT
    a.actor_sk,
    a.login,
    a.display_name,
    count(*) AS total_events,
    count(DISTINCT e.repo_sk) AS repos_touched,
    count(DISTINCT e.event_type_sk) AS event_types_used,
    count(DISTINCT e.date_sk) AS active_days,
    min(e.created_at) AS first_event_at,
    max(e.created_at) AS last_event_at
FROM {{ ref('stg_events') }} AS e
JOIN {{ ref('stg_actors') }} AS a ON a.actor_sk = e.actor_sk
GROUP BY a.actor_sk, a.login, a.display_name

{{ config(materialized='table') }}
-- @description: One row per actor: how active they are and when. Built as a table because other models read from it.
-- @column actor_sk: Warehouse key for the actor
-- @column login: GitHub username
-- @column total_events: Number of events the actor produced
-- @column repos_touched: Number of different repositories they were active in
-- @column first_event_at: Their earliest event
-- @column last_event_at: Their most recent event
SELECT
    a.actor_sk,
    a.login,
    count(*) AS total_events,
    count(DISTINCT e.repo_sk) AS repos_touched,
    min(e.created_at) AS first_event_at,
    max(e.created_at) AS last_event_at
FROM {{ ref('stg_events') }} AS e
JOIN {{ ref('stg_actors') }} AS a ON a.actor_sk = e.actor_sk
GROUP BY a.actor_sk, a.login

{{ config(materialized='table') }}
-- @description: One row per repository: how busy it is and how many different people work in it.
-- @column repo_sk: Warehouse key for the repository
-- @column repo_name: Full repository name
-- @column owner: Owning organisation or user
-- @column total_events: Number of events in the repository
-- @column distinct_actors: Number of different people active in it
-- @column active_days: Number of different days with activity
-- @column first_event_at: Earliest event
-- @column last_event_at: Most recent event
SELECT
    r.repo_sk,
    r.repo_name,
    r.owner,
    count(*) AS total_events,
    count(DISTINCT e.actor_sk) AS distinct_actors,
    count(DISTINCT e.date_sk) AS active_days,
    min(e.created_at) AS first_event_at,
    max(e.created_at) AS last_event_at
FROM {{ ref('stg_events') }} AS e
JOIN {{ ref('stg_repos') }} AS r ON r.repo_sk = e.repo_sk
GROUP BY r.repo_sk, r.repo_name, r.owner

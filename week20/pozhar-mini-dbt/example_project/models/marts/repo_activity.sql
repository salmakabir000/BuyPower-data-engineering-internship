{{ config(materialized='view') }}
-- @description: How busy each repository is. A view, so it is always current with the staging data.
-- @column repo_name: Full repository name
-- @column owner: Owning organisation
-- @column events: Number of events in the repository
-- @column distinct_actors: Number of different people active in it
-- @column last_event_at: Most recent event
SELECT
    r.repo_name,
    r.owner,
    count(*) AS events,
    count(DISTINCT e.actor_sk) AS distinct_actors,
    max(e.created_at) AS last_event_at
FROM {{ ref('stg_events') }} AS e
JOIN {{ ref('stg_repos') }} AS r ON r.repo_sk = e.repo_sk
GROUP BY r.repo_name, r.owner

{{ config(materialized='table') }}
SELECT a.login, r.repo_name, COUNT(e.event_id) AS event_count
FROM {{ ref('stg_actors') }} a
JOIN {{ ref('stg_events') }} e ON e.actor_id = a.actor_id
JOIN {{ ref('stg_repos') }} r ON r.repo_id = e.repo_id
GROUP BY a.login, r.repo_name;

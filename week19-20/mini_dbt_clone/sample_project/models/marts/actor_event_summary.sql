{{ config(materialized='table') }}
-- @column actor_id: Unique actor identifier
SELECT a.actor_id, a.login, COUNT(e.event_id) AS event_count
FROM {{ ref('stg_actors') }} a
LEFT JOIN {{ ref('stg_events') }} e ON e.actor_id = a.actor_id
GROUP BY a.actor_id, a.login;

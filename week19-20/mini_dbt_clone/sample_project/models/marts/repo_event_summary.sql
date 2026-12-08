{{ config(materialized='view') }} 
-- @column repo_name: Repository name
SELECT r.repo_name, COUNT(e.event_id) AS event_count
FROM {{ ref('stg_repos') }} r
LEFT JOIN {{ ref('stg_events') }} e ON e.repo_id = r.repo_id
GROUP BY r.repo_name;

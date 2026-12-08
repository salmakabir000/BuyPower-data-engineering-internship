{{ config(materialized='view') }}
-- Assumed source columns: event_id, actor_id, repo_id, event_type, created_at
SELECT event_id, actor_id, repo_id, event_type, created_at
FROM {{ source('warehouse', 'fact_events') }};

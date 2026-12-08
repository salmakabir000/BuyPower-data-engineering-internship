{{ config(materialized='view') }}
-- Assumed source columns: repo_id, name
SELECT repo_id, name AS repo_name
FROM {{ source('warehouse', 'dim_repo') }};

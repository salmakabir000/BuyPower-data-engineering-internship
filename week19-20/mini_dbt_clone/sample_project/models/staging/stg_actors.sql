{{ config(materialized='view') }}
-- Assumed source columns: actor_id, login
SELECT actor_id, login
FROM {{ source('warehouse', 'dim_actor') }};

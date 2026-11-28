{{ config(materialized='view') }}
-- @description: The events fact table as it is, one row per GitHub event. Every other model starts from here.
-- @column event_sk: Warehouse key of the event (grows with every event loaded)
-- @column event_id: GitHub's own id for the event
-- @column event_type_sk: What kind of event it was (key into the event types dimension; can be empty)
-- @column actor_sk: Who did it (key into the actors dimension; can be empty)
-- @column repo_sk: Which repository it happened in (key into the repos dimension; can be empty)
-- @column date_sk: The day it happened, as a yyyymmdd number (key into the date dimension)
-- @column created_at: Exact time of the event
SELECT
    event_sk,
    event_id,
    event_type_sk,
    actor_sk,
    repo_sk,
    date_sk,
    created_at
FROM {{ source('public', 'fact_events') }}

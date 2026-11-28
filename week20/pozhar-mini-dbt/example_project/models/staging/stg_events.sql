{{ config(materialized='view') }}
-- @description: The raw events fact table with only the columns we use, one row per GitHub event.
-- @column event_id: Unique id of the event
-- @column actor_sk: Who did it (key into the actors dimension)
-- @column repo_sk: Which repository it happened in (key into the repos dimension)
-- @column event_type_sk: What kind of event it was (key into the event types dimension)
-- @column date_sk: The day it happened, as a yyyymmdd number (key into the date dimension)
-- @column created_at: Exact time of the event
SELECT
    event_id,
    actor_sk,
    repo_sk,
    event_type_sk,
    date_sk,
    created_at
FROM {{ source('demo_wh', 'fact_events') }}

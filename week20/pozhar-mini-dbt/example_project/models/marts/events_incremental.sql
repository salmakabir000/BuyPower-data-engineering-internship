{{ config(materialized='incremental', unique_key='event_id') }}
-- @description: A growing copy of the events. Each run adds only events newer than the latest one already stored.
-- @column event_id: Unique id of the event (rows with an id already stored are replaced, not duplicated)
-- @column actor_sk: Who did it
-- @column event_type_sk: What kind of event it was
-- @column created_at: Exact time of the event
SELECT
    event_id,
    actor_sk,
    event_type_sk,
    created_at
FROM {{ ref('stg_events') }}
{% if is_incremental() %}
WHERE created_at > (SELECT max(created_at) FROM {{ this }})
{% endif %}

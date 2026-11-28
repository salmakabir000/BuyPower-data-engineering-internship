-- @description: The kinds of GitHub event (push, pull request, ...).
-- @column event_type_sk: Warehouse key for the event type
-- @column event_type: Name of the event type
SELECT event_type_sk, event_type
FROM {{ source('demo_wh', 'dim_event_type') }}

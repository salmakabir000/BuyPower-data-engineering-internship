-- @description: The kinds of GitHub event (push, pull request, issue, ...).
-- @column event_type_sk: Warehouse key for the event type
-- @column event_type_name: Name of the event type
SELECT
    event_type_sk,
    event_type_name
FROM {{ source('public', 'dim_event_type') }}

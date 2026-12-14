-- @description: A growing copy of the events. Each run adds only events newer than the ones already stored. It compares event_sk, which only ever increases, because many events share the same timestamp and would be missed by a time comparison.
-- @column event_id: GitHub's own id (a row with an id already stored is replaced, never duplicated)
-- @column event_sk: Warehouse key of the event
-- @column actor_sk: Who did it
-- @column repo_sk: Which repository
-- @column event_type_sk: What kind of event
-- @column created_at: Exact time of the event
SELECT
    event_id,
    event_sk,
    actor_sk,
    repo_sk,
    event_type_sk,
    created_at
FROM "dev_analytics_staging"."stg_events"

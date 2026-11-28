-- @description: Actors (GitHub users), without the placeholder 'unknown' row.
-- @column actor_sk: Warehouse key for the actor
-- @column actor_id: GitHub's own id for the user
-- @column login: GitHub username
SELECT actor_sk, actor_id, login
FROM {{ source('demo_wh', 'dim_actor') }}
WHERE actor_sk <> -1

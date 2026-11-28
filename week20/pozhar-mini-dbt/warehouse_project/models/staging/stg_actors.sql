-- @description: Actors (GitHub users). The display name falls back to the login when GitHub has none.
-- @column actor_sk: Warehouse key for the actor
-- @column actor_id: GitHub's own id for the user
-- @column login: GitHub username
-- @column display_name: The name to show: their real name if known, otherwise their login
-- @column profile_url: Link to their GitHub profile
SELECT
    actor_sk,
    actor_id,
    login,
    COALESCE(display_name, login) AS display_name,
    url AS profile_url
FROM {{ source('public', 'dim_actor') }}

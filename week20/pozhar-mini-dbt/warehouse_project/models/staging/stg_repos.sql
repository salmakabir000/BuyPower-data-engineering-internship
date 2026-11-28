-- @description: Repositories, with the owner and the short name split out of the full name.
-- @column repo_sk: Warehouse key for the repository
-- @column repo_id: GitHub's own id for the repository
-- @column repo_name: Full name, like owner/project
-- @column owner: The organisation or user part of the name
-- @column short_name: The project part of the name
-- @column repo_url: Link to the repository
SELECT
    repo_sk,
    repo_id,
    repo_name,
    split_part(repo_name, '/', 1) AS owner,
    split_part(repo_name, '/', 2) AS short_name,
    repo_url
FROM {{ source('public', 'dim_repo') }}

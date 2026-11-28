-- @description: Repositories, with the owning organisation split out of the name.
-- @column repo_sk: Warehouse key for the repository
-- @column repo_name: Full name, like org_1/repo_8
-- @column owner: The organisation or user part of the name
SELECT
    repo_sk,
    repo_id,
    repo_name,
    split_part(repo_name, '/', 1) AS owner
FROM {{ source('demo_wh', 'dim_repo') }}
WHERE repo_sk <> -1

# mini_dbt - a small dbt clone for Postgres

You write SQL files. Each file is a **model**: one `SELECT` that becomes a table or a view. Models
read from each other with `{{ ref('other_model') }}`, and mini_dbt works out the build order from
those references, builds everything in that order, and writes a documentation page for the project.

    -- models/marts/top_actors.sql
    {{ config(materialized='view') }}
    SELECT login, total_events
    FROM {{ ref('actor_event_summary') }}      -- "build actor_event_summary first"
    ORDER BY total_events DESC
    LIMIT 10

## Quick start

    pip install -r requirements.txt

### On the Week 6-7 warehouse (`warehouse_project`)

    unset MINI_DBT_DATABASE            # the profile uses the 'postgres' database unless told otherwise
    python3 -m mini_dbt debug   --project-dir warehouse_project     # checks the project and the connection
    python3 -m mini_dbt compile --project-dir warehouse_project     # writes the compiled SQL
    python3 -m mini_dbt run     --project-dir warehouse_project     # builds all 13 models
    python3 -m mini_dbt run     --project-dir warehouse_project --select actor_event_summary+
    python3 -m mini_dbt docs generate --project-dir warehouse_project

Everything is built into two NEW schemas, `dev_analytics_staging` and `dev_analytics_marts`. The warehouse
tables in `public` (`fact_events`, `dim_actor`, `dim_repo`, `dim_event_type`, `dim_date`) are only ever read.

| layer | model | built as | what it is |
|---|---|---|---|
| staging | `stg_events`, `stg_actors`, `stg_repos`, `stg_event_types`, `stg_dates` | view | cleaned copies of the five warehouse tables |
| marts | `actor_event_summary` | table | one row per actor: events, repos touched, active days, first/last event |
| marts | `repo_activity` | table | one row per repository: events, distinct actors, active days |
| marts | `daily_event_counts` | table | events per day and event type |
| marts | `monthly_activity` | table | events per month, built from `daily_event_counts` |
| marts | `event_type_mix` | view | each event type's share of all events |
| marts | `top_actors`, `top_repos` | view | the 20 most active actors / busiest repositories |
| marts | `events_incremental` | incremental | a growing copy of the events; each run adds only new ones |

On a copy of the warehouse at full size (836,573 events, 154,398 actors, 212,778 repositories) all 13
models build in about 5 seconds. Every model's totals reconcile with the raw events (see the tests).

### A self-contained demo (`example_project`)

A small demo star schema that runs on any database, for trying the tool without your warehouse:

    sudo docker exec -it pg-cdc psql -U postgres -c "CREATE DATABASE mini_dbt_demo;"
    sudo docker exec -i pg-cdc psql -U postgres -d mini_dbt_demo < demo_warehouse.sql
    export MINI_DBT_DATABASE=mini_dbt_demo
    python3 -m mini_dbt run --project-dir example_project

## Commands

| command | what it does |
|---|---|
| `compile` | parses every model, builds and checks the DAG, writes compiled SQL and `manifest.json` to `target/` (no database needed) |
| `run` | compiles, then builds the selected models in dependency order |
| `run --select dim_customer+` | builds `dim_customer` and everything downstream of it |
| `run --full-refresh` | rebuilds incremental models from scratch |
| `list` | shows which models a selection picks, in build order |
| `docs generate` | writes one self-contained HTML page to `target/index.html` |
| `debug` | checks `project.yml`, `profiles.yml` and the database connection |

`--select` and `--exclude` take selectors: `model`, `model+` (and everything downstream),
`+model` (and everything upstream), `+model+`, `model+1` / `2+model` (a number limits how many
steps), `stg_*` (wildcards), and several separated by spaces. Exit codes: 0 success, 1 a model
failed or the project is invalid, 2 a setup problem.

## Architecture

    project.yml ─┐
    profiles.yml ┴─► config.py ──────────────┐
                                             ▼
    models/**/*.sql ─► parser.py ─► dag.py ─► runner.py ─► Postgres (tables and views)
                                         │         └──► target/compiled/*.sql, target/manifest.json
                                         └────────────► docs.py ──► target/index.html

| file | job |
|---|---|
| `config.py` | Reads `project.yml` (what to build) and `profiles.yml` (where). Resolves each model's settings: built-in defaults, then the project root, then each folder, then the model's own `config()`. The most specific wins. |
| `parser.py` | Reads one model file. Extracts its `ref()` and `source()` calls with regular expressions, its `config()` (parsed safely, never executed), and its `-- @column` / `-- @description` annotations. Also renders the final SQL, replacing each marker. Anything else in `{{ }}` is rejected with the file and line, rather than sent to Postgres as broken SQL. |
| `dag.py` | Turns every model's `ref()`s into a graph. Rejects missing models and **circular dependencies** (with the circle and the files involved), orders the models so every model comes after the ones it reads (Kahn's algorithm, ties broken alphabetically so runs are repeatable), and resolves `--select`. |
| `runner.py` | Compiles selected models and builds them in order. Each model is built in **one transaction**. Table: drop and recreate. View: drop and recreate. Incremental: add only new rows. |
| `docs.py` | Writes the documentation page, including an SVG lineage graph. |
| `cli.py` | The command line. |

### How a run works

1. **Load.** Read both YAML files and every model file. Any syntax problem stops here.
2. **Build the DAG.** Missing models and circular dependencies stop here, before anything touches the database.
3. **Select.** `--select` / `--exclude` pick a set of models.
4. **Compile.** Every selected model is rendered to plain SQL. `{{ ref('a') }}` becomes `"dev_analytics_staging"."a"`.
5. **Execute** in dependency order. A model that fails is rolled back and everything downstream is skipped; models that don't depend on it carry on.
6. **Summarize**: `PASS=7 ERROR=1 SKIP=1`, and a non-zero exit code if anything failed.

### Where models are built

Following dbt, a model's `schema` setting is **appended** to the profile's schema, so every person or
environment gets its own copy: profile schema `dev_analytics` plus `+schema: marts` builds
`dev_analytics_marts`. Change the profile (not the models) to build into production.

## Materializations

* **view**: `CREATE VIEW schema.model AS <sql>`. Always current, nothing stored.
* **table**: `CREATE TABLE schema.model AS <sql>`. Dropped and recreated on every run.
* **incremental** (stretch goal): built as a table the first time, then each run adds only the new rows.

```
{{ config(materialized='incremental', unique_key='event_id') }}
SELECT event_id, actor_sk, created_at FROM {{ ref('stg_events') }}
{% if is_incremental() %}
WHERE created_at > (SELECT max(created_at) FROM {{ this }})
{% endif %}
```

`is_incremental()` is true when the table already exists and `--full-refresh` wasn't given.
`{{ this }}` is the model's own table. With a `unique_key`, rows that already exist are replaced
instead of duplicated. If you change an incremental model's columns, rebuild it with `--full-refresh`
(mini_dbt tells you so).

## Safety behaviour

* **A failed model changes nothing.** Postgres can roll back DDL, so if a rebuild fails the old table is still there.
* **Failures don't spread.** Models downstream of a failed model are skipped; the rest carry on.
* **Dropping can't silently destroy things.** Dropping a table or view also drops every view built on it.
  Before dropping, mini_dbt checks that all of those are models in the same run (they are rebuilt straight
  after). If not, it refuses and tells you what to run, for example `--select actor_event_summary+`.
  This also protects views you made by hand.
* **Mistakes are caught early.** Cycles, missing models, bad selectors and unsupported template syntax
  are all reported before any model is built.

## The docs page

`docs generate` writes one HTML file with no external dependencies. It has a lineage graph (click a box
to jump to that model; arrows that skip a column are routed around the boxes in it), and for every model:
what it is built as and where, its description, documented columns, what it depends on, what uses it, and
its SQL both as written and as compiled. Document a model with comments:

    -- @description: One row per actor, with how active they are.
    -- @column login: GitHub username

## Using it on your own warehouse

Point `profiles.yml` at the database, and read existing tables with `{{ source('schema', 'table') }}`.
`${VAR}` and `${VAR:-default}` in `profiles.yml` read environment variables, so passwords can stay out of
the file.

## Tests

    sudo docker exec -it pg-cdc psql -U postgres -c "CREATE DATABASE dbt_test;"
    export PG_CONN=postgresql://postgres:password@localhost:5432/dbt_test
    python3 -m unittest test_mini_dbt test_warehouse_project -v

56 tests against a real Postgres: 46 for the engine (parsing, configuration, the DAG, cycles, selectors, both
materializations, incremental models, failures, the docs page) and 10 for `warehouse_project`. Those load a small
replica of the star schema (`warehouse_replica.sql`: same tables and constraints, with some empty keys and many
events sharing a timestamp, like real data) and check that every model reconciles with the raw events, that
new events with an already-seen timestamp aren't missed, and that every column the docs describe really exists.
They create and drop schemas with random names, and they refuse to run unless the database name contains "test".

## Known limitations

* Only Postgres, and only `view`, `table` and `incremental`.
* The template language is deliberately small: `ref`, `source`, `config`, `this` and
  `{% if is_incremental() %}...{% else %}...{% endif %}` (not nested). Everything else is rejected.
* References are found anywhere in the file, including inside SQL comments, as in dbt.
* If a view is dropped because its parent was rebuilt, and then the view's own rebuild fails, the
  view stays missing until the next successful run.
* No tests, snapshots, seeds, macros or packages. Incremental models don't detect deleted rows.

# Metadata catalog

As a warehouse grows, nobody knows what is in it. This catalog answers three questions:

* **What tables exist?** It scans the warehouse and records every table and view, its columns and types, and its row count.
* **What does this column mean?** It attaches the descriptions written in the mini_dbt models, and shows how each column is computed.
* **If I change this table, what breaks?** It reads the SQL of the models, works out which tables read from which, and shows the lineage.

It is a small version of what DataHub, OpenMetadata and Amundsen do: a scanner, a lineage parser, a searchable API and a web page.

## Quick start

    pip install -r requirements.txt
    export PG_CONN=postgresql://postgres:password@localhost:5432/postgres

    # 1. give the catalog your model SQL: mini_dbt writes it with `compile` (run this in the mini_dbt project)
    #    python3 -m mini_dbt compile --project-dir warehouse_project      (a snapshot is included: sample_dbt_target/)
    # 2. scan the warehouse and read the lineage
    python3 catalog.py refresh --dbt-target sample_dbt_target
    # 3. open it
    python3 catalog.py serve                      # http://127.0.0.1:8000   (API docs at /docs)

Commands: `scan` (tables and columns only), `lineage` (lineage only), `refresh` (both), `status`, `serve`.
Use `--sql-dir <folder>` instead of `--dbt-target` for any folder of plain `.sql` files (`customers.sql` defines the
table `customers`), and `--schema` to say which schema they build into. The `sql_examples/` folder has three examples.
Add `--estimate-counts` to scan big warehouses faster.

## How it works

    Postgres information_schema ──► scanner.py ──► catalog.tables, catalog.columns ─┐
                                                                                    ├──► catalog.py ──► JSON API  (/tables, /search, /lineage/...)
    model SQL (mini_dbt target or .sql folder) ──► lineage.py (sqlglot) ──►         │                └──► web pages (/, /ui/tables/..., /ui/search)
                                         catalog.lineage, catalog.column_lineage ──┘

| file | job |
|---|---|
| `scanner.py` | Reads tables, views, columns (type, nullable, default) from `information_schema`, plus comments and row counts. |
| `lineage.py` | Parses SQL with **sqlglot** (no hand-written parser) to find which tables, and which columns, each model reads. Also walks the graph. |
| `store.py` | The `catalog` schema (four tables) and the queries that read it. |
| `search.py` | Fuzzy search: partial names, words in any order, small typos. |
| `graph.py` | Draws the lineage picture as SVG. |
| `catalog.py` | The command line, the FastAPI service and the web pages (`templates/`). |

The four tables live in a schema called `catalog`, away from your data: `catalog.tables`, `catalog.columns`,
`catalog.lineage` (upstream table, downstream table) and `catalog.column_lineage`.

### The scanner
For every table and view outside the system schemas and `catalog` itself, it records the schema, name, type, row count, any
`COMMENT ON`, and every column. Row counts are exact (a count that takes more than 15 seconds falls back to Postgres's estimate,
or is left empty for a view). Each scan replaces what the catalog knew about the scanned schemas: new tables appear, dropped ones
disappear, and descriptions that came from mini_dbt are kept. Materialized views are not in `information_schema`, so they are not scanned.

### Table-level lineage
The SQL is parsed and every real table in every `FROM` and `JOIN` is found, including inside CTEs, subqueries and `UNION`s. sqlglot's
"scopes" make this correct: a name defined by a `WITH` clause is a CTE, not a table, even if a real table has the same name. A model
that reads itself (an incremental model) is not counted as its own upstream. The result matches mini_dbt's own `ref()`-based
dependency graph for all 13 models, which the tests check.

### Column-level lineage (the stretch goal)
**Table-level lineage says "`daily_event_counts` reads from `stg_events`, `stg_dates` and `stg_event_types`." Column-level
lineage says which columns:** `daily_event_counts.event_date` comes from `stg_dates.full_date`, and `events` comes from no column at
all. Each column is classed as

* **direct**: copied unchanged, at every step (`stg_actors.login` is `dim_actor.login`);
* **derived**: calculated from one or more columns (`display_name` is `COALESCE(display_name, login)`, so it comes from *two*);
* **computed**: built from no column, like `COUNT(*)` or a constant.

**Why it is harder than table-level lineage.** For table-level you only need to spot table names after `FROM` and `JOIN`. For
columns you must understand the whole query:

1. *Every column reference has to be resolved to a table.* In `SELECT id FROM a JOIN b ...`, which table's `id`? Only the tables'
   column lists can say, so the scanner has to run first, and an ambiguous or unknown column can't be traced. This tool reports those
   as problems instead of guessing.
2. *`SELECT *` has to be expanded* into the real columns of the table, again using the scanned column lists.
3. *Expressions mix columns.* One output column can depend on several inputs (`avg_events_per_active_day` comes from `events` and
   `event_date`), and some depend on none.
4. *Queries have layers.* A column may pass through a CTE, a subquery or a `UNION`, and you must follow it back through every layer.
   `direct` only counts if it is copied at *every* layer: a column that is summed inside a CTE and then selected plainly is `derived`.
5. *Renames hide the trail.* `c.id AS customer_id` changes the name, so you follow the expression, not the name.
6. *Some dependencies are not in the output at all.* A `WHERE` or `JOIN ... ON` condition changes which rows a column holds without being
   part of any column's expression. This tool records the columns that feed each output column, not those that only filter or join.
7. *Some SQL can't be traced:* dynamic SQL, functions with hidden dependencies.

This uses sqlglot's `lineage()` function. It traced all 75 output columns of the 13 warehouse models.

### Search
`/search?q=...` scores every table and column name from 0 to 100: exact (100), starts with the query (90), contains it (about 78),
every query word starts a word of the name (72, so `event type` finds `event_type_name`), or similar enough to be a typo (up to 70, so `custmer`
finds `customer`). Anything below 50 is dropped. It runs in Python over the catalog, so it needs no database extension.

## The API
Interactive docs at `/docs`.

| endpoint | returns |
|---|---|
| `GET /tables` | every table and view with row counts (`?schema=` filters) |
| `GET /tables/{schema}/{name}` | one table: columns, comments, descriptions, how each column is computed, where it comes from, direct lineage |
| `GET /search?q=customer` | fuzzy matches (`kind=table\|column`, `limit`, `in_descriptions=true`) |
| `GET /lineage/{schema}/{name}` | direct upstream and downstream tables |
| `GET /lineage/{schema}/{name}/full` | the full tree, transitively (`direction=upstream\|downstream\|both`, `max_depth`) |
| `GET /lineage/{schema}/{name}/columns` | column-level lineage of the table |

A table that is mentioned in lineage but is not in the catalog (not scanned, or not built yet) is flagged `"in_catalog": false`.

## The web pages
`/` lists every table grouped by schema, with its description. `/ui/tables/{schema}/{name}` shows the table's facts, its **lineage**
("This table depends on: X, Y. These tables depend on this: A, B."), a clickable lineage graph, and its columns with what each means,
how it is computed, where it comes from and what uses it. `/ui/search?q=...` searches. Text from the database is escaped, so a table
comment containing HTML can't inject anything.

## Tests
    sudo docker exec -it pg-cdc psql -U postgres -c "CREATE DATABASE catalog_test;"
    export PG_CONN=postgresql://postgres:password@localhost:5432/catalog_test
    python3 -m unittest test_catalog -v

80 tests against a real Postgres. They rebuild a small warehouse (the star schema in `warehouse_replica.sql` plus the 13 mini_dbt models,
built from the compiled SQL in `sample_dbt_target/`) and check that the scanner matches what Postgres itself reports for every table and
column, that the lineage matches mini_dbt's own dependency graph, every endpoint and page, and the real server over HTTP. They drop the
`public` schema of the database they use, so they refuse to run unless its name contains "test".

## Known limitations
* The catalog is a snapshot: run `refresh` again after the warehouse or the models change.
* Lineage comes from the model SQL, not from Postgres's own dependency tracking, so it only knows about SQL you give it.
* Column lineage follows the columns that feed an output column, not filter or join conditions (see item 6 above).
* The API has no authentication, and it opens a new database connection per request: fine for a small team, not for a busy service.
* Materialized views and foreign tables are not scanned.

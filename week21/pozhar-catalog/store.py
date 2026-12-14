"""
store.py - the catalog's own tables, and the queries the API and the web pages use to read them.

Everything lives in a schema called "catalog", away from your warehouse tables:

    catalog.tables          one row per table or view: type, row count, comments, description
    catalog.columns         one row per column: type, nullable, comments, how it is computed
    catalog.lineage         table-level edges:  upstream table -> downstream table
    catalog.column_lineage  column-level edges: upstream column -> downstream column
"""

import psycopg2
from psycopg2.extras import RealDictCursor

DDL = """
CREATE SCHEMA IF NOT EXISTS catalog;

CREATE TABLE IF NOT EXISTS catalog.tables (
    schema_name       TEXT NOT NULL,
    table_name        TEXT NOT NULL,
    table_type        TEXT NOT NULL,            -- 'table' or 'view'
    row_count         BIGINT,                   -- NULL when it could not be counted
    row_count_method  TEXT,                     -- 'exact' or 'estimate'
    comment           TEXT,                     -- COMMENT ON from Postgres, if any
    description       TEXT,                     -- from the model's @description, if known
    scanned_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (schema_name, table_name)
);

CREATE TABLE IF NOT EXISTS catalog.columns (
    schema_name       TEXT NOT NULL,
    table_name        TEXT NOT NULL,
    column_name       TEXT NOT NULL,
    ordinal_position  INTEGER NOT NULL,
    data_type         TEXT NOT NULL,
    is_nullable       BOOLEAN NOT NULL,
    column_default    TEXT,
    comment           TEXT,                     -- COMMENT ON from Postgres, if any
    description       TEXT,                     -- from the model's @column annotation, if known
    definition        TEXT,                     -- the SQL expression that computes it, if known
    transformation    TEXT,                     -- 'direct', 'derived' or 'computed', if known
    PRIMARY KEY (schema_name, table_name, column_name),
    FOREIGN KEY (schema_name, table_name) REFERENCES catalog.tables ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS catalog.lineage (
    upstream_schema    TEXT NOT NULL,
    upstream_table     TEXT NOT NULL,
    downstream_schema  TEXT NOT NULL,
    downstream_table   TEXT NOT NULL,
    source             TEXT NOT NULL,           -- where the edge was found
    PRIMARY KEY (upstream_schema, upstream_table, downstream_schema, downstream_table)
);

CREATE TABLE IF NOT EXISTS catalog.column_lineage (
    upstream_schema    TEXT NOT NULL,
    upstream_table     TEXT NOT NULL,
    upstream_column    TEXT NOT NULL,
    downstream_schema  TEXT NOT NULL,
    downstream_table   TEXT NOT NULL,
    downstream_column  TEXT NOT NULL,
    source             TEXT NOT NULL,
    PRIMARY KEY (upstream_schema, upstream_table, upstream_column,
                 downstream_schema, downstream_table, downstream_column)
);
"""


def connect(dsn):
    return psycopg2.connect(dsn, connect_timeout=10)


def ensure_schema(conn):
    with conn.cursor() as cur:
        cur.execute(DDL)
    conn.commit()


def rows(conn, sql, args=None):
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql, args)
        result = [dict(r) for r in cur.fetchall()]
    conn.commit()
    return result


# ---------------------------------------------------------------- reading

def list_tables(conn, schema=None):
    return rows(conn, """
        SELECT t.schema_name AS schema, t.table_name AS name, t.table_type AS type, t.row_count, t.row_count_method,
               t.comment, t.description, t.scanned_at,
               (SELECT count(*) FROM catalog.columns c
                 WHERE c.schema_name = t.schema_name AND c.table_name = t.table_name) AS column_count
        FROM catalog.tables t
        WHERE %(schema)s::text IS NULL OR t.schema_name = %(schema)s
        ORDER BY t.schema_name, t.table_name""", {"schema": schema})


def get_table(conn, schema, name):
    found = rows(conn, """
        SELECT schema_name AS schema, table_name AS name, table_type AS type, row_count, row_count_method,
               comment, description, scanned_at
        FROM catalog.tables WHERE schema_name = %s AND table_name = %s""", (schema, name))
    if not found:
        return None
    table = found[0]
    table["columns"] = rows(conn, """
        SELECT column_name AS name, ordinal_position AS position, data_type AS type, is_nullable AS nullable,
               column_default AS "default", comment, description, definition, transformation
        FROM catalog.columns WHERE schema_name = %s AND table_name = %s ORDER BY ordinal_position""", (schema, name))
    return table


def all_columns(conn):
    """Every column in the catalog, for searching."""
    return rows(conn, """
        SELECT schema_name AS schema, table_name AS table, column_name AS name, data_type AS type,
               comment, description
        FROM catalog.columns ORDER BY schema_name, table_name, ordinal_position""")


def table_edges(conn):
    """All table-level edges as ((schema, table), (schema, table)) pairs: upstream first."""
    return [((r["us"], r["ut"]), (r["ds"], r["dt"])) for r in rows(conn, """
        SELECT upstream_schema AS us, upstream_table AS ut, downstream_schema AS ds, downstream_table AS dt
        FROM catalog.lineage ORDER BY 1, 2, 3, 4""")]


def table_facts(conn):
    """{(schema, table): {type, row_count}} for drawing graphs and marking tables the catalog hasn't scanned."""
    return {(r["schema"], r["name"]): r for r in list_tables(conn)}


def column_edges(conn, schema, name):
    """Column-level edges touching this table: what each of its columns comes from, and what uses them."""
    upstream = rows(conn, """
        SELECT downstream_column AS column, upstream_schema AS schema, upstream_table AS "table", upstream_column AS source_column
        FROM catalog.column_lineage WHERE downstream_schema = %s AND downstream_table = %s
        ORDER BY downstream_column, upstream_schema, upstream_table, upstream_column""", (schema, name))
    downstream = rows(conn, """
        SELECT upstream_column AS column, downstream_schema AS schema, downstream_table AS "table", downstream_column AS used_by_column
        FROM catalog.column_lineage WHERE upstream_schema = %s AND upstream_table = %s
        ORDER BY upstream_column, downstream_schema, downstream_table, downstream_column""", (schema, name))
    return {"upstream": upstream, "downstream": downstream}


def counts(conn):
    return rows(conn, """
        SELECT (SELECT count(*) FROM catalog.tables) AS tables, (SELECT count(*) FROM catalog.columns) AS columns,
               (SELECT count(*) FROM catalog.lineage) AS table_edges,
               (SELECT count(*) FROM catalog.column_lineage) AS column_edges""")[0]

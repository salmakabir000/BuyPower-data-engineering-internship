"""
scanner.py - reads what is in the warehouse from information_schema and stores it in the catalog.

For every table and view (outside the system schemas and the catalog itself) it records the schema and
name, the type, every column with its type, nullability and default, the row count, and any comments
(COMMENT ON TABLE / COLUMN), which information_schema doesn't expose, so those come from pg_description.

Each scan REPLACES what the catalog knew about the scanned schemas: new tables appear, dropped ones
disappear. Descriptions that came from mini_dbt are kept, because they are not in Postgres.
"""

from dataclasses import dataclass, field

import psycopg2

SYSTEM_SCHEMAS = ("pg_catalog", "information_schema", "pg_toast", "catalog")
TYPE_LABELS = {"BASE TABLE": "table", "VIEW": "view"}

TABLES_SQL = """
SELECT t.table_schema, t.table_name, t.table_type,
       obj_description(to_regclass(format('%%I.%%I', t.table_schema, t.table_name)), 'pg_class') AS comment
FROM information_schema.tables t
WHERE t.table_type IN ('BASE TABLE', 'VIEW')
  AND t.table_schema <> ALL (%(excluded)s)
  AND t.table_schema NOT LIKE 'pg\\_%%'
  AND (%(only)s::text[] IS NULL OR t.table_schema = ANY (%(only)s))
ORDER BY t.table_schema, t.table_name
"""

COLUMNS_SQL = """
SELECT c.table_schema, c.table_name, c.column_name, c.ordinal_position, c.data_type, c.udt_name,
       c.character_maximum_length, c.numeric_precision, c.numeric_scale, c.is_nullable, c.column_default,
       col_description(to_regclass(format('%%I.%%I', c.table_schema, c.table_name)), c.ordinal_position::int) AS comment
FROM information_schema.columns c
JOIN information_schema.tables t ON t.table_schema = c.table_schema AND t.table_name = c.table_name
WHERE t.table_type IN ('BASE TABLE', 'VIEW')
  AND c.table_schema <> ALL (%(excluded)s)
  AND c.table_schema NOT LIKE 'pg\\_%%'
  AND (%(only)s::text[] IS NULL OR c.table_schema = ANY (%(only)s))
ORDER BY c.table_schema, c.table_name, c.ordinal_position
"""


@dataclass
class ScanResult:
    tables: list = field(default_factory=list)
    columns: list = field(default_factory=list)
    removed: list = field(default_factory=list)
    estimated: list = field(default_factory=list)
    uncounted: list = field(default_factory=list)


def format_type(data_type, udt_name, char_length, precision, scale):
    """The column type as a person would write it: character varying(30), numeric(12,2), integer..."""
    if data_type == "ARRAY":
        return udt_name.lstrip("_") + "[]"
    if data_type == "USER-DEFINED":
        return udt_name
    if data_type in ("character varying", "character") and char_length:
        return f"{data_type}({char_length})"
    if data_type == "numeric" and precision is not None:
        return f"numeric({precision},{scale or 0})"
    return data_type


def count_rows(conn, schema, name, table_type, exact=True, timeout_ms=15000):
    """(row count, 'exact' | 'estimate' | None). A count that takes too long falls back to Postgres's own
    estimate for tables; a view has no estimate, so it is left empty."""
    relation = f'"{schema}"."{name}"'
    if exact:
        try:
            with conn.cursor() as cur:
                cur.execute(f"SET LOCAL statement_timeout = {int(timeout_ms)}")
                cur.execute(f"SELECT count(*) FROM {relation}")
                value = cur.fetchone()[0]
            conn.commit()
            return value, "exact"
        except psycopg2.Error:
            conn.rollback()
    if table_type == "table":
        with conn.cursor() as cur:
            cur.execute("SELECT reltuples::bigint FROM pg_class WHERE oid = to_regclass(%s)", (relation,))
            row = cur.fetchone()
        conn.commit()
        if row and row[0] is not None and row[0] >= 0:  # -1 means "never analysed"
            return row[0], "estimate"
    return None, None


def scan(conn, schemas=None, exclude_schemas=(), exact_counts=True, count_timeout_ms=15000, out=print):
    """Scans the warehouse and replaces the catalog's tables and columns for the scanned schemas."""
    params = {"excluded": list(SYSTEM_SCHEMAS) + list(exclude_schemas), "only": list(schemas) if schemas else None}
    with conn.cursor() as cur:
        cur.execute(TABLES_SQL, params)
        tables = cur.fetchall()
        cur.execute(COLUMNS_SQL, params)
        columns = cur.fetchall()
    conn.commit()

    result = ScanResult()
    for schema, name, table_type, comment in tables:
        kind = TYPE_LABELS[table_type]
        count, method = count_rows(conn, schema, name, kind, exact_counts, count_timeout_ms)
        result.tables.append((schema, name, kind, count, method, comment))
        if method == "estimate":
            result.estimated.append(f"{schema}.{name}")
        elif count is None:
            result.uncounted.append(f"{schema}.{name}")
    for (schema, table, column, position, data_type, udt, char_length, precision, scale, nullable, default, comment) in columns:
        result.columns.append((schema, table, column, position, format_type(data_type, udt, char_length, precision, scale),
                               nullable == "YES", default, comment))

    with conn.cursor() as cur:
        for schema, name, kind, count, method, comment in result.tables:
            cur.execute("""
                INSERT INTO catalog.tables (schema_name, table_name, table_type, row_count, row_count_method, comment, scanned_at)
                VALUES (%s, %s, %s, %s, %s, %s, now())
                ON CONFLICT (schema_name, table_name) DO UPDATE SET table_type = EXCLUDED.table_type,
                    row_count = EXCLUDED.row_count, row_count_method = EXCLUDED.row_count_method,
                    comment = EXCLUDED.comment, scanned_at = EXCLUDED.scanned_at""",
                        (schema, name, kind, count, method, comment))
        for schema, table, column, position, data_type, nullable, default, comment in result.columns:
            cur.execute("""
                INSERT INTO catalog.columns (schema_name, table_name, column_name, ordinal_position, data_type, is_nullable,
                                             column_default, comment)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (schema_name, table_name, column_name) DO UPDATE SET ordinal_position = EXCLUDED.ordinal_position,
                    data_type = EXCLUDED.data_type, is_nullable = EXCLUDED.is_nullable,
                    column_default = EXCLUDED.column_default, comment = EXCLUDED.comment""",
                        (schema, table, column, position, data_type, nullable, default, comment))
        # forget what has gone: columns that were dropped, and tables that no longer exist (in the scanned schemas)
        cur.execute("""
            DELETE FROM catalog.columns c WHERE (%(only)s::text[] IS NULL OR c.schema_name = ANY (%(only)s))
              AND c.schema_name <> ALL (%(excluded)s)
              AND NOT EXISTS (SELECT 1 FROM unnest(%(keys)s::text[]) k WHERE k = c.schema_name || '.' || c.table_name || '.' || c.column_name)""",
                    {"only": params["only"], "excluded": params["excluded"], "keys": [f"{s}.{t}.{c}" for s, t, c, *_ in result.columns]})
        cur.execute("""
            DELETE FROM catalog.tables t WHERE (%(only)s::text[] IS NULL OR t.schema_name = ANY (%(only)s))
              AND t.schema_name <> ALL (%(excluded)s)
              AND NOT EXISTS (SELECT 1 FROM unnest(%(keys)s::text[]) k WHERE k = t.schema_name || '.' || t.table_name)
            RETURNING t.schema_name, t.table_name""",
                    {"only": params["only"], "excluded": params["excluded"], "keys": [f"{s}.{n}" for s, n, *_ in result.tables]})
        result.removed = [f"{s}.{t}" for s, t in cur.fetchall()]
    conn.commit()
    out(f"Scanned {len(result.tables)} tables and views ({len(result.columns)} columns)"
        + (f"; forgot {len(result.removed)} that no longer exist" if result.removed else "") + ".")
    if result.estimated:
        out(f"  {len(result.estimated)} row count(s) are estimates (the exact count took too long): {', '.join(result.estimated)}")
    if result.uncounted:
        out(f"  {len(result.uncounted)} view(s) could not be counted in time: {', '.join(result.uncounted)}")
    return result

#!/usr/bin/env python3
"""
datadiff.py - compare two Postgres tables and report exactly what is different.

    python3 datadiff.py \\
        postgres://user:pass@localhost/db_a.public.customers \\
        postgres://user:pass@localhost/db_b.public.customers \\
        --key id --columns name,email,city --output diff.json

The two tables can be in different databases, on different servers, or two tables in the same database
(for example two snapshots). A table is written as  postgres://user:pass@host[:port]/DATABASE.SCHEMA.TABLE.

How it works (see the README for why this is fast):
  1. Both tables are read in key order, streamed, and merged like two sorted lists. Each row is reduced to its
     key and an md5 hash of the compared columns, computed by the database, so the columns themselves never
     travel. A key only in A is DELETED, only in B is ADDED, in both with different hashes is MODIFIED.
  2. For only the added, deleted and modified keys, the full rows are fetched and compared column by column.
  Nothing is ever held in memory except the keys that differ, and the tool only reads (read-only transactions).

Exit code: 0 if the tables match, 1 if they differ, 2 if something went wrong.
"""

import argparse
import json
import math
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, time as dtime, timedelta, timezone
from decimal import Decimal
from urllib.parse import unquote, urlsplit

import psycopg2
from psycopg2 import sql

INT_TYPES = {"smallint", "integer", "bigint"}
PARTITION_UNITS = ("day", "week", "month", "quarter", "year")
NULL_BUCKET = "<null>"
FORMAT_VERSION = 1


class DiffError(Exception):
    """Something the user can fix: a bad URL, a missing column, a duplicate key... The message says what to do."""


# ---------------------------------------------------------------- the two tables

@dataclass
class Source:
    host: str
    port: int
    user: str
    password: str
    dbname: str
    schema: str
    table: str
    sslmode: str = ""

    @property
    def qualified(self):
        return f"{self.schema}.{self.table}"

    @property
    def where(self):
        return f"{self.host}:{self.port}/{self.dbname}"

    @property
    def display(self):
        """The URL without its password, for printing and for the JSON file."""
        user = f"{self.user}:***@" if self.user else ""
        return f"postgres://{user}{self.host}:{self.port}/{self.dbname}.{self.schema}.{self.table}"


def parse_source(url):
    """postgres://user:pass@host[:port]/database.schema.table -> Source."""
    shape = "postgres://user:password@host[:port]/DATABASE.SCHEMA.TABLE"
    parts = urlsplit(url)
    if parts.scheme not in ("postgres", "postgresql"):
        raise DiffError(f"'{_mask(url)}' isn't a Postgres URL. Write it like {shape}")
    pieces = unquote(parts.path.lstrip("/")).split(".")
    if len(pieces) < 3 or not all(pieces):
        raise DiffError(f"'{_mask(url)}' is missing the table. After the host, write DATABASE.SCHEMA.TABLE, "
                        f"for example {shape.split('/')[0]}//.../db_a.public.customers")
    try:
        port = parts.port or 5432
    except ValueError:
        raise DiffError(f"'{_mask(url)}' has a port that isn't a number") from None
    if not parts.hostname:
        raise DiffError(f"'{_mask(url)}' has no host. Write it like {shape}")
    query = dict(p.split("=", 1) for p in parts.query.split("&") if "=" in p)
    return Source(parts.hostname, port, unquote(parts.username or ""), unquote(parts.password or ""),
                  ".".join(pieces[:-2]), pieces[-2], pieces[-1], query.get("sslmode", ""))


def _mask(url):
    """A URL with any password hidden, safe to put in an error message."""
    return re.sub(r"(://[^:/@]*):[^@]*@", r"\1:***@", url)


def connect(source, label):
    kwargs = dict(host=source.host, port=source.port, dbname=source.dbname, connect_timeout=10,
                  options="-c TimeZone=UTC -c extra_float_digits=3")    # the same text for the same value on both sides
    if source.user:
        kwargs["user"] = source.user
    if source.password:
        kwargs["password"] = source.password
    if source.sslmode:
        kwargs["sslmode"] = source.sslmode
    try:
        conn = psycopg2.connect(**kwargs)
    except psycopg2.Error as e:
        raise DiffError(f"Couldn't connect to {label} ({source.where}): {str(e).strip().splitlines()[0]}") from None
    conn.set_session(isolation_level="REPEATABLE READ", readonly=True)   # one consistent snapshot, and it can never write
    return conn


COLUMNS_SQL = """
SELECT a.attname, format_type(a.atttypid, a.atttypmod)
FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = %s AND c.relname = %s AND c.relkind IN ('r', 'v', 'm', 'p', 'f') AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum
"""


def table_columns(conn, source, label):
    """{column name: type} for the table, in order. Explains clearly if the table isn't there."""
    with conn.cursor() as cur:
        cur.execute(COLUMNS_SQL, (source.schema, source.table))
        found = cur.fetchall()
        if not found:
            cur.execute("SELECT relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                        "WHERE n.nspname = %s AND c.relkind IN ('r', 'v', 'm', 'p') ORDER BY relname LIMIT 8", (source.schema,))
            names = [r[0] for r in cur.fetchall()]
            hint = (f" Tables in schema {source.schema}: {', '.join(names)}" if names
                    else f" (the schema '{source.schema}' doesn't exist or has no tables)")
            raise DiffError(f"{label}: there is no table {source.qualified} in database {source.dbname}.{hint}")
    return dict(found)


def resolve_columns(key_cols, wanted, cols_a, cols_b, a, b):
    """Checks the key and columns exist on both sides. Returns (compare columns, warnings)."""
    def missing(name, cols):
        close = [c for c in cols if c.lower() == name.lower()]
        return f" (did you mean '{close[0]}'? names are case-sensitive)" if close else ""

    for key in key_cols:
        for label, cols, src in (("A", cols_a, a), ("B", cols_b, b)):
            if key not in cols:
                raise DiffError(f"The key column '{key}' doesn't exist in {label} ({src.qualified}){missing(key, cols)}. "
                                f"Its columns are: {', '.join(cols)}")
    warnings = []
    if wanted:
        for col in wanted:
            for label, cols, src in (("A", cols_a, a), ("B", cols_b, b)):
                if col not in cols:
                    raise DiffError(f"The column '{col}' doesn't exist in {label} ({src.qualified}){missing(col, cols)}. "
                                    f"Its columns are: {', '.join(cols)}")
        compare = [c for c in dict.fromkeys(wanted) if c not in key_cols]
    else:
        compare = [c for c in cols_a if c in cols_b and c not in key_cols]
        only_a = [c for c in cols_a if c not in cols_b]
        only_b = [c for c in cols_b if c not in cols_a]
        if only_a:
            warnings.append(f"columns only in A are not compared: {', '.join(only_a)}")
        if only_b:
            warnings.append(f"columns only in B are not compared: {', '.join(only_b)}")
    if not compare:
        raise DiffError("There are no columns to compare besides the key. Use --columns to name them.")
    for key in key_cols:
        if key_kind(cols_a[key]) != key_kind(cols_b[key]):
            raise DiffError(f"The key '{key}' has different types: {cols_a[key]} in A and {cols_b[key]} in B, "
                            "so rows can't be matched by it")
    return compare, warnings


# ---------------------------------------------------------------- the SQL

def key_kind(type_text):
    return "int" if type_text in INT_TYPES else "text"


def encoded(column):
    r"""One column as text that can't be confused with another value: a backslash becomes \\, the separator |
    becomes \|, and NULL becomes \N (which no real value can produce). So ('a|b','c'), ('a','b|c'), (NULL,'x')
    and ('','x') all hash differently, which plain concat_ws would NOT do (it skips NULLs and doesn't escape)."""
    return sql.SQL(r"COALESCE(replace(replace({c}::text, '\', '\\'), '|', '\|'), '\N')").format(c=sql.Identifier(column))


def row_text(columns):
    return sql.SQL("concat_ws('|', {})").format(sql.SQL(", ").join(encoded(c) for c in columns))


def key_exprs(key_cols, kinds, ordering=False):
    """How each key column is selected (and ordered). Integers use their own order; everything else is compared
    as text in byte order ("C"), so two databases with different collations still agree on the order."""
    out = []
    for col in key_cols:
        ident = sql.Identifier(col)
        if kinds[col] == "int":
            out.append(ident)
        elif ordering:
            out.append(sql.SQL('{}::text COLLATE "C"').format(ident))
        else:
            out.append(sql.SQL("{}::text").format(ident))
    return out


def relation(source):
    return sql.SQL("{}.{}").format(sql.Identifier(source.schema), sql.Identifier(source.table))


@dataclass
class Partitioning:
    column: str
    size: str                   # 'month' ... or a number of ids, as text

    def expr(self, col_type):
        ident = sql.Identifier(self.column)
        if col_type.startswith(("date", "timestamp")):
            unit = self.size or "month"
            if unit not in PARTITION_UNITS:
                raise DiffError(f"--partition-size for a date column must be one of: {', '.join(PARTITION_UNITS)} (not '{unit}')")
            inner = sql.SQL("date_trunc({}, {})::date::text").format(sql.Literal(unit), ident)
        elif col_type in INT_TYPES:
            try:
                width = int(self.size or 100000)
                assert width > 0
            except (ValueError, AssertionError):
                raise DiffError("--partition-size for an integer column must be a positive number, like 100000") from None
            inner = sql.SQL("({} / {})::text").format(ident, sql.Literal(width))
        else:
            raise DiffError(f"--partition-by '{self.column}' is {col_type}. Partition by a date/timestamp column or an integer one.")
        return sql.SQL("COALESCE({}, {})").format(inner, sql.Literal(NULL_BUCKET))


# ---------------------------------------------------------------- pass 0 (optional): partition checksums

def partition_checksums(conn, source, key_cols, compare, expr):
    """{bucket: (row count, checksum)}. The checksum adds up a number taken from each row's md5, so it doesn't
    depend on row order. The key is part of it, so swapping the values of two rows is noticed."""
    query = sql.SQL("SELECT {b}, count(*), sum(('x' || left(md5({text}), 15))::bit(60)::bigint) FROM {t} GROUP BY 1").format(
        b=expr, text=row_text(key_cols + compare), t=relation(source))
    with conn.cursor() as cur:
        cur.execute(query)
        return {bucket: (n, checksum) for bucket, n, checksum in cur.fetchall()}


# ---------------------------------------------------------------- pass 1: stream both tables and merge

def scan(conn, source, label, key_cols, kinds, compare, fetch_size, bucket_expr=None, buckets=None):
    """Yields (key tuple, md5 of the compared columns) in key order, streamed from the database."""
    selects = key_exprs(key_cols, kinds) + [sql.SQL("md5({})").format(row_text(compare))]
    where = sql.SQL(" WHERE {} = ANY(%s)").format(bucket_expr) if bucket_expr is not None else sql.SQL("")
    query = sql.SQL("SELECT {cols} FROM {t}{where} ORDER BY {order}").format(
        cols=sql.SQL(", ").join(selects), t=relation(source), where=where,
        order=sql.SQL(", ").join(key_exprs(key_cols, kinds, ordering=True)))
    cursor = conn.cursor(name=f"datadiff_{label.lower()}")            # a server-side cursor: rows arrive in chunks
    cursor.itersize = fetch_size
    cursor.execute(query, (buckets,) if bucket_expr is not None else None)
    try:
        for row in cursor:
            yield tuple(row[:-1]), row[-1]
    finally:
        cursor.close()


def checked(stream, label, key_cols):
    """Passes rows through, but stops with a clear message if the key can't be trusted."""
    previous = None
    for key, digest in stream:
        if any(part is None for part in key):
            raise DiffError(f"{label} has a row where the key ({', '.join(key_cols)}) is NULL. A row without a key "
                            "can't be matched with anything, so the comparison would be wrong.")
        if previous is not None:
            if key == previous:
                raise DiffError(f"The key ({', '.join(key_cols)}) isn't unique in {label}: {describe_key(key_cols, key)} "
                                "appears more than once. Choose a key that identifies each row (you can give several, "
                                "separated by commas).")
            if key < previous:
                raise DiffError(f"Rows from {label} did not arrive in key order, so they can't be merged. "
                                "(This should not happen: please report it.)")
        previous = key
        yield key, digest


def describe_key(key_cols, key):
    return ", ".join(f"{c}={v}" for c, v in zip(key_cols, key))


@dataclass
class Pass1:
    rows_a: int = 0
    rows_b: int = 0
    deleted: list = field(default_factory=list)     # keys only in A
    added: list = field(default_factory=list)       # keys only in B
    modified: list = field(default_factory=list)    # keys in both whose hashes differ
    unchanged: int = 0


def merge(stream_a, stream_b):
    """Walks two key-ordered streams side by side, like merging two sorted lists, remembering only the keys that differ."""
    result = Pass1()
    a, b = next(stream_a, None), next(stream_b, None)
    while a is not None or b is not None:
        if b is None or (a is not None and a[0] < b[0]):
            result.rows_a += 1
            result.deleted.append(a[0])
            a = next(stream_a, None)
        elif a is None or b[0] < a[0]:
            result.rows_b += 1
            result.added.append(b[0])
            b = next(stream_b, None)
        else:
            result.rows_a += 1
            result.rows_b += 1
            if a[1] == b[1]:
                result.unchanged += 1
            else:
                result.modified.append(a[0])
            a, b = next(stream_a, None), next(stream_b, None)
    return result


# ---------------------------------------------------------------- pass 2: fetch the rows that differ

def fetch_rows(conn, source, key_cols, kinds, key_types, compare, keys):
    """{key tuple: (typed values, text values)} for these keys. The text values are what the hash was computed
    from, so 'is this column different?' always agrees with the hash (1.0 and 1.00 are different text)."""
    arrays = [sql.SQL("%s::{}[]").format(sql.SQL(key_types[c])) for c in key_cols]
    names = [f"k{i}" for i in range(len(key_cols))]
    on = sql.SQL(" AND ").join(sql.SQL("t.{} = x.{}").format(sql.Identifier(c), sql.Identifier(n)) for c, n in zip(key_cols, names))
    selects = [sql.SQL("t.{}").format(sql.Identifier(c)) if kinds[c] == "int" else sql.SQL("t.{}::text").format(sql.Identifier(c))
               for c in key_cols]
    selects += [sql.SQL("t.{}").format(sql.Identifier(c)) for c in key_cols]
    for c in compare:
        selects += [sql.SQL("t.{}").format(sql.Identifier(c)), sql.SQL("t.{}::text").format(sql.Identifier(c))]
    query = sql.SQL("SELECT {sel} FROM {t} AS t JOIN unnest({arrays}) AS x({names}) ON {on}").format(
        sel=sql.SQL(", ").join(selects), t=relation(source), arrays=sql.SQL(", ").join(arrays),
        names=sql.SQL(", ").join(sql.Identifier(n) for n in names), on=on)
    params = [[k[i] for k in keys] for i in range(len(key_cols))]
    out, n = {}, len(key_cols)
    with conn.cursor() as cur:
        cur.execute(query, params)
        for row in cur.fetchall():
            typed = dict(zip(key_cols, row[n:2 * n]))
            texts = {}
            for i, c in enumerate(compare):
                typed[c], texts[c] = row[2 * n + 2 * i], row[2 * n + 2 * i + 1]
            out[tuple(row[:n])] = (typed, texts)
    return out


def to_json(value):
    """Turns a database value into something JSON can hold without losing information."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, Decimal):
        return str(value)                               # a JSON number could silently lose digits
    if isinstance(value, (datetime, date, dtime)):
        return value.isoformat()
    if isinstance(value, timedelta):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "\\x" + bytes(value).hex()
    if isinstance(value, (list, tuple)):
        return [to_json(v) for v in value]
    if isinstance(value, dict):
        return {str(k): to_json(v) for k, v in value.items()}
    return str(value)


class JsonDiffWriter:
    """Writes the diff file as it goes (one row at a time, so a huge diff never sits in memory). The file is
    only moved to its final name when it is complete, so a crash can't leave a half-written diff.json behind."""

    def __init__(self, path, header):
        self.path, self.partial = path, path + ".partial"
        self.f = open(self.partial, "w", encoding="utf-8")
        self.f.write("{\n")
        for key, value in header.items():
            self.f.write(f"  {json.dumps(key)}: {json.dumps(value, ensure_ascii=False)},\n")
        self.first = True

    def section(self, name):
        self.f.write(f'  "{name}": [')
        self.first = True

    def item(self, obj):
        self.f.write(("\n    " if self.first else ",\n    ") + json.dumps(obj, ensure_ascii=False))
        self.first = False

    def end_section(self, last=False):
        self.f.write(("\n  ]" if not self.first else "]") + ("\n" if last else ",\n"))

    def close(self):
        self.f.write("}\n")
        self.f.close()
        os.replace(self.partial, self.path)

    def abort(self):
        self.f.close()
        if os.path.exists(self.partial):
            os.remove(self.partial)


# ---------------------------------------------------------------- putting it together

@dataclass
class Outcome:
    a: Source
    b: Source
    key: list
    columns: list
    rows_a: int = 0
    rows_b: int = 0
    added: int = 0
    deleted: int = 0
    modified: int = 0
    unchanged: int = 0
    samples: list = field(default_factory=list)      # [(key, {column: (a, b)})]
    partitions: dict = None
    warnings: list = field(default_factory=list)

    @property
    def identical(self):
        return not (self.added or self.deleted or self.modified)


def batches(items, size):
    for i in range(0, len(items), size):
        yield items[i:i + size]


def compare_tables(a, b, key_cols, wanted=None, output=None, sample=5, partition=None, batch_size=1000, fetch_size=20000):
    """Compares two tables. Returns an Outcome; writes the full diff to `output` (a JSON file) if given."""
    if (a.host, a.port, a.dbname, a.schema, a.table) == (b.host, b.port, b.dbname, b.schema, b.table):
        raise DiffError("A and B are the same table. To compare two snapshots, point them at two different tables.")
    conn_a, conn_b = connect(a, "A"), connect(b, "B")
    writer = None
    try:
        cols_a, cols_b = table_columns(conn_a, a, "A"), table_columns(conn_b, b, "B")
        compare, warnings = resolve_columns(key_cols, wanted, cols_a, cols_b, a, b)
        kinds = {c: key_kind(cols_a[c]) for c in key_cols}
        outcome = Outcome(a, b, key_cols, compare, warnings=warnings)

        bucket_a = bucket_b = buckets = None
        if partition:
            for label, cols, src in (("A", cols_a, a), ("B", cols_b, b)):
                if partition.column not in cols:
                    raise DiffError(f"--partition-by column '{partition.column}' doesn't exist in {label} ({src.qualified})")
            bucket_a, bucket_b = partition.expr(cols_a[partition.column]), partition.expr(cols_b[partition.column])
            sums_a = partition_checksums(conn_a, a, key_cols, compare, bucket_a)
            sums_b = partition_checksums(conn_b, b, key_cols, compare, bucket_b)
            buckets = sorted(k for k in set(sums_a) | set(sums_b) if sums_a.get(k) != sums_b.get(k))
            total_a, total_b = sum(n for n, _ in sums_a.values()), sum(n for n, _ in sums_b.values())
            in_a = sum(sums_a.get(k, (0, 0))[0] for k in buckets)       # rows in the partitions that differ
            in_b = sum(sums_b.get(k, (0, 0))[0] for k in buckets)
            outcome.partitions = {"compared": len(set(sums_a) | set(sums_b)), "different": len(buckets),
                                  "rows_in_different": in_a, "rows_total": total_a}

        if partition and not buckets:
            result = Pass1()
        else:
            stream_a = checked(scan(conn_a, a, "A", key_cols, kinds, compare, fetch_size, bucket_a, buckets), "A", key_cols)
            stream_b = checked(scan(conn_b, b, "B", key_cols, kinds, compare, fetch_size, bucket_b, buckets), "B", key_cols)
            result = merge(stream_a, stream_b)

        if partition:      # rows in buckets whose checksums matched are identical on both sides, and were never fetched
            result.rows_a += total_a - in_a
            result.rows_b += total_b - in_b
            result.unchanged += total_a - in_a
        outcome.rows_a, outcome.rows_b = result.rows_a, result.rows_b
        outcome.added, outcome.deleted = len(result.added), len(result.deleted)
        outcome.modified, outcome.unchanged = len(result.modified), result.unchanged

        key_types = {c: cols_a[c] for c in key_cols}
        if output:
            writer = JsonDiffWriter(output, {
                "tool": "datadiff", "format_version": FORMAT_VERSION,
                "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "a": {"source": a.display, "rows": outcome.rows_a}, "b": {"source": b.display, "rows": outcome.rows_b},
                "key": key_cols, "columns": compare,
                "summary": {"rows_a": outcome.rows_a, "rows_b": outcome.rows_b, "added": outcome.added,
                            "deleted": outcome.deleted, "modified": outcome.modified, "unchanged": outcome.unchanged}})

        def keyed(typed):
            return {c: to_json(typed[c]) for c in key_cols}

        def side(section, conn, source, keys):
            if writer:
                writer.section(section)
            for chunk in batches(keys, batch_size):
                for key, (typed, _) in fetch_rows(conn, source, key_cols, kinds, key_types, compare, chunk).items():
                    if writer:
                        writer.item({"key": keyed(typed), "row": {c: to_json(typed[c]) for c in key_cols + compare}})
            if writer:
                writer.end_section()

        side("added", conn_b, b, result.added)
        side("deleted", conn_a, a, result.deleted)

        if writer:
            writer.section("modified")
        recheck_unchanged = 0
        for chunk in batches(result.modified, batch_size):
            rows_a = fetch_rows(conn_a, a, key_cols, kinds, key_types, compare, chunk)
            rows_b = fetch_rows(conn_b, b, key_cols, kinds, key_types, compare, chunk)
            for key in chunk:
                if key not in rows_a or key not in rows_b:
                    continue
                (typed_a, text_a), (typed_b, text_b) = rows_a[key], rows_b[key]
                changes = {c: (typed_a[c], typed_b[c]) for c in compare if text_a[c] != text_b[c]}
                if not changes:
                    recheck_unchanged += 1
                    continue
                if len(outcome.samples) < sample:
                    outcome.samples.append((key, changes))
                if writer:
                    writer.item({"key": keyed(typed_a),
                                 "changes": {c: {"a": to_json(x), "b": to_json(y)} for c, (x, y) in changes.items()},
                                 "a": {c: to_json(typed_a[c]) for c in key_cols + compare},
                                 "b": {c: to_json(typed_b[c]) for c in key_cols + compare}})
        if writer:
            writer.end_section(last=True)
            writer.close()
            writer = None
        if recheck_unchanged:    # only possible with an md5 collision; counted as unchanged rather than invented
            outcome.modified -= recheck_unchanged
            outcome.unchanged += recheck_unchanged
        return outcome
    except BaseException:
        if writer:
            writer.abort()
        raise
    finally:
        conn_a.close()
        conn_b.close()


# ---------------------------------------------------------------- the report

def show(value):
    """A value the way the report prints it: text in quotes, NULL as NULL, numbers as they are."""
    if value is None:
        return "NULL"
    if isinstance(value, (bool, int, float, Decimal)):
        return str(value)
    return json.dumps(to_json(value), ensure_ascii=False)


def report(o, sample_limit, output=None):
    lines = []
    if (o.a.schema, o.a.table) == (o.b.schema, o.b.table):
        names = (o.a.dbname, o.b.dbname) if o.a.dbname != o.b.dbname else (o.a.where, o.b.where)
        lines.append(f"Comparing {o.a.qualified} in {names[0]} vs {names[1]}")
    else:
        lines.append(f"Comparing {o.a.dbname}.{o.a.qualified} vs {o.b.dbname}.{o.b.qualified}")
    lines += [f"Rows in A: {o.rows_a:,}", f"Rows in B: {o.rows_b:,}", f"Added (in B not A): {o.added:,}",
              f"Deleted (in A not B): {o.deleted:,}", f"Modified: {o.modified:,}", f"Unchanged: {o.unchanged:,}"]
    if o.partitions:
        p = o.partitions
        lines.append(f"Partitions: {p['compared']:,} compared, {p['different']:,} differ"
                     f" (only the {p['different']:,} that differ were compared row by row)")
    if o.samples:
        lines += ["", f"Sample modifications (showing {len(o.samples)}):"]
        for key, changes in o.samples:
            lines.append(f"{describe_key(o.key, key)}:")
            lines += [f"  {col}: {show(old)} \u2192 {show(new)}" for col, (old, new) in changes.items()]
        if o.modified > len(o.samples):
            lines.append("...")
    if output:
        lines += ["", f"Full diff written to {output}"]
    if o.identical:
        lines += ["", "The tables match."]
    return lines


# ---------------------------------------------------------------- the command line

def build_parser():
    p = argparse.ArgumentParser(prog="datadiff", description="Compare two Postgres tables row by row, using hashes.",
                                epilog="A table is written postgres://user:pass@host[:port]/DATABASE.SCHEMA.TABLE")
    p.add_argument("table_a", metavar="A", help="the first table (the 'before')")
    p.add_argument("table_b", metavar="B", help="the second table (the 'after')")
    p.add_argument("--key", required=True, help="the column that identifies a row; several can be given, separated by commas")
    p.add_argument("--columns", help="the columns to compare, separated by commas (default: every column both tables have)")
    p.add_argument("--output", metavar="FILE", help="write the full diff (every added, deleted and modified row) to this JSON file")
    p.add_argument("--sample", type=int, default=5, help="how many modified rows to show (default 5)")
    p.add_argument("--partition-by", metavar="COLUMN", help="compare in partitions first: only partitions whose checksum "
                   "differs are compared row by row (for huge tables). A date/timestamp or integer column.")
    p.add_argument("--partition-size", metavar="SIZE", help="with --partition-by: day|week|month|quarter|year for a date column "
                   "(default month), or the number of ids per partition for an integer column (default 100000)")
    p.add_argument("--batch-size", type=int, default=1000, help="how many differing rows to fetch at a time (default 1000)")
    p.add_argument("--fetch-size", type=int, default=20000, help="how many rows to stream at a time while scanning (default 20000)")
    return p


def split_names(text):
    return [n.strip() for n in text.split(",") if n.strip()] if text else []


def main(argv=None, out=print):
    args = build_parser().parse_args(argv)
    try:
        a, b = parse_source(args.table_a), parse_source(args.table_b)
        key_cols = split_names(args.key)
        if not key_cols:
            raise DiffError("--key needs at least one column name")
        if args.partition_size and not args.partition_by:
            raise DiffError("--partition-size only makes sense together with --partition-by")
        partition = Partitioning(args.partition_by, args.partition_size or "") if args.partition_by else None
        outcome = compare_tables(a, b, key_cols, split_names(args.columns), args.output, args.sample, partition,
                                 args.batch_size, args.fetch_size)
    except DiffError as e:
        print(f"Error: {e}", file=sys.stderr)
        return 2
    except psycopg2.Error as e:
        print(f"Database error: {str(e).strip().splitlines()[0]}", file=sys.stderr)
        return 2
    except OSError as e:
        print(f"Couldn't write the output file: {e}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("\nInterrupted.", file=sys.stderr)
        return 130
    for warning in outcome.warnings:
        print(f"Note: {warning}", file=sys.stderr)
    for line in report(outcome, args.sample, args.output):
        out(line)
    return 0 if outcome.identical else 1


if __name__ == "__main__":
    sys.exit(main())

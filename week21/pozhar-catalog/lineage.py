"""
lineage.py - works out which tables each model reads from, using sqlglot (never a hand-written SQL parser).

TABLE-level lineage answers "which tables does this one read from?": parse the SQL, find every real table
in every FROM and JOIN (including inside CTEs, subqueries and UNIONs), and ignore names that are only CTEs.

COLUMN-level lineage answers the harder question "which columns does this column come from?" by tracing each
output column back through the query to the table columns it is built from (see the README for why that is
harder). That is sqlglot's lineage() function, which needs to know the columns of the upstream tables, so
the scanner has to have run first.

Where the SQL comes from:
    load_dbt_target(dir)       the target/ folder that `mini_dbt compile` writes: compiled SQL + manifest.json
    load_sql_dir(dir, schema)  any folder of .sql files (a file called customers.sql defines the table customers)
"""

import json
import re
from dataclasses import dataclass, field
from pathlib import Path

import sqlglot
from sqlglot import exp
from sqlglot.lineage import lineage as sqlglot_lineage
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.qualify_tables import qualify_tables
from sqlglot.optimizer.scope import traverse_scope

DIALECT = "postgres"
TEMPLATE_RE = re.compile(r"\{\{|\{%")
COLUMN_DOC_RE = re.compile(r"^[ \t]*--[ \t]*@column[ \t]+(\w+)[ \t]*:[ \t]*(.+?)[ \t]*$", re.MULTILINE)
DESCRIPTION_RE = re.compile(r"^[ \t]*--[ \t]*@description[ \t]*:[ \t]*(.+?)[ \t]*$", re.MULTILINE)


class LineageError(Exception):
    """A SQL file or folder can't be used. The message says which and what to do."""


@dataclass
class Model:
    schema: str
    name: str
    sql: str
    path: str
    description: str = ""
    column_docs: dict = field(default_factory=dict)


@dataclass
class ColumnLineage:
    column: str
    definition: str
    transformation: str            # direct | derived | computed
    sources: list = field(default_factory=list)   # (schema, table, column)


@dataclass
class Report:
    models: int = 0
    table_edges: int = 0
    column_edges: int = 0
    columns_traced: int = 0
    columns_total: int = 0
    problems: list = field(default_factory=list)


# ---------------------------------------------------------------- loading SQL

def load_dbt_target(target_dir):
    """Models from the target/ folder written by `mini_dbt compile`. Returns (models, source label)."""
    target = Path(target_dir)
    manifest_path = target / "manifest.json"
    if not manifest_path.exists():
        raise LineageError(f"{manifest_path} not found. Run `python3 -m mini_dbt compile --project-dir <your project>` "
                           "first, then point --dbt-target at that project's target/ folder.")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    models = []
    for name, node in manifest["nodes"].items():
        sql_path = target / "compiled" / manifest["project"] / node["path"]
        if not sql_path.exists():
            raise LineageError(f"The compiled SQL for model '{name}' is missing ({sql_path}). Run `mini_dbt compile` again.")
        models.append(Model(node["schema"], name, sql_path.read_text(encoding="utf-8"), node["path"],
                            node.get("description", ""), node.get("columns", {})))
    return models, f"mini_dbt:{manifest['project']}"


def load_sql_dir(folder, schema="public"):
    """Models from a folder of .sql files. Returns (models, source label)."""
    folder = Path(folder)
    if not folder.is_dir():
        raise LineageError(f"The folder {folder} doesn't exist")
    models = []
    for path in sorted(folder.rglob("*.sql")):
        text = path.read_text(encoding="utf-8")
        description = DESCRIPTION_RE.search(text)
        models.append(Model(schema, path.stem, text, path.relative_to(folder).as_posix(),
                            description.group(1) if description else "", dict(COLUMN_DOC_RE.findall(text))))
    if not models:
        raise LineageError(f"No .sql files found in {folder}")
    return models, f"sql-dir:{folder.resolve()}"


# ---------------------------------------------------------------- parsing

def parse_query(model):
    """The model's SQL as a sqlglot query, plus the (schema, name) of the table it defines. A file that is
    `CREATE VIEW x.y AS SELECT ...` defines x.y; a bare SELECT defines the table named after the model."""
    if TEMPLATE_RE.search(model.sql):
        raise LineageError(f"{model.path} contains {{{{ }}}} or {{% %}} template syntax, which sqlglot can't read. "
                           "Compile it first (for mini_dbt: `python3 -m mini_dbt compile`, then use --dbt-target).")
    try:
        tree = sqlglot.parse_one(model.sql, read=DIALECT)
    except sqlglot.errors.SqlglotError as e:
        raise LineageError(f"{model.path}: couldn't parse the SQL ({str(e).splitlines()[0]})") from None
    if tree is None:
        raise LineageError(f"{model.path}: the file is empty")
    schema, name = model.schema, model.name
    if isinstance(tree, exp.Create):
        target = tree.this
        if isinstance(target, exp.Table) and target.name:
            schema, name = (target.db or model.schema), target.name
        tree = tree.expression
    if not isinstance(tree, exp.Query):
        raise LineageError(f"{model.path}: expected a SELECT (or CREATE ... AS SELECT), found {type(tree).__name__}")
    return normalize_identifiers(tree, dialect=DIALECT), (schema.lower(), name.lower())


def upstream_tables(query, default_schema="public"):
    """The real tables a query reads from, as (schema, name) pairs in order of first use. Works on a parsed
    query. Names that are only CTEs are not tables, so they are left out. Scopes take care of that: a name
    that a WITH clause defines is a CTE even if a real table has the same name."""
    found = []
    for scope in traverse_scope(query):
        for source in scope.sources.values():
            if isinstance(source, exp.Table) and isinstance(source.this, exp.Identifier):
                key = ((source.db or default_schema), source.name)
                if key not in found:
                    found.append(key)
    return found


def table_edges(models, default_schema="public"):
    """[(upstream, downstream)] for every model, and a list of problems for files that couldn't be read."""
    edges, problems = [], []
    for model in models:
        try:
            query, downstream = parse_query(model)
        except LineageError as e:
            problems.append(str(e))
            continue
        for upstream in upstream_tables(query, default_schema):
            if upstream != downstream and (upstream, downstream) not in edges:   # a model reading itself is not lineage
                edges.append((upstream, downstream))
    return edges, problems


# ---------------------------------------------------------------- column level

def schema_for_sqlglot(conn):
    """{schema: {table: {column: type}}} from the scanned catalog, which sqlglot needs to resolve columns."""
    from store import rows

    schema = {}
    for r in rows(conn, "SELECT schema_name, table_name, column_name, data_type FROM catalog.columns "
                        "ORDER BY schema_name, table_name, ordinal_position"):
        schema.setdefault(r["schema_name"], {}).setdefault(r["table_name"], {})[r["column_name"]] = r["data_type"]
    return schema


def _leaves(node):
    if not node.downstream:
        yield node
    for child in node.downstream:
        yield from _leaves(child)


def _is_passthrough(node):
    """True if the column is only ever copied, at every step from the output back to the table. If any step
    on the way (even inside a CTE or subquery) calculates something, the column is derived, not direct."""
    expression = node.expression
    if isinstance(expression, exp.Table):
        return True
    inner = expression.unalias() if isinstance(expression, exp.Alias) else expression
    return isinstance(inner, exp.Column) and all(_is_passthrough(child) for child in node.downstream)


def column_lineage(model, schema, default_schema="public"):
    """Traces every output column of the model back to the table columns it is built from.
    Returns (list of ColumnLineage, list of problems). A column sqlglot can't trace is reported, not guessed."""
    query, _ = parse_query(model)
    qualify_tables(query, db=default_schema, dialect=DIALECT)
    try:
        expanded = qualify(query.copy(), schema=schema, dialect=DIALECT, validate_qualify_columns=False)
        names = [s for s in expanded.named_selects if s != "*"]
    except Exception:
        names = [s for s in query.named_selects if s != "*"]

    results, problems = [], []
    for column in names:
        try:
            root = sqlglot_lineage(column, query, schema=schema, dialect=DIALECT)
        except Exception as e:
            problems.append(f"{model.path}: couldn't trace column '{column}' ({type(e).__name__}: {str(e).splitlines()[0][:80]})")
            continue
        sources = []
        for leaf in _leaves(root):
            if isinstance(leaf.expression, exp.Table):
                source = (leaf.expression.db or default_schema, leaf.expression.name, leaf.name.split(".")[-1].strip('"'))
                if source not in sources:
                    sources.append(source)
        projection = root.expression
        inner = projection.unalias() if isinstance(projection, exp.Alias) else projection
        sources.sort()
        if not sources and inner.find(exp.Column):
            # it refers to a column, but sqlglot couldn't say which table it belongs to (unknown, or ambiguous)
            problems.append(f"{model.path}: couldn't tell where column '{column}' comes from "
                            f"(is it in a table the catalog hasn't scanned, or ambiguous between two tables?)")
            continue
        if not sources:
            kind = "computed"            # built from no column at all, like COUNT(*) or a constant
        elif _is_passthrough(root):
            kind = "direct"              # the column is passed through unchanged, at every step
        else:
            kind = "derived"             # some calculation over one or more columns
        results.append(ColumnLineage(column, inner.sql(dialect=DIALECT), kind, sources))
    return results, problems


# ---------------------------------------------------------------- storing

def ingest(conn, models, source, default_schema="public", column_level=True, out=print):
    """Stores the lineage of these models, replacing what an earlier ingest from the same source stored.
    Also copies descriptions (a model's @description and @column notes) onto the catalog's tables and columns."""
    schema = schema_for_sqlglot(conn)
    report = Report(models=len(models))
    edges, problems = table_edges(models, default_schema)
    report.problems += problems
    column_edges = []

    with conn.cursor() as cur:
        cur.execute("DELETE FROM catalog.lineage WHERE source = %s", (source,))
        cur.execute("DELETE FROM catalog.column_lineage WHERE source = %s", (source,))
        for (us, ut), (ds, dt) in edges:
            cur.execute("INSERT INTO catalog.lineage (upstream_schema, upstream_table, downstream_schema, downstream_table, source) "
                        "VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING", (us, ut, ds, dt, source))
        report.table_edges = len(edges)

        for model in models:
            try:
                _, (down_schema, down_table) = parse_query(model)
            except LineageError:
                continue
            if model.description:
                cur.execute("UPDATE catalog.tables SET description = %s WHERE schema_name = %s AND table_name = %s",
                            (model.description, down_schema, down_table))
            for column, text in model.column_docs.items():
                cur.execute("UPDATE catalog.columns SET description = %s WHERE schema_name = %s AND table_name = %s AND column_name = %s",
                            (text, down_schema, down_table, column))
            if not column_level:
                continue
            traced, column_problems = column_lineage(model, schema, default_schema)
            report.problems += column_problems
            report.columns_total += len(traced) + len(column_problems)
            report.columns_traced += len(traced)
            for item in traced:
                cur.execute("UPDATE catalog.columns SET definition = %s, transformation = %s "
                            "WHERE schema_name = %s AND table_name = %s AND column_name = %s",
                            (item.definition, item.transformation, down_schema, down_table, item.column))
                for us, ut, uc in item.sources:
                    column_edges.append((us, ut, uc, down_schema, down_table, item.column))
        for edge in dict.fromkeys(column_edges):
            cur.execute("INSERT INTO catalog.column_lineage (upstream_schema, upstream_table, upstream_column, downstream_schema, "
                        "downstream_table, downstream_column, source) VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                        (*edge, source))
        report.column_edges = len(set(column_edges))
    conn.commit()
    out(f"Read {report.models} model(s): {report.table_edges} table-level edge(s)"
        + (f", {report.column_edges} column-level edge(s) ({report.columns_traced} of {report.columns_total} columns traced)"
           if column_level else "") + ".")
    for problem in report.problems:
        out(f"  problem: {problem}")
    return report


# ---------------------------------------------------------------- walking the graph (no database needed)

def neighbours(edges, key):
    """(direct upstream, direct downstream) of a table, each sorted."""
    return (sorted(u for u, d in edges if d == key), sorted(d for u, d in edges if u == key))


def reachable(edges, key, direction="upstream", max_depth=None):
    """Every table reachable from key in one direction, as [(table, depth)] nearest first. Safe on cycles."""
    step = {}
    for upstream, downstream in edges:
        near, far = (downstream, upstream) if direction == "upstream" else (upstream, downstream)
        step.setdefault(near, []).append(far)
    seen, order, frontier, depth = {key}, [], [key], 0
    while frontier and (max_depth is None or depth < max_depth):
        depth += 1
        following = []
        for node in frontier:
            for other in sorted(step.get(node, [])):
                if other not in seen:
                    seen.add(other)
                    order.append((other, depth))
                    following.append(other)
        frontier = following
    return order


def tree(edges, key, direction="upstream", max_depth=None):
    """The full tree in one direction as nested dicts. A table that is reached by two routes appears under
    each; a table that would appear under itself (a cycle) is marked and not expanded further."""
    step = {}
    for upstream, downstream in edges:
        near, far = (downstream, upstream) if direction == "upstream" else (upstream, downstream)
        step.setdefault(near, set()).add(far)

    def build(node, path, depth):
        item = {"schema": node[0], "name": node[1]}
        if node in path:
            item["cycle"] = True
            return item
        if max_depth is not None and depth >= max_depth:
            item["truncated"] = bool(step.get(node))
            return item
        item["children"] = [build(child, path | {node}, depth + 1) for child in sorted(step.get(node, []))]
        return item

    return build(key, frozenset(), 0)

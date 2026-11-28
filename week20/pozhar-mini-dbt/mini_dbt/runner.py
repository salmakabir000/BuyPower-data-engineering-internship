"""
runner.py - turns a project into SQL and runs it.

    load_manifest(...)    reads project.yml, profiles.yml and every model; builds and checks the DAG
    compile_nodes(...)    renders models to plain SQL (and write_compiled saves it under target/)
    run_models(...)       builds the selected models in dependency order

Materializations:
    view          CREATE VIEW schema.model AS <sql>
    table         CREATE TABLE schema.model AS <sql>      (dropped and recreated on every run)
    incremental   a table that is built once, then only gets new rows on later runs:
                  {% if is_incremental() %} WHERE ... {% endif %} picks out the new rows, and
                  unique_key (if set) replaces rows that already exist instead of duplicating them

Each model is built inside ONE transaction. Postgres can roll back DDL, so if the new version
fails, the old table is still there, untouched.
"""

import json
import time
from dataclasses import dataclass
from datetime import datetime, timezone

import psycopg2

from .config import ConfigError, load_profile, load_project, resolve_config, target_schema
from .dag import DAG
from .parser import ParseError, discover_models, quote_ident, render

RELKIND_WORDS = {"r": "TABLE", "v": "VIEW", "m": "MATERIALIZED VIEW"}

DEPENDENTS_SQL = """
SELECT DISTINCT dependent_ns.nspname, dependent.relname
FROM pg_depend d
JOIN pg_rewrite r ON d.objid = r.oid
JOIN pg_class dependent ON r.ev_class = dependent.oid
JOIN pg_namespace dependent_ns ON dependent_ns.oid = dependent.relnamespace
JOIN pg_class source ON d.refobjid = source.oid
JOIN pg_namespace source_ns ON source_ns.oid = source.relnamespace
WHERE source_ns.nspname = %s AND source.relname = %s AND dependent.oid <> source.oid
"""


class RunError(Exception):
    """A model can't be built for a reason that isn't a SQL error (for example an unsafe drop)."""


@dataclass
class Node:
    """A model plus everything resolved about it: its final settings and where it will be built."""
    model: object
    config: dict
    schema: str

    @property
    def name(self):
        return self.model.name

    @property
    def materialized(self):
        return self.config["materialized"]

    @property
    def unique_key(self):
        key = self.config.get("unique_key")
        return [key] if isinstance(key, str) else list(key or [])

    @property
    def relation(self):
        return f"{quote_ident(self.schema)}.{quote_ident(self.name)}"

    @property
    def plain_relation(self):
        return f"{self.schema}.{self.name}"


@dataclass
class Manifest:
    project: object
    profile: object
    dag: DAG
    nodes: dict


@dataclass
class Result:
    name: str
    status: str            # success | error | skipped
    message: str
    seconds: float = 0.0
    rows: object = None


# ---------------------------------------------------------------- loading and compiling

def load_manifest(project_dir=".", profiles_dir=None, profile_name=None):
    project = load_project(project_dir)
    profile = load_profile(project, profiles_dir, profile_name)
    models = discover_models(project)
    dag = DAG(models)  # raises on missing models and circular dependencies
    nodes = {}
    for model in models:
        try:
            config = resolve_config(project, model.folders, model.inline_config)
        except ConfigError as e:
            raise ConfigError(f"Model '{model.name}' ({model.path}): {e}") from None
        nodes[model.name] = Node(model, config, target_schema(profile, config.get("schema")))
    return Manifest(project, profile, dag, nodes)


def compile_node(manifest, node, incremental=False):
    return render(node.model, lambda name: manifest.nodes[name].relation, node.relation, incremental)


def compile_nodes(manifest, names):
    """{model name: SQL}, rendered as for a first (non-incremental) run. Raises ParseError for any
    model whose template syntax isn't understood, so mistakes show up before anything runs."""
    compiled = {}
    for name in manifest.dag.ordered(names):
        node = manifest.nodes[name]
        compiled[name] = compile_node(manifest, node, incremental=False)
        if node.materialized == "incremental":
            compile_node(manifest, node, incremental=True)  # check the incremental version too
    return compiled


def write_compiled(manifest, compiled):
    """Saves the compiled SQL and a manifest.json under target/. Returns the SQL files written."""
    target = manifest.project.root / "target"
    written = []
    for name, sql in compiled.items():
        path = target / "compiled" / manifest.project.name / manifest.nodes[name].model.path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(sql, encoding="utf-8")
        written.append(path)
    nodes = {}
    for name, node in manifest.nodes.items():
        nodes[name] = {
            "path": node.model.path, "materialized": node.materialized, "schema": node.schema,
            "relation": node.plain_relation, "description": node.model.description,
            "depends_on_models": manifest.dag.parents[name], "depends_on_sources": [".".join(s) for s in node.model.sources],
            "columns": node.model.columns,
        }
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(json.dumps({
        "project": manifest.project.name, "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "run_order": manifest.dag.ordered(), "nodes": nodes}, indent=2), encoding="utf-8")
    return written


# ---------------------------------------------------------------- talking to Postgres

def connect(profile):
    try:
        return psycopg2.connect(**profile.connect_args())
    except psycopg2.Error as e:
        raise ConfigError(f"Couldn't connect to {profile.database} at {profile.host}:{profile.port} as {profile.user}: "
                          f"{str(e).strip()}\nCheck profiles.yml, and that Postgres is running "
                          "(sudo docker start pg-cdc).") from e


def relation_kind(cur, schema, name):
    cur.execute("SELECT c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = %s AND c.relname = %s", (schema, name))
    row = cur.fetchone()
    return row[0] if row else None


def dependents(cur, schema, name):
    cur.execute(DEPENDENTS_SQL, (schema, name))
    return {(s, r) for s, r in cur.fetchall()}


def drop_existing(cur, node, kind, allowed):
    """Drops the old version of a model. Dropping CASCADEs to every view built on top of it, so first
    check that all of those are models in this same run (they will be rebuilt right after)."""
    if kind is None:
        return
    if kind not in RELKIND_WORDS:
        raise RunError(f"{node.plain_relation} already exists but isn't a table or view (postgres relkind '{kind}'), "
                       "so mini_dbt won't replace it")
    unmanaged = sorted(dependents(cur, node.schema, node.name) - allowed)
    if unmanaged:
        names = ", ".join(f"{s}.{r}" for s, r in unmanaged)
        raise RunError(f"Can't rebuild {node.plain_relation}: dropping it would also destroy {names}, which "
                       f"{'is' if len(unmanaged) == 1 else 'are'} not part of this run. Rebuild them together with "
                       f"`mini_dbt run --select {node.name}+`, or drop them yourself first.")
    cur.execute(f"DROP {RELKIND_WORDS[kind]} {node.relation} CASCADE")


def run_incremental(cur, node, sql):
    """Adds only the new rows. The model's SQL (with is_incremental() true) is run into a temporary
    table; rows whose unique_key already exists in the target are replaced, the rest are inserted."""
    tmp = quote_ident(f"{node.name}__mini_dbt_tmp")
    cur.execute(f"CREATE TEMP TABLE {tmp} ON COMMIT DROP AS {sql}")
    cur.execute(f"SELECT * FROM {tmp} LIMIT 0")
    columns = [d[0] for d in cur.description]
    replaced = 0
    if node.unique_key:
        missing = [k for k in node.unique_key if k not in columns]
        if missing:
            raise RunError(f"unique_key {', '.join(missing)} isn't a column in the model's output ({', '.join(columns)})")
        cond = " AND ".join(f"t.{quote_ident(k)} = s.{quote_ident(k)}" for k in node.unique_key)
        cur.execute(f"DELETE FROM {node.relation} t USING {tmp} s WHERE {cond}")
        replaced = cur.rowcount
    col_list = ", ".join(quote_ident(c) for c in columns)
    cur.execute(f"INSERT INTO {node.relation} ({col_list}) SELECT {col_list} FROM {tmp}")
    inserted = cur.rowcount
    return f"INSERT {inserted}" + (f" ({replaced} replaced)" if replaced else ""), inserted


def build_node(cur, manifest, node, allowed, full_refresh):
    """Builds one model. Returns (what happened, rows)."""
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {quote_ident(node.schema)}")
    kind = relation_kind(cur, node.schema, node.name)
    materialized = node.materialized

    if materialized == "incremental":
        if kind == "r" and not full_refresh:
            return run_incremental(cur, node, compile_node(manifest, node, incremental=True).strip().rstrip(";"))
        materialized = "table"  # the first run (or a full refresh) builds everything

    sql = compile_node(manifest, node, incremental=False).strip().rstrip(";")
    drop_existing(cur, node, kind, allowed)
    if materialized == "table":
        cur.execute(f"CREATE TABLE {node.relation} AS {sql}")
        return f"SELECT {cur.rowcount}", cur.rowcount
    cur.execute(f"CREATE VIEW {node.relation} AS {sql}")
    return "CREATE VIEW", None


def run_models(manifest, conn, names, full_refresh=False, out=print):
    """Builds the named models in dependency order. A model that fails is rolled back, and everything
    downstream of it is skipped. Independent models carry on."""
    order = manifest.dag.ordered(names)
    allowed = {(manifest.nodes[n].schema, n) for n in order}
    broken, results = set(), []
    width = max((len(manifest.nodes[n].plain_relation) for n in order), default=0)

    for position, name in enumerate(order, start=1):
        node = manifest.nodes[name]
        label = f"{position} of {len(order)}"
        kind = node.materialized
        dots = "." * (width - len(node.plain_relation) + 3)

        blocked_by = [p for p in manifest.dag.parents[name] if p in broken]
        if blocked_by:
            broken.add(name)
            results.append(Result(name, "skipped", f"upstream failed: {', '.join(blocked_by)}"))
            out(f"{label} SKIP  {kind:<11} {node.plain_relation} {dots} [upstream failed: {', '.join(blocked_by)}]")
            continue

        started = time.monotonic()
        try:
            with conn.cursor() as cur:
                what, rows = build_node(cur, manifest, node, allowed, full_refresh)
            conn.commit()
        except (psycopg2.Error, RunError, ParseError) as e:
            conn.rollback()
            broken.add(name)
            message = str(e).strip().splitlines()[0] if isinstance(e, psycopg2.Error) else str(e)
            if kind == "incremental" and isinstance(e, (psycopg2.errors.UndefinedColumn, psycopg2.errors.DatatypeMismatch)):
                message += " (if you changed this model's columns, rebuild it with --full-refresh)"
            seconds = time.monotonic() - started
            results.append(Result(name, "error", message, seconds))
            out(f"{label} ERROR {kind:<11} {node.plain_relation} {dots} [{message}]")
            continue
        seconds = time.monotonic() - started
        results.append(Result(name, "success", what, seconds, rows))
        out(f"{label} OK    {kind:<11} {node.plain_relation} {dots} [{what} in {seconds:.2f}s]")
    return results


def summarize(results):
    count = lambda status: sum(1 for r in results if r.status == status)
    return f"PASS={count('success')} ERROR={count('error')} SKIP={count('skipped')} TOTAL={len(results)}"

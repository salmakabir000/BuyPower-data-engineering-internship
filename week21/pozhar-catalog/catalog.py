#!/usr/bin/env python3
"""
catalog.py - a small metadata catalog for your Postgres warehouse.

    python3 catalog.py scan                                   read the warehouse's tables and columns into the catalog
    python3 catalog.py lineage --dbt-target <target dir>      read lineage from mini_dbt's compiled SQL
    python3 catalog.py lineage --sql-dir <folder>             ...or from any folder of .sql files
    python3 catalog.py refresh --dbt-target <target dir>      scan, then read lineage (the usual command)
    python3 catalog.py status                                 what the catalog currently holds
    python3 catalog.py serve                                  start the API and the web pages (http://127.0.0.1:8000)

The database comes from --dsn or the PG_CONN environment variable, for example
    export PG_CONN=postgresql://postgres:password@localhost:5432/postgres

API (interactive docs at /docs):
    GET /tables                          every table and view, with row counts
    GET /tables/{schema}/{name}          one table: columns, comments, descriptions, how each column is computed
    GET /search?q=customer               fuzzy search over table and column names
    GET /lineage/{schema}/{name}         direct upstream and downstream tables
    GET /lineage/{schema}/{name}/full    the whole tree, transitively (?direction=upstream|downstream|both)
    GET /lineage/{schema}/{name}/columns column-level lineage (which columns each column comes from)
Web pages:  /  (all tables),  /ui/tables/{schema}/{name}  (detail + lineage),  /ui/search?q=...
"""

import argparse
import os
import sys
from pathlib import Path
from typing import Literal, Optional
from urllib.parse import quote

import psycopg2
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates

import graph
import lineage
import scanner
import store
from search import search as fuzzy_search

HERE = Path(__file__).parent


# ---------------------------------------------------------------- the web service

def create_app(dsn):
    app = FastAPI(title="Metadata catalog", version="1.0",
                  description="What tables exist, what their columns mean, and what depends on what.")
    templates = Jinja2Templates(directory=str(HERE / "templates"))
    templates.env.filters["intcomma"] = lambda value: f"{value:,}" if value is not None else "?"
    templates.env.globals["table_url"] = lambda schema, name: f"/ui/tables/{quote(schema, safe='')}/{quote(name, safe='')}"

    def get_conn():
        conn = store.connect(dsn)
        try:
            yield conn
        finally:
            conn.close()

    @app.exception_handler(psycopg2.Error)
    def database_error(request, exc):
        hint = " Has the catalog been filled yet? Run: python3 catalog.py refresh --dbt-target <dir>" \
            if isinstance(exc, psycopg2.errors.UndefinedTable) else ""
        return JSONResponse(status_code=503, content={"detail": f"Database problem: {str(exc).strip().splitlines()[0]}.{hint}"})

    # ---- helpers

    def known(conn, schema, name):
        """A table is known if it was scanned, or if some model's lineage mentions it."""
        if store.get_table(conn, schema, name):
            return True
        return any((schema, name) in (up, down) for up, down in store.table_edges(conn))

    def require(conn, schema, name):
        if not known(conn, schema, name):
            raise HTTPException(status_code=404, detail=f"The catalog has no table {schema}.{name}")

    def describe(facts, key):
        fact = facts.get(key)
        return {"schema": key[0], "name": key[1], "in_catalog": fact is not None,
                "type": fact["type"] if fact else None, "row_count": fact["row_count"] if fact else None}

    def annotate(node, facts):
        node.update({k: v for k, v in describe(facts, (node["schema"], node["name"])).items() if k not in ("schema", "name")})
        for child in node.get("children", []):
            annotate(child, facts)
        return node

    def column_lineage_for(conn, schema, name):
        found = store.column_edges(conn, schema, name)
        comes_from, used_by = {}, {}
        for r in found["upstream"]:
            comes_from.setdefault(r["column"], []).append({"schema": r["schema"], "table": r["table"], "column": r["source_column"]})
        for r in found["downstream"]:
            used_by.setdefault(r["column"], []).append({"schema": r["schema"], "table": r["table"], "column": r["used_by_column"]})
        return comes_from, used_by

    # ---- JSON API

    @app.get("/tables", summary="Every table and view, with row counts")
    def list_tables(schema: Optional[str] = None, conn=Depends(get_conn)):
        tables = store.list_tables(conn, schema)
        return {"count": len(tables), "tables": tables}

    @app.get("/tables/{schema}/{name}", summary="One table in detail, including its columns")
    def table_detail(schema: str, name: str, conn=Depends(get_conn)):
        table = store.get_table(conn, schema, name)
        if table is None:
            raise HTTPException(status_code=404, detail=f"The catalog has no table {schema}.{name}")
        comes_from, used_by = column_lineage_for(conn, schema, name)
        for column in table["columns"]:
            column["comes_from"] = comes_from.get(column["name"], [])
            column["used_by"] = used_by.get(column["name"], [])
        facts, edges = store.table_facts(conn), store.table_edges(conn)
        up, down = lineage.neighbours(edges, (schema, name))
        table["upstream"] = [describe(facts, k) for k in up]
        table["downstream"] = [describe(facts, k) for k in down]
        return table

    @app.get("/search", summary="Fuzzy search over table and column names")
    def search_endpoint(q: str = Query(..., min_length=1, description="what to look for; partial words and small typos are fine"),
                        limit: int = Query(50, ge=1, le=500), kind: Optional[Literal["table", "column"]] = None,
                        in_descriptions: bool = False, conn=Depends(get_conn)):
        results = fuzzy_search(store.list_tables(conn), store.all_columns(conn), q, limit=limit, kind=kind,
                               in_descriptions=in_descriptions)
        return {"query": q, "count": len(results), "results": results}

    @app.get("/lineage/{schema}/{name}", summary="Direct upstream and downstream of a table")
    def direct_lineage(schema: str, name: str, conn=Depends(get_conn)):
        require(conn, schema, name)
        facts, edges = store.table_facts(conn), store.table_edges(conn)
        up, down = lineage.neighbours(edges, (schema, name))
        return {"table": {"schema": schema, "name": name}, "upstream": [describe(facts, k) for k in up],
                "downstream": [describe(facts, k) for k in down]}

    @app.get("/lineage/{schema}/{name}/full", summary="The full lineage tree, transitively")
    def full_lineage(schema: str, name: str, direction: Literal["upstream", "downstream", "both"] = "upstream",
                     max_depth: Optional[int] = Query(None, ge=1), conn=Depends(get_conn)):
        require(conn, schema, name)
        facts, edges = store.table_facts(conn), store.table_edges(conn)
        key = (schema, name)
        result = {"table": {"schema": schema, "name": name}}
        for side in (["upstream", "downstream"] if direction == "both" else [direction]):
            result[side] = annotate(lineage.tree(edges, key, side, max_depth), facts)
        return result

    @app.get("/lineage/{schema}/{name}/columns", summary="Column-level lineage of a table")
    def column_level(schema: str, name: str, conn=Depends(get_conn)):
        table = store.get_table(conn, schema, name)
        if table is None:
            raise HTTPException(status_code=404, detail=f"The catalog has no table {schema}.{name}")
        comes_from, used_by = column_lineage_for(conn, schema, name)
        return {"table": {"schema": schema, "name": name},
                "columns": [{"name": c["name"], "transformation": c["transformation"], "definition": c["definition"],
                             "comes_from": comes_from.get(c["name"], []), "used_by": used_by.get(c["name"], [])}
                            for c in table["columns"]]}

    # ---- web pages

    def page(request, template, status_code=200, **context):
        return templates.TemplateResponse(request, template, context, status_code=status_code)

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    def index(request: Request, conn=Depends(get_conn)):
        tables = store.list_tables(conn)
        groups = {}
        for t in tables:
            groups.setdefault(t["schema"], []).append(t)
        return page(request, "index.html", groups=groups, total=len(tables))

    @app.get("/ui/search", response_class=HTMLResponse, include_in_schema=False)
    def search_page(request: Request, q: str = "", conn=Depends(get_conn)):
        results = fuzzy_search(store.list_tables(conn), store.all_columns(conn), q, limit=100) if q.strip() else []
        return page(request, "search.html", q=q, results=results)

    @app.get("/ui/tables/{schema}/{name}", response_class=HTMLResponse, include_in_schema=False)
    def table_page(request: Request, schema: str, name: str, conn=Depends(get_conn)):
        if not known(conn, schema, name):
            return page(request, "message.html", status_code=404, title="Table not found",
                        message=f"The catalog has no table called {schema}.{name}. It may not have been scanned yet.")
        table = store.get_table(conn, schema, name)
        facts, edges = store.table_facts(conn), store.table_edges(conn)
        key = (schema, name)
        up, down = lineage.neighbours(edges, key)
        comes_from, used_by = column_lineage_for(conn, schema, name)

        related = {key} | {k for k, _ in lineage.reachable(edges, key, "upstream")} | \
                  {k for k, _ in lineage.reachable(edges, key, "downstream")}
        nodes = {k: {"label": k[1], "sublabel": k[0], "kind": facts[k]["type"] if k in facts else "missing",
                     "href": f"/ui/tables/{quote(k[0], safe='')}/{quote(k[1], safe='')}"} for k in related}
        svg = graph.render(nodes, [e for e in edges if e[0] in related and e[1] in related], focus=key) if len(related) > 1 else ""
        return page(request, "table.html", schema=schema, name=name, table=table, upstream=up, downstream=down,
                    comes_from=comes_from, used_by=used_by, svg=svg, facts=facts)

    return app


# ---------------------------------------------------------------- the command line

def get_dsn(args):
    dsn = args.dsn or os.environ.get("PG_CONN")
    if not dsn:
        raise SystemExit("No database given. Set PG_CONN (export PG_CONN=postgresql://user:password@localhost:5432/dbname) or use --dsn.")
    return dsn


def open_catalog(args):
    try:
        conn = store.connect(get_dsn(args))
    except psycopg2.Error as e:
        raise SystemExit(f"Couldn't connect to the database: {str(e).strip()}\nIs Postgres running? Try: sudo docker start pg-cdc")
    store.ensure_schema(conn)
    return conn


def run_scan(conn, args, out):
    scanner.scan(conn, schemas=args.schemas, exclude_schemas=args.exclude_schemas or (), exact_counts=not args.estimate_counts,
                 count_timeout_ms=int(args.count_timeout * 1000), out=out)


def run_lineage(conn, args, out):
    try:
        if args.dbt_target:
            models, label = lineage.load_dbt_target(args.dbt_target)
        else:
            models, label = lineage.load_sql_dir(args.sql_dir, args.schema)
    except lineage.LineageError as e:
        raise SystemExit(f"Error: {e}")
    report = lineage.ingest(conn, models, label, default_schema=args.default_schema, column_level=not args.no_column_lineage, out=out)
    return 1 if report.problems else 0


def run_status(conn, out):
    c = store.counts(conn)
    out(f"The catalog holds {c['tables']} tables and views ({c['columns']} columns), "
        f"{c['table_edges']} table-level and {c['column_edges']} column-level lineage edges.")
    for r in store.rows(conn, "SELECT schema_name, count(*) AS n, max(scanned_at) AS last FROM catalog.tables GROUP BY 1 ORDER BY 1"):
        out(f"  {r['schema_name']:30} {r['n']:>3} tables/views   (last scanned {r['last']:%Y-%m-%d %H:%M})")
    for r in store.rows(conn, "SELECT source, count(*) AS n FROM catalog.lineage GROUP BY 1 ORDER BY 1"):
        out(f"  lineage from {r['source']}: {r['n']} edges")


def add_scan_options(p):
    p.add_argument("--schemas", nargs="+", metavar="SCHEMA", help="only scan these schemas (default: all of them)")
    p.add_argument("--exclude-schemas", nargs="+", metavar="SCHEMA", help="leave these schemas out")
    p.add_argument("--estimate-counts", action="store_true", help="use Postgres's row estimates instead of counting (faster)")
    p.add_argument("--count-timeout", type=float, default=15, metavar="SECONDS", help="give up on a slow count after this long (default 15)")


def add_lineage_options(p):
    where = p.add_mutually_exclusive_group(required=True)
    where.add_argument("--dbt-target", metavar="DIR", help="the target/ folder written by `mini_dbt compile`")
    where.add_argument("--sql-dir", metavar="DIR", help="a folder of .sql files (customers.sql defines the table customers)")
    p.add_argument("--schema", default="public", help="with --sql-dir: the schema the files' tables live in (default public)")
    p.add_argument("--default-schema", default="public", help="schema for table names written without one (default public)")
    p.add_argument("--no-column-lineage", action="store_true", help="table-level lineage only")


def build_parser():
    def common():
        c = argparse.ArgumentParser(add_help=False)
        c.add_argument("--dsn", default=argparse.SUPPRESS, help="database connection string (default: $PG_CONN)")
        return c

    parser = argparse.ArgumentParser(prog="catalog", description="A small metadata catalog for Postgres.", parents=[common()])
    parser.set_defaults(dsn=None)
    sub = parser.add_subparsers(dest="command", required=True)
    add_scan_options(sub.add_parser("scan", parents=[common()], help="read the warehouse's tables and columns"))
    add_lineage_options(sub.add_parser("lineage", parents=[common()], help="read lineage from SQL"))
    refresh = sub.add_parser("refresh", parents=[common()], help="scan, then read lineage")
    add_scan_options(refresh)
    add_lineage_options(refresh)
    sub.add_parser("status", parents=[common()], help="show what the catalog holds")
    serve = sub.add_parser("serve", parents=[common()], help="start the API and web pages")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)
    return parser


def main(argv=None, out=print):
    args = build_parser().parse_args(argv)
    if args.command == "serve":
        import uvicorn

        dsn = get_dsn(args)
        store.ensure_schema(open_catalog(args))
        out(f"Serving the catalog at http://{args.host}:{args.port}  (API docs at /docs). Ctrl+C to stop.")
        uvicorn.run(create_app(dsn), host=args.host, port=args.port, log_level="warning")
        return 0
    conn = open_catalog(args)
    try:
        if args.command == "scan":
            run_scan(conn, args, out)
        elif args.command == "lineage":
            return run_lineage(conn, args, out)
        elif args.command == "refresh":
            run_scan(conn, args, out)
            return run_lineage(conn, args, out)
        else:
            run_status(conn, out)
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())

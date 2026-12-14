"""
Tests for the metadata catalog. The database tests need a THROWAWAY Postgres database:

    sudo docker exec -it pg-cdc psql -U postgres -c "CREATE DATABASE catalog_test;"
    export PG_CONN=postgresql://postgres:password@localhost:5432/catalog_test
    python3 -m unittest test_catalog -v

WARNING: they DROP the public schema and the dev_analytics_* schemas of that database, and rebuild a small
warehouse in it, so they refuse to run unless the database name contains "test".
"""

import contextlib
import io
import json
import os
import re
import socket
import tempfile
import threading
import time
import unittest
import urllib.request
import warnings
from pathlib import Path

import psycopg2
from psycopg2.extensions import parse_dsn

warnings.filterwarnings("ignore", message=".*httpx.*")
from fastapi.testclient import TestClient  # noqa: E402

import catalog  # noqa: E402
import graph  # noqa: E402
import lineage  # noqa: E402
import scanner  # noqa: E402
import search  # noqa: E402
import store  # noqa: E402

HERE = Path(__file__).parent
SNAPSHOT = HERE / "sample_dbt_target"
EXAMPLES = HERE / "sql_examples"
REPLICA_SQL = (HERE / "warehouse_replica.sql").read_text()
PG_CONN = os.environ.get("PG_CONN")
SAFE = bool(PG_CONN and "test" in parse_dsn(PG_CONN).get("dbname", ""))
NEEDS_DB = unittest.skipUnless(SAFE, 'set PG_CONN to a database whose name contains "test"')


def model(sql, name="m", schema="public"):
    return lineage.Model(schema, name, sql, f"{name}.sql")


def tables_read(sql, default="public"):
    query, _ = lineage.parse_query(model(sql))
    return [f"{s}.{t}" for s, t in lineage.upstream_tables(query, default)]


# ======================================================================= table-level lineage

class TableLineageTests(unittest.TestCase):
    def test_single_table_from(self):
        self.assertEqual(tables_read("SELECT id, name FROM customers"), ["public.customers"])

    def test_multiple_joins(self):
        sql = """SELECT * FROM orders o JOIN customers c ON c.id = o.cid
                 LEFT JOIN products p ON p.id = o.pid JOIN sales.regions r ON r.id = c.rid"""
        self.assertEqual(tables_read(sql), ["public.orders", "public.customers", "public.products", "sales.regions"])

    def test_ctes_are_not_tables(self):
        sql = """WITH big AS (SELECT * FROM orders WHERE total > 100), vip AS (SELECT * FROM customers WHERE vip)
                 SELECT * FROM big JOIN vip ON vip.id = big.cid"""
        found = tables_read(sql)
        self.assertEqual(sorted(found), ["public.customers", "public.orders"])
        self.assertNotIn("public.big", found)
        self.assertNotIn("public.vip", found)

    def test_a_cte_that_shares_a_real_tables_name_is_still_a_cte(self):
        self.assertEqual(tables_read("WITH orders AS (SELECT * FROM raw_orders) SELECT * FROM orders"), ["public.raw_orders"])

    def test_ctes_reading_earlier_ctes(self):
        sql = "WITH a AS (SELECT * FROM t1), b AS (SELECT * FROM a JOIN t2 ON a.x = t2.x) SELECT * FROM b"
        self.assertEqual(sorted(tables_read(sql)), ["public.t1", "public.t2"])

    def test_subqueries_and_unions(self):
        sql = """SELECT id FROM a WHERE id IN (SELECT id FROM b)
                 UNION ALL SELECT id FROM (SELECT id FROM c) x
                 UNION SELECT (SELECT max(id) FROM d)"""
        self.assertEqual(sorted(tables_read(sql)), ["public.a", "public.b", "public.c", "public.d"])

    def test_names_keep_their_schema_and_case_rules(self):
        found = tables_read('SELECT * FROM "Sales"."Order Items" i JOIN SALES.Refunds r ON r.i = i.id')
        self.assertEqual(found, ["Sales.Order Items", "sales.refunds"])      # quoted names keep case; unquoted fold to lower

    def test_names_written_without_a_schema_use_the_default(self):
        self.assertEqual(tables_read("SELECT * FROM customers", default="sales"), ["sales.customers"])

    def test_table_functions_are_not_tables(self):
        self.assertEqual(tables_read("SELECT g FROM generate_series(1, 3) AS g JOIN t ON t.id = g"), ["public.t"])

    def test_a_create_statement_names_the_table_it_defines(self):
        query, downstream = lineage.parse_query(model("CREATE VIEW Reporting.V AS SELECT * FROM a"))
        self.assertEqual(downstream, ("reporting", "v"))
        self.assertEqual(lineage.upstream_tables(query), [("public", "a")])

    def test_a_model_reading_itself_is_not_lineage(self):
        edges, problems = lineage.table_edges([model("SELECT * FROM m JOIN other ON true", name="m")])
        self.assertEqual(edges, [(("public", "other"), ("public", "m"))])
        self.assertEqual(problems, [])

    def test_unusable_files_are_reported_not_fatal(self):
        edges, problems = lineage.table_edges([model("SELECT * FROM a", name="good"), model("SELEC FROM", name="bad"),
                                               model("SELECT {{ ref('x') }}", name="templated"), model("", name="empty")])
        self.assertEqual(edges, [(("public", "a"), ("public", "good"))])
        self.assertEqual(len(problems), 3)
        self.assertTrue(any("bad.sql" in p and "couldn't parse" in p for p in problems))
        self.assertTrue(any("mini_dbt compile" in p for p in problems))


# ======================================================================= column-level lineage

SCHEMA = {"sales": {"customers": {"id": "integer", "name": "text", "email": "text"},
                    "suppliers": {"id": "integer", "name": "text", "email": "text"},
                    "orders": {"id": "integer", "customer_id": "integer", "amount": "numeric"}}}


def trace(sql, schema=SCHEMA):
    columns, problems = lineage.column_lineage(model(sql), schema)
    return {c.column: (c.transformation, [f"{t}.{col}" for _, t, col in c.sources]) for c in columns}, problems


class ColumnLineageTests(unittest.TestCase):
    def test_direct_columns_keep_their_source(self):
        got, problems = trace("SELECT c.id AS customer_id, c.name FROM sales.customers AS c")
        self.assertEqual(got, {"customer_id": ("direct", ["customers.id"]), "name": ("direct", ["customers.name"])})
        self.assertEqual(problems, [])

    def test_a_column_built_from_two_columns_comes_from_both(self):
        got, _ = trace("SELECT COALESCE(c.name, c.email) AS label FROM sales.customers c")
        self.assertEqual(got["label"], ("derived", ["customers.email", "customers.name"]))      # sources come in a stable, sorted order

    def test_columns_with_no_source_column_are_computed(self):
        got, _ = trace("SELECT count(*) AS n, 1 AS one FROM sales.orders")
        self.assertEqual(got, {"n": ("computed", []), "one": ("computed", [])})

    def test_a_column_is_only_direct_if_it_is_copied_at_every_step(self):
        sql = """WITH t AS (SELECT customer_id, sum(amount) AS total FROM sales.orders GROUP BY 1)
                 SELECT t.total, t.customer_id FROM t"""
        got, _ = trace(sql)
        self.assertEqual(got["total"], ("derived", ["orders.amount"]))      # summed inside the CTE, so not 'direct'
        self.assertEqual(got["customer_id"], ("direct", ["orders.customer_id"]))

    def test_tracing_goes_through_joins_and_chained_ctes(self):
        sql = """WITH a AS (SELECT id AS order_id, customer_id FROM sales.orders),
                      b AS (SELECT a.order_id, c.name AS who FROM a JOIN sales.customers c ON c.id = a.customer_id)
                 SELECT b.order_id, b.who FROM b"""
        got, problems = trace(sql)
        self.assertEqual(got, {"order_id": ("direct", ["orders.id"]), "who": ("direct", ["customers.name"])})
        self.assertEqual(problems, [])

    def test_star_is_expanded_when_the_columns_are_known(self):
        got, _ = trace("SELECT * FROM sales.customers")
        self.assertEqual(set(got), {"id", "name", "email"})
        self.assertEqual(got["email"], ("direct", ["customers.email"]))

    def test_a_union_comes_from_both_sides(self):
        got, _ = trace("SELECT name FROM sales.customers UNION ALL SELECT name FROM sales.suppliers")
        self.assertEqual(sorted(got["name"][1]), ["customers.name", "suppliers.name"])

    def test_columns_that_cannot_be_traced_are_reported_not_guessed(self):
        got, problems = trace("SELECT mystery FROM sales.customers c JOIN sales.suppliers s ON s.id = c.id")
        self.assertEqual(got, {})
        self.assertEqual(len(problems), 1)
        self.assertIn("mystery", problems[0])

    def test_star_over_unknown_tables_does_not_crash(self):
        got, problems = trace("SELECT * FROM somewhere.unknown")
        self.assertEqual(got, {})


# ======================================================================= walking the graph

class GraphWalkTests(unittest.TestCase):
    #   a -> b -> d -> e        a -> c -> d        (every table is a (schema, name) pair, like in the catalog)
    @staticmethod
    def k(name):
        return ("s", name)

    def setUp(self):
        self.EDGES = [(self.k(u), self.k(d)) for u, d in [("a", "b"), ("a", "c"), ("b", "d"), ("c", "d"), ("d", "e")]]

    def names(self, keys):
        return [key[1] for key in keys]

    def test_direct_neighbours(self):
        up, down = lineage.neighbours(self.EDGES, self.k("d"))
        self.assertEqual((self.names(up), self.names(down)), (["b", "c"], ["e"]))
        up, down = lineage.neighbours(self.EDGES, self.k("a"))
        self.assertEqual((self.names(up), self.names(down)), ([], ["b", "c"]))

    def test_everything_upstream_and_downstream_with_distances(self):
        flat = lambda found: [(key[1], depth) for key, depth in found]
        self.assertEqual(flat(lineage.reachable(self.EDGES, self.k("e"), "upstream")), [("d", 1), ("b", 2), ("c", 2), ("a", 3)])
        self.assertEqual(flat(lineage.reachable(self.EDGES, self.k("a"), "downstream")), [("b", 1), ("c", 1), ("d", 2), ("e", 3)])
        self.assertEqual(flat(lineage.reachable(self.EDGES, self.k("e"), "upstream", max_depth=2)), [("d", 1), ("b", 2), ("c", 2)])

    def test_the_tree_shows_a_table_under_every_route_to_it(self):
        t = lineage.tree(self.EDGES, self.k("e"))
        self.assertEqual(t["name"], "e")
        d = t["children"][0]
        self.assertEqual([c["name"] for c in d["children"]], ["b", "c"])
        self.assertEqual([[g["name"] for g in c["children"]] for c in d["children"]], [["a"], ["a"]])   # 'a' appears twice

    def test_cycles_are_safe(self):
        edges = [(self.k("x"), self.k("y")), (self.k("y"), self.k("z")), (self.k("z"), self.k("x"))]
        self.assertEqual(sorted(self.names(k for k, _ in lineage.reachable(edges, self.k("x"), "upstream"))), ["y", "z"])
        t = lineage.tree(edges, self.k("x"))
        deepest = t["children"][0]["children"][0]["children"][0]
        self.assertTrue(deepest.get("cycle"))

    def test_depth_limit_marks_where_the_tree_was_cut(self):
        t = lineage.tree(self.EDGES, self.k("e"), max_depth=1)
        self.assertEqual(len(t["children"]), 1)
        self.assertTrue(t["children"][0]["truncated"])


# ======================================================================= search

class SearchTests(unittest.TestCase):
    TABLES = [{"schema": "public", "name": n} for n in ("dim_actor", "fact_events", "customers", "dim_event_type", "orders")]
    COLUMNS = [{"schema": "public", "table": "dim_actor", "name": n} for n in ("actor_sk", "actor_id", "login")] + \
              [{"schema": "public", "table": "customers", "name": n} for n in ("customer_id", "customer_name", "email")] + \
              [{"schema": "public", "table": "dim_event_type", "name": "event_type_name", "description": "Name of the kind of event"}]

    def find(self, q, **kw):
        return [(r["table"], r["column"]) for r in search.search(self.TABLES, self.COLUMNS, q, **kw)]

    def test_partial_column_names_match(self):
        self.assertIn(("customers", "customer_name"), self.find("customer_na"))
        self.assertIn(("customers", "customer_id"), self.find("cust"))
        self.assertIn(("dim_actor", "actor_sk"), self.find("sk"))

    def test_partial_table_names_match(self):
        self.assertIn(("dim_actor", None), self.find("act"))

    def test_typos_still_match(self):
        self.assertIn(("customers", None), self.find("custmer"))
        self.assertIn(("dim_actor", "actor_sk"), self.find("actr"))

    def test_similar_but_different_names_do_not_match(self):
        self.assertNotIn(("fact_events", None), self.find("actor"))
        self.assertNotIn(("fact_events", None), self.find("actr"))          # close, but a different word: not a typo of it
        self.assertEqual(self.find("zzzzqq"), [])
        self.assertEqual(self.find(""), [])
        self.assertEqual(self.find("   "), [])

    def test_words_can_be_separated_by_spaces(self):
        self.assertIn(("dim_event_type", "event_type_name"), self.find("event type"))

    def test_better_matches_come_first(self):
        scores = [r["score"] for r in search.search(self.TABLES, self.COLUMNS, "actor")]
        self.assertEqual(scores, sorted(scores, reverse=True))
        self.assertEqual(search.search(self.TABLES, self.COLUMNS, "login")[0]["column"], "login")     # exact match first

    def test_kind_limit_and_descriptions(self):
        self.assertTrue(all(c is not None for _, c in self.find("actor", kind="column")))
        self.assertTrue(all(c is None for _, c in self.find("actor", kind="table")))
        self.assertEqual(len(self.find("a", limit=2)), 2)
        self.assertEqual(self.find("kind of event"), [])
        self.assertIn(("dim_event_type", "event_type_name"), self.find("kind of event", in_descriptions=True))


# ======================================================================= drawing the graph

class GraphDrawingTests(unittest.TestCase):
    def test_an_arrow_that_skips_a_column_is_routed_around_the_boxes_in_it(self):
        edges = [("a", "b"), ("b", "c"), ("c", "d"), ("a", "d")]
        g = graph.layout({"a", "b", "c", "d"}, edges)
        self.assertEqual(len(set(g["positions"].values())), len(g["positions"]), "two boxes or stepping stones overlap")
        routes = {(u, d): chain for u, d, chain in g["routes"]}
        self.assertEqual(len(routes[("a", "d")]), 2)                        # one stepping stone per column it crosses
        self.assertEqual(routes[("a", "b")], [])
        self.assertLess(g["layer"]["a"], g["layer"]["b"])
        self.assertLess(g["layer"]["c"], g["layer"]["d"])

    def test_a_table_with_nothing_upstream_sits_next_to_its_first_reader(self):
        g = graph.layout({"raw", "x", "y", "z"}, [("x", "y"), ("y", "z"), ("raw", "z")])
        self.assertEqual(g["layer"]["raw"], g["layer"]["z"] - 1)

    def test_cycles_and_lonely_nodes_do_not_hang(self):
        g = graph.layout({"p", "q", "alone"}, [("p", "q"), ("q", "p")])
        self.assertEqual(len(g["positions"]), 3)
        self.assertIn("<svg", graph.render({"alone": {"label": "alone", "kind": "table", "href": None}}, []))

    def test_the_picture_is_safe_and_clickable(self):
        nodes = {"a": {"label": "<script>x</script>", "sublabel": "s&p", "kind": "view", "href": "/ui/tables/s/a?x=1&y=2"},
                 "b": {"label": "b", "sublabel": "s", "kind": "missing", "href": None}}
        svg = graph.render(nodes, [("a", "b")], focus="a")
        self.assertNotIn("<script>", svg)
        self.assertIn("&lt;script&gt;", svg)
        self.assertIn('href="/ui/tables/s/a?x=1&amp;y=2"', svg)
        self.assertIn('stroke-width="3.5"', svg)                             # the focused table is outlined
        self.assertIn("stroke-dasharray", svg)                               # a missing table is dashed


# ======================================================================= scanner helpers

class TypeFormattingTests(unittest.TestCase):
    def test_types_read_like_sql(self):
        f = scanner.format_type
        self.assertEqual(f("integer", "int4", None, 32, 0), "integer")
        self.assertEqual(f("character varying", "varchar", 30, None, None), "character varying(30)")
        self.assertEqual(f("character varying", "varchar", None, None, None), "character varying")
        self.assertEqual(f("numeric", "numeric", None, 12, 2), "numeric(12,2)")
        self.assertEqual(f("numeric", "numeric", None, None, None), "numeric")
        self.assertEqual(f("ARRAY", "_int4", None, None, None), "int4[]")
        self.assertEqual(f("USER-DEFINED", "mood", None, None, None), "mood")
        self.assertEqual(f("timestamp with time zone", "timestamptz", None, None, None), "timestamp with time zone")


# ======================================================================= database tests

def exec_sql(conn, sql_text):
    with conn.cursor() as cur:
        cur.execute(sql_text)


@NEEDS_DB
class WarehouseCase(unittest.TestCase):
    """Builds a small warehouse: the 5 star-schema tables in public, plus the 13 mini_dbt models (built from the
    compiled SQL in sample_dbt_target, exactly as mini_dbt would), then an empty catalog."""

    def setUp(self):
        self.conn = psycopg2.connect(PG_CONN)
        self.conn.autocommit = True
        exec_sql(self.conn, "DROP SCHEMA IF EXISTS catalog, dev_analytics_staging, dev_analytics_marts CASCADE")
        exec_sql(self.conn, "DROP SCHEMA public CASCADE; CREATE SCHEMA public")
        exec_sql(self.conn, REPLICA_SQL)
        self.manifest = json.loads((SNAPSHOT / "manifest.json").read_text())
        for schema in ("dev_analytics_staging", "dev_analytics_marts"):
            exec_sql(self.conn, f'CREATE SCHEMA "{schema}"')
        for name in self.manifest["run_order"]:
            node = self.manifest["nodes"][name]
            sql_text = (SNAPSHOT / "compiled" / self.manifest["project"] / node["path"]).read_text().strip().rstrip(";")
            kind = "VIEW" if node["materialized"] == "view" else "TABLE"
            exec_sql(self.conn, f'CREATE {kind} "{node["schema"]}"."{name}" AS {sql_text}')
        self.conn.autocommit = False
        self.cat = psycopg2.connect(PG_CONN)
        store.ensure_schema(self.cat)
        self.addCleanup(self.conn.close)
        self.addCleanup(self.cat.close)
        self.lines = []

    def scan(self, **kw):
        return scanner.scan(self.cat, out=self.lines.append, **kw)

    def ingest(self):
        models, label = lineage.load_dbt_target(SNAPSHOT)
        return lineage.ingest(self.cat, models, label, out=self.lines.append)

    def q(self, sql_text, args=None):
        return store.rows(self.cat, sql_text, args)

    def sql(self, sql_text):
        self.conn.autocommit = True
        exec_sql(self.conn, sql_text)

    def client(self):
        return TestClient(catalog.create_app(PG_CONN))


class ScannerTests(WarehouseCase):
    def ground_truth(self):
        """What Postgres itself says, read from pg_catalog (the scanner reads information_schema)."""
        self.conn.autocommit = True
        with self.conn.cursor() as cur:
            cur.execute("""
                SELECT n.nspname, c.relname, CASE c.relkind WHEN 'r' THEN 'table' ELSE 'view' END, a.attname, a.attnum,
                       format_type(a.atttypid, a.atttypmod), NOT a.attnotnull, pg_get_expr(d.adbin, d.adrelid)
                FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
                WHERE c.relkind IN ('r', 'v') AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'catalog')
                  AND n.nspname NOT LIKE 'pg\\_%' ORDER BY 1, 2, 5""")
            return cur.fetchall()

    def test_the_catalog_matches_postgres_for_every_table_view_and_column(self):
        self.scan()
        truth = self.ground_truth()
        want_tables = sorted({(s, t, k) for s, t, k, *_ in truth})
        got_tables = [(r["schema_name"], r["table_name"], r["table_type"]) for r in
                      self.q("SELECT schema_name, table_name, table_type FROM catalog.tables ORDER BY 1, 2")]
        self.assertEqual(sorted(got_tables), want_tables)       # sort both in Python: the database's own ordering depends on its collation
        self.assertGreaterEqual(len(got_tables), 10)
        got_columns = [(r["schema_name"], r["table_name"], r["table_type"], r["column_name"], r["ordinal_position"], r["data_type"],
                        r["is_nullable"], r["column_default"]) for r in self.q(
            "SELECT c.*, t.table_type FROM catalog.columns c JOIN catalog.tables t USING (schema_name, table_name) "
            "ORDER BY c.schema_name, c.table_name, c.ordinal_position")]
        # sort both in Python: pg_catalog's `name` type and the catalog's text columns follow different ordering rules
        by_position = lambda r: (r[0], r[1], r[4])
        self.assertEqual(sorted(map(tuple, got_columns), key=by_position), sorted(map(tuple, truth), key=by_position))
        self.assertGreater(len(truth), 90)

    def test_row_counts_are_exact(self):
        self.scan()
        counts = {(r["schema_name"], r["table_name"]): (r["row_count"], r["row_count_method"])
                  for r in self.q("SELECT schema_name, table_name, row_count, row_count_method FROM catalog.tables")}
        self.assertEqual(counts[("public", "fact_events")], (3000, "exact"))
        self.assertEqual(counts[("public", "dim_date")], (4018, "exact"))
        self.assertEqual(counts[("public", "dim_actor")], (50, "exact"))
        self.assertEqual(counts[("dev_analytics_marts", "top_actors")], (20, "exact"))
        for (schema, name), (count, _) in counts.items():
            self.assertEqual(count, self.q(f'SELECT count(*) AS n FROM "{schema}"."{name}"')[0]["n"], f"{schema}.{name}")

    def test_the_catalog_does_not_scan_itself_or_system_schemas(self):
        self.scan()
        schemas = {r["schema_name"] for r in self.q("SELECT DISTINCT schema_name FROM catalog.tables")}
        self.assertEqual(schemas, {"public", "dev_analytics_staging", "dev_analytics_marts"})

    def test_comments_are_captured(self):
        self.sql("COMMENT ON TABLE public.dim_repo IS 'Every repository we have seen'")
        self.sql("COMMENT ON COLUMN public.dim_repo.repo_name IS 'owner/project'")
        self.scan()
        table = store.get_table(self.cat, "public", "dim_repo")
        self.assertEqual(table["comment"], "Every repository we have seen")
        self.assertEqual({c["name"]: c["comment"] for c in table["columns"]}["repo_name"], "owner/project")

    def test_a_rescan_follows_changes_and_keeps_descriptions(self):
        self.scan()
        self.ingest()
        description = store.get_table(self.cat, "dev_analytics_marts", "top_actors")["description"]
        self.assertTrue(description)
        self.sql("CREATE TABLE public.brand_new (id integer)")
        self.sql("DROP VIEW dev_analytics_marts.top_repos")
        self.sql("ALTER TABLE public.dim_actor ADD COLUMN nickname text")
        result = self.scan()
        self.assertIsNotNone(store.get_table(self.cat, "public", "brand_new"))
        self.assertIsNone(store.get_table(self.cat, "dev_analytics_marts", "top_repos"))
        self.assertIn("dev_analytics_marts.top_repos", result.removed)
        self.assertIn("nickname", [c["name"] for c in store.get_table(self.cat, "public", "dim_actor")["columns"]])
        self.sql("ALTER TABLE public.dim_actor DROP COLUMN nickname")
        self.scan()
        self.assertNotIn("nickname", [c["name"] for c in store.get_table(self.cat, "public", "dim_actor")["columns"]])
        self.assertEqual(store.get_table(self.cat, "dev_analytics_marts", "top_actors")["description"], description)

    def test_a_scan_of_some_schemas_leaves_the_others_alone(self):
        self.scan()
        self.sql("DROP TABLE dev_analytics_marts.monthly_activity")
        self.sql("CREATE TABLE public.extra (id integer)")
        self.scan(schemas=["public"])
        self.assertIsNotNone(store.get_table(self.cat, "public", "extra"))
        self.assertIsNotNone(store.get_table(self.cat, "dev_analytics_marts", "monthly_activity"))   # not rescanned, so unchanged
        self.scan(schemas=["dev_analytics_marts"])
        self.assertIsNone(store.get_table(self.cat, "dev_analytics_marts", "monthly_activity"))
        self.scan(exclude_schemas=["public"])
        self.assertIsNotNone(store.get_table(self.cat, "public", "extra"))                           # excluded, so untouched
        self.assertEqual([c["name"] for c in store.get_table(self.cat, "public", "extra")["columns"]], ["id"])   # columns too

    def test_estimates_can_replace_counting(self):
        self.sql("ANALYZE")
        self.scan(exact_counts=False)
        row = self.q("SELECT row_count, row_count_method FROM catalog.tables WHERE table_name = 'fact_events'")[0]
        self.assertEqual((row["row_count_method"], row["row_count"]), ("estimate", 3000))
        view = self.q("SELECT row_count, row_count_method FROM catalog.tables WHERE table_name = 'top_actors'")[0]
        self.assertIsNone(view["row_count"])                                                         # a view has no estimate

    def test_a_count_that_takes_too_long_is_skipped_not_fatal(self):
        self.sql("CREATE VIEW public.slow_view AS SELECT pg_sleep(0.4)::text AS x")
        result = self.scan(count_timeout_ms=60)
        self.assertIn("public.slow_view", result.uncounted)
        self.assertIsNone(self.q("SELECT row_count FROM catalog.tables WHERE table_name = 'slow_view'")[0]["row_count"])
        self.assertEqual(self.q("SELECT row_count FROM catalog.tables WHERE table_name = 'fact_events'")[0]["row_count"], 3000)


# ======================================================================= lineage in the database

class LineageDbTests(WarehouseCase):
    def test_table_lineage_agrees_with_mini_dbts_own_dependency_graph(self):
        self.scan()
        self.ingest()
        got = {}
        for r in self.q("SELECT * FROM catalog.lineage"):
            got.setdefault(f"{r['downstream_schema']}.{r['downstream_table']}", set()).add(f"{r['upstream_schema']}.{r['upstream_table']}")
        nodes = self.manifest["nodes"]
        want = {node["relation"]: {nodes[m]["relation"] for m in node["depends_on_models"]} | set(node["depends_on_sources"])
                for node in nodes.values()}
        self.assertEqual(got, want)
        self.assertEqual(len(want), 13)

    def test_every_column_is_traced_and_the_tricky_ones_are_right(self):
        self.scan()
        report = self.ingest()
        self.assertEqual(report.problems, [])
        self.assertEqual(report.columns_traced, report.columns_total)
        self.assertGreater(report.columns_total, 70)
        cols = {(r["table_name"], r["column_name"]): r for r in self.q("SELECT * FROM catalog.columns")}
        self.assertEqual(cols[("stg_actors", "display_name")]["transformation"], "derived")
        self.assertEqual(cols[("stg_actors", "actor_sk")]["transformation"], "direct")
        self.assertEqual(cols[("actor_event_summary", "total_events")]["transformation"], "computed")
        self.assertEqual(cols[("actor_event_summary", "total_events")]["definition"], "COUNT(*)")

        def sources(table, column):
            return sorted(f"{r['upstream_table']}.{r['upstream_column']}" for r in self.q(
                "SELECT * FROM catalog.column_lineage WHERE downstream_table = %s AND downstream_column = %s", (table, column)))

        self.assertEqual(sources("stg_actors", "display_name"), ["dim_actor.display_name", "dim_actor.login"])
        self.assertEqual(sources("stg_repos", "owner"), ["dim_repo.repo_name"])
        self.assertEqual(sources("stg_dates", "full_date"), ["dim_date.date"])
        self.assertEqual(sources("event_type_mix", "share_pct"), ["daily_event_counts.events"])
        self.assertEqual(sources("monthly_activity", "avg_events_per_active_day"), ["daily_event_counts.event_date", "daily_event_counts.events"])
        self.assertEqual(sources("top_actors", "login"), ["actor_event_summary.login"])

    def test_descriptions_from_the_models_are_attached(self):
        self.scan()
        self.ingest()
        table = store.get_table(self.cat, "dev_analytics_marts", "top_actors")
        self.assertEqual(table["description"], self.manifest["nodes"]["top_actors"]["description"])
        documented = {c["name"]: c["description"] for c in table["columns"]}
        self.assertEqual(documented, self.manifest["nodes"]["top_actors"]["columns"])
        self.assertIsNone(store.get_table(self.cat, "public", "dim_actor")["description"])      # not a model: nothing to attach

    def test_ingesting_twice_changes_nothing_and_replaces_its_own_source_only(self):
        self.scan()
        self.ingest()
        first = store.counts(self.cat)
        self.ingest()
        self.assertEqual(store.counts(self.cat), first)
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "extra.sql").write_text("SELECT * FROM public.dim_actor")
            models, label = lineage.load_sql_dir(tmp, "public")
            lineage.ingest(self.cat, models, label, out=lambda s: None)
            self.assertEqual(store.counts(self.cat)["table_edges"], first["table_edges"] + 1)   # the mini_dbt edges are untouched
            Path(tmp, "extra.sql").write_text("SELECT * FROM public.dim_repo")
            models, label = lineage.load_sql_dir(tmp, "public")
            lineage.ingest(self.cat, models, label, out=lambda s: None)
            self.assertEqual(store.counts(self.cat)["table_edges"], first["table_edges"] + 1)   # ...and the old edge was replaced
            self.assertEqual(self.q("SELECT upstream_table FROM catalog.lineage WHERE downstream_table = 'extra'")[0]["upstream_table"], "dim_repo")

    def test_any_folder_of_sql_files_works_even_for_tables_that_do_not_exist(self):
        models, label = lineage.load_sql_dir(EXAMPLES, "reporting")
        report = lineage.ingest(self.cat, models, label, out=lambda s: None)
        edges = {(r["downstream_table"], r["upstream_schema"] + "." + r["upstream_table"]) for r in self.q("SELECT * FROM catalog.lineage")}
        self.assertIn(("customer_summary", "sales.customers"), edges)
        self.assertIn(("customer_summary", "sales.orders"), edges)
        self.assertNotIn(("customer_summary", "reporting.order_totals"), edges)                  # the CTE is not a table
        self.assertEqual({u for d, u in edges if d == "product_sales"},
                         {"sales.order_items", "sales.orders", "sales.products", "sales.customers", "sales.regions"})
        self.assertEqual({u for d, u in edges if d == "all_contacts"}, {"sales.customers", "sales.suppliers"})
        self.assertEqual(report.table_edges, 9)       # 2 + 5 + 2

    def test_a_bad_file_is_reported_and_the_good_ones_are_still_stored(self):
        self.scan()
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "good.sql").write_text("SELECT * FROM public.dim_actor")
            Path(tmp, "bad.sql").write_text("SELECT FROM WHERE")
            models, label = lineage.load_sql_dir(tmp, "public")
            report = lineage.ingest(self.cat, models, label, out=lambda s: None)
        self.assertEqual(report.table_edges, 1)
        self.assertEqual(len(report.problems), 1)
        self.assertIn("bad.sql", report.problems[0])

    def test_loading_problems_are_explained(self):
        for call, needle in ((lambda: lineage.load_dbt_target("/no/such/dir"), "mini_dbt compile"),
                             (lambda: lineage.load_sql_dir("/no/such/dir"), "doesn't exist")):
            with self.assertRaises(lineage.LineageError) as cm:
                call()
            self.assertIn(needle, str(cm.exception))
        with tempfile.TemporaryDirectory() as tmp, self.assertRaises(lineage.LineageError) as cm:
            lineage.load_sql_dir(tmp)
        self.assertIn("No .sql files", str(cm.exception))


# ======================================================================= the API

class ApiTests(WarehouseCase):
    def setUp(self):
        super().setUp()
        self.scan()
        self.ingest()
        self.c = self.client()

    def names(self, items):
        return sorted(f"{i['schema']}.{i['name']}" for i in items)

    def test_get_tables_lists_everything_with_row_counts(self):
        r = self.c.get("/tables")
        self.assertEqual(r.status_code, 200)
        body = r.json()
        self.assertEqual(body["count"], 18)
        by_name = {f"{t['schema']}.{t['name']}": t for t in body["tables"]}
        self.assertEqual(by_name["public.fact_events"]["row_count"], 3000)
        self.assertEqual(by_name["public.fact_events"]["type"], "table")
        self.assertEqual(by_name["dev_analytics_marts.top_actors"]["type"], "view")
        self.assertEqual(self.c.get("/tables?schema=public").json()["count"], 5)

    def test_get_one_table_includes_its_columns(self):
        r = self.c.get("/tables/public/fact_events")
        self.assertEqual(r.status_code, 200)
        t = r.json()
        self.assertEqual([c["name"] for c in t["columns"]], ["event_sk", "event_id", "event_type_sk", "actor_sk", "repo_sk", "date_sk", "created_at"])
        cols = {c["name"]: c for c in t["columns"]}
        self.assertEqual(cols["event_id"]["type"], "text")
        self.assertFalse(cols["event_id"]["nullable"])
        self.assertTrue(cols["actor_sk"]["nullable"])
        self.assertIn("nextval", cols["event_sk"]["default"])
        self.assertEqual(self.names(t["downstream"]), ["dev_analytics_staging.stg_events"])
        self.assertEqual(t["upstream"], [])

    def test_a_models_columns_say_where_they_come_from(self):
        t = self.c.get("/tables/dev_analytics_staging/stg_actors").json()
        cols = {c["name"]: c for c in t["columns"]}
        self.assertEqual(sorted(s["column"] for s in cols["display_name"]["comes_from"]), ["display_name", "login"])
        self.assertEqual(cols["display_name"]["transformation"], "derived")
        self.assertEqual(cols["login"]["description"], "GitHub username")
        self.assertEqual([s["table"] for s in cols["login"]["used_by"]], ["actor_event_summary"])

    def test_unknown_tables_are_404(self):
        for url in ("/tables/public/nope", "/lineage/public/nope", "/lineage/public/nope/full", "/lineage/public/nope/columns"):
            r = self.c.get(url)
            self.assertEqual(r.status_code, 404, url)
            self.assertIn("public.nope", r.json()["detail"])

    def test_search_finds_partial_column_names(self):
        results = self.c.get("/search", params={"q": "repo_"}).json()["results"]
        found = {(r["table"], r["column"]) for r in results}
        self.assertIn(("fact_events", "repo_sk"), found)
        self.assertIn(("dim_repo", "repo_id"), found)
        self.assertIn(("dim_repo", "repo_name"), found)
        created = self.c.get("/search?q=creat").json()["results"]
        self.assertIn("created_at", {r["column"] for r in created})

    def test_search_is_fuzzy_filterable_and_limited(self):
        self.assertIn("dim_actor", {r["table"] for r in self.c.get("/search?q=actr").json()["results"]})
        only_cols = self.c.get("/search?q=actor&kind=column").json()["results"]
        self.assertTrue(only_cols and all(r["kind"] == "column" for r in only_cols))
        self.assertEqual(len(self.c.get("/search?q=a&limit=3").json()["results"]), 3)
        self.assertEqual(self.c.get("/search?q=zzzzqq").json()["count"], 0)
        self.assertEqual(self.c.get("/search").status_code, 422)                 # q is required
        described = self.c.get("/search", params={"q": "GitHub username", "in_descriptions": "true"}).json()["results"]
        self.assertTrue(any(r["column"] == "login" for r in described))

    def test_direct_lineage(self):
        r = self.c.get("/lineage/dev_analytics_staging/stg_events").json()
        self.assertEqual(self.names(r["upstream"]), ["public.fact_events"])
        self.assertEqual(self.names(r["downstream"]), ["dev_analytics_marts.actor_event_summary", "dev_analytics_marts.daily_event_counts",
                                                        "dev_analytics_marts.events_incremental", "dev_analytics_marts.repo_activity"])
        self.assertTrue(all(i["in_catalog"] for i in r["upstream"] + r["downstream"]))

    def flatten(self, node):
        out = [f"{node['schema']}.{node['name']}"]
        for child in node.get("children", []):
            out += self.flatten(child)
        return out

    def test_full_upstream_tree(self):
        r = self.c.get("/lineage/dev_analytics_marts/top_repos/full").json()
        self.assertEqual(sorted(set(self.flatten(r["upstream"]))), [
            "dev_analytics_marts.repo_activity", "dev_analytics_marts.top_repos", "dev_analytics_staging.stg_events",
            "dev_analytics_staging.stg_repos", "public.dim_repo", "public.fact_events"])
        self.assertNotIn("downstream", r)
        leaf = r["upstream"]["children"][0]["children"][0]["children"][0]
        self.assertEqual((leaf["name"], leaf["type"], leaf["row_count"]), ("fact_events", "table", 3000))

    def test_the_full_tree_in_both_directions_or_with_a_depth_limit(self):
        both = self.c.get("/lineage/dev_analytics_marts/daily_event_counts/full?direction=both").json()
        self.assertEqual(sorted(c["name"] for c in both["downstream"]["children"]), ["event_type_mix", "monthly_activity"])
        self.assertIn("public.dim_date", self.flatten(both["upstream"]))
        shallow = self.c.get("/lineage/dev_analytics_marts/top_repos/full?max_depth=1").json()["upstream"]
        self.assertEqual([c["name"] for c in shallow["children"]], ["repo_activity"])
        self.assertTrue(shallow["children"][0]["truncated"])
        self.assertEqual(self.c.get("/lineage/dev_analytics_marts/top_repos/full?direction=sideways").status_code, 422)

    def test_column_level_lineage_endpoint(self):
        r = self.c.get("/lineage/dev_analytics_marts/daily_event_counts/columns").json()
        cols = {c["name"]: c for c in r["columns"]}
        self.assertEqual(cols["event_date"]["comes_from"], [{"schema": "dev_analytics_staging", "table": "stg_dates", "column": "full_date"}])
        self.assertEqual(cols["events"]["transformation"], "computed")
        self.assertEqual(cols["events"]["comes_from"], [])
        self.assertEqual({u["table"] for u in cols["events"]["used_by"]}, {"event_type_mix", "monthly_activity"})

    def test_tables_mentioned_only_in_lineage_are_flagged(self):
        models, label = lineage.load_sql_dir(EXAMPLES, "reporting")
        lineage.ingest(self.cat, models, label, out=lambda s: None)
        r = self.c.get("/lineage/reporting/customer_summary").json()
        self.assertEqual(sorted((i["name"], i["in_catalog"]) for i in r["upstream"]), [("customers", False), ("orders", False)])

    def test_the_openapi_docs_exist(self):
        self.assertEqual(self.c.get("/docs").status_code, 200)
        paths = self.c.get("/openapi.json").json()["paths"]
        for path in ("/tables", "/tables/{schema}/{name}", "/search", "/lineage/{schema}/{name}", "/lineage/{schema}/{name}/full"):
            self.assertIn(path, paths)


# ======================================================================= the web pages

class PageReader:
    def __init__(self, html):
        self.html = html
        self.links = re.findall(r'href="([^"]+)"', html)


class WebPageTests(WarehouseCase):
    def setUp(self):
        super().setUp()
        self.scan()
        self.ingest()
        self.c = self.client()

    def test_the_front_page_lists_every_table_and_links_to_it(self):
        r = self.c.get("/")
        self.assertEqual(r.status_code, 200)
        links = [l for l in PageReader(r.text).links if l.startswith("/ui/tables/")]
        self.assertEqual(len(set(links)), 18)
        for needle in ("dev_analytics_marts", "fact_events", "3,000", "4,018", "Search"):
            self.assertIn(needle, r.text)

    def test_a_table_page_shows_columns_and_the_lineage_sentence(self):
        r = self.c.get("/ui/tables/dev_analytics_marts/actor_event_summary")
        self.assertEqual(r.status_code, 200)
        text = re.sub(r"<[^>]+>", " ", r.text)
        text = re.sub(r"\s+", " ", text)
        self.assertIn("This table depends on: dev_analytics_staging.stg_actors , dev_analytics_staging.stg_events .", text)
        self.assertIn("These tables depend on this: dev_analytics_marts.top_actors .", text)
        for needle in ("total_events", "COUNT(*)", "computed", "derived", "Number of events the actor produced", "bigint", "timestamp with time zone"):
            self.assertIn(needle, r.text)
        links = PageReader(r.text).links
        self.assertIn("/ui/tables/dev_analytics_staging/stg_actors", links)
        self.assertEqual(r.text.count("<svg"), 1)

    def test_the_lineage_graph_is_there_and_clickable(self):
        html = self.c.get("/ui/tables/dev_analytics_marts/top_repos").text
        svg = re.search(r"<svg.*?</svg>", html, re.DOTALL).group(0)
        for name in ("top_repos", "repo_activity", "stg_events", "stg_repos", "fact_events", "dim_repo"):
            self.assertIn(f">{name}</text>", svg)
        self.assertEqual(len(re.findall(r'<a href="/ui/tables/', svg)), 6)

    def test_a_table_with_no_lineage_says_so_and_draws_no_graph(self):
        self.sql("CREATE TABLE public.orphan (id integer)")
        self.scan()
        html = self.c.get("/ui/tables/public/orphan").text
        self.assertIn("This table depends on:", html)
        self.assertIn("no other table", html)
        self.assertIn("No model reads from it", html)
        self.assertNotIn("<svg", html)

    def test_every_link_on_every_page_works(self):
        seen, queue = set(), ["/"]
        while queue:
            url = queue.pop()
            if url in seen:
                continue
            seen.add(url)
            r = self.c.get(url)
            self.assertEqual(r.status_code, 200, url)
            for link in PageReader(r.text).links:
                if link.startswith("/ui/") and "#" not in link:
                    queue.append(link)
        self.assertGreaterEqual(len(seen), 19)                              # the front page + all 18 tables

    def test_search_page(self):
        html = self.c.get("/ui/search?q=custmer").text
        self.assertIn("Nothing matches", html)                              # no customer columns in this warehouse
        html = self.c.get("/ui/search?q=repo_").text
        self.assertIn("repo_name", html)
        self.assertIn("/ui/tables/public/dim_repo#col-repo_name", html)
        self.assertIn("Type part of a table or column name", self.c.get("/ui/search").text)

    def test_unknown_tables_get_a_friendly_404(self):
        r = self.c.get("/ui/tables/public/nope")
        self.assertEqual(r.status_code, 404)
        self.assertIn("The catalog has no table called public.nope", r.text)

    def test_a_table_only_known_from_lineage_still_has_a_page(self):
        models, label = lineage.load_sql_dir(EXAMPLES, "reporting")
        lineage.ingest(self.cat, models, label, out=lambda s: None)
        r = self.c.get("/ui/tables/sales/customers")
        self.assertEqual(r.status_code, 200)
        self.assertIn("isn't in the catalog", r.text)
        self.assertIn("reporting.customer_summary", r.text)

    def test_everything_read_from_the_database_is_escaped(self):
        self.sql("COMMENT ON TABLE public.dim_repo IS '<script>alert(1)</script> & <b>bold</b>'")
        self.sql("COMMENT ON COLUMN public.dim_repo.repo_name IS '<img src=x onerror=alert(2)>'")
        self.scan()
        for url in ("/ui/tables/public/dim_repo", "/"):
            html = self.c.get(url).text
            self.assertNotIn("<script>alert", html, url)
            self.assertNotIn("<img src=x", html, url)
        self.assertIn("&lt;script&gt;alert(1)&lt;/script&gt;", self.c.get("/ui/tables/public/dim_repo").text)


# ======================================================================= the command line and the real server

class CommandLineTests(WarehouseCase):
    def run_cli(self, *args):
        out = []
        code = catalog.main(["--dsn", PG_CONN, *args], out=out.append)
        return code, "\n".join(out)

    def test_scan_lineage_and_status(self):
        code, out = self.run_cli("scan")
        self.assertEqual(code, 0)
        self.assertIn("Scanned 18 tables and views", out)
        code, out = self.run_cli("lineage", "--dbt-target", str(SNAPSHOT))
        self.assertEqual(code, 0)
        self.assertIn("17 table-level edge(s)", out)
        self.assertRegex(out, r"\d+ of \d+ columns traced")
        code, out = self.run_cli("status")
        self.assertIn("18 tables and views", out)
        self.assertIn("lineage from mini_dbt:github_warehouse: 17 edges", out)

    def test_refresh_does_both(self):
        code, out = self.run_cli("refresh", "--dbt-target", str(SNAPSHOT))
        self.assertEqual(code, 0)
        self.assertEqual(store.counts(self.cat)["tables"], 18)
        self.assertEqual(store.counts(self.cat)["table_edges"], 17)

    def test_table_level_only_and_sql_folders(self):
        self.run_cli("scan")
        code, out = self.run_cli("lineage", "--sql-dir", str(EXAMPLES), "--schema", "reporting", "--no-column-lineage")
        self.assertEqual(code, 0)
        self.assertNotIn("column-level", out)
        self.assertEqual(store.counts(self.cat)["column_edges"], 0)

    def test_problems_give_a_non_zero_exit_code(self):
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "bad.sql").write_text("SELECT FROM WHERE")
            code, out = self.run_cli("lineage", "--sql-dir", tmp)
        self.assertEqual(code, 1)
        self.assertIn("problem:", out)

    def test_setup_mistakes_are_explained(self):
        with self.assertRaises(SystemExit) as cm:
            self.run_cli("lineage", "--dbt-target", "/no/such/target")
        self.assertIn("mini_dbt compile", str(cm.exception))
        with self.assertRaises(SystemExit) as cm:
            catalog.main(["--dsn", "postgresql://postgres:wrong@localhost:1/none", "scan"], out=lambda s: None)
        self.assertIn("Couldn't connect", str(cm.exception))
        saved = os.environ.pop("PG_CONN", None)
        try:
            with self.assertRaises(SystemExit) as cm:
                catalog.main(["scan"], out=lambda s: None)
            self.assertIn("PG_CONN", str(cm.exception))
        finally:
            os.environ["PG_CONN"] = saved
        with self.assertRaises(SystemExit):                                       # --dbt-target or --sql-dir is required
            catalog.main(["--dsn", PG_CONN, "lineage"], out=lambda s: None)

    def test_the_real_server_answers_over_http(self):
        import uvicorn

        self.run_cli("refresh", "--dbt-target", str(SNAPSHOT))
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(catalog.create_app(PG_CONN), host="127.0.0.1", port=port, log_level="error"))
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()
        try:
            for _ in range(100):
                if server.started:
                    break
                time.sleep(0.05)
            self.assertTrue(server.started)
            fetch = lambda path: urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=10)
            body = json.loads(fetch("/tables").read())
            self.assertEqual(body["count"], 18)
            self.assertIn("Metadata catalog", fetch("/").read().decode())
            self.assertIn("This table depends on", fetch("/ui/tables/dev_analytics_marts/top_actors").read().decode())
        finally:
            server.should_exit = True
            thread.join(timeout=10)


if __name__ == "__main__":
    unittest.main()

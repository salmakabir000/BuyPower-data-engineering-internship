"""
Tests for warehouse_project (the models on the Week 6-7 star schema). They load a small replica of that
schema (warehouse_replica.sql) into the PUBLIC schema of a throwaway database, so they need one:

    export PG_CONN=postgresql://postgres:password@localhost:5432/dbt_test
    python3 -m unittest test_warehouse_project -v

They refuse to run unless the database name contains "test", because they drop and recreate the
warehouse tables in it.
"""

import contextlib
import io
import os
import re
import shutil
import tempfile
import textwrap
import unittest
import uuid
from html.parser import HTMLParser
from pathlib import Path

import psycopg2
from psycopg2.extensions import parse_dsn

from mini_dbt import cli, docs, runner

HERE = Path(__file__).parent
PROJECT = HERE / "warehouse_project"
REPLICA_SQL = (HERE / "warehouse_replica.sql").read_text()
PG_CONN = os.environ.get("PG_CONN")
SAFE = bool(PG_CONN and "test" in parse_dsn(PG_CONN).get("dbname", ""))

TABLES = {"actor_event_summary", "repo_activity", "daily_event_counts", "monthly_activity"}
VIEWS = {"stg_events", "stg_actors", "stg_repos", "stg_event_types", "stg_dates", "event_type_mix", "top_actors", "top_repos"}


@unittest.skipUnless(SAFE, 'set PG_CONN to a database whose name contains "test"')
class WarehouseProjectTests(unittest.TestCase):
    def setUp(self):
        self.conn = psycopg2.connect(PG_CONN)
        self.conn.autocommit = True
        with self.conn.cursor() as cur:
            cur.execute(REPLICA_SQL)
        self.prefix = "t" + uuid.uuid4().hex[:8]
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(self.cleanup)
        self.root = Path(self.tmp) / "wp"
        shutil.copytree(PROJECT, self.root, ignore=shutil.ignore_patterns("target"))
        d = parse_dsn(PG_CONN)
        (self.root / "profiles.yml").write_text(textwrap.dedent(f"""\
            dev:
              type: postgres
              host: {d.get('host', 'localhost')}
              port: {d.get('port', 5432)}
              user: {d['user']}
              password: {d.get('password', '')}
              database: {d['dbname']}
              schema: {self.prefix}
            """))

    def cleanup(self):
        with self.conn.cursor() as cur:
            cur.execute("SELECT nspname FROM pg_namespace WHERE nspname LIKE %s", (self.prefix + "%",))
            for (schema,) in cur.fetchall():
                cur.execute(f'DROP SCHEMA "{schema}" CASCADE')
        self.conn.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def run_cli(self, *args):
        out, err = [], io.StringIO()
        with contextlib.redirect_stderr(err):
            code = cli.main(["--project-dir", str(self.root), *args], out=out.append)
        return code, "\n".join(out), err.getvalue()

    def q(self, sql_text):
        with self.conn.cursor() as cur:
            cur.execute(sql_text)
            return cur.fetchall()

    def one(self, sql_text):
        return self.q(sql_text)[0][0]

    def relation(self, name):
        schema = "staging" if name.startswith("stg_") else "marts"
        return f'"{self.prefix}_{schema}"."{name}"'

    def built(self):
        code, out, err = self.run_cli("run")
        self.assertEqual((code, err), (0, ""), out)
        return out

    # ---- it builds, in order, as the right kinds of relation
    def test_all_thirteen_models_build_in_dependency_order(self):
        out = self.built()
        self.assertIn("PASS=13 ERROR=0 SKIP=0 TOTAL=13", out)
        order = re.findall(r"OK\s+\w+\s+\S+\.(\w+) ", out)
        for before, after in (("stg_events", "actor_event_summary"), ("stg_actors", "actor_event_summary"),
                              ("stg_repos", "repo_activity"), ("stg_dates", "daily_event_counts"),
                              ("daily_event_counts", "monthly_activity"), ("daily_event_counts", "event_type_mix"),
                              ("actor_event_summary", "top_actors"), ("repo_activity", "top_repos")):
            self.assertLess(order.index(before), order.index(after), f"{before} must be built before {after}")
        kinds = {name: self.one(f"SELECT relkind FROM pg_class WHERE oid = '{self.relation(name)}'::regclass")
                 for name in TABLES | VIEWS | {"events_incremental"}}
        self.assertEqual({n for n, k in kinds.items() if k == "r"}, TABLES | {"events_incremental"})
        self.assertEqual({n for n, k in kinds.items() if k == "v"}, VIEWS)

    def test_the_warehouse_tables_are_only_read_never_changed(self):
        before = self.q("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY 1")
        count = self.one("SELECT count(*) FROM public.fact_events")
        self.built()
        self.assertEqual(before, self.q("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY 1"))
        self.assertEqual(count, self.one("SELECT count(*) FROM public.fact_events"))

    # ---- the numbers are right
    def test_every_model_reconciles_with_the_raw_events(self):
        self.built()
        events = self.one("SELECT count(*) FROM fact_events")
        self.assertEqual(self.one(f"SELECT count(*) FROM {self.relation('stg_events')}"), events)
        with_actor = self.one("SELECT count(*) FROM fact_events WHERE actor_sk IS NOT NULL")
        self.assertLess(with_actor, events)                                   # the replica really has events without an actor
        self.assertEqual(self.one(f"SELECT sum(total_events) FROM {self.relation('actor_event_summary')}"), with_actor)
        self.assertEqual(self.one(f"SELECT count(*) FROM {self.relation('actor_event_summary')}"),
                         self.one("SELECT count(DISTINCT actor_sk) FROM fact_events"))
        self.assertEqual(self.one(f"SELECT sum(total_events) FROM {self.relation('repo_activity')}"),
                         self.one("SELECT count(*) FROM fact_events WHERE repo_sk IS NOT NULL"))
        self.assertEqual(self.one(f"SELECT sum(events) FROM {self.relation('daily_event_counts')}"), events)
        self.assertEqual(self.one(f"SELECT sum(events) FROM {self.relation('monthly_activity')}"), events)
        self.assertEqual(self.one(f"SELECT count(*) FROM {self.relation('events_incremental')}"), events)

    def test_events_with_no_event_type_are_counted_as_unknown(self):
        self.built()
        missing = self.one("SELECT count(*) FROM fact_events WHERE event_type_sk IS NULL")
        self.assertGreater(missing, 0)
        self.assertEqual(self.one(f"SELECT sum(events) FROM {self.relation('daily_event_counts')} WHERE event_type_name = 'unknown'"), missing)
        self.assertEqual(float(self.one(f"SELECT round(sum(share_pct)) FROM {self.relation('event_type_mix')}")), 100.0)

    def test_the_top_views_are_sorted_and_limited(self):
        self.built()
        rows = self.q(f"SELECT total_events FROM {self.relation('top_actors')}")
        self.assertEqual(len(rows), 20)
        self.assertEqual([r[0] for r in rows], sorted((r[0] for r in rows), reverse=True))
        self.assertEqual(rows[0][0], self.one(f"SELECT max(total_events) FROM {self.relation('actor_event_summary')}"))
        self.assertEqual(self.one(f"SELECT count(*) FROM {self.relation('top_repos')}"), 20)

    def test_display_names_fall_back_to_the_login(self):
        self.built()
        self.assertEqual(self.one(f"SELECT count(*) FROM {self.relation('stg_actors')} WHERE display_name IS NULL"), 0)
        self.assertEqual(self.one(f"SELECT display_name FROM {self.relation('stg_actors')} WHERE login = 'user_1'"), "user_1")
        self.assertEqual(self.one(f"SELECT display_name FROM {self.relation('stg_actors')} WHERE login = 'user_3'"), "User Number 3")

    # ---- incremental
    def test_new_events_that_share_the_newest_timestamp_are_not_missed(self):
        self.built()
        total = self.one("SELECT count(*) FROM fact_events")
        self.q("SELECT 1")
        with self.conn.cursor() as cur:
            cur.execute("""INSERT INTO fact_events (event_id, event_type_sk, actor_sk, repo_sk, date_sk, created_at)
                           SELECT 'late_' || g, 1, 1, 1, to_char(m.t, 'YYYYMMDD')::int, m.t
                           FROM generate_series(1, 25) g, (SELECT max(created_at) AS t FROM fact_events) m""")
        code, out, _ = self.run_cli("run", "--select", "events_incremental")
        self.assertIn("INSERT 25", out)                                       # a '> max(created_at)' filter would find none
        self.assertEqual(self.one(f"SELECT count(*) FROM {self.relation('events_incremental')}"), total + 25)
        self.assertIn("INSERT 0", self.run_cli("run", "--select", "events_incremental")[1])

    # ---- safety and selection on this project
    def test_selecting_a_table_without_the_views_on_top_of_it_is_refused(self):
        self.built()
        code, out, _ = self.run_cli("run", "--select", "daily_event_counts")
        self.assertEqual(code, 1)
        self.assertIn("event_type_mix", out)
        code, out, _ = self.run_cli("run", "--select", "daily_event_counts+")
        self.assertEqual(code, 0)
        self.assertEqual(re.findall(r"OK\s+\w+\s+\S+\.(\w+) ", out), ["daily_event_counts", "event_type_mix", "monthly_activity"])

    # ---- the docs describe what is really there
    def test_every_documented_column_really_exists_and_every_column_is_documented(self):
        self.built()
        manifest = runner.load_manifest(self.root)
        for name, node in manifest.nodes.items():
            actual = {r[0] for r in self.q(
                f"SELECT column_name FROM information_schema.columns WHERE table_schema = '{node.schema}' AND table_name = '{name}'")}
            self.assertEqual(set(node.model.columns), actual, f"documented columns of {name} don't match the built table")
            self.assertTrue(node.model.description, f"{name} has no description")

    def test_the_docs_page_covers_every_model_and_source(self):
        manifest = runner.load_manifest(self.root)
        page = docs.generate_docs(manifest, Path(self.tmp) / "index.html").read_text(encoding="utf-8")
        ids = set(re.findall(r'id="([^"]+)"', page))
        for name in manifest.nodes:
            self.assertIn(f"model-{name}", ids)
        for table in ("fact_events", "dim_actor", "dim_repo", "dim_event_type", "dim_date"):
            self.assertIn(f"source-public.{table}", ids)
        self.assertNotIn("No columns documented yet", page)                   # every model documents its columns
        for href in re.findall(r'href="#([^"]+)"', page):
            self.assertIn(href, ids, f"dead link #{href}")


if __name__ == "__main__":
    unittest.main()

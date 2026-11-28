"""
Tests for mini_dbt. The database tests need a THROWAWAY Postgres database:

    sudo docker exec -it pg-cdc psql -U postgres -c "CREATE DATABASE dbt_test;"
    export PG_CONN=postgresql://postgres:password@localhost:5432/dbt_test
    python3 -m unittest test_mini_dbt -v

They load a small demo warehouse into a schema called demo_wh and create (then drop) schemas
with random names, and they refuse to run unless the database name contains "test".
"""

import contextlib
import io
import json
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

from mini_dbt import cli, config
from mini_dbt import dag as dagmod
from mini_dbt import docs, runner
from mini_dbt import parser as parsing

HERE = Path(__file__).parent
EXAMPLE = HERE / "example_project"
DEMO_SQL = (HERE / "demo_warehouse.sql").read_text()
PG_CONN = os.environ.get("PG_CONN")
SAFE = bool(PG_CONN and "test" in parse_dsn(PG_CONN).get("dbname", ""))
NEEDS_DB = unittest.skipUnless(SAFE, 'set PG_CONN to a database whose name contains "test"')


def model(name, refs=(), sources=(), folders=(), sql=None):
    """A Model built by hand, for graph tests that don't need files."""
    return parsing.Model(name, f"models/{name}.sql", tuple(folders), sql or f"SELECT 1 -- {name}",
                         refs=list(refs), sources=list(sources))


def write_project(root, models, project_yml="name: demo\nprofile: dev\n", profile_lines=None):
    """Creates a project folder: project.yml, profiles.yml, and models given as {'path/name.sql': sql}."""
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    (root / "project.yml").write_text(project_yml)
    (root / "profiles.yml").write_text(profile_lines or textwrap.dedent("""\
        dev:
          type: postgres
          host: localhost
          port: 5432
          user: postgres
          password: password
          database: whatever
          schema: dev_schema
        """))
    for rel, sql in models.items():
        path = root / "models" / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(sql))
    return root


# ======================================================================= parsing

class ParserTests(unittest.TestCase):
    def test_refs_and_sources_are_found_in_every_spelling(self):
        sql = """{{ config(materialized='table') }}
            SELECT * FROM {{ ref('a') }} JOIN {{ ref("b") }} ON 1=1 JOIN {{ ref( 'c' ) }} ON 1=1
            JOIN {{ source('raw', 'events') }} USING (id) JOIN {{ ref('a') }} x ON 1=1"""
        with tempfile.TemporaryDirectory() as tmp:
            root = write_project(tmp, {"m.sql": sql})
            m = parsing.parse_model(root / "models" / "m.sql", root / "models", root)
        self.assertEqual(m.refs, ["a", "b", "c"])                       # in order of first use, each once
        self.assertEqual(m.sources, [("raw", "events")])
        self.assertEqual(m.inline_config, {"materialized": "table"})

    def test_the_regex_from_the_task_agrees_on_the_plain_form(self):
        spec = re.compile(r"\{\{\s*ref\(['\"]([\w_]+)['\"]\)\s*\}\}")
        sql = "SELECT * FROM {{ ref('stg_customers') }} JOIN {{ref(\"stg_orders\")}} x"
        self.assertEqual(spec.findall(sql), parsing.REF_RE.findall(sql))

    def test_config_values(self):
        got = parsing.parse_config_args("materialized='incremental', unique_key=['a', 'b'], schema='x'", "m.sql")
        self.assertEqual(got, {"materialized": "incremental", "unique_key": ["a", "b"], "schema": "x"})
        self.assertEqual(parsing.parse_config_args("", "m.sql"), {})

    def test_bad_config_is_rejected_clearly(self):
        for bad, needle in (("'table'", "keyword arguments"), ("materialized=table", "plain string"),
                            ("materialized=", "couldn't read"), ("a=__import__('os')", "plain string")):
            with self.subTest(bad=bad), self.assertRaises(parsing.ParseError) as cm:
                parsing.parse_config_args(bad, "m.sql")
            self.assertIn(needle, str(cm.exception))

    def test_column_and_description_annotations(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = write_project(tmp, {"m.sql": """
                -- @description: Customers who are active.
                -- @column customer_id: The unique id
                --   @column   email :  Where we write to them
                SELECT 1"""})
            m = parsing.parse_model(root / "models" / "m.sql", root / "models", root)
        self.assertEqual(m.description, "Customers who are active.")
        self.assertEqual(m.columns, {"customer_id": "The unique id", "email": "Where we write to them"})

    def test_render_replaces_every_marker(self):
        m = model("m", sql="{{ config(materialized='table') }}\nSELECT * FROM {{ ref('a') }}, {{ source('raw', 'events') }}, {{ this }}")
        sql = parsing.render(m, lambda name: f'"s"."{name}"', '"s"."m"', incremental=False)
        self.assertEqual(sql, 'SELECT * FROM "s"."a", "raw"."events", "s"."m"\n')

    def test_incremental_blocks_with_and_without_else(self):
        sql = "SELECT 1 {% if is_incremental() %}WHERE new{% else %}WHERE everything{% endif %} AFTER {% if is_incremental() %}X{% endif %}."
        m = model("m", sql=sql)
        self.assertEqual(parsing.render(m, str, "t", incremental=False).strip(), "SELECT 1 WHERE everything AFTER .")
        self.assertEqual(parsing.render(m, str, "t", incremental=True).strip(), "SELECT 1 WHERE new AFTER X.")

    def test_unsupported_syntax_is_refused_with_the_line(self):
        for bad in ("{{ ref(stg) }}", "{{ var('x') }}", "{% for x in y %}", "{{ ref('a') "):
            with self.subTest(bad=bad), self.assertRaises(parsing.ParseError) as cm:
                parsing.render(model("m", sql=f"SELECT 1\nFROM t\n{bad}"), str, "t", False)
            self.assertIn("unsupported template syntax", str(cm.exception))
            self.assertIn("line 3", str(cm.exception))

    def test_model_files_are_discovered_with_their_folders_and_duplicates_are_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = write_project(tmp, {"staging/a.sql": "SELECT 1", "marts/core/b.sql": "SELECT 2", "notes.txt": "ignore me"})
            project = config.load_project(root)
            found = {m.name: m.folders for m in parsing.discover_models(project)}
            self.assertEqual(found, {"a": ("staging",), "b": ("marts", "core")})
            write_project(tmp, {"marts/a.sql": "SELECT 3"})
            with self.assertRaises(parsing.ParseError) as cm:
                parsing.discover_models(project)
            self.assertIn("Two models are both called 'a'", str(cm.exception))

    def test_file_names_that_cannot_be_table_names_are_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = write_project(tmp, {"1st-model.sql": "SELECT 1"})
            with self.assertRaises(parsing.ParseError) as cm:
                parsing.discover_models(config.load_project(root))
        self.assertIn("can't be a model name", str(cm.exception))


# ======================================================================= configuration

class ConfigTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)

    def test_settings_resolve_from_least_to_most_specific(self):
        yml = textwrap.dedent("""\
            name: demo
            profile: dev
            models:
              +schema: analytics
              +materialized: view
              marts:
                +materialized: table
                core:
                  +schema: core
            """)
        project = config.load_project(write_project(self.tmp, {}, project_yml=yml))
        resolve = lambda folders, inline=None: config.resolve_config(project, folders, inline)
        self.assertEqual(resolve(()), {"materialized": "view", "schema": "analytics"})
        self.assertEqual(resolve(("marts",)), {"materialized": "table", "schema": "analytics"})
        self.assertEqual(resolve(("marts", "core")), {"materialized": "table", "schema": "core"})
        self.assertEqual(resolve(("marts", "core"), {"materialized": "view"})["materialized"], "view")   # config() wins
        self.assertEqual(resolve(("unknown_folder",))["materialized"], "view")

    def test_bad_settings_are_refused(self):
        project = config.load_project(write_project(self.tmp, {}))
        with self.assertRaises(config.ConfigError) as cm:
            config.resolve_config(project, (), {"materialized": "snapshot"})
        self.assertIn("isn't supported", str(cm.exception))
        with self.assertRaises(config.ConfigError) as cm:
            config.resolve_config(project, (), {"materialised": "table"})
        self.assertIn("Unknown model setting", str(cm.exception))

    def test_custom_schemas_are_appended_to_the_profile_schema(self):
        profile = config.Profile("dev", "h", 5432, "u", "p", "db", "dev_analytics")
        self.assertEqual(config.target_schema(profile, "marts"), "dev_analytics_marts")
        self.assertEqual(config.target_schema(profile, None), "dev_analytics")

    def test_project_problems_are_explained(self):
        with self.assertRaises(config.ConfigError) as cm:
            config.load_project(self.tmp)
        self.assertIn("No project.yml", str(cm.exception))
        (Path(self.tmp) / "project.yml").write_text("profile: dev\n")
        with self.assertRaises(config.ConfigError) as cm:
            config.load_project(self.tmp)
        self.assertIn("missing required setting 'name'", str(cm.exception))

    def test_profiles_read_environment_variables(self):
        lines = "dev:\n  host: ${T_HOST:-localhost}\n  port: ${T_PORT:-5433}\n  user: u\n  password: ${T_PW}\n  database: d\n  schema: s\n"
        project = config.load_project(write_project(self.tmp, {}, profile_lines=lines))
        with self.assertRaises(config.ConfigError) as cm:
            config.load_profile(project)
        self.assertIn("T_PW", str(cm.exception))
        os.environ.update({"T_PW": "secret", "T_HOST": "db.example"})
        self.addCleanup(lambda: [os.environ.pop(k, None) for k in ("T_PW", "T_HOST")])
        profile = config.load_profile(project)
        self.assertEqual((profile.host, profile.port, profile.password), ("db.example", 5433, "secret"))

    def test_missing_or_wrong_profiles_are_explained(self):
        project = config.load_project(write_project(self.tmp, {}, project_yml="name: d\nprofile: nope\n"))
        with self.assertRaises(config.ConfigError) as cm:
            config.load_profile(project)
        self.assertIn("no profile named 'nope'", str(cm.exception))
        self.assertIn("dev", str(cm.exception))
        (Path(self.tmp) / "profiles.yml").unlink()
        with self.assertRaises(config.ConfigError) as cm:
            config.load_profile(project, profiles_dir=self.tmp)
        self.assertIn("No profiles.yml", str(cm.exception))


# ======================================================================= the dependency graph

class DagTests(unittest.TestCase):
    def build(self, *models):
        return dagmod.DAG(list(models))

    def test_models_are_ordered_so_parents_come_first(self):
        d = self.build(model("report", ["fact", "dim"]), model("fact", ["stg"]), model("dim", ["stg"]), model("stg"))
        order = d.ordered()
        self.assertEqual(order, ["stg", "dim", "fact", "report"])           # deterministic: ties break alphabetically
        for name in order:
            for parent in d.parents[name]:
                self.assertLess(order.index(parent), order.index(name))
        self.assertEqual(d.ordered({"report", "stg"}), ["stg", "report"])

    def test_circular_dependencies_are_rejected_with_the_circle_and_files(self):
        cases = {
            "two models": [model("a", ["b"]), model("b", ["a"])],
            "three models": [model("a", ["b"]), model("b", ["c"]), model("c", ["a"])],
            "a model that reads itself": [model("a", ["a"])],
            "a circle with innocent models around it": [model("up"), model("a", ["up", "b"]), model("b", ["a"]),
                                                        model("down", ["a"])],
        }
        for label, models in cases.items():
            with self.subTest(label), self.assertRaises(dagmod.CycleError) as cm:
                self.build(*models)
            text = str(cm.exception)
            self.assertIn("Circular dependency", text)
            self.assertRegex(text, r"(\w+) -> .*\1\. Each model")           # the path starts and ends on the same model
            self.assertIn("models/a.sql", text)
        with self.assertRaises(dagmod.CycleError) as cm:                    # innocent bystanders aren't blamed
            self.build(*cases["a circle with innocent models around it"])
        self.assertNotIn("up", re.search(r"Circular dependency: (.*?)\.", str(cm.exception)).group(1).split(" -> "))
        self.assertNotIn("down", str(cm.exception).split("Files involved")[1])

    def test_missing_and_duplicate_models(self):
        with self.assertRaises(dagmod.DagError) as cm:
            self.build(model("stg_orders"), model("fact", ["stg_ordres"]))
        self.assertIn("no model called 'stg_ordres'", str(cm.exception))
        self.assertIn("Did you mean 'stg_orders'", str(cm.exception))
        with self.assertRaises(dagmod.DagError):
            self.build(model("a"), model("a"))

    def setUp(self):
        #  stg_a -> mid -> top -> leaf        stg_b -> top        lone
        self.d = self.build(model("stg_a"), model("stg_b"), model("mid", ["stg_a"]), model("top", ["mid", "stg_b"]),
                            model("leaf", ["top"]), model("lone"))

    def test_upstream_and_downstream(self):
        self.assertEqual(self.d.downstream("mid"), {"top", "leaf"})
        self.assertEqual(self.d.upstream("top"), {"mid", "stg_a", "stg_b"})
        self.assertEqual(self.d.downstream("mid", depth=1), {"top"})
        self.assertEqual(self.d.downstream("lone"), set())

    def test_selectors(self):
        pick = lambda *s: self.d.select(list(s))
        self.assertEqual(pick("mid"), {"mid"})
        self.assertEqual(pick("mid+"), {"mid", "top", "leaf"})                 # DoD: a model and its downstream
        self.assertEqual(pick("+mid"), {"mid", "stg_a"})
        self.assertEqual(pick("+top+"), {"top", "mid", "stg_a", "stg_b", "leaf"})
        self.assertEqual(pick("mid+1"), {"mid", "top"})
        self.assertEqual(pick("2+top"), {"top", "mid", "stg_b", "stg_a"})
        self.assertEqual(pick("1+top"), {"top", "mid", "stg_b"})
        self.assertEqual(pick("stg_*"), {"stg_a", "stg_b"})
        self.assertEqual(pick("stg_*+"), {"stg_a", "stg_b", "mid", "top", "leaf"})
        self.assertEqual(pick("lone", "leaf"), {"lone", "leaf"})              # several selectors combine

    def test_bad_selectors_say_what_is_wrong(self):
        for bad, needle in (("mdi+", "Did you mean 'mid'"), ("nothing_like_it", "matched no models"),
                            ("++mid", "isn't a valid selector"), ("mid++", "isn't a valid selector"), ("mi d", "isn't a valid")):
            with self.subTest(bad=bad), self.assertRaises(dagmod.DagError) as cm:
                self.d.select([bad])
            self.assertIn(needle, str(cm.exception))


# ======================================================================= the docs page

class PageReader(HTMLParser):
    def __init__(self):
        super().__init__()
        self.ids, self.hrefs, self.external = set(), [], []

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if "id" in a:
            self.ids.add(a["id"])
        if tag == "a" and "href" in a:
            self.hrefs.append(a["href"])
        if tag in ("script", "img", "iframe") and a.get("src"):
            self.external.append(a["src"])
        if tag == "link":
            self.external.append(a.get("href", "?"))
        if tag == "a" and a.get("href", "").startswith(("http://", "https://")):
            self.external.append(a["href"])


class DocsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)

    def generate(self, project_dir):
        manifest = runner.load_manifest(project_dir)
        out = docs.generate_docs(manifest, Path(self.tmp) / "out" / "index.html")
        return manifest, out.read_text(encoding="utf-8")

    def test_the_example_project_produces_a_complete_self_contained_page(self):
        manifest, page = self.generate(EXAMPLE)
        reader = PageReader()
        reader.feed(page)
        for name in manifest.nodes:                                          # every model has its own section...
            self.assertIn(f"model-{name}", reader.ids)
        for schema, table in {s for n in manifest.nodes.values() for s in n.model.sources}:
            self.assertIn(f"source-{schema}.{table}", reader.ids)             # ...and so does every source
        for href in reader.hrefs:
            self.assertTrue(href.startswith("#") and href[1:] in reader.ids, f"dead link {href}")
        self.assertEqual(reader.external, [])                                # no internet needed to read it
        self.assertEqual(len(re.findall(r"<svg", page)), 1)
        for needle in ("Lineage", "actor_event_summary", "Warehouse key for the actor",   # a column description
                       "As written", "As compiled", "dev_analytics_marts.actor_event_summary"):
            self.assertIn(needle, page)

    def section(self, page, name):
        start = page.index(f'id="model-{name}"')
        return page[start: page.index("</section>", start)]

    def test_each_model_lists_its_upstream_and_downstream(self):
        _, page = self.generate(EXAMPLE)
        top = self.section(page, "top_actors")
        self.assertIn('href="#model-actor_event_summary"', top)                # depends on
        self.assertIn("no model uses this one", top)                          # a leaf
        summary = self.section(page, "actor_event_summary")
        self.assertIn('href="#model-top_actors"', summary)                    # used by
        self.assertIn('href="#model-stg_events"', summary)
        self.assertIn('href="#source-demo_wh.dim_actor"', self.section(page, "stg_actors"))
        self.assertIn("&quot;dev_analytics_staging&quot;.&quot;stg_events&quot;", summary)    # the compiled SQL is shown

    def test_columns_without_annotations_get_a_hint(self):
        root = write_project(Path(self.tmp) / "p", {"m.sql": "SELECT 1 AS x"})
        _, page = self.generate(root)
        self.assertIn("No columns documented yet", page)
        self.assertIn("-- @column", page)

    def test_everything_from_model_files_is_escaped(self):
        root = write_project(Path(self.tmp) / "p", {"m.sql": """
            -- @description: <script>alert('x')</script> & more
            -- @column a: 1 < 2 and "quoted"
            SELECT a FROM t WHERE a < 5 AND b > 'x'"""})
        _, page = self.generate(root)
        self.assertNotIn("<script>alert", page)
        self.assertIn("&lt;script&gt;alert", page)
        self.assertIn("WHERE a &lt; 5", page)
        self.assertEqual(page.count("<script>"), 1)                           # only our own filter script

    def test_the_lineage_layout_never_hides_an_arrow_behind_a_box(self):
        # a -> b -> c -> d, and a -> d directly: the long arrow must route around b and c
        root = write_project(Path(self.tmp) / "p", {
            "a.sql": "SELECT * FROM {{ source('raw', 't') }}", "b.sql": "SELECT * FROM {{ ref('a') }}",
            "c.sql": "SELECT * FROM {{ ref('b') }}", "d.sql": "SELECT * FROM {{ ref('c') }} JOIN {{ ref('a') }} USING (x) JOIN {{ source('raw', 'late') }} USING (x)"})
        manifest = runner.load_manifest(root)
        layout = docs.lineage_layout(manifest)
        positions, layer = layout["positions"], layout["layer"]
        self.assertEqual(len(set(positions.values())), len(positions), "two boxes or stepping stones share a spot")
        for start, end, chain in layout["edges"]:
            self.assertLess(layer[start], layer[end])
            self.assertEqual(len(chain), layer[end] - layer[start] - 1)       # one stepping stone per column crossed
        self.assertEqual(layer[("source", ("raw", "late"))], layer[("model", "d")] - 1)     # a source hugs its reader
        self.assertTrue(any(chain for _, _, chain in layout["edges"]))

    def test_small_and_large_projects_both_work(self):
        _, page = self.generate(write_project(Path(self.tmp) / "one", {"only.sql": "SELECT 1"}))
        self.assertIn("model-only", page)
        models = {f"m{i:02d}.sql": ("SELECT 1" if i < 4 else f"SELECT * FROM {{{{ ref('m{i - 4:02d}') }}}}") for i in range(40)}
        manifest, page = self.generate(write_project(Path(self.tmp) / "many", models))
        self.assertEqual(len(re.findall(r'<section class="card model"', page)), 40)


# ======================================================================= database tests

@NEEDS_DB
class RunnerTests(unittest.TestCase):
    def setUp(self):
        self.conn = psycopg2.connect(PG_CONN)
        self.conn.autocommit = True
        with self.conn.cursor() as cur:
            cur.execute(DEMO_SQL)
        self.prefix = "t" + uuid.uuid4().hex[:8]
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(self.cleanup)

    def cleanup(self):
        with self.conn.cursor() as cur:
            cur.execute("SELECT nspname FROM pg_namespace WHERE nspname LIKE %s", (self.prefix + "%",))
            for (schema,) in cur.fetchall():
                cur.execute(f'DROP SCHEMA "{schema}" CASCADE')
            cur.execute("DROP VIEW IF EXISTS public.unmanaged_view")
        self.conn.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    # ---- helpers
    def profile_yml(self, database=None):
        d = parse_dsn(PG_CONN)
        return textwrap.dedent(f"""\
            dev:
              type: postgres
              host: {d.get('host', 'localhost')}
              port: {d.get('port', 5432)}
              user: {d['user']}
              password: {d.get('password', '')}
              database: {database or d['dbname']}
              schema: {self.prefix}
            """)

    def project(self, models, project_yml="name: demo\nprofile: dev\n", name="p"):
        return write_project(Path(self.tmp) / name, models, project_yml, self.profile_yml())

    def example_copy(self):
        dest = Path(self.tmp) / "example"
        shutil.copytree(EXAMPLE, dest, ignore=shutil.ignore_patterns("target"), dirs_exist_ok=True)
        (dest / "profiles.yml").write_text(self.profile_yml())
        return dest

    def run_cli(self, project_dir, *args):
        out, err = [], io.StringIO()
        with contextlib.redirect_stderr(err):
            code = cli.main(["--project-dir", str(project_dir), *args], out=out.append)
        return code, "\n".join(out), err.getvalue()

    def q(self, sql_text, args=None):
        with self.conn.cursor() as cur:
            cur.execute(sql_text, args)
            return cur.fetchall() if cur.description else None

    def kind(self, schema, name):
        rows = self.q("SELECT c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                      "WHERE n.nspname = %s AND c.relname = %s", (f"{self.prefix}{schema}", name))
        return rows[0][0] if rows else None

    def count(self, schema, name):
        return self.q(f'SELECT count(*) FROM "{self.prefix}{schema}"."{name}"')[0][0]

    # ---- DoD: models run in the right order, with both materializations
    def test_the_example_project_builds_all_nine_models_in_dependency_order(self):
        code, out, err = self.run_cli(self.example_copy(), "run")
        self.assertEqual((code, err), (0, ""))
        self.assertIn("PASS=9 ERROR=0 SKIP=0 TOTAL=9", out)
        built = re.findall(r"OK\s+\w+\s+\S+\.(\w+) ", out)
        self.assertEqual(len(built), 9)
        for before, after in (("stg_events", "actor_event_summary"), ("stg_actors", "actor_event_summary"),
                              ("actor_event_summary", "top_actors"), ("stg_repos", "repo_activity")):
            self.assertLess(built.index(before), built.index(after))
        self.assertEqual({n: self.kind(s, n) for s, n in (("_staging", "stg_events"), ("_marts", "actor_event_summary"),
                                                           ("_marts", "top_actors"), ("_marts", "events_incremental"))},
                         {"stg_events": "v", "actor_event_summary": "r", "top_actors": "v", "events_incremental": "r"})
        self.assertEqual(self.count("_marts", "actor_event_summary"), 200)
        self.assertEqual(self.count("_marts", "top_actors"), 10)
        self.assertEqual(self.count("_marts", "events_incremental"), 5000)
        self.assertGreater(self.count("_marts", "repo_activity"), 0)
        code, out, _ = self.run_cli(self.example_copy(), "run")               # and running it again is fine
        self.assertEqual((code, "PASS=9" in out), (0, True))

    def test_a_model_can_switch_between_table_and_view(self):
        root = self.project({"m.sql": "{{ config(materialized='table') }}\nSELECT 1 AS x"})
        self.run_cli(root, "run")
        self.assertEqual(self.kind("", "m"), "r")
        (root / "models" / "m.sql").write_text("{{ config(materialized='view') }}\nSELECT 2 AS x")
        self.assertEqual(self.run_cli(root, "run")[0], 0)
        self.assertEqual(self.kind("", "m"), "v")
        self.assertEqual(self.q(f'SELECT x FROM "{self.prefix}"."m"'), [(2,)])

    # ---- DoD: --select model+
    def test_select_builds_only_what_was_asked_for(self):
        root = self.example_copy()
        code, out, _ = self.run_cli(root, "run", "--select", "actor_event_summary+")
        self.assertEqual(code, 1)                                              # upstream views don't exist yet
        self.assertIn("ERROR", out)
        self.assertEqual(self.run_cli(root, "run")[0], 0)                      # build everything
        with self.conn.cursor() as cur:
            cur.execute(f'DROP TABLE "{self.prefix}_marts"."daily_event_counts"')
        code, out, _ = self.run_cli(root, "run", "--select", "actor_event_summary+")
        self.assertEqual(code, 0)
        self.assertEqual(re.findall(r"OK\s+\w+\s+\S+\.(\w+) ", out), ["actor_event_summary", "top_actors"])
        self.assertIsNone(self.kind("_marts", "daily_event_counts"))           # not selected, so not rebuilt
        code, out, _ = self.run_cli(root, "run", "--select", "+top_actors")     # stg_events also feeds 3 views outside this run
        self.assertEqual(code, 1)
        self.assertIn("would also destroy", out)                               # so mini_dbt refuses instead of breaking them
        self.assertIn("PASS=1 ERROR=1 SKIP=2", out)

    # ---- failures
    def test_a_failing_model_is_rolled_back_its_children_skip_and_the_rest_carry_on(self):
        root = self.project({
            "a.sql": "SELECT 1 AS x",
            "b.sql": "{{ config(materialized='table') }}\nSELECT x / 0 AS y FROM {{ ref('a') }}",
            "c.sql": "SELECT * FROM {{ ref('b') }}",
            "d.sql": "SELECT 2 AS z"})
        code, out, _ = self.run_cli(root, "run")
        self.assertEqual(code, 1)
        self.assertIn("PASS=2 ERROR=1 SKIP=1 TOTAL=4", out)
        self.assertRegex(out, r"ERROR\s+table\s+\S+\.b .*division by zero")
        self.assertRegex(out, r"SKIP\s+view\s+\S+\.c .*upstream failed: b")
        self.assertEqual((self.kind("", "a"), self.kind("", "d")), ("v", "v"))   # independent models were built
        self.assertEqual((self.kind("", "b"), self.kind("", "c")), (None, None))

    def test_a_failed_rebuild_leaves_the_previous_version_in_place(self):
        root = self.project({"t.sql": "{{ config(materialized='table') }}\nSELECT 41 + 1 AS answer"})
        self.run_cli(root, "run")
        (root / "models" / "t.sql").write_text("{{ config(materialized='table') }}\nSELECT 1 / 0 AS answer")
        self.assertEqual(self.run_cli(root, "run")[0], 1)
        self.assertEqual(self.q(f'SELECT answer FROM "{self.prefix}"."t"'), [(42,)])   # the DROP was rolled back too

    def test_template_mistakes_are_caught_before_anything_is_built(self):
        root = self.project({"a.sql": "SELECT 1", "b.sql": "SELECT {{ var('x') }}"})
        code, out, err = self.run_cli(root, "run")
        self.assertEqual(code, 1)
        self.assertIn("unsupported template syntax", err)
        self.assertIn("b.sql", err)
        self.assertEqual(self.q("SELECT count(*) FROM pg_namespace WHERE nspname LIKE %s", (self.prefix + "%",)), [(0,)])

    # ---- protecting things mini_dbt doesn't manage
    def test_rebuilding_a_table_will_not_silently_destroy_views_outside_the_run(self):
        root = self.example_copy()
        self.run_cli(root, "run")
        code, out, _ = self.run_cli(root, "run", "--select", "actor_event_summary")     # top_actors reads from it
        self.assertEqual(code, 1)
        self.assertIn("would also destroy", out)
        self.assertIn("top_actors", out)
        self.assertIn("--select actor_event_summary+", out)
        self.assertEqual(self.kind("_marts", "top_actors"), "v")                        # still there
        self.assertEqual(self.run_cli(root, "run", "--select", "actor_event_summary+")[0], 0)

    def test_a_view_someone_else_built_on_a_model_is_protected_too(self):
        root = self.project({"a.sql": "{{ config(materialized='table') }}\nSELECT 1 AS x"})
        self.run_cli(root, "run")
        self.q(f'CREATE VIEW public.unmanaged_view AS SELECT * FROM "{self.prefix}"."a"')
        code, out, _ = self.run_cli(root, "run")
        self.assertEqual(code, 1)
        self.assertIn("public.unmanaged_view", out)
        self.assertEqual(self.q("SELECT count(*) FROM public.unmanaged_view"), [(1,)])   # survived

    # ---- stretch goal: incremental
    def incremental_project(self, extra_select=""):
        return self.project({"ev.sql": f"""
            {{{{ config(materialized='incremental', unique_key='event_id') }}}}
            SELECT event_id, actor_sk{extra_select}, created_at FROM {{{{ source('demo_wh', 'fact_events') }}}}
            {{% if is_incremental() %}}
            WHERE created_at > (SELECT max(created_at) FROM {{{{ this }}}})
            {{% endif %}}"""})

    def test_incremental_models_only_add_new_rows_and_replace_changed_ones(self):
        root = self.incremental_project()
        code, out, _ = self.run_cli(root, "run")
        self.assertIn("SELECT 5000", out)                                      # first run: everything
        self.q("INSERT INTO demo_wh.fact_events VALUES ('new_1', 1, 1, 1, 20240101, '2030-01-01'), "
               "('new_2', 2, 1, 1, 20240101, '2030-01-02'), ('new_3', 3, 1, 1, 20240101, '2030-01-03')")
        code, out, _ = self.run_cli(root, "run")
        self.assertIn("INSERT 3", out)                                         # second run: only the 3 new ones
        self.assertEqual(self.count("", "ev"), 5003)
        self.assertIn("INSERT 0", self.run_cli(root, "run")[1])                # nothing new: nothing added
        self.assertEqual(self.count("", "ev"), 5003)
        self.q("UPDATE demo_wh.fact_events SET actor_sk = 99, created_at = '2030-06-01' WHERE event_id = 'new_1'")
        out = self.run_cli(root, "run")[1]
        self.assertIn("INSERT 1 (1 replaced)", out)                            # a changed row replaces, never duplicates
        self.assertEqual(self.count("", "ev"), 5003)
        self.assertEqual(self.q(f'SELECT actor_sk FROM "{self.prefix}"."ev" WHERE event_id = \'new_1\''), [(99,)])

    def test_full_refresh_rebuilds_an_incremental_model(self):
        root = self.incremental_project()
        self.run_cli(root, "run")
        self.q(f'DELETE FROM "{self.prefix}"."ev" WHERE event_id LIKE \'evt_1%\'')
        damaged = self.count("", "ev")
        self.assertLess(damaged, 5000)
        self.run_cli(root, "run")
        self.assertEqual(self.count("", "ev"), damaged)                        # a normal run doesn't repair it
        code, out, _ = self.run_cli(root, "run", "--full-refresh")
        self.assertEqual((code, self.count("", "ev")), (0, 5000))

    def test_changing_the_columns_of_an_incremental_model_explains_the_fix(self):
        root = self.incremental_project()
        self.run_cli(root, "run")
        self.q("INSERT INTO demo_wh.fact_events VALUES ('new_1', 1, 1, 1, 20240101, '2030-01-01')")
        (root / "models" / "ev.sql").write_text((root / "models" / "ev.sql").read_text().replace("actor_sk,", "actor_sk, repo_sk,"))
        code, out, _ = self.run_cli(root, "run")
        self.assertEqual(code, 1)
        self.assertIn("--full-refresh", out)
        self.assertEqual(self.run_cli(root, "run", "--full-refresh")[0], 0)
        self.assertIn("repo_sk", [r[0] for r in self.q("SELECT column_name FROM information_schema.columns WHERE table_name = 'ev' AND table_schema = %s", (self.prefix,))])

    def test_a_unique_key_that_is_not_a_column_is_explained(self):
        root = self.incremental_project()
        self.run_cli(root, "run")
        (root / "models" / "ev.sql").write_text((root / "models" / "ev.sql").read_text().replace("unique_key='event_id'", "unique_key='nope'"))
        self.q("INSERT INTO demo_wh.fact_events VALUES ('new_1', 1, 1, 1, 20240101, '2030-01-01')")
        out = self.run_cli(root, "run")[1]
        self.assertIn("unique_key nope isn't a column", out)

    # ---- the other commands
    def test_compile_writes_sql_and_a_manifest_without_touching_the_database(self):
        root = self.project({"a.sql": "SELECT 1 AS x", "b.sql": "SELECT * FROM {{ ref('a') }}"})
        (root / "profiles.yml").write_text(self.profile_yml().replace("localhost", "no-such-host.invalid"))
        code, out, _ = self.run_cli(root, "compile")
        self.assertEqual(code, 0)
        compiled = (root / "target" / "compiled" / "demo" / "models" / "b.sql").read_text()
        self.assertIn(f'FROM "{self.prefix}"."a"', compiled)
        manifest = json.loads((root / "target" / "manifest.json").read_text())
        self.assertEqual(manifest["run_order"], ["a", "b"])
        self.assertEqual(manifest["nodes"]["b"]["depends_on_models"], ["a"])
        self.assertIn("Build order: a -> b", out)

    def test_list_and_exclude(self):
        root = self.example_copy()
        code, out, _ = self.run_cli(root, "list", "--select", "+top_actors")
        self.assertEqual([l.split()[0] for l in out.splitlines() if l and "selected" not in l],
                         ["stg_actors", "stg_events", "actor_event_summary", "top_actors"])
        code, out, _ = self.run_cli(root, "list", "--select", "stg_*", "--exclude", "stg_repos")
        self.assertEqual(sorted(l.split()[0] for l in out.splitlines() if l and "selected" not in l),
                         ["stg_actors", "stg_event_types", "stg_events"])

    def test_docs_command(self):
        root = self.example_copy()
        code, out, _ = self.run_cli(root, "docs", "generate")
        self.assertEqual(code, 0)
        self.assertTrue((root / "target" / "index.html").exists())
        self.assertIn("Wrote the docs", out)

    def test_circular_dependencies_stop_the_command_with_a_clear_error(self):
        root = self.project({"a.sql": "SELECT * FROM {{ ref('b') }}", "b.sql": "SELECT * FROM {{ ref('a') }}"})
        for command in ("compile", "run", "list", "docs"):
            args = ("docs", "generate") if command == "docs" else (command,)
            code, _, err = self.run_cli(root, *args)
            self.assertEqual(code, 1, command)
            self.assertIn("Circular dependency: a -> b -> a", err)

    def test_setup_problems_exit_with_code_2(self):
        empty = Path(self.tmp) / "empty"
        empty.mkdir()
        self.assertEqual(self.run_cli(empty, "run")[0], 2)
        self.assertIn("No project.yml", self.run_cli(empty, "run")[2])
        root = self.project({"a.sql": "SELECT 1"})
        (root / "profiles.yml").write_text(self.profile_yml().replace("password:", "password: wrong_"))
        code, _, err = self.run_cli(root, "run")
        self.assertEqual(code, 2)
        self.assertIn("Couldn't connect", err)
        code, out, _ = self.run_cli(self.project({"a.sql": "SELECT 1"}, name="ok"), "debug")
        self.assertEqual(code, 0)
        self.assertIn("connection OK", out)

    def test_options_work_before_or_after_the_command(self):
        root = self.example_copy()
        for argv in (["--project-dir", str(root), "list"], ["list", "--project-dir", str(root)],
                     ["docs", "generate", "--project-dir", str(root)]):
            with self.subTest(argv=argv):
                self.assertEqual(cli.main(argv, out=lambda s: None), 0)


if __name__ == "__main__":
    unittest.main()

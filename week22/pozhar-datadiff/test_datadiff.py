"""
Tests for datadiff. The database tests create (and drop) two throwaway databases, dd_a_test and dd_b_test,
so they need a Postgres user that can CREATE DATABASE:

    export PG_CONN=postgresql://postgres:password@localhost:5432/datadiff_test
    python3 -m unittest test_datadiff -v

They refuse to run unless the database in PG_CONN has "test" in its name. dd_a_test uses the en_US collation and
dd_b_test the plain C collation on purpose, so the tests prove the tool doesn't depend on the databases agreeing
about sort order.
"""

import contextlib
import io
import json
import os
import random
import tempfile
import tracemalloc
import unittest
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import quote

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import parse_dsn

import datadiff as dd
import make_demo

PG_CONN = os.environ.get("PG_CONN")
SAFE = bool(PG_CONN and "test" in parse_dsn(PG_CONN).get("dbname", ""))
NEEDS_DB = unittest.skipUnless(SAFE, 'set PG_CONN to a database whose name contains "test"')


# ======================================================================= no database needed

class SourceUrlTests(unittest.TestCase):
    def test_a_full_url(self):
        s = dd.parse_source("postgres://ada:secret@db.example.com:5433/sales.public.customers")
        self.assertEqual((s.user, s.password, s.host, s.port, s.dbname, s.schema, s.table),
                         ("ada", "secret", "db.example.com", 5433, "sales", "public", "customers"))
        self.assertEqual(s.qualified, "public.customers")

    def test_defaults_encoded_passwords_and_dotted_database_names(self):
        s = dd.parse_source("postgresql://u:p%40ss%2Fword@localhost/my.db.public.t")
        self.assertEqual((s.port, s.password, s.dbname, s.schema, s.table), (5432, "p@ss/word", "my.db", "public", "t"))
        self.assertEqual(dd.parse_source("postgres://localhost/d.s.t").user, "")

    def test_the_password_is_never_shown(self):
        s = dd.parse_source("postgres://ada:hunter2@h/d.public.t")
        self.assertNotIn("hunter2", s.display)
        self.assertIn("***", s.display)
        with self.assertRaises(dd.DiffError) as cm:
            dd.parse_source("postgres://ada:hunter2@h/justadatabase")
        self.assertNotIn("hunter2", str(cm.exception))

    def test_bad_urls_say_how_to_write_one(self):
        for bad, needle in (("mysql://u:p@h/d.s.t", "isn't a Postgres URL"), ("postgres://u:p@h/db_a.customers", "missing the table"),
                            ("postgres://u:p@h/", "missing the table"), ("postgres://u:p@h:abc/d.s.t", "port"),
                            ("postgres:///d.s.t", "no host"), ("customers", "isn't a Postgres URL")):
            with self.subTest(bad=bad), self.assertRaises(dd.DiffError) as cm:
                dd.parse_source(bad)
            self.assertIn(needle, str(cm.exception))


class MergeTests(unittest.TestCase):
    def run_merge(self, a, b):
        return dd.merge(iter(a), iter(b))

    def test_every_kind_of_difference(self):
        a = [((1,), "x"), ((2,), "x"), ((3,), "x"), ((5,), "x")]
        b = [((2,), "x"), ((3,), "CHANGED"), ((4,), "x"), ((5,), "x"), ((6,), "x")]
        r = self.run_merge(a, b)
        self.assertEqual((r.deleted, r.added, r.modified, r.unchanged), ([(1,)], [(4,), (6,)], [(3,)], 2))
        self.assertEqual((r.rows_a, r.rows_b), (4, 5))

    def test_empty_sides(self):
        both = self.run_merge([], [])
        self.assertEqual((both.rows_a, both.rows_b, both.unchanged), (0, 0, 0))
        r = self.run_merge([], [((1,), "x"), ((2,), "x")])
        self.assertEqual((r.added, r.rows_a, r.rows_b), ([(1,), (2,)], 0, 2))
        r = self.run_merge([((1,), "x")], [])
        self.assertEqual((r.deleted, r.rows_a, r.rows_b), ([(1,)], 1, 0))

    def test_identical_streams_have_no_differences(self):
        rows = [((i,), "h") for i in range(100)]
        r = self.run_merge(rows, rows)
        self.assertEqual((r.deleted, r.added, r.modified, r.unchanged), ([], [], [], 100))

    def test_composite_and_text_keys(self):
        a = [(("a", 1), "x"), (("a", 2), "x"), (("b", 1), "x")]
        b = [(("a", 2), "y"), (("b", 1), "x"), (("b", 2), "x")]
        r = self.run_merge(a, b)
        self.assertEqual((r.deleted, r.added, r.modified, r.unchanged), ([("a", 1)], [("b", 2)], [("a", 2)], 1))

    def test_the_key_checks(self):
        cases = [([((1,), "x"), ((1,), "y")], "isn't unique"), ([((2,), "x"), ((1,), "x")], "key order"),
                 ([((1,), "x"), ((None,), "x")], "NULL")]
        for rows, needle in cases:
            with self.subTest(needle=needle), self.assertRaises(dd.DiffError) as cm:
                list(dd.checked(iter(rows), "A", ["id"]))
            self.assertIn(needle, str(cm.exception))
        with self.assertRaises(dd.DiffError) as cm:
            list(dd.checked(iter([((1, "x"), "h"), ((1, "x"), "h")]), "B", ["a", "b"]))
        self.assertIn("a=1, b=x", str(cm.exception))


class OutputFormattingTests(unittest.TestCase):
    def test_database_values_become_json(self):
        got = dd.to_json({"n": Decimal("10.50"), "t": datetime(2024, 1, 2, 3, 4, 5, tzinfo=timezone.utc), "d": date(2024, 1, 2),
                          "b": b"\x01\xff", "f": float("nan"), "l": [1, Decimal("2.5")], "none": None, "ok": True})
        self.assertEqual(got, {"n": "10.50", "t": "2024-01-02T03:04:05+00:00", "d": "2024-01-02", "b": "\\x01ff",
                               "f": "nan", "l": [1, "2.5"], "none": None, "ok": True})
        json.dumps(got)                                                      # nothing left that JSON can't hold

    def test_values_in_the_report(self):
        self.assertEqual([dd.show(v) for v in ("Lagos", None, 5, Decimal("1.50"), True, 'say "hi"', "é")],
                         ['"Lagos"', "NULL", "5", "1.50", "True", '"say \\"hi\\""', '"é"'])

    def test_the_json_writer_always_makes_valid_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "d.json")
            w = dd.JsonDiffWriter(path, {"tool": "datadiff", "n": 3})
            w.section("added")
            w.end_section()                                                  # empty
            w.section("deleted")
            w.item({"k": "é\n"})
            w.item({"k": 2})
            w.end_section()
            w.section("modified")
            w.end_section(last=True)
            self.assertFalse(os.path.exists(path))                           # not there until it is complete
            w.close()
            data = json.load(open(path, encoding="utf-8"))
            self.assertEqual((data["added"], data["deleted"], data["modified"]), ([], [{"k": "é\n"}, {"k": 2}], []))
            self.assertEqual(os.listdir(tmp), ["d.json"])

    def test_an_aborted_write_leaves_nothing_behind(self):
        with tempfile.TemporaryDirectory() as tmp:
            w = dd.JsonDiffWriter(os.path.join(tmp, "d.json"), {})
            w.section("added")
            w.abort()
            self.assertEqual(os.listdir(tmp), [])


# ======================================================================= database tests

def admin_parts():
    d = parse_dsn(PG_CONN)
    return d.get("host", "localhost"), int(d.get("port", 5432)), d["user"], d.get("password", "")


def url(db, table="customers", schema="public"):
    host, port, user, password = admin_parts()
    return f"postgres://{user}:{quote(password, safe='')}@{host}:{port}/{db}.{schema}.{table}"


def dsn(db):
    host, port, user, password = admin_parts()
    return f"host={host} port={port} user={user} password={password} dbname={db}"


@NEEDS_DB
class DiffCase(unittest.TestCase):
    DBS = (("dd_a_test", "en_US.UTF-8"), ("dd_b_test", "C"))

    @classmethod
    def setUpClass(cls):
        admin = psycopg2.connect(PG_CONN)
        admin.autocommit = True
        with admin.cursor() as cur:
            for name, collation in cls.DBS:
                cur.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()", (name,))
                cur.execute(f"DROP DATABASE IF EXISTS {name}")
                try:
                    cur.execute(f"CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE '{collation}' LC_CTYPE '{collation}'")
                except psycopg2.Error:                                         # that locale isn't installed here
                    cur.execute(f"CREATE DATABASE {name}")
        admin.close()

    @classmethod
    def tearDownClass(cls):
        admin = psycopg2.connect(PG_CONN)
        admin.autocommit = True
        with admin.cursor() as cur:
            for name, _ in cls.DBS:
                cur.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()", (name,))
                cur.execute(f"DROP DATABASE IF EXISTS {name}")
        admin.close()

    def setUp(self):
        self.conns = {name: psycopg2.connect(dsn(name)) for name, _ in self.DBS}
        for conn in self.conns.values():
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public; RESET TimeZone")
        self.addCleanup(lambda: [c.close() for c in self.conns.values()])
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(lambda: __import__("shutil").rmtree(self.tmp, ignore_errors=True))

    A, B = "dd_a_test", "dd_b_test"

    def sql(self, db, text, args=None):
        with self.conns[db].cursor() as cur:
            cur.execute(text, args)
            return cur.fetchall() if cur.description else None

    def table(self, db, name, columns, rows):
        self.sql(db, f"CREATE TABLE public.{name} ({columns})")
        if rows:
            with self.conns[db].cursor() as cur:
                width = len(rows[0])
                cur.executemany(f"INSERT INTO public.{name} VALUES ({', '.join(['%s'] * width)})", rows)

    def customers(self, rows_a, rows_b, columns="id integer PRIMARY KEY, name text, email text, city text"):
        self.table(self.A, "customers", columns, rows_a)
        self.table(self.B, "customers", columns, rows_b)

    def run_cli(self, *args, table_a=None, table_b=None):
        out, err = [], io.StringIO()
        with contextlib.redirect_stderr(err):
            code = dd.main([table_a or url(self.A), table_b or url(self.B), *args], out=out.append)
        return code, "\n".join(out), err.getvalue()

    def diff(self, *args, **kw):
        code, out, err = self.run_cli(*args, **kw)
        return code, out, err


class SmallCaseTests(DiffCase):
    ROWS_A = [(1, "Ada", "ada@old.com", "Lagos"), (2, "Bola", "bola@x.com", "Kano"),
              (3, "Chi", "chi@x.com", "Abuja"), (4, "Dayo", "dayo@x.com", "Enugu")]
    ROWS_B = [(1, "Ada", "ada@new.com", "Lagos"), (2, "Bola", "bola@x.com", "Kano"),
              (4, "Dayo", "dayo@x.com", "Ibadan"), (5, "Eze", "eze@x.com", "Kaduna")]

    def test_the_report_has_exactly_the_requested_format(self):
        self.customers(self.ROWS_A, self.ROWS_B)
        code, out, err = self.diff("--key", "id", "--columns", "name,email,city")
        self.assertEqual((code, err), (1, ""))
        self.assertEqual(out, "\n".join([
            "Comparing public.customers in dd_a_test vs dd_b_test", "Rows in A: 4", "Rows in B: 4", "Added (in B not A): 1",
            "Deleted (in A not B): 1", "Modified: 2", "Unchanged: 1", "", "Sample modifications (showing 2):", "id=1:",
            '  email: "ada@old.com" \u2192 "ada@new.com"', "id=4:", '  city: "Enugu" \u2192 "Ibadan"']))

    def test_identical_tables_exit_zero(self):
        self.customers(self.ROWS_A, list(self.ROWS_A))
        code, out, _ = self.diff("--key", "id")
        self.assertEqual(code, 0)
        self.assertIn("Modified: 0", out)
        self.assertIn("Unchanged: 4", out)
        self.assertIn("The tables match.", out)

    def test_empty_tables_and_one_empty_side(self):
        self.customers([], [])
        self.assertEqual(self.diff("--key", "id")[0], 0)
        self.sql(self.B, "INSERT INTO customers VALUES (1, 'x', 'y', 'z')")
        code, out, _ = self.diff("--key", "id")
        self.assertEqual(code, 1)
        self.assertIn("Added (in B not A): 1", out)

    def test_the_columns_flag_controls_what_is_compared(self):
        self.customers(self.ROWS_A, self.ROWS_B)
        only_city = self.diff("--key", "id", "--columns", "city")[1]
        self.assertIn("Modified: 1", only_city)                                # only id 4 changed city; the email change is ignored
        self.assertNotIn("email", only_city)
        self.assertIn("Modified: 2", self.diff("--key", "id", "--columns", "city,email")[1])
        everything = self.diff("--key", "id")[1]                               # no --columns: every shared column
        self.assertIn("Modified: 2", everything)

    def test_a_change_in_an_ignored_column_is_not_a_difference(self):
        self.customers([(1, "Ada", "a@x.com", "Lagos")], [(1, "Ada", "CHANGED@x.com", "Lagos")])
        code, out, _ = self.diff("--key", "id", "--columns", "name,city")
        self.assertEqual(code, 0)
        self.assertIn("Unchanged: 1", out)

    def test_columns_present_on_only_one_side_are_noted_when_comparing_everything(self):
        self.table(self.A, "customers", "id integer PRIMARY KEY, name text, legacy text", [(1, "a", "x")])
        self.table(self.B, "customers", "id integer PRIMARY KEY, name text, extra text", [(1, "a", "y")])
        code, out, err = self.diff("--key", "id")
        self.assertEqual(code, 0)
        self.assertIn("only in A are not compared: legacy", err)
        self.assertIn("only in B are not compared: extra", err)

    def test_sample_size(self):
        rows_a = [(i, f"n{i}", "e", "c") for i in range(1, 21)]
        rows_b = [(i, f"CHANGED{i}", "e", "c") for i in range(1, 21)]
        self.customers(rows_a, rows_b)
        out = self.diff("--key", "id", "--sample", "3")[1]
        self.assertIn("showing 3", out)
        self.assertEqual(out.count("name:"), 3)
        self.assertTrue(out.rstrip().endswith("..."))
        out = self.diff("--key", "id", "--sample", "50")[1]
        self.assertEqual(out.count("name:"), 20)
        self.assertNotIn("...", out)
        self.assertNotIn("Sample modifications", self.diff("--key", "id", "--sample", "0")[1])


class SpecScenarioTests(DiffCase):
    def test_the_example_from_the_task_with_a_table_of_over_ten_thousand_rows(self):
        rng = random.Random(7)
        rows_a = [make_demo.customer(i) for i in range(1, 10433)]
        ids = [r[0] for r in rows_a]
        deleted = set(rng.sample(ids, 40))
        modified = set(rng.sample([i for i in ids if i not in deleted], 312))
        rows_b = [(i, n, e.replace("@old.com", "@new.com") if i in modified else e, c) for i, n, e, c in rows_a if i not in deleted]
        rows_b += [make_demo.customer(i) for i in range(20001, 20028)]
        self.customers(rows_a, rows_b)
        path = os.path.join(self.tmp, "diff.json")
        code, out, _ = self.diff("--key", "id", "--columns", "name,email,city", "--output", path)
        self.assertEqual(code, 1)
        for line in ("Rows in A: 10,432", "Rows in B: 10,419", "Added (in B not A): 27", "Deleted (in A not B): 40",
                     "Modified: 312", "Unchanged: 10,080", "Sample modifications (showing 5):"):
            self.assertIn(line, out)
        data = json.load(open(path))
        self.assertEqual({d["key"]["id"] for d in data["deleted"]}, deleted)
        self.assertEqual({d["key"]["id"] for d in data["modified"]}, modified)
        self.assertEqual({d["key"]["id"] for d in data["added"]}, set(range(20001, 20028)))
        self.assertEqual(data["summary"]["unchanged"], 10080)


class HashingTests(DiffCase):
    """The reason the hash isn't a plain concat_ws: it would call different rows identical."""

    PAIRS = {
        "the separator inside a value": (("a|b", "c"), ("a", "b|c")),
        "NULL versus an empty string": ((None, "x"), ("", "x")),
        "NULL moved to the other column": (("x", None), (None, "x")),
        "a backslash": (("a\\", "|"), ("a", "\\|")),
        "NULL versus the text \\N": ((None, "x"), ("\\N", "x")),
    }

    def hash_of(self, row, naive=False):
        cols = ["c1", "c2"]
        expr = sql.SQL("concat_ws('|', c1, c2)") if naive else dd.row_text(cols)
        with self.conns[self.A].cursor() as cur:
            cur.execute(sql.SQL("SELECT md5({}) FROM (SELECT %s::text AS c1, %s::text AS c2) t").format(expr), row)
            return cur.fetchone()[0]

    def test_plain_concat_ws_is_fooled_by_these(self):
        fooled = {label for label, (x, y) in self.PAIRS.items() if self.hash_of(x, naive=True) == self.hash_of(y, naive=True)}
        # concat_ws skips NULLs and doesn't escape the separator, so it calls these different rows "the same":
        self.assertEqual(fooled, {"the separator inside a value", "NULL moved to the other column"})

    def test_the_tools_hash_tells_them_all_apart(self):
        for label, (x, y) in self.PAIRS.items():
            with self.subTest(label):
                self.assertNotEqual(self.hash_of(x), self.hash_of(y))
        self.assertEqual(self.hash_of(("same", None)), self.hash_of(("same", None)))

    def test_the_whole_tool_catches_them(self):
        pairs = list(self.PAIRS.values())
        rows_a = [(i, *x) for i, (x, _) in enumerate(pairs, 1)]
        rows_b = [(i, *y) for i, (_, y) in enumerate(pairs, 1)]
        self.customers(rows_a, rows_b, "id integer PRIMARY KEY, c1 text, c2 text")
        code, out, _ = self.diff("--key", "id")
        self.assertIn(f"Modified: {len(pairs)}", out)
        self.assertIn("Unchanged: 0", out)

    def test_null_to_null_is_not_a_change(self):
        self.customers([(1, None, None, None)], [(1, None, None, None)])
        self.assertEqual(self.diff("--key", "id")[0], 0)


class ColumnDiffTests(DiffCase):
    def modified(self, *args):
        path = os.path.join(self.tmp, "d.json")
        self.diff(*args, "--output", path)
        return json.load(open(path))["modified"]

    def test_each_modification_lists_only_the_columns_that_changed(self):
        self.customers([(1, "Ada", "a@x.com", "Lagos")], [(1, "Ada", "b@x.com", "Abuja")])
        (m,) = self.modified("--key", "id")
        self.assertEqual(m["changes"], {"email": {"a": "a@x.com", "b": "b@x.com"}, "city": {"a": "Lagos", "b": "Abuja"}})
        self.assertEqual(m["a"]["city"], "Lagos")
        self.assertEqual(m["b"]["name"], "Ada")

    def test_nulls_are_shown_as_null(self):
        self.customers([(1, "Ada", None, "Lagos")], [(1, "Ada", "a@x.com", None)])
        out = self.diff("--key", "id")[1]
        self.assertIn('email: NULL \u2192 "a@x.com"', out)
        self.assertIn('city: "Lagos" \u2192 NULL', out)

    def test_values_that_look_equal_but_are_not_are_reported_consistently(self):
        cols = "id integer PRIMARY KEY, price numeric"
        self.table(self.A, "customers", cols, [(1, Decimal("1.0"))])
        self.table(self.B, "customers", cols, [(1, Decimal("1.00"))])
        (m,) = self.modified("--key", "id")                                  # the hash says different, so the column diff must too
        self.assertEqual(list(m["changes"]), ["price"])
        self.assertEqual(m["changes"]["price"], {"a": "1.0", "b": "1.00"})

    def test_types_survive_into_json(self):
        cols = "id integer PRIMARY KEY, amount numeric(10,2), at timestamptz, flag boolean, tags text[], doc jsonb"
        self.table(self.A, "customers", cols, [(1, Decimal("10.50"), datetime(2024, 1, 1, tzinfo=timezone.utc), True, ["a"], '{"x": 1}')])
        self.table(self.B, "customers", cols, [(1, Decimal("10.75"), datetime(2024, 1, 2, tzinfo=timezone.utc), False, ["a", "b"], '{"x": 2}')])
        (m,) = self.modified("--key", "id")
        self.assertEqual(m["changes"]["amount"], {"a": "10.50", "b": "10.75"})
        self.assertEqual(m["changes"]["at"], {"a": "2024-01-01T00:00:00+00:00", "b": "2024-01-02T00:00:00+00:00"})
        self.assertEqual(m["changes"]["flag"], {"a": True, "b": False})
        self.assertEqual(m["changes"]["tags"], {"a": ["a"], "b": ["a", "b"]})
        self.assertEqual(m["changes"]["doc"], {"a": {"x": 1}, "b": {"x": 2}})

    def test_the_same_moment_is_equal_whatever_each_databases_time_zone_is(self):
        cols = "id integer PRIMARY KEY, at timestamptz"
        self.sql(self.A, "ALTER DATABASE dd_a_test SET TimeZone = 'Asia/Tokyo'")
        self.sql(self.B, "ALTER DATABASE dd_b_test SET TimeZone = 'America/New_York'")
        self.addCleanup(lambda: [self.sql(db, f"ALTER DATABASE {db} RESET TimeZone") for db in (self.A, self.B)])
        rows = [(1, "2024-03-01 12:00:00+00"), (2, "2024-07-01 00:30:00+00")]
        self.table(self.A, "customers", cols, rows)
        self.table(self.B, "customers", cols, rows)
        self.assertEqual(self.diff("--key", "id")[0], 0)

    def test_many_modifications_in_small_batches(self):
        rows_a = [(i, f"n{i}", "e", "c") for i in range(1, 101)]
        rows_b = [(i, f"CHANGED{i}" if i % 2 else f"n{i}", "e", "c") for i in range(1, 101)]
        self.customers(rows_a, rows_b)
        path = os.path.join(self.tmp, "d.json")
        out = self.diff("--key", "id", "--batch-size", "7", "--output", path)[1]
        self.assertIn("Modified: 50", out)
        self.assertEqual(len(json.load(open(path))["modified"]), 50)


class KeyTests(DiffCase):
    def test_composite_keys_for_an_scd2_style_table(self):
        cols = "customer_id integer, valid_from date, valid_to date, name text, city text, is_current boolean, PRIMARY KEY (customer_id, valid_from)"
        before = [(1, "2024-01-01", None, "Ada", "Lagos", True), (2, "2024-01-01", None, "Bola", "Kano", True)]
        after = [(1, "2024-01-01", "2024-05-31", "Ada", "Lagos", False), (1, "2024-06-01", None, "Ada", "Abuja", True),
                 (2, "2024-01-01", None, "Bola", "Kano", True)]
        self.table(self.A, "customers", cols, before)
        self.table(self.B, "customers", cols, after)
        path = os.path.join(self.tmp, "d.json")
        code, out, _ = self.diff("--key", "customer_id,valid_from", "--output", path)
        self.assertEqual(code, 1)
        for line in ("Added (in B not A): 1", "Modified: 1", "Unchanged: 1", "customer_id=1, valid_from=2024-01-01:",
                     'valid_to: NULL \u2192 "2024-05-31"', "is_current: True \u2192 False"):
            self.assertIn(line, out)
        data = json.load(open(path))
        self.assertEqual(data["key"], ["customer_id", "valid_from"])
        self.assertEqual(data["added"][0]["key"], {"customer_id": 1, "valid_from": "2024-06-01"})

    def test_text_keys_are_matched_even_when_the_two_databases_sort_differently(self):
        keys = ["a_b", "aB", "Ab", "a-b", "B1", "b1", "_x", "Z", "z", "10", "9", "é", "ab c", "A_B"]
        cols = "k text PRIMARY KEY, v text"
        self.table(self.A, "customers", cols, [(k, "same") for k in keys])
        self.table(self.B, "customers", cols, [(k, "CHANGED" if k == "b1" else "same") for k in keys if k != "Z"] + [("new key", "x")])
        code, out, err = self.diff("--key", "k")
        self.assertEqual(err, "")
        for line in ("Rows in A: 14", "Rows in B: 14", "Added (in B not A): 1", "Deleted (in A not B): 1", "Modified: 1", "Unchanged: 12"):
            self.assertIn(line, out)

    def test_uuid_and_date_keys(self):
        for ktype, make in (("uuid", lambda i: f"00000000-0000-0000-0000-{i:012d}"), ("date", lambda i: f"2024-01-{i:02d}")):
            with self.subTest(ktype):
                for db in (self.A, self.B):
                    self.sql(db, "DROP TABLE IF EXISTS customers")
                cols = f"k {ktype} PRIMARY KEY, v text"
                self.table(self.A, "customers", cols, [(make(i), "x") for i in range(1, 6)])
                self.table(self.B, "customers", cols, [(make(i), "y" if i == 3 else "x") for i in range(2, 7)])
                out = self.diff("--key", "k")[1]
                for line in ("Added (in B not A): 1", "Deleted (in A not B): 1", "Modified: 1", "Unchanged: 3"):
                    self.assertIn(line, out)

    def test_a_missing_key_column_is_explained(self):
        self.customers([(1, "a", "b", "c")], [(1, "a", "b", "c")])
        code, _, err = self.diff("--key", "ID")
        self.assertEqual(code, 2)
        self.assertIn("key column 'ID' doesn't exist in A", err)
        self.assertIn("did you mean 'id'", err)
        self.assertIn("Its columns are: id, name, email, city", err)

    def test_a_missing_compared_column_names_the_side(self):
        self.table(self.A, "customers", "id integer PRIMARY KEY, name text, phone text", [(1, "a", "p")])
        self.table(self.B, "customers", "id integer PRIMARY KEY, name text", [(1, "a")])
        code, _, err = self.diff("--key", "id", "--columns", "name,phone")
        self.assertEqual(code, 2)
        self.assertIn("column 'phone' doesn't exist in B", err)

    def test_keys_of_different_types_are_refused(self):
        self.table(self.A, "customers", "id integer PRIMARY KEY, v text", [(1, "a")])
        self.table(self.B, "customers", "id text PRIMARY KEY, v text", [("1", "a")])
        code, _, err = self.diff("--key", "id")
        self.assertEqual(code, 2)
        self.assertIn("different types: integer in A and text in B", err)

    def test_a_key_that_is_not_unique_is_refused_on_either_side(self):
        cols = "id integer, name text"
        for dup_in in (self.A, self.B):
            with self.subTest(dup_in):
                for db in (self.A, self.B):
                    self.sql(db, "DROP TABLE IF EXISTS customers")
                    self.table(db, "customers", cols, [(1, "a"), (2, "b"), (2, "c")] if db == dup_in else [(1, "a"), (2, "b")])
                code, _, err = self.diff("--key", "id")
                self.assertEqual(code, 2)
                self.assertIn(f"isn't unique in {'A' if dup_in == self.A else 'B'}: id=2 appears more than once", err)
        self.assertEqual(self.diff("--key", "id", "--output", os.path.join(self.tmp, "none.json"))[0], 2)
        self.assertFalse(os.path.exists(os.path.join(self.tmp, "none.json")))      # no half-made file left behind

    def test_a_null_key_is_refused(self):
        self.table(self.A, "customers", "id integer, name text", [(1, "a"), (None, "b")])
        self.table(self.B, "customers", "id integer, name text", [(1, "a")])
        code, _, err = self.diff("--key", "id")
        self.assertEqual(code, 2)
        self.assertIn("key (id) is NULL", err)

    def test_composite_keys_that_repeat_are_refused(self):
        self.table(self.A, "customers", "a integer, b integer, v text", [(1, 1, "x"), (1, 1, "y")])
        self.table(self.B, "customers", "a integer, b integer, v text", [(1, 1, "x")])
        self.assertIn("a=1, b=1 appears more than once", self.diff("--key", "a,b")[2])


class ProblemTests(DiffCase):
    def test_a_table_that_does_not_exist_lists_what_does(self):
        self.table(self.A, "customers", "id integer PRIMARY KEY, v text", [])
        self.table(self.B, "orders", "id integer PRIMARY KEY, v text", [])
        self.table(self.B, "payments", "id integer PRIMARY KEY, v text", [])
        code, _, err = self.diff("--key", "id")
        self.assertEqual(code, 2)
        self.assertIn("no table public.customers in database dd_b_test", err)
        self.assertIn("Tables in schema public: orders, payments", err)

    def test_connection_failures_are_explained_without_leaking_the_password(self):
        self.customers([], [])
        host, port, user, _ = admin_parts()
        bad = f"postgres://{user}:topsecretword@{host}:{port}/{self.A}.public.customers"
        code, _, err = self.diff("--key", "id", table_a=bad)
        self.assertEqual(code, 2)
        self.assertIn("Couldn't connect to A", err)
        self.assertNotIn("topsecretword", err)
        code, _, err = self.diff("--key", "id", table_b=f"postgres://{user}:x@{host}:1/{self.B}.public.customers")
        self.assertEqual(code, 2)
        self.assertIn("Couldn't connect to B", err)

    def test_comparing_a_table_with_itself_is_refused(self):
        self.customers([], [])
        code, _, err = self.diff("--key", "id", table_b=url(self.A))
        self.assertEqual(code, 2)
        self.assertIn("same table", err)

    def test_other_usage_mistakes(self):
        self.customers([], [])
        self.assertIn("at least one column", self.diff("--key", ",")[2])
        self.assertIn("only makes sense together", self.diff("--key", "id", "--partition-size", "month")[2])
        self.table(self.A, "only_id", "id integer PRIMARY KEY", [])
        self.table(self.B, "only_id", "id integer PRIMARY KEY", [])
        self.assertIn("no columns to compare", self.diff("--key", "id", table_a=url(self.A, "only_id"), table_b=url(self.B, "only_id"))[2])

    def test_the_tool_only_reads(self):
        self.customers([(1, "a", "b", "c")], [(1, "a", "b", "c")])
        conn = dd.connect(dd.parse_source(url(self.A)), "A")
        with conn.cursor() as cur:
            cur.execute("SHOW transaction_read_only")
            self.assertEqual(cur.fetchone()[0], "on")
            with self.assertRaises(psycopg2.errors.ReadOnlySqlTransaction):
                cur.execute("INSERT INTO public.customers VALUES (9, 'x', 'y', 'z')")
        conn.close()

    def test_two_tables_in_the_same_database_can_be_compared(self):
        cols = "id integer PRIMARY KEY, v text"
        self.table(self.A, "snapshot_1", cols, [(1, "a"), (2, "b")])
        self.table(self.A, "snapshot_2", cols, [(1, "a"), (2, "CHANGED"), (3, "c")])
        code, out, _ = self.diff("--key", "id", table_a=url(self.A, "snapshot_1"), table_b=url(self.A, "snapshot_2"))
        self.assertEqual(code, 1)
        self.assertIn("Comparing dd_a_test.public.snapshot_1 vs dd_a_test.public.snapshot_2", out)
        self.assertIn("Added (in B not A): 1", out)
        self.assertIn("Modified: 1", out)


class MemoryTests(DiffCase):
    def test_a_large_table_with_few_differences_does_not_load_the_tables_into_memory(self):
        n = 150_000
        for db in (self.A, self.B):
            self.sql(db, "CREATE TABLE customers (id integer PRIMARY KEY, name text, email text, city text)")
            self.sql(db, f"INSERT INTO customers SELECT g, 'name ' || g, 'person' || g || '@example.com', 'city ' || (g % 50) FROM generate_series(1, {n}) g")
        self.sql(self.B, "UPDATE customers SET city = 'moved' WHERE id % 7500 = 0")
        tracemalloc.start()
        try:
            outcome = dd.compare_tables(dd.parse_source(url(self.A)), dd.parse_source(url(self.B)), ["id"])
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertEqual((outcome.rows_a, outcome.rows_b, outcome.modified, outcome.unchanged), (n, n, 20, n - 20))
        self.assertLess(peak / 1e6, 25, f"peak {peak / 1e6:.1f} MB: rows are being kept in memory")


# ======================================================================= the stretch goal: partitions

class PartitionTests(DiffCase):
    COLS = "id integer PRIMARY KEY, created_at timestamptz, status text, amount numeric"

    def build(self, seed):
        rng = random.Random(seed)
        n = 3000
        for db in (self.A, self.B):
            self.sql(db, f"CREATE TABLE customers ({self.COLS})")
            self.sql(db, f"INSERT INTO customers SELECT g, timestamptz '2023-01-01 06:00+00' + (g % 420) * interval '1 day', "
                         f"'new', (g % 97) / 4.0 FROM generate_series(1, {n}) g")
        pick = lambda k: rng.sample(range(1, n + 1), k)
        self.sql(self.B, "UPDATE customers SET status = 'changed' WHERE id = ANY(%s)", (pick(25),))
        self.sql(self.B, "DELETE FROM customers WHERE id = ANY(%s)", (pick(15),))
        self.sql(self.B, "UPDATE customers SET created_at = created_at + interval '75 days' WHERE id = ANY(%s)", (pick(5),))   # rows that change partition
        self.sql(self.B, "DELETE FROM customers WHERE date_trunc('month', created_at) = timestamptz '2023-03-01'")             # a whole partition
        self.sql(self.B, "INSERT INTO customers SELECT g, timestamptz '2024-08-10 00:00+00' + g * interval '1 hour', 'late', 1 "
                         "FROM generate_series(%s, %s) g", (n + 1, n + 10))                                                   # a brand new partition
        self.sql(self.A, "UPDATE customers SET amount = amount + 1 WHERE id = ANY(%s)", (pick(8),))

    def outcome(self, *args, columns="status,amount,created_at"):
        path = os.path.join(self.tmp, f"d{len(os.listdir(self.tmp))}.json")
        code, out, err = self.diff("--key", "id", "--columns", columns, "--output", path, *args)
        self.assertEqual(err, "")
        data = json.load(open(path))
        keys = {s: sorted(d["key"]["id"] for d in data[s]) for s in ("added", "deleted", "modified")}
        return data["summary"], keys, out

    def test_partition_mode_gives_exactly_the_same_answer_as_comparing_everything(self):
        for seed in (1, 2, 3):
            with self.subTest(seed=seed):
                for db in (self.A, self.B):
                    self.sql(db, "DROP TABLE IF EXISTS customers")
                self.build(seed)
                for columns in ("status,amount,created_at", "status,amount"):       # whether the partition column itself is compared
                    full = self.outcome(columns=columns)
                    for args in (("--partition-by", "created_at"), ("--partition-by", "created_at", "--partition-size", "week"),
                                 ("--partition-by", "created_at", "--partition-size", "year"), ("--partition-by", "id", "--partition-size", "500")):
                        with self.subTest(columns=columns, partition=args):
                            part = self.outcome(*args, columns=columns)
                            self.assertEqual(part[0], full[0])
                            self.assertEqual(part[1], full[1])
                self.assertGreater(full[0]["modified"], 20)
                self.assertGreater(full[0]["deleted"], 100)                         # the deleted month
                self.assertEqual(full[0]["added"], 10)

    def test_only_the_partitions_that_differ_are_compared_row_by_row(self):
        for db in (self.A, self.B):
            self.sql(db, f"CREATE TABLE customers ({self.COLS})")
            self.sql(db, "INSERT INTO customers SELECT g, timestamptz '2023-01-01 06:00+00' + (g % 360) * interval '1 day', 'x', 1 "
                         "FROM generate_series(1, 6000) g")
        self.sql(self.B, "UPDATE customers SET status = 'changed' WHERE id = 100")
        outcome = dd.compare_tables(dd.parse_source(url(self.A)), dd.parse_source(url(self.B)), ["id"], ["status"],
                                    partition=dd.Partitioning("created_at", "month"))
        p = outcome.partitions
        self.assertEqual((p["compared"], p["different"]), (12, 1))
        self.assertLess(p["rows_in_different"], 700)                                # one month out of twelve
        self.assertEqual((outcome.modified, outcome.unchanged, outcome.rows_a), (1, 5999, 6000))
        out = "\n".join(dd.report(outcome, 5))
        self.assertIn("Partitions: 12 compared, 1 differ", out)

    def test_identical_tables_need_no_row_by_row_work_at_all(self):
        for db in (self.A, self.B):
            self.sql(db, f"CREATE TABLE customers ({self.COLS})")
            self.sql(db, "INSERT INTO customers SELECT g, timestamptz '2023-01-01' + g * interval '1 day', 'x', 1 FROM generate_series(1, 500) g")
        code, out, _ = self.diff("--key", "id", "--partition-by", "created_at")
        self.assertEqual(code, 0)
        self.assertIn("0 differ", out)
        self.assertIn("Unchanged: 500", out)

    def test_swapping_two_rows_values_is_noticed(self):
        for db in (self.A, self.B):
            self.sql(db, "CREATE TABLE customers (id integer PRIMARY KEY, created_at date, v text)")
            self.sql(db, "INSERT INTO customers VALUES (1, '2024-01-05', 'one'), (2, '2024-01-06', 'two')")
        self.sql(self.B, "UPDATE customers SET v = CASE id WHEN 1 THEN 'two' ELSE 'one' END")
        code, out, _ = self.diff("--key", "id", "--columns", "v", "--partition-by", "created_at")
        self.assertEqual(code, 1)
        self.assertIn("Modified: 2", out)                                           # the same values, but on different keys

    def test_bad_partition_choices_are_explained(self):
        for db in (self.A, self.B):
            self.sql(db, f"CREATE TABLE customers ({self.COLS})")
        for args, needle in ((("--partition-by", "status"), "Partition by a date/timestamp column or an integer"),
                             (("--partition-by", "nope"), "doesn't exist in A"),
                             (("--partition-by", "created_at", "--partition-size", "fortnight"), "must be one of"),
                             (("--partition-by", "id", "--partition-size", "-5"), "positive number")):
            with self.subTest(args=args):
                code, _, err = self.diff("--key", "id", *args)
                self.assertEqual(code, 2)
                self.assertIn(needle, err)


if __name__ == "__main__":
    unittest.main()

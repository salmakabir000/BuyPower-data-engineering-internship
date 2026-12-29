#!/usr/bin/env python3
"""
benchmark.py - races two ways of comparing the same two tables.

    python3 benchmark.py postgresql://postgres:password@localhost:5432/postgres [rows]
    python3 benchmark.py partitions postgresql://postgres:password@localhost:5432/postgres [rows]

NAIVE  pulls every column of every row from both databases into Python and compares them there.
HASH   is datadiff: the databases compute an md5 per row, so only keys and hashes travel, and only the
       rows that differ are fetched.

Each runs in its own process so its peak memory is its own. "Data moved" counts the bytes of values sent from the
database to Python. (Here the databases are on the same machine, so the time gap is the SMALLEST it will ever be:
a real network makes the difference in data moved matter far more.)
"""

import json
import resource
import subprocess
import sys
import time

import psycopg2

COLUMNS = [f"c{i}" for i in range(1, 11)]


def build(admin_dsn, rows):
    admin = psycopg2.connect(admin_dsn)
    admin.autocommit = True
    base = admin_dsn.rsplit("/", 1)[0]
    with admin.cursor() as cur:
        for name in ("diff_bench_a", "diff_bench_b"):
            cur.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()", (name,))
            cur.execute(f"DROP DATABASE IF EXISTS {name}")
            cur.execute(f"CREATE DATABASE {name}")
    cols = ", ".join(f"{c} text" for c in COLUMNS)
    values = ", ".join(f"substr(md5(g::text || '{c}'), 1, 20 + (g % 12))" for c in COLUMNS)
    for name in ("diff_bench_a", "diff_bench_b"):
        conn = psycopg2.connect(f"{base}/{name}")
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(f"CREATE TABLE wide (id integer PRIMARY KEY, {cols})")
            cur.execute(f"INSERT INTO wide SELECT g, {values} FROM generate_series(1, {rows}) g")
        conn.close()
    conn = psycopg2.connect(f"{base}/diff_bench_b")
    conn.autocommit = True
    with conn.cursor() as cur:                                  # B differs from A in about 0.1% of its rows
        cur.execute(f"UPDATE wide SET c3 = 'changed' WHERE id % 1000 = 0")
        cur.execute(f"DELETE FROM wide WHERE id % 1000 = 500")
        cur.execute(f"INSERT INTO wide SELECT g + {rows}, {values} FROM generate_series(1, {max(rows // 1000, 1)}) g")
    conn.close()
    return base


def naive(base):
    moved, data = 0, []
    for name in ("diff_bench_a", "diff_bench_b"):
        conn = psycopg2.connect(f"{base}/{name}")
        with conn.cursor() as cur:
            cur.execute(f"SELECT id, {', '.join(COLUMNS)} FROM wide")
            rows = {r[0]: r[1:] for r in cur.fetchall()}        # everything, into memory
        moved += sum(len(v) for r in rows.values() for v in r) + 8 * len(rows)
        data.append(rows)
        conn.close()
    a, b = data
    deleted = [k for k in a if k not in b]
    added = [k for k in b if k not in a]
    modified = [k for k in a if k in b and a[k] != b[k]]
    return {"added": len(added), "deleted": len(deleted), "modified": len(modified)}, moved


def hashed(base):
    import datadiff
    src = lambda name: datadiff.parse_source(f"{base}/{name}.public.wide".replace("postgresql://", "postgres://"))
    o = datadiff.compare_tables(src("diff_bench_a"), src("diff_bench_b"), ["id"])
    moved = (o.rows_a + o.rows_b) * (6 + 32) + (o.added + o.deleted + 2 * o.modified) * 250     # keys + hashes, then the differing rows
    return {"added": o.added, "deleted": o.deleted, "modified": o.modified}, moved


def worker(kind, base):
    start = time.perf_counter()
    summary, moved = (naive if kind == "naive" else hashed)(base)
    print(json.dumps({"kind": kind, "seconds": time.perf_counter() - start, "summary": summary, "moved_mb": moved / 1e6,
                      "peak_mb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024}))


def partition_race(admin_dsn, rows):
    """Compares everything row by row versus partition-first, when the changes sit in only 2 of 24 months."""
    import datadiff

    admin = psycopg2.connect(admin_dsn)
    admin.autocommit = True
    base = admin_dsn.rsplit("/", 1)[0]
    with admin.cursor() as cur:
        for name in ("diff_bench_a", "diff_bench_b"):
            cur.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()", (name,))
            cur.execute(f"DROP DATABASE IF EXISTS {name}")
            cur.execute(f"CREATE DATABASE {name}")
    for name in ("diff_bench_a", "diff_bench_b"):
        conn = psycopg2.connect(f"{base}/{name}")
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE events (id integer PRIMARY KEY, created_at timestamptz, status text, payload text)")
            cur.execute(f"INSERT INTO events SELECT g, timestamptz '2022-01-01' + (g % 730) * interval '1 day', 'ok', "
                        f"md5(g::text) || md5((g * 7)::text) FROM generate_series(1, {rows}) g")
            if name.endswith("_b"):
                cur.execute("UPDATE events SET status = 'changed' WHERE created_at >= '2023-05-01' AND created_at < '2023-07-01' AND id % 40 = 0")
        conn.close()
    src = lambda name: datadiff.parse_source(f"{base}/{name}.public.events".replace("postgresql://", "postgres://"))
    runs = {}
    for label, partition in (("everything", None), ("partitioned", datadiff.Partitioning("created_at", "month"))):
        start = time.perf_counter()
        o = datadiff.compare_tables(src("diff_bench_a"), src("diff_bench_b"), ["id"], ["status", "payload"], partition=partition)
        runs[label] = (time.perf_counter() - start, o)
    def moved(o):      # keys and hashes streamed to Python, plus the checksum rows in partition mode
        if o.partitions:
            return (2 * o.partitions["rows_in_different"]) * (6 + 32) + 2 * o.partitions["compared"] * 40
        return (o.rows_a + o.rows_b) * (6 + 32)

    print(f"\n{rows:,} rows, changes in 2 of 24 monthly partitions:")
    for label, (seconds, o) in runs.items():
        extra = f", {o.partitions['different']} of {o.partitions['compared']} partitions compared row by row" if o.partitions else ""
        print(f"  {label:12}{seconds:>6.1f}s   {moved(o) / 1e6:>5.1f} MB of keys+hashes moved   {o.modified} modified{extra}")
    a, b = runs["everything"][1], runs["partitioned"][1]
    assert (a.added, a.deleted, a.modified, a.unchanged) == (b.added, b.deleted, b.modified, b.unchanged), "the two modes disagree!"
    print(f"  Same answer. Time: {runs['everything'][0] / runs['partitioned'][0]:.1f}x (the databases still hash every row);"
          f" data moved: {moved(a) / moved(b):.0f}x less.")


def main():
    if len(sys.argv) >= 4 and sys.argv[1] == "worker":
        return worker(sys.argv[2], sys.argv[3])
    if len(sys.argv) >= 3 and sys.argv[1] == "partitions":
        return partition_race(sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else 600000)
    admin_dsn, rows = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 200000
    print(f"Building two tables of {rows:,} rows x 10 text columns (about {rows * 270 / 1e6:.0f} MB each)...")
    base = build(admin_dsn, rows)
    results = {}
    for kind in ("naive", "hash"):
        out = subprocess.run([sys.executable, __file__, "worker", kind, base], capture_output=True, text=True, check=True)
        results[kind] = json.loads(out.stdout.strip().splitlines()[-1])
    print(f"\n{'':8}{'time':>9}{'data moved':>14}{'peak memory':>14}   found")
    for kind, r in results.items():
        s = r["summary"]
        print(f"{kind:8}{r['seconds']:>8.1f}s{r['moved_mb']:>11.0f} MB{r['peak_mb']:>11.0f} MB   "
              f"{s['added']} added, {s['deleted']} deleted, {s['modified']} modified")
    n, h = results["naive"], results["hash"]
    assert n["summary"] == h["summary"], "the two methods disagree!"
    print(f"\nSame answer. Hash: {n['seconds'] / h['seconds']:.1f}x faster, {n['moved_mb'] / h['moved_mb']:.0f}x less data moved, "
          f"{n['peak_mb'] / h['peak_mb']:.1f}x less memory.")


if __name__ == "__main__":
    main()

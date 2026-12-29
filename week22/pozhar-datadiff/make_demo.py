#!/usr/bin/env python3
"""
make_demo.py - builds two small demo databases for trying datadiff.

    python3 make_demo.py postgresql://postgres:password@localhost:5432/postgres

Creates databases diff_demo_a and diff_demo_b, each with public.customers. A has 10,432 customers. B is A after
some changes: 40 customers deleted, 27 new ones added and 312 modified (a new email or city). Then:

    python3 datadiff.py postgres://postgres:password@localhost/diff_demo_a.public.customers \\
                        postgres://postgres:password@localhost/diff_demo_b.public.customers \\
                        --key id --columns name,email,city --output diff.json
"""

import random
import sys

import psycopg2

CITIES = ["Lagos", "Abuja", "Kano", "Ibadan", "Port Harcourt", "Enugu", "Kaduna", "Benin City"]
FIRST = ["Ada", "Tunde", "Ngozi", "Musa", "Amina", "Chidi", "Zainab", "Emeka", "Fatima", "Seun"]


def customer(i):
    name = f"{FIRST[i % len(FIRST)]} {i}"
    return (i, name, f"{name.split()[0].lower()}{i}@old.com", CITIES[i % len(CITIES)])


def main(admin_dsn):
    rng = random.Random(42)
    admin = psycopg2.connect(admin_dsn)
    admin.autocommit = True
    with admin.cursor() as cur:
        for name in ("diff_demo_a", "diff_demo_b"):
            cur.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()", (name,))
            cur.execute(f"DROP DATABASE IF EXISTS {name}")
            cur.execute(f"CREATE DATABASE {name}")
    base = admin_dsn.rsplit("/", 1)[0]
    rows_a = [customer(i) for i in range(1, 10433)]
    ids = [r[0] for r in rows_a]
    deleted = set(rng.sample(ids, 40))
    modified = set(rng.sample([i for i in ids if i not in deleted], 312))
    rows_b = []
    for i, name, email, city in rows_a:
        if i in deleted:
            continue
        if i in modified:
            if rng.random() < 0.5:
                email = email.replace("@old.com", "@new.com")
            else:
                city = rng.choice([c for c in CITIES if c != city])
        rows_b.append((i, name, email, city))
    rows_b += [customer(i) for i in range(20001, 20028)]                    # 27 new customers
    for name, rows in (("diff_demo_a", rows_a), ("diff_demo_b", rows_b)):
        conn = psycopg2.connect(f"{base}/{name}")
        with conn, conn.cursor() as cur:
            cur.execute("CREATE TABLE public.customers (id integer PRIMARY KEY, name text NOT NULL, email text, city text)")
            cur.executemany("INSERT INTO public.customers VALUES (%s, %s, %s, %s)", rows)
        conn.close()
        print(f"{name}: {len(rows):,} customers")
    print("Expected differences: 27 added, 40 deleted, 312 modified.")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(sys.argv[1])

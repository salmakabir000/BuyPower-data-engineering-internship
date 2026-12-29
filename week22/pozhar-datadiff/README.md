# datadiff - compare two Postgres tables

When you change a pipeline, how do you know you didn't break its output? When you migrate from system A to system B,
how do you prove the data is the same? `datadiff` compares two tables and reports exactly which rows were **added**,
**deleted** or **modified**, and which columns changed in each modified row.

    python3 datadiff.py \
        postgres://user:pass@localhost/db_a.public.customers \
        postgres://user:pass@localhost/db_b.public.customers \
        --key id --columns name,email,city --output diff.json

    Comparing public.customers in db_a vs db_b
    Rows in A: 10,432
    Rows in B: 10,419
    Added (in B not A): 27
    Deleted (in A not B): 40
    Modified: 312
    Unchanged: 10,080

    Sample modifications (showing 5):
    id=10:
      email: "ada10@old.com" → "ada10@new.com"
    id=119:
      city: "Benin City" → "Kaduna"
    ...

    Full diff written to diff.json

(`Unchanged` is B's 10,419 rows minus the 312 modified and the 27 added. The example in the task says 10,053, which subtracts
the added rows twice.)

## Try it
    pip install -r requirements.txt
    python3 make_demo.py postgresql://postgres:password@localhost:5432/postgres     # builds diff_demo_a and diff_demo_b
    python3 datadiff.py postgres://postgres:password@localhost/diff_demo_a.public.customers \
                        postgres://postgres:password@localhost/diff_demo_b.public.customers \
                        --key id --columns name,email,city --output diff.json

## Usage
A table is written `postgres://user:pass@host[:port]/DATABASE.SCHEMA.TABLE`. The two tables can be in different databases, on
different servers, or two tables in the same database (two snapshots). Put special characters in a password as `%40` for `@`, `%2F` for `/`.
To keep passwords out of your shell history, leave `:pass` out and set `PGPASSWORD` (or use `~/.pgpass`).

| option | meaning |
|---|---|
| `--key id` | the column that identifies a row. Several can be given: `--key customer_id,valid_from` |
| `--columns a,b,c` | the columns to compare; all others are ignored. Default: every column both tables have (columns on only one side are noted) |
| `--output diff.json` | write the full diff to a JSON file |
| `--sample 5` | how many modified rows to show (default 5) |
| `--partition-by COL`, `--partition-size S` | compare in partitions first (see "Stretch goal") |
| `--batch-size`, `--fetch-size` | tuning: how many differing rows to fetch at once, and how many rows to stream at once |

**Exit code:** 0 if the tables match, 1 if they differ, 2 if something went wrong. So it works in a script or CI:
`datadiff ... && echo "migration verified"`.

## The JSON file
Complete and re-loadable (`json.load`). It is written as it goes and only moved to its final name when finished, so a crash can't leave a broken file.

    {
      "tool": "datadiff", "format_version": 1, "generated_at": "...",
      "a": {"source": "postgres://user:***@host:5432/db_a.public.customers", "rows": 10432},
      "b": {...}, "key": ["id"], "columns": ["name", "email", "city"],
      "summary": {"rows_a": 10432, "rows_b": 10419, "added": 27, "deleted": 40, "modified": 312, "unchanged": 10080},
      "added":    [{"key": {"id": 20001}, "row": {"id": 20001, "name": "...", ...}}, ...],
      "deleted":  [{"key": {"id": 17},    "row": {...}}, ...],
      "modified": [{"key": {"id": 10}, "changes": {"email": {"a": "ada10@old.com", "b": "ada10@new.com"}},
                    "a": {...whole compared row in A...}, "b": {...in B...}}, ...]
    }

Passwords are never written. Values keep their meaning: numbers stay numbers, `numeric` and dates become strings (so no digit is lost), NULL is `null`.
Rows contain the key and the compared columns only (`--columns` decides what is looked at).

## How it works
1. **Connect** to both databases and check that the key and the columns exist on both sides (and that the key is the same type).
2. **Stream and merge.** Each table is read in key order through a server-side cursor, and the two streams are merged like two sorted lists.
   Each row is reduced to its key and an `md5` hash of the compared columns, which *Postgres* computes. A key only in A is **deleted**, only in B is **added**,
   in both with different hashes is **modified**, in both with the same hash is unchanged. Only the keys that differ are remembered.
3. **Fetch the differences.** For just those keys, the full rows are fetched (in batches) and compared column by column.

(The task suggests pulling all keys into Python sets. A sorted merge gives the same answer but never holds more than one chunk of rows, which is what lets it handle tables that don't fit in memory.)

Details that matter for correctness (each has tests):
* **The hash can't be fooled.** Plain `concat_ws('|', a, b)` skips NULLs and doesn't escape the separator, so `('a|b','c')` and `('a','b|c')` hash the same, and so do `('x',NULL)` and `(NULL,'x')`.
  datadiff escapes `\` and `|` and writes NULL as `\N`, so all of these hash differently.
* **No dependence on sort order.** Two databases can sort text differently (collations). Text keys are compared in byte order on both sides, so the merge is always right. (The tests use one `en_US` and one `C` database.)
* **Same text on both sides.** Sessions run in UTC with full float precision. "Is this column different?" uses the same text the hash was made from, so the hash and the per-column report never disagree (`1.0` and `1.00` differ in both).
* **It only reads.** Sessions are read-only, and each is a single `REPEATABLE READ` snapshot, so the result isn't disturbed by writes during the run.
* **A key that can't be trusted is refused:** duplicates, NULLs, or different types on the two sides stop the run with a message, instead of giving a wrong answer.

## Why hash-based comparison is faster than row-by-row
The obvious way to compare two tables is to pull every row from both into Python and compare them. That has two costs that grow with the table:
**every column of every row crosses the network**, and **everything has to fit in memory**. Comparing hashes removes both. Postgres reduces each row to one 32-character hash
*where the data lives*, so only a key and a hash travel (about 40 bytes per row, however wide the row is). Rows are fetched in full only for the few that differ.
The cost then depends on how much is *different*, not how big the rows are.

I measured it (`python3 benchmark.py <dsn>`): two tables of 200,000 rows x 10 text columns on the same machine, differing in 600 rows:

| | time | data moved | peak memory |
|---|---|---|---|
| pull everything into Python | 1.4 s | 105 MB | 522 MB |
| hash (datadiff) | 1.4 s | 15 MB | 33 MB |

Same answer; **7x less data moved, 16x less memory, and no speed-up on this machine.** That last part is honest: both methods still make Postgres read every row, and moving data
between two programs on one computer is almost free. The advantage appears when data has to cross a real network (105 MB at 100 Mbit/s is about 8 seconds, 15 MB about 1 second: an estimate from the sizes, not a measurement)
and, above all, when the tables are bigger than memory. The naive method needed 522 MB for just 200,000 rows, so a table 50 times bigger would not fit, while datadiff's memory stays flat.

## Stretch goal: partitions first
    python3 datadiff.py <A> <B> --key id --partition-by created_at --partition-size month

Instead of streaming every row, the databases first compute one checksum **per partition** (here, per month): the row count and the sum of a number taken from each row's md5. The key is part of the checksum,
so swapping the values of two rows is noticed. Only partitions whose checksums differ are then compared row by row. Partitions can be a date/timestamp column (`day`, `week`, `month`, `quarter`, `year`) or an integer column
(`--partition-by id --partition-size 100000`). A row that moves to another partition is found (both partitions differ, and both are examined). Results are identical to the full comparison: the tests check this on randomized changes
(modified rows, deleted rows, new rows, rows that change partition, a whole deleted partition, a whole new partition).

Measured (`python3 benchmark.py partitions <dsn>`): 600,000 rows where the changes sit in 2 of 24 months:

| | time | keys+hashes moved |
|---|---|---|
| everything | 2.6 to 4.0 s | 46 MB |
| partitioned (2 of 24 partitions compared row by row) | 2.8 to 4.4 s | 4 MB |

**12x less data moved, but no speed-up on one machine**, for the same reason as above: producing the checksums still makes the database hash every row, about 1 second per side here, which is the same work as the full pass.
What partitioning saves is the streaming of unchanged rows over the network and through Python. So it helps most when the databases are remote or the table is huge; it does not make hashing the table free.
The task says this approach can diff a billion-row table in minutes. I could not test anything near that size, so I can't confirm it; the reasoning is that checksums are plain aggregates, which Postgres can compute in parallel, while the ordered row stream cannot be.

## Comparing two snapshots of an SCD2 table
A slowly-changing dimension keeps history: when a customer changes, the old row is closed (`valid_to`, `is_current = false`) and a new row is added. To see what a pipeline run changed, copy the table before and after:

    CREATE TABLE dim_customer_snap1 AS SELECT * FROM dim_customer;       -- before
    -- ... run the SCD2 update ...
    CREATE TABLE dim_customer_snap2 AS SELECT * FROM dim_customer;       -- after

    python3 datadiff.py postgres://.../db.public.dim_customer_snap1 postgres://.../db.public.dim_customer_snap2 \
        --key customer_id,valid_from --output scd2_diff.json

An SCD2 table is identified by the business key *and* the version, hence the two-column key. The closed-off rows show up as **modified** (`valid_to` and `is_current` changed), the new versions as **added**.

## Tests
    export PG_CONN=postgresql://postgres:password@localhost:5432/datadiff_test
    python3 -m unittest test_datadiff -v

52 tests. They create two throwaway databases (`dd_a_test` with the `en_US` collation, `dd_b_test` with `C`) and refuse to run unless the database in `PG_CONN` has "test" in its name. They cover URL parsing, the hash collisions above, the merge,
the exact report format, a table of over 10,000 rows with the numbers from the task, `--columns`, JSON completeness, composite/text/uuid/date keys across different collations, every error message, memory use on a 150,000-row table, and partition mode.

## Limitations
* Values are compared as the text Postgres prints, so `1.0` and `1.00` count as different, and an `int` column holding 1 equals a `text` column holding "1".
* A table needs a key that identifies each row. Non-integer keys are matched by their text form.
* The two databases are read at slightly different moments (each is a consistent snapshot, but there is no shared clock). For a migration, pause writes first.
* `md5` collisions are possible in theory (a 128-bit hash); a collision would make a modified row look unchanged. The chance is about 1 in 10^20 even for a billion rows.
* It compares data, not structure: it doesn't report differences in column types, indexes or constraints.
* Table and column names are case-sensitive and must match exactly.

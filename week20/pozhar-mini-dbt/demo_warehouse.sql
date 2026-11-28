-- A small stand-in for a GitHub-events star schema, so the example project runs on any database.
-- Load it with:  psql -U postgres -d <database> -f demo_warehouse.sql
DROP SCHEMA IF EXISTS demo_wh CASCADE;
CREATE SCHEMA demo_wh;

CREATE TABLE demo_wh.dim_actor (actor_sk SERIAL PRIMARY KEY, actor_id BIGINT NOT NULL, login TEXT NOT NULL);
INSERT INTO demo_wh.dim_actor (actor_sk, actor_id, login) VALUES (-1, -1, 'unknown');
INSERT INTO demo_wh.dim_actor (actor_id, login) SELECT g, 'user_' || g FROM generate_series(1, 200) g;

CREATE TABLE demo_wh.dim_repo (repo_sk SERIAL PRIMARY KEY, repo_id BIGINT NOT NULL, repo_name TEXT NOT NULL);
INSERT INTO demo_wh.dim_repo (repo_sk, repo_id, repo_name) VALUES (-1, -1, 'unknown/unknown');
INSERT INTO demo_wh.dim_repo (repo_id, repo_name) SELECT g, 'org_' || (g % 7) || '/repo_' || g FROM generate_series(1, 60) g;

CREATE TABLE demo_wh.dim_event_type (event_type_sk SERIAL PRIMARY KEY, event_type TEXT NOT NULL);
INSERT INTO demo_wh.dim_event_type (event_type) VALUES
    ('PushEvent'), ('PullRequestEvent'), ('IssuesEvent'), ('WatchEvent'), ('ForkEvent'), ('IssueCommentEvent');

CREATE TABLE demo_wh.dim_date (date_sk INTEGER PRIMARY KEY, full_date DATE NOT NULL, year INTEGER, month INTEGER,
                               day INTEGER, day_of_week INTEGER);
INSERT INTO demo_wh.dim_date
SELECT to_char(d, 'YYYYMMDD')::int, d::date, extract(year FROM d)::int, extract(month FROM d)::int,
       extract(day FROM d)::int, extract(isodow FROM d)::int
FROM generate_series('2024-01-01'::date, '2024-03-31'::date, '1 day') d;

CREATE TABLE demo_wh.fact_events (
    event_id TEXT PRIMARY KEY, actor_sk INTEGER NOT NULL, repo_sk INTEGER NOT NULL,
    event_type_sk INTEGER NOT NULL, date_sk INTEGER NOT NULL, created_at TIMESTAMPTZ NOT NULL);
INSERT INTO demo_wh.fact_events
SELECT 'evt_' || g, 1 + (g * 7919) % 200, 1 + (g * 104729) % 60, 1 + (g * 31) % 6,
       to_char(x.d, 'YYYYMMDD')::int, x.d + ((g * 37) % 86400) * interval '1 second'
FROM generate_series(1, 5000) g, LATERAL (SELECT date '2024-01-01' + (g % 91) AS d) x;

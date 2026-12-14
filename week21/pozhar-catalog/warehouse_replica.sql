-- A small replica of the Week 6-7 star schema (same tables, columns and constraints), used by the tests.
-- Some events have empty keys and many share a timestamp, like real data does.
DROP TABLE IF EXISTS fact_events, dim_event_type, dim_actor, dim_repo, dim_date CASCADE;

CREATE TABLE dim_actor (actor_sk SERIAL PRIMARY KEY, actor_id BIGINT NOT NULL UNIQUE, login TEXT NOT NULL, display_name TEXT, url TEXT);
CREATE TABLE dim_repo (repo_sk SERIAL PRIMARY KEY, repo_id BIGINT NOT NULL UNIQUE, repo_name TEXT NOT NULL, repo_url TEXT);
CREATE TABLE dim_event_type (event_type_sk SERIAL PRIMARY KEY, event_type_name TEXT NOT NULL UNIQUE);
CREATE TABLE dim_date (date_sk INTEGER PRIMARY KEY, date DATE NOT NULL, year INTEGER NOT NULL, quarter INTEGER NOT NULL,
                       month INTEGER NOT NULL, month_name TEXT NOT NULL, day INTEGER NOT NULL, day_of_week INTEGER NOT NULL,
                       day_name TEXT NOT NULL, is_weekend BOOLEAN NOT NULL);
CREATE TABLE fact_events (
    event_sk SERIAL PRIMARY KEY, event_id TEXT NOT NULL UNIQUE,
    event_type_sk INTEGER REFERENCES dim_event_type (event_type_sk), actor_sk INTEGER REFERENCES dim_actor (actor_sk),
    repo_sk INTEGER REFERENCES dim_repo (repo_sk), date_sk INTEGER REFERENCES dim_date (date_sk),
    created_at TIMESTAMPTZ NOT NULL);

INSERT INTO dim_event_type (event_type_name) VALUES ('PushEvent'), ('PullRequestEvent'), ('IssuesEvent'), ('WatchEvent'),
    ('ForkEvent'), ('IssueCommentEvent'), ('CreateEvent'), ('DeleteEvent');
INSERT INTO dim_actor (actor_id, login, display_name, url)
    SELECT g, 'user_' || g, CASE WHEN g % 3 = 0 THEN 'User Number ' || g END, 'https://github.com/user_' || g
    FROM generate_series(1, 50) g;
INSERT INTO dim_repo (repo_id, repo_name, repo_url)
    SELECT g, 'org_' || (g % 5) || '/repo_' || g, 'https://github.com/org_' || (g % 5) || '/repo_' || g
    FROM generate_series(1, 20) g;
INSERT INTO dim_date
    SELECT to_char(d, 'YYYYMMDD')::int, d::date, extract(year FROM d)::int, extract(quarter FROM d)::int,
           extract(month FROM d)::int, to_char(d, 'FMMonth'), extract(day FROM d)::int, extract(isodow FROM d)::int,
           to_char(d, 'FMDay'), extract(isodow FROM d) IN (6, 7)
    FROM generate_series('2020-01-01'::date, '2030-12-31'::date, '1 day') d;
INSERT INTO fact_events (event_id, event_type_sk, actor_sk, repo_sk, date_sk, created_at)
    SELECT (34829531000 + g)::text,
           CASE WHEN g % 90 = 0 THEN NULL ELSE 1 + (g * 31) % 8 END,
           CASE WHEN g % 50 = 0 THEN NULL ELSE 1 + (g * 7919) % 50 END,
           CASE WHEN g % 70 = 0 THEN NULL ELSE 1 + (g * 104729) % 20 END,
           to_char(t, 'YYYYMMDD')::int, t
    FROM (SELECT g, timestamptz '2024-01-15 12:00:00+00' + (g / 10) * interval '17 minutes' AS t
          FROM generate_series(1, 3000) g) s;

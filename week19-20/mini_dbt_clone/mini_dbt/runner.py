from .config import load_project, load_profile
from .parser import parse_models, compile_model_sql
from .dag import build_graph, topological_sort, downstream_of
from .exceptions import ExecutionError


def _source_map(project_config):
    mapping = {}

    for source in project_config.get("sources", []) or []:
        source_name = source["name"]
        schema = source.get("schema", source_name)

        for table in source.get("tables", []) or []:
            table_name = table["name"] if isinstance(table, dict) else table
            mapping[(source_name, table_name)] = (
                f'"{schema}"."{table_name}"'
            )

    return mapping


def compile_project(project_dir="."):
    project_dir, config = load_project(project_dir)

    models = parse_models(
        project_dir / config.get("model-path", "models")
    )

    graph = build_graph(models)
    order = topological_sort(graph)
    source_map = _source_map(config)

    for model in models.values():
        model.compiled_sql = compile_model_sql(
            model, models, source_map
        )

    target = project_dir / "target" / "compiled"
    target.mkdir(parents=True, exist_ok=True)

    for name, model in models.items():
        (target / f"{name}.sql").write_text(
            model.compiled_sql + "\n",
            encoding="utf-8",
        )

    return project_dir, config, models, graph, order


def _connect(profile):
    try:
        import psycopg2

        return psycopg2.connect(
            host=profile["host"],
            port=profile["port"],
            user=profile["user"],
            password=profile["password"],
            dbname=profile["database"],
            connect_timeout=int(profile.get("connect_timeout", 10)),
        )

    except Exception as exc:
        raise ExecutionError(
            f"Could not connect to PostgreSQL: {exc}"
        ) from exc


def _quote_identifier(identifier):
    return '"' + str(identifier).replace('"', '""') + '"'


def _drop_existing_relation(cursor, schema, name):
    cursor.execute(
        """
        SELECT c.relkind
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n
          ON n.oid = c.relnamespace
        WHERE n.nspname = %s
          AND c.relname = %s
        """,
        (schema, name),
    )

    result = cursor.fetchone()

    if result is None:
        return

    relation_type = result[0]

    qualified = (
        f"{_quote_identifier(schema)}."
        f"{_quote_identifier(name)}"
    )

    if relation_type in ("r", "p"):
        cursor.execute(
            f"DROP TABLE {qualified} CASCADE"
        )

    elif relation_type == "v":
        cursor.execute(
            f"DROP VIEW {qualified} CASCADE"
        )

    elif relation_type == "m":
        cursor.execute(
            f"DROP MATERIALIZED VIEW {qualified} CASCADE"
        )

    else:
        raise ExecutionError(
            f"Cannot replace '{name}': unsupported PostgreSQL "
            f"relation type '{relation_type}'"
        )


def run_project(project_dir=".", selected=None):
    project_dir, config, models, graph, order = compile_project(
        project_dir
    )

    if selected:
        if not selected.endswith("+"):
            raise ExecutionError(
                "Selector must end with '+' "
                "(example: --select actor_event_summary+)"
            )

        selected_name = selected[:-1]
        included = downstream_of(graph, selected_name)
        order = [
            name for name in order
            if name in included
        ]

    profile = load_profile(project_dir, config)
    schema = profile.get("schema", "public")

    conn = _connect(profile)

    try:
        with conn:
            with conn.cursor() as cur:
                quoted_schema = _quote_identifier(schema)

                cur.execute(
                    f"CREATE SCHEMA IF NOT EXISTS {quoted_schema}"
                )

                for name in order:
                    model = models[name]

                    _drop_existing_relation(
                        cur, schema, name
                    )

                    qualified = (
                        f"{quoted_schema}."
                        f"{_quote_identifier(name)}"
                    )

                    if model.materialized == "table":
                        cur.execute(
                            f"CREATE TABLE {qualified} "
                            f"AS {model.compiled_sql}"
                        )

                    elif model.materialized == "view":
                        cur.execute(
                            f"CREATE VIEW {qualified} "
                            f"AS {model.compiled_sql}"
                        )

                    else:
                        raise ExecutionError(
                            f"Unsupported materialization for '{name}'"
                        )

                    print(
                        f"OK {name} ({model.materialized})"
                    )

    except Exception as exc:
        raise ExecutionError(
            f"Model execution failed: {exc}"
        ) from exc

    finally:
        conn.close()

    return order

import pytest

from mini_dbt.parser import parse_model, compile_model_sql
from mini_dbt.exceptions import ParseError


def test_parser_extracts_refs_and_materialization(tmp_path):
    path = tmp_path / "orders.sql"
    path.write_text(
        "{{ config(materialized='table') }} "
        "SELECT * FROM {{ ref('stg_orders') }}"
    )

    model = parse_model(path)

    assert model.refs == ["stg_orders"]
    assert model.materialized == "table"


def test_view_is_default_materialization(tmp_path):
    path = tmp_path / "customers.sql"
    path.write_text("SELECT * FROM customers")

    model = parse_model(path)

    assert model.materialized == "view"


def test_compile_replaces_ref(tmp_path):
    path = tmp_path / "final.sql"
    path.write_text("SELECT * FROM {{ ref('base') }}")

    model = parse_model(path)
    models = {"base": object(), "final": model}

    compiled = compile_model_sql(model, models)

    assert "FROM base" in compiled
    assert "{{ ref(" not in compiled


def test_compile_replaces_source(tmp_path):
    path = tmp_path / "staging.sql"
    path.write_text(
        "SELECT * FROM {{ source('warehouse', 'fact_events') }}"
    )

    model = parse_model(path)

    compiled = compile_model_sql(
        model,
        {"staging": model},
        {("warehouse", "fact_events"): '"public"."fact_events"'},
    )

    assert '"public"."fact_events"' in compiled
    assert "{{ source(" not in compiled


def test_unknown_model_reference_is_rejected(tmp_path):
    path = tmp_path / "final.sql"
    path.write_text("SELECT * FROM {{ ref('missing_model') }}")

    model = parse_model(path)

    with pytest.raises(ParseError, match="unknown model"):
        compile_model_sql(model, {"final": model})


def test_undeclared_source_is_rejected(tmp_path):
    path = tmp_path / "staging.sql"
    path.write_text(
        "SELECT * FROM {{ source('warehouse', 'unknown_table') }}"
    )

    model = parse_model(path)

    with pytest.raises(ParseError, match="not declared"):
        compile_model_sql(model, {"staging": model})


def test_unsupported_template_is_rejected(tmp_path):
    path = tmp_path / "final.sql"
    path.write_text("SELECT {{ unsupported('value') }}")

    model = parse_model(path)

    with pytest.raises(ParseError, match="unsupported"):
        compile_model_sql(model, {"final": model})


def test_unsupported_materialization_is_rejected(tmp_path):
    path = tmp_path / "orders.sql"
    path.write_text(
        "{{ config(materialized='incremental') }} SELECT * FROM orders"
    )

    with pytest.raises(ParseError, match="unsupported materialization"):
        parse_model(path)

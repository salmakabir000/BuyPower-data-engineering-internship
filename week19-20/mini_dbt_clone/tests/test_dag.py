import pytest

from mini_dbt.dag import (
    build_graph,
    topological_sort,
    downstream_of,
    upstream_of,
)
from mini_dbt.exceptions import DagError


def test_topological_sort_and_downstream():
    graph = {
        "base": [],
        "middle": ["base"],
        "final": ["middle"],
    }

    order = topological_sort(graph)

    assert order.index("base") < order.index("middle")
    assert order.index("middle") < order.index("final")
    assert downstream_of(graph, "middle") == {"middle", "final"}


def test_upstream_dependencies():
    graph = {
        "base": [],
        "middle": ["base"],
        "final": ["middle"],
    }

    assert upstream_of(graph, "final") == {"base", "middle"}


def test_cycle_is_rejected():
    graph = {"a": ["b"], "b": ["a"]}

    with pytest.raises(DagError, match="Circular dependency"):
        topological_sort(graph)


def test_unknown_dependency_is_rejected():
    models = {
        "orders": type("Model", (), {"refs": ["missing_model"]})()
    }

    with pytest.raises(DagError, match="unknown model"):
        build_graph(models)


def test_unknown_selected_model_is_rejected():
    graph = {"base": [], "final": ["base"]}

    with pytest.raises(DagError, match="Unknown selected model"):
        downstream_of(graph, "missing_model")


def test_unknown_upstream_model_is_rejected():
    graph = {"base": [], "final": ["base"]}

    with pytest.raises(DagError, match="Unknown selected model"):
        upstream_of(graph, "missing_model")

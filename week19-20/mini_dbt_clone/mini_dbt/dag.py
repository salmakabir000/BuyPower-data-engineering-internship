from collections import defaultdict, deque
from .exceptions import DagError


def build_graph(models):
    graph = {name: list(model.refs) for name, model in models.items()}
    for name, dependencies in graph.items():
        for dependency in dependencies:
            if dependency not in models:
                raise DagError(f"Model '{name}' depends on unknown model '{dependency}'")
    return graph


def topological_sort(graph):
    indegree = {node: len(deps) for node, deps in graph.items()}
    downstream = defaultdict(list)
    for node, deps in graph.items():
        for dep in deps:
            downstream[dep].append(node)
    queue = deque(sorted(node for node, degree in indegree.items() if degree == 0))
    order = []
    while queue:
        node = queue.popleft()
        order.append(node)
        for child in sorted(downstream[node]):
            indegree[child] -= 1
            if indegree[child] == 0:
                queue.append(child)
    if len(order) != len(graph):
        cycle_nodes = sorted(node for node, degree in indegree.items() if degree > 0)
        raise DagError("Circular dependency detected involving: " + ", ".join(cycle_nodes))
    return order


def downstream_of(graph, selected):
    if selected not in graph:
        raise DagError(f"Unknown selected model '{selected}'")
    result = {selected}
    changed = True
    while changed:
        changed = False
        for model, deps in graph.items():
            if model not in result and any(dep in result for dep in deps):
                result.add(model)
                changed = True
    return result


def upstream_of(graph, selected):
    if selected not in graph:
        raise DagError(f"Unknown selected model '{selected}'")
    result = set()
    stack = list(graph[selected])
    while stack:
        node = stack.pop()
        if node not in result:
            result.add(node)
            stack.extend(graph[node])
    return result

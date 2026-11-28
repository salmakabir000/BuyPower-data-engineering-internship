"""
dag.py - builds the dependency graph between models and checks it.

If model B contains {{ ref('A') }}, then B depends on A: A must be built first. The models
and these dependencies form a DAG (directed acyclic graph). "Acyclic" is the important
word: if A needs B and B needs A, there is no valid order, and mini_dbt says so up front
instead of failing half way through a run.

    DAG(models)              builds the graph; raises DagError (missing or duplicate models)
                             or CycleError (circular dependencies)
    dag.ordered()            model names in a valid build order
    dag.upstream(name)       everything this model depends on (directly or indirectly)
    dag.downstream(name)     everything that depends on this model
    dag.select([...])        resolves --select expressions to a set of model names

Selector syntax (like dbt):
    dim_customer        just that model
    dim_customer+       the model and everything downstream of it
    +dim_customer       the model and everything upstream of it
    +dim_customer+      both directions
    dim_customer+1      the model and its direct children only (a number limits the depth)
    2+dim_customer      the model and its parents and grandparents
    stg_*               every model whose name matches the pattern
    a+ b                several selectors (separated by spaces) are combined
"""

import difflib
import fnmatch
import heapq
import re

SELECTOR_RE = re.compile(r"^(?:(\d*)\+)?([\w*?]+)(?:\+(\d*))?$")


class DagError(Exception):
    """The models can't form a valid graph (duplicate or missing models), or a selector is wrong."""


class CycleError(DagError):
    """Models depend on each other in a circle."""


def _suggest(name, candidates):
    close = difflib.get_close_matches(name, list(candidates), n=1)
    return f" Did you mean '{close[0]}'?" if close else ""


class DAG:
    def __init__(self, models):
        self.models = {}
        for model in models:
            if model.name in self.models:
                raise DagError(f"Two models are both called '{model.name}': {self.models[model.name].path} and {model.path}")
            self.models[model.name] = model

        self.parents = {name: [] for name in self.models}
        self.children = {name: [] for name in self.models}
        for model in models:
            for ref in model.refs:
                if ref not in self.models:
                    raise DagError(f"Model '{model.name}' ({model.path}) uses ref('{ref}'), but there is no model "
                                   f"called '{ref}'.{_suggest(ref, self.models)}")
                self.parents[model.name].append(ref)
                self.children[ref].append(model.name)
        for name in self.children:
            self.children[name].sort()
        self._order = self._topological_order()

    # ---- ordering and cycle detection

    def _topological_order(self):
        """Kahn's algorithm: repeatedly take a model whose parents are all done. Ties are broken
        alphabetically so the order is the same every time."""
        waiting = {name: len(parents) for name, parents in self.parents.items()}
        ready = [name for name, count in waiting.items() if count == 0]
        heapq.heapify(ready)
        order = []
        while ready:
            name = heapq.heappop(ready)
            order.append(name)
            for child in self.children[name]:
                waiting[child] -= 1
                if waiting[child] == 0:
                    heapq.heappush(ready, child)
        if len(order) < len(self.models):
            raise CycleError(self._describe_cycle(set(self.models) - set(order)))
        return order

    def _describe_cycle(self, stuck):
        """Every model left over has a parent that is also left over, so following
        parents must eventually come back to a model we have already seen: that's the circle."""
        node = min(stuck)
        path, position = [node], {node: 0}
        while True:
            node = min(p for p in self.parents[node] if p in stuck)
            if node in position:
                cycle = path[position[node]:] + [node]
                break
            position[node] = len(path)
            path.append(node)
        files = ", ".join(self.models[name].path for name in dict.fromkeys(cycle))
        return (f"Circular dependency: {' -> '.join(cycle)}. Each model in this circle uses ref() to read the "
                f"next one, so none of them can be built first. Break the circle by removing one of these ref() "
                f"calls. Files involved: {files}")

    def ordered(self, names=None):
        """Model names in build order, optionally limited to a subset."""
        return [name for name in self._order if names is None or name in names]

    # ---- walking the graph

    @staticmethod
    def _walk(start, neighbours, depth):
        seen, frontier, level = set(), [start], 0
        while frontier and (depth is None or level < depth):
            following = []
            for name in frontier:
                for other in neighbours[name]:
                    if other not in seen:
                        seen.add(other)
                        following.append(other)
            frontier, level = following, level + 1
        return seen

    def upstream(self, name, depth=None):
        return self._walk(name, self.parents, depth)

    def downstream(self, name, depth=None):
        return self._walk(name, self.children, depth)

    # ---- --select

    def select(self, selectors):
        """Resolves selector expressions (see the module docstring) to a set of model names."""
        chosen = set()
        for selector in selectors:
            match = SELECTOR_RE.match(selector.strip())
            if not match:
                raise DagError(f"'{selector}' isn't a valid selector. Examples: dim_customer, dim_customer+, "
                               "+fact_orders, +fact_orders+, dim_customer+1, stg_*")
            left, pattern, right = match.groups()
            if any(c in pattern for c in "*?"):
                names = fnmatch.filter(sorted(self.models), pattern)
            else:
                names = [pattern] if pattern in self.models else []
            if not names:
                raise DagError(f"The selector '{selector}' matched no models.{_suggest(pattern, self.models)}")
            for name in names:
                chosen.add(name)
                if left is not None:
                    chosen |= self.upstream(name, int(left) if left else None)
                if right is not None:
                    chosen |= self.downstream(name, int(right) if right else None)
        return chosen

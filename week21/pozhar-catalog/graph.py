"""
graph.py - draws a lineage graph as an SVG picture: upstream tables on the left, downstream on the right.

A table's column is how many steps it is from the raw data. An arrow that skips over a column would pass
behind the boxes there and look like it connects to them, so it gets an empty "stepping stone" slot in
every column it crosses and is routed through those slots.
"""

import html

NODE_W, NODE_H, COL_GAP, ROW_GAP, PAD = 210, 44, 70, 14, 16
STYLES = {  # kind -> (fill, outline)
    "table": ("#d9f0dd", "#2e7d32"),
    "view": ("#dce9fb", "#1565c0"),
    "missing": ("#f1f1f1", "#9a9a9a"),
}


def esc(text):
    return html.escape(str(text), quote=True)


def layout(nodes, edges):
    """nodes: set of keys; edges: [(upstream, downstream)] (edges touching other keys are ignored).
    Returns {'positions', 'routes', 'layer', 'width', 'height'}."""
    nodes = set(nodes)
    parents = {n: [] for n in nodes}
    children = {n: [] for n in nodes}
    for up, down in edges:
        if up in nodes and down in nodes and up != down:
            parents[down].append(up)
            children[up].append(down)

    layer = {}

    def depth(node, stack=()):
        if node in layer:
            return layer[node]
        if node in stack:                       # a cycle: don't recurse forever
            return 0
        layer[node] = 1 + max((depth(p, stack + (node,)) for p in parents[node]), default=-1)
        return layer[node]

    for node in sorted(nodes):
        depth(node)
    for node in sorted(nodes):                  # a table with nothing upstream sits right next to its first reader
        if not parents[node] and children[node]:
            layer[node] = min(layer[c] for c in children[node]) - 1
    low = min(layer.values(), default=0)
    layer = {n: v - low for n, v in layer.items()}

    full_parents = {n: list(parents[n]) for n in nodes}
    routes = []
    for up, down in sorted((u, d) for u, d in edges if u in nodes and d in nodes and u != d):
        chain, previous = [], up
        for column in range(layer[up] + 1, layer[down]):
            stone = ("~stone", f"{up}>{down}@{column}")
            layer[stone] = column
            full_parents[stone] = [previous]
            chain.append(stone)
            previous = stone
        full_parents[down] = [p for p in full_parents[down] if p != up] + [previous]
        routes.append((up, down, chain))

    full_children = {k: [] for k in layer}
    for key, ps in full_parents.items():
        for p in ps:
            full_children[p].append(key)

    columns = {}
    for key in sorted(layer, key=str):
        columns.setdefault(layer[key], []).append(key)
    row_of = {key: row for depth_ in columns for row, key in enumerate(columns[depth_])}

    def reorder(depths, neighbours):
        for depth_ in depths:                   # keep each box near the average height of its neighbours
            def centre(key):
                rows = [row_of[n] for n in neighbours.get(key, [])]
                return sum(rows) / len(rows) if rows else row_of[key]
            columns[depth_].sort(key=lambda k: (centre(k), str(k)))
            for row, key in enumerate(columns[depth_]):
                row_of[key] = row

    depths = sorted(columns)
    for _ in range(4):
        reorder(depths, full_parents)
        reorder(reversed(depths), full_children)
    reorder(depths, full_parents)

    positions = {k: (PAD + layer[k] * (NODE_W + COL_GAP), PAD + row_of[k] * (NODE_H + ROW_GAP)) for k in layer}
    width = PAD * 2 + (max(columns, default=0) + 1) * NODE_W + max(columns, default=0) * COL_GAP
    height = PAD * 2 + max((len(c) for c in columns.values()), default=1) * (NODE_H + ROW_GAP)
    return {"positions": positions, "routes": routes, "layer": layer, "width": width, "height": height}


def route_path(up, down, chain, positions):
    x, y = positions[up]
    cx, cy = x + NODE_W, y + NODE_H / 2
    path = f"M{cx},{cy}"
    for stone in chain:
        sx, sy = positions[stone]
        mid, sy = (cx + sx) / 2, sy + NODE_H / 2
        path += f" C{mid},{cy} {mid},{sy} {sx},{sy} L{sx + NODE_W},{sy}"
        cx, cy = sx + NODE_W, sy
    ex, ey = positions[down][0], positions[down][1] + NODE_H / 2
    mid = (cx + ex) / 2
    return path + f" C{mid},{cy} {mid},{ey} {ex},{ey}"


def render(nodes, edges, focus=None):
    """nodes: {key: {'label', 'kind' ('table'|'view'|'missing'), 'href' (or None)}}; returns the SVG as text."""
    geometry = layout(set(nodes), edges)
    positions, width, height = geometry["positions"], geometry["width"], geometry["height"]
    fit = f"max-width:100%;height:auto;min-width:{min(width, 600)}px"
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" '
             f'style="{fit}" role="img" aria-label="Lineage graph">',
             '<defs><marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" '
             'orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#8a93a6"/></marker></defs>']
    for up, down, chain in geometry["routes"]:
        parts.append(f'<path d="{route_path(up, down, chain, positions)}" fill="none" stroke="#b4bccb" stroke-width="1.5" '
                     'marker-end="url(#arrow)"/>')
    for key, info in nodes.items():
        x, y = positions[key]
        fill, outline = STYLES[info["kind"]]
        is_focus = key == focus
        label = info["label"] if len(info["label"]) <= 27 else info["label"][:26] + "\u2026"
        sub = info.get("sublabel", "")
        sub = sub if len(sub) <= 34 else sub[:33] + "\u2026"
        rect = (f'<rect x="{x}" y="{y}" width="{NODE_W}" height="{NODE_H}" rx="7" fill="{fill}" stroke="{outline}" '
                f'stroke-width="{3.5 if is_focus else 1.5}"' + (' stroke-dasharray="4 3"' if info["kind"] == "missing" else "") + "/>")
        weight = 700 if is_focus else 600
        if sub:
            text = (f'<text x="{x + 10}" y="{y + 19}" font-weight="{weight}">{esc(label)}</text>'
                    f'<text class="sub" x="{x + 10}" y="{y + 34}">{esc(sub)}</text>')
        else:
            text = f'<text x="{x + 10}" y="{y + NODE_H / 2 + 4}" font-weight="{weight}">{esc(label)}</text>'
        full_name = f'{info["sublabel"]}.{info["label"]}' if sub else info["label"]
        body = f'<g class="node"><title>{esc(full_name)} ({info["kind"]})</title>{rect}{text}</g>'
        parts.append(f'<a href="{esc(info["href"])}">{body}</a>' if info.get("href") else body)
    parts.append("</svg>")
    return "".join(parts)

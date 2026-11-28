"""
docs.py - writes the project's documentation as ONE static HTML file (no server, no internet needed).

For every model it shows: what it is built as and where, its description, the columns documented
with -- @column annotations, the models and sources it reads from, the models that read from it,
and its SQL (as written and as compiled). At the top is a lineage graph of the whole project:
click any box to jump to that model.
"""

import html
from datetime import datetime

from .runner import compile_nodes

NODE_W, NODE_H, COL_GAP, ROW_GAP, PAD = 190, 32, 80, 14, 16
COLORS = {  # materialization -> (fill, outline)
    "table": ("#d9f0dd", "#2e7d32"),
    "view": ("#dce9fb", "#1565c0"),
    "incremental": ("#fde9d3", "#e65100"),
    "source": ("#ececec", "#616161"),
}

CSS = """
*{box-sizing:border-box}body{margin:0;font:15px/1.5 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;color:#1f2430;background:#f6f7f9}
header{background:#1f2430;color:#fff;padding:18px 28px}header h1{margin:0;font-size:22px}header p{margin:4px 0 0;color:#aeb6c8;font-size:13px}
.layout{display:flex;align-items:flex-start}
nav{width:270px;flex:none;position:sticky;top:0;height:100vh;overflow:auto;background:#fff;border-right:1px solid #e2e5ea;padding:16px}
nav input{width:100%;padding:7px 9px;border:1px solid #c9ced8;border-radius:6px;font-size:14px;margin-bottom:12px}
nav h3{margin:14px 0 4px;font-size:11px;letter-spacing:.06em;text-transform:uppercase;color:#7a8294}
nav a{display:block;padding:2px 6px;border-radius:4px;color:#1f2430;text-decoration:none;font-size:13.5px}nav a:hover{background:#eef1f6}
main{flex:1;min-width:0;padding:24px 32px 80px}
section.card{background:#fff;border:1px solid #e2e5ea;border-radius:10px;padding:20px 24px;margin-bottom:22px}
section.card:target{border-color:#4c6fff;box-shadow:0 0 0 3px #4c6fff33}
h2{margin:0 0 4px;font-size:20px}h4{margin:18px 0 6px;font-size:12px;letter-spacing:.05em;text-transform:uppercase;color:#7a8294}
.badge{display:inline-block;padding:1px 9px;border-radius:99px;font-size:12px;font-weight:600;margin-right:6px;border:1px solid}
.meta{color:#6b7385;font-size:13px;margin:2px 0 8px}.desc{margin:8px 0}
code,pre{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;font-size:12.5px}
pre{background:#f3f5f9;border:1px solid #e2e5ea;border-radius:8px;padding:12px 14px;overflow:auto;margin:6px 0}
a.ref{display:inline-block;margin:0 6px 4px 0;padding:1px 9px;border-radius:6px;background:#eef1f6;color:#1f3fcc;text-decoration:none;font-size:13px}
a.ref:hover{background:#dfe5f3}a.src{color:#555;background:#ececec}
table{border-collapse:collapse;width:100%;font-size:14px}th,td{text-align:left;padding:5px 10px;border-bottom:1px solid #eceef3}th{color:#7a8294;font-size:12px;text-transform:uppercase}
details summary{cursor:pointer;color:#5b6479;font-size:13px;margin:6px 0}.none{color:#8a93a6;font-style:italic}
.lineage{overflow:auto;border:1px solid #e2e5ea;border-radius:8px;background:#fcfcfd}
.lineage g.node rect{stroke-width:1.5}.lineage g.node:hover rect{stroke-width:3}.lineage text{font:12px ui-monospace,Menlo,Consolas,monospace;fill:#1f2430;pointer-events:none}
.legend span{display:inline-block;margin-right:14px;font-size:13px}.legend i{display:inline-block;width:12px;height:12px;border-radius:3px;margin-right:5px;vertical-align:-1px;border:1.5px solid}
@media(max-width:800px){.layout{display:block}nav{position:static;width:auto;height:auto}}
"""

JS = """
document.getElementById('filter').addEventListener('input', function (e) {
  var q = e.target.value.toLowerCase();
  document.querySelectorAll('nav a[data-name]').forEach(function (a) {
    a.style.display = a.dataset.name.indexOf(q) === -1 ? 'none' : 'block';
  });
});
"""


def esc(text):
    return html.escape(str(text), quote=True)


def model_id(name):
    return f"model-{name}"


def source_id(schema, table):
    return f"source-{schema}.{table}"


# ---------------------------------------------------------------- the lineage graph

def lineage_layout(manifest):
    """Places every source and model in a column and a row, and plans each arrow's route.

    A model's column is how many steps it is from the raw data. An arrow that skips over a column
    would pass behind the boxes there and look like it connects to them, so it is given an empty
    'stepping stone' slot in every column it crosses, and routed through those slots.
    Returns {'positions': {key: (x, y)}, 'edges': [(from, to, [stepping stones])], 'width', 'height'}."""
    dag, nodes = manifest.dag, manifest.nodes
    sources = sorted({s for n in nodes.values() for s in n.model.sources})
    layer = {}
    for name in dag.ordered():
        layer[("model", name)] = 1 + max((layer[("model", p)] for p in dag.parents[name]), default=0)
    for source in sources:  # a source sits right next to the first model that reads it
        layer[("source", source)] = min(layer[("model", n)] for n in nodes if source in nodes[n].model.sources) - 1

    parents_of = {key: [] for key in layer}
    edges = []
    for name in dag.ordered():
        starts = [("model", p) for p in dag.parents[name]] + [("source", s) for s in nodes[name].model.sources]
        end = ("model", name)
        for start in starts:
            chain, previous = [], start
            for depth in range(layer[start] + 1, layer[end]):
                stone = ("stone", f"{start[1]}>{name}@{depth}")
                layer[stone] = depth
                parents_of[stone] = [previous]
                chain.append(stone)
                previous = stone
            parents_of[end].append(previous)
            edges.append((start, end, chain))

    children_of = {key: [] for key in layer}
    for key, parents in parents_of.items():
        for parent in parents:
            children_of[parent].append(key)

    columns = {}
    for key in sorted(layer, key=str):
        columns.setdefault(layer[key], []).append(key)
    row_of = {key: row for depth in columns for row, key in enumerate(columns[depth])}

    def reorder(depths, neighbours):
        for depth in depths:  # put each box near the average height of its neighbours (fewer crossings)
            def centre(key):
                rows = [row_of[n] for n in neighbours[key]]
                return sum(rows) / len(rows) if rows else row_of[key]
            columns[depth].sort(key=lambda k: (centre(k), str(k)))
            for row, key in enumerate(columns[depth]):
                row_of[key] = row

    depths = sorted(columns)
    for _ in range(4):
        reorder(depths, parents_of)
        reorder(reversed(depths), children_of)
    reorder(depths, parents_of)

    positions = {key: (PAD + layer[key] * (NODE_W + COL_GAP), PAD + row_of[key] * (NODE_H + ROW_GAP)) for key in layer}
    width = PAD * 2 + (max(columns) + 1) * NODE_W + max(columns) * COL_GAP
    height = PAD * 2 + max(len(c) for c in columns.values()) * (NODE_H + ROW_GAP)
    return {"positions": positions, "edges": edges, "width": width, "height": height, "layer": layer}


def edge_path(start, end, chain, positions):
    """An SVG path from one box to another, passing through the empty slots in between."""
    x, y = positions[start]
    cx, cy = x + NODE_W, y + NODE_H / 2
    path = f"M{cx},{cy}"
    for stone in chain:
        sx, sy = positions[stone]
        mid, sy = (cx + sx) / 2, sy + NODE_H / 2
        path += f" C{mid},{cy} {mid},{sy} {sx},{sy} L{sx + NODE_W},{sy}"
        cx, cy = sx + NODE_W, sy
    ex, ey = positions[end][0], positions[end][1] + NODE_H / 2
    mid = (cx + ex) / 2
    return path + f" C{mid},{cy} {mid},{ey} {ex},{ey}"


def lineage_svg(manifest):
    nodes = manifest.nodes
    layout = lineage_layout(manifest)
    positions, width, height = layout["positions"], layout["width"], layout["height"]

    fit = f"max-width:100%;height:auto;min-width:{min(width, 700)}px"  # shrink to fit a narrow window, but stay legible
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" '
             f'style="{fit}" role="img" aria-label="Lineage graph of all models">',
             '<defs><marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" '
             'orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#8a93a6"/></marker></defs>']
    for start, end, chain in layout["edges"]:
        parts.append(f'<path d="{edge_path(start, end, chain, positions)}" fill="none" stroke="#b4bccb" '
                     'stroke-width="1.5" marker-end="url(#arrow)"/>')
    for key, (x, y) in positions.items():
        kind, ident = key
        if kind == "stone":
            continue
        if kind == "source":
            label, href, style = f"{ident[0]}.{ident[1]}", f"#{source_id(*ident)}", "source"
        else:
            label, href, style = ident, f"#{model_id(ident)}", nodes[ident].materialized
        fill, outline = COLORS[style]
        shown = label if len(label) <= 25 else label[:24] + "\u2026"
        parts.append(f'<a href="{esc(href)}"><g class="node"><title>{esc(label)} ({style})</title>'
                     f'<rect x="{x}" y="{y}" width="{NODE_W}" height="{NODE_H}" rx="7" fill="{fill}" stroke="{outline}"/>'
                     f'<text x="{x + 10}" y="{y + NODE_H / 2 + 4}">{esc(shown)}</text></g></a>')
    parts.append("</svg>")
    return "".join(parts)


# ---------------------------------------------------------------- the page

def badge(style):
    fill, outline = COLORS[style]
    return f'<span class="badge" style="background:{fill};border-color:{outline};color:{outline}">{esc(style)}</span>'


def model_links(names):
    return "".join(f'<a class="ref" href="#{esc(model_id(n))}">{esc(n)}</a>' for n in names) or '<span class="none">none</span>'


def model_section(manifest, name, compiled_sql):
    node, dag = manifest.nodes[name], manifest.dag
    model = node.model
    source_links = "".join(
        f'<a class="ref src" href="#{esc(source_id(*s))}">{esc(s[0])}.{esc(s[1])}</a>' for s in model.sources)
    upstream = model_links(dag.parents[name]) if dag.parents[name] else ""
    depends = (upstream + source_links) or '<span class="none">nothing (reads no other model or source)</span>'
    used_by = model_links(dag.children[name]) if dag.children[name] else \
        '<span class="none">nothing: no model uses this one</span>'

    if model.columns:
        rows = "".join(f"<tr><td><code>{esc(c)}</code></td><td>{esc(d)}</td></tr>" for c, d in model.columns.items())
        columns = f"<table><tr><th>Column</th><th>Description</th></tr>{rows}</table>"
    else:
        columns = ('<span class="none">No columns documented yet. Add a line like '
                   "<code>-- @column customer_id: what it means</code> to the model.</span>")
    description = f'<p class="desc">{esc(model.description)}</p>' if model.description else ""
    unique = f" &middot; unique key: <code>{esc(', '.join(node.unique_key))}</code>" if node.unique_key else ""
    return f"""
<section class="card model" id="{esc(model_id(name))}">
  <h2>{esc(name)}</h2>
  <div>{badge(node.materialized)}<code>{esc(node.plain_relation)}</code></div>
  <div class="meta">{esc(model.path)}{unique}</div>
  {description}
  <h4>Depends on</h4><div>{depends}</div>
  <h4>Used by</h4><div>{used_by}</div>
  <h4>Columns</h4>{columns}
  <h4>SQL</h4>
  <details open><summary>As written</summary><pre>{esc(model.raw_sql.strip())}</pre></details>
  <details><summary>As compiled (what is sent to Postgres)</summary><pre>{esc(compiled_sql.strip())}</pre></details>
</section>"""


def generate_docs(manifest, output_path):
    """Writes the documentation page to output_path and returns it."""
    from pathlib import Path

    dag, nodes = manifest.dag, manifest.nodes
    compiled = compile_nodes(manifest, None)
    order = dag.ordered()
    sources = sorted({s for n in nodes.values() for s in n.model.sources})
    counts = {k: sum(1 for n in nodes.values() if n.materialized == k) for k in ("table", "view", "incremental")}

    groups = {}
    for name in sorted(nodes):
        groups.setdefault("/".join(nodes[name].model.folders) or "(top level)", []).append(name)
    nav = ""
    for folder, names in sorted(groups.items()):
        nav += f"<h3>{esc(folder)}</h3>" + "".join(
            f'<a href="#{esc(model_id(n))}" data-name="{esc(n.lower())}">{esc(n)}</a>' for n in names)
    if sources:
        nav += "<h3>Sources</h3>" + "".join(
            f'<a href="#{esc(source_id(*s))}" data-name="{esc((s[0] + "." + s[1]).lower())}">{esc(s[0])}.{esc(s[1])}</a>'
            for s in sources)

    source_sections = ""
    for schema, table in sources:
        users = [n for n in order if (schema, table) in nodes[n].model.sources]
        source_sections += (f'<section class="card" id="{esc(source_id(schema, table))}"><h2>{esc(schema)}.{esc(table)}</h2>'
                            f'<div>{badge("source")}</div><div class="meta">A table that already exists in the warehouse '
                            f'(not built by this project)</div><h4>Used by</h4><div>{model_links(users)}</div></section>')

    legend = "".join(f'<span><i style="background:{COLORS[k][0]};border-color:{COLORS[k][1]}"></i>{label}</span>'
                     for k, label in (("source", "source table"), ("view", "view"), ("table", "table"),
                                      ("incremental", "incremental table")))
    summary = ", ".join(f"{n} {k}{'s' if n != 1 else ''}" for k, n in counts.items() if n)
    sections = "".join(model_section(manifest, name, compiled[name]) for name in order)
    stamp = datetime.now().strftime("%Y-%m-%d %H:%M")
    page = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>{esc(manifest.project.name)} - mini_dbt docs</title><style>{CSS}</style></head>
<body>
<header><h1>{esc(manifest.project.name)}</h1>
<p>{len(nodes)} models ({esc(summary)}) &middot; {len(sources)} source table{'s' if len(sources) != 1 else ''} &middot;
built into schema <code>{esc(manifest.profile.schema)}</code> &middot; generated {esc(stamp)} by mini_dbt</p></header>
<div class="layout">
<nav><input id="filter" type="search" placeholder="Filter models..." aria-label="Filter models">{nav}</nav>
<main>
<section class="card" id="lineage"><h2>Lineage</h2>
<div class="meta">Data flows left to right. Click a box to jump to that model.</div>
<div class="legend">{legend}</div>
<div class="lineage">{lineage_svg(manifest)}</div></section>
{sections}
{source_sections}
</main></div>
<script>{JS}</script>
</body></html>
"""
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(page, encoding="utf-8")
    return output_path

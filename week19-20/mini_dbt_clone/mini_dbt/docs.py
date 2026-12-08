from html import escape

from .runner import compile_project


def generate_docs(project_dir="."):
    project_dir, config, models, graph, order = compile_project(project_dir)
    cards = []

    for name in order:
        model = models[name]

        upstream = ", ".join(sorted(model.refs)) or "None"

        direct_downstream = sorted(
            model_name
            for model_name, dependencies in graph.items()
            if name in dependencies
        )
        downstream = ", ".join(direct_downstream) or "None"

        annotations = []
        for line in model.raw_sql.splitlines():
            marker = "-- @column "
            if line.strip().startswith(marker):
                annotations.append(line.strip()[len(marker):])

        annotation_html = "".join(
            f"<li>{escape(item)}</li>" for item in annotations
        )

        cards.append(f"""
        <section class="model">
          <h2>{escape(name)}</h2>
          <p><b>Materialization:</b> {escape(model.materialized)}</p>
          <p><b>Direct upstream:</b> {escape(upstream)}</p>
          <p><b>Direct downstream:</b> {escape(downstream)}</p>
          <h3>Column notes</h3>
          <ul>{annotation_html or "<li>No column annotations</li>"}</ul>
          <h3>SQL</h3>
          <pre><code>{escape(model.compiled_sql)}</code></pre>
        </section>
        """)

    html = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width">
<title>Mini dbt documentation</title>
<style>
body {
    font: 16px/1.5 system-ui, sans-serif;
    max-width: 1050px;
    margin: 2rem auto;
    padding: 0 1rem;
    color: #20242a;
}
header {
    border-bottom: 1px solid #ddd;
    margin-bottom: 2rem;
}
.model {
    border: 1px solid #ddd;
    border-radius: 10px;
    padding: 1rem;
    margin: 1rem 0;
}
pre {
    overflow: auto;
    background: #f4f5f7;
    padding: 1rem;
    border-radius: 8px;
}
code {
    font-family: ui-monospace, monospace;
}
</style>
</head>
<body>
<header>
<h1>Mini dbt documentation</h1>
<p>Project: """ + escape(str(config["name"])) + """</p>
<p>Models: """ + str(len(models)) + """</p>
</header>
""" + "\n".join(cards) + """
</body>
</html>
"""

    target = project_dir / "target"
    target.mkdir(exist_ok=True)

    output = target / "index.html"
    output.write_text(html, encoding="utf-8")

    return output

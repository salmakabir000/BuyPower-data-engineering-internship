"""
cli.py - the mini_dbt command line.

    python3 -m mini_dbt compile                       parse every model, build the DAG, write the compiled SQL
    python3 -m mini_dbt run                           compile, then build every model in dependency order
    python3 -m mini_dbt run --select dim_customer+    build dim_customer and everything downstream of it
    python3 -m mini_dbt run --full-refresh            rebuild incremental models from scratch
    python3 -m mini_dbt list --select +fact_orders    show which models a selector picks
    python3 -m mini_dbt docs generate                 write the documentation page (target/index.html)
    python3 -m mini_dbt debug                         check the project, the profile and the connection

All commands accept --project-dir (default: the current folder), --profiles-dir and --profile.
Exit codes: 0 success, 1 a model failed or the project is invalid, 2 a setup problem
(for example no profiles.yml, or the database can't be reached).
"""

import argparse
import sys
from pathlib import Path

from .config import ConfigError, load_profile, load_project
from .dag import DagError
from .docs import generate_docs
from .parser import ParseError, discover_models
from .runner import compile_nodes, connect, load_manifest, run_models, summarize, write_compiled


def common_options():
    """Every parser gets its OWN copy of these (argparse shares option objects between parsers, so a
    default set in one place would otherwise overwrite what was typed before the command)."""
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--project-dir", default=argparse.SUPPRESS, help="the project folder (default: current folder)")
    common.add_argument("--profiles-dir", default=argparse.SUPPRESS, help="folder containing profiles.yml")
    common.add_argument("--profile", default=argparse.SUPPRESS, help="use this profile instead of the one in project.yml")
    return common


def selection_options(parser):
    parser.add_argument("--select", nargs="+", metavar="SELECTOR", help="models to include, for example: dim_customer+ stg_*")
    parser.add_argument("--exclude", nargs="+", metavar="SELECTOR", help="models to leave out")


def build_parser():
    parser = argparse.ArgumentParser(prog="mini_dbt", description="A small dbt clone for Postgres.",
                                     parents=[common_options()])
    parser.set_defaults(project_dir=".", profiles_dir=None, profile=None)
    sub = parser.add_subparsers(dest="command", required=True)

    selecting = {}
    for name, text in (("compile", "parse all models, build the DAG, write compiled SQL"),
                       ("run", "compile and build the models in dependency order"),
                       ("list", "show the models a selection picks, in build order")):
        selecting[name] = sub.add_parser(name, parents=[common_options()], help=text)
        selection_options(selecting[name])
    selecting["run"].add_argument("--full-refresh", action="store_true", help="rebuild incremental models from scratch")

    docs = sub.add_parser("docs", parents=[common_options()], help="documentation")
    docs_sub = docs.add_subparsers(dest="docs_command", required=True)
    generate = docs_sub.add_parser("generate", parents=[common_options()], help="write the docs as one HTML file")
    generate.add_argument("--output", help="where to write it (default: target/index.html)")

    sub.add_parser("debug", parents=[common_options()], help="check the project, profile and database connection")
    return parser


def select_names(manifest, select, exclude):
    names = manifest.dag.select(select) if select else set(manifest.dag.models)
    if exclude:
        names -= manifest.dag.select(exclude)
    if not names:
        raise DagError("Nothing is selected: the --exclude removed every model the --select picked")
    return names


def describe_counts(manifest):
    counts = {}
    for node in manifest.nodes.values():
        counts[node.materialized] = counts.get(node.materialized, 0) + 1
    detail = ", ".join(f"{n} {kind}" for kind, n in sorted(counts.items()))
    return f"Found {len(manifest.nodes)} models ({detail})"


def cmd_list(manifest, args, out):
    names = select_names(manifest, args.select, args.exclude)
    width = max(len(n) for n in names)
    for name in manifest.dag.ordered(names):
        node = manifest.nodes[name]
        parents = ", ".join(manifest.dag.parents[name]) or "-"
        out(f"{name:<{width}}  {node.materialized:<11} {node.plain_relation:<45} depends on: {parents}")
    out(f"\n{len(names)} of {len(manifest.nodes)} models selected")
    return 0


def cmd_compile(manifest, args, out):
    names = select_names(manifest, args.select, args.exclude)
    compiled = compile_nodes(manifest, names)
    write_compiled(manifest, compiled)
    root = manifest.project.root
    out(f"{describe_counts(manifest)}. Compiled {len(compiled)} to target/compiled/{manifest.project.name}/")
    for name in manifest.dag.ordered(names):
        out(f"  {name:<30} -> target/compiled/{manifest.project.name}/{manifest.nodes[name].model.path}")
    out("\nBuild order: " + " -> ".join(manifest.dag.ordered(names)))
    if any(manifest.nodes[n].materialized == "incremental" for n in names):
        out("Note: incremental models are compiled as for a first run (is_incremental() is false).")
    out(f"Also wrote {Path('target/manifest.json')} (the dependency graph as JSON).")
    return 0


def cmd_run(manifest, args, out):
    names = select_names(manifest, args.select, args.exclude)
    compile_nodes(manifest, names)  # template mistakes are reported before anything runs
    profile = manifest.profile
    conn = connect(profile)
    try:
        out(f"{describe_counts(manifest)}; running {len(names)}" + (f" (selected: {' '.join(args.select)})" if args.select else ""))
        out(f"Database: {profile.database} ({profile.host}:{profile.port}), profile schema: {profile.schema}\n")
        results = run_models(manifest, conn, names, args.full_refresh, out)
    finally:
        conn.close()
    out(f"\nDone. {summarize(results)}")
    errors = [r for r in results if r.status == "error"]
    for r in errors:
        out(f"  ERROR in {r.name}: {r.message}")
    return 1 if errors else 0


def cmd_docs(manifest, args, out):
    output = Path(args.output) if args.output else manifest.project.root / "target" / "index.html"
    path = generate_docs(manifest, output)
    out(f"{describe_counts(manifest)}. Wrote the docs to {path} ({path.stat().st_size // 1024} KB). Open it in a browser.")
    return 0


def cmd_debug(args, out):
    project = load_project(args.project_dir)
    profile = load_profile(project, args.profiles_dir, args.profile)
    out(f"Project:  {project.name}  ({project.root})")
    out(f"Profile:  {profile.name}  ->  {profile.user}@{profile.host}:{profile.port}/{profile.database}, schema {profile.schema}")
    try:
        out(f"Models:   {len(discover_models(project))} found")
    except ParseError as e:
        out(f"Models:   PROBLEM: {e}")
    conn = connect(profile)
    with conn.cursor() as cur:
        cur.execute("SELECT version()")
        out(f"Database: connection OK ({cur.fetchone()[0].split(',')[0]})")
    conn.close()
    return 0


def main(argv=None, out=print):
    args = build_parser().parse_args(argv)
    try:
        if args.command == "debug":
            return cmd_debug(args, out)
        manifest = load_manifest(args.project_dir, args.profiles_dir, args.profile)
        handlers = {"list": cmd_list, "compile": cmd_compile, "run": cmd_run}
        if args.command == "docs":
            return cmd_docs(manifest, args, out)
        return handlers[args.command](manifest, args, out)
    except ConfigError as e:
        print(f"Config error: {e}", file=sys.stderr)
        return 2
    except (ParseError, DagError) as e:
        print(f"Compilation error: {e}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("\nInterrupted. The model that was being built was rolled back.", file=sys.stderr)
        return 130

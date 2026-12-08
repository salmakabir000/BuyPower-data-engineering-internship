import argparse
import sys
from .runner import compile_project, run_project
from .docs import generate_docs
from .exceptions import MiniDbtError


def main(argv=None):
    parser = argparse.ArgumentParser(prog="mini_dbt", description="A small dbt-inspired SQL runner")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("compile", help="Parse models, validate dependencies, and write compiled SQL")
    run_parser = sub.add_parser("run", help="Compile and execute models in dependency order")
    run_parser.add_argument("--select", help="Run selected model and all downstream models, e.g. dim_customer+")
    docs_parser = sub.add_parser("docs", help="Generate project documentation")
    docs_sub = docs_parser.add_subparsers(dest="docs_command", required=True)
    docs_sub.add_parser("generate", help="Write target/index.html")
    args = parser.parse_args(argv)
    try:
        if args.command == "compile":
            _, _, models, _, order = compile_project()
            print(f"Compiled {len(models)} models: {' -> '.join(order)}")
        elif args.command == "run":
            order = run_project(selected=args.select)
            print(f"Finished {len(order)} models.")
        elif args.command == "docs":
            output = generate_docs()
            print(f"Documentation generated: {output}")
    except MiniDbtError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

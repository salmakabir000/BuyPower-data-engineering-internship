from dataclasses import dataclass
from pathlib import Path
import re

from .exceptions import ParseError


REF_RE = re.compile(
    r"\{\{\s*ref\(['\"]([\w]+)['\"]\)\s*\}\}"
)

SOURCE_RE = re.compile(
    r"\{\{\s*source\(['\"]([\w]+)['\"]\s*,\s*['\"]([\w]+)['\"]\)\s*\}\}"
)

CONFIG_RE = re.compile(
    r"\{\{\s*config\((.*?)\)\s*\}\}",
    re.IGNORECASE | re.DOTALL,
)

MATERIALIZED_VALUE_RE = re.compile(
    r"""materialized\s*=\s*(['"])(.*?)\1""",
    re.IGNORECASE | re.DOTALL,
)


@dataclass
class Model:
    name: str
    path: Path
    raw_sql: str
    refs: list[str]
    sources: list[tuple[str, str]]
    materialized: str
    compiled_sql: str = ""


def parse_model(path):
    path = Path(path)
    raw = path.read_text(encoding="utf-8")

    refs = list(dict.fromkeys(REF_RE.findall(raw)))
    sources = list(dict.fromkeys(SOURCE_RE.findall(raw)))

    materialized = "view"
    config_match = CONFIG_RE.search(raw)

    if config_match:
        mat_match = MATERIALIZED_VALUE_RE.search(config_match.group(1))

        if mat_match:
            materialized = mat_match.group(2).lower()

            if materialized not in ("table", "view"):
                raise ParseError(
                    f"Model '{path.stem}' has unsupported materialization "
                    f"'{materialized}'. Supported values are 'table' and 'view'."
                )

    sql = CONFIG_RE.sub("", raw)

    return Model(
        path.stem,
        path,
        raw,
        refs,
        sources,
        materialized,
        sql.strip(),
    )


def parse_models(models_dir):
    models_dir = Path(models_dir)

    if not models_dir.exists():
        raise ParseError(f"Models directory does not exist: {models_dir}")

    paths = sorted(models_dir.rglob("*.sql"))
    models = {}

    for path in paths:
        model = parse_model(path)

        if model.name in models:
            raise ParseError(
                f"Duplicate model name '{model.name}': "
                f"{models[model.name].path} and {path}"
            )

        models[model.name] = model

    if not models:
        raise ParseError(f"No .sql model files found in {models_dir}")

    return models


def compile_model_sql(model, models, source_map=None):
    source_map = source_map or {}
    sql = model.compiled_sql

    for ref in model.refs:
        if ref not in models:
            raise ParseError(
                f"Model '{model.name}' references unknown model '{ref}'"
            )

        pattern = (
            r"\{\{\s*ref\(['\"]"
            + re.escape(ref)
            + r"['\"]\)\s*\}\}"
        )

        sql = re.sub(pattern, ref, sql)

    for source_name, table_name in model.sources:
        key = (source_name, table_name)

        if key not in source_map:
            raise ParseError(
                f"Model '{model.name}' uses source('{source_name}', "
                f"'{table_name}') but it is not declared under sources "
                "in project.yml"
            )

        replacement = source_map[key]

        pattern = (
            r"\{\{\s*source\(['\"]"
            + re.escape(source_name)
            + r"['\"]\s*,\s*['\"]"
            + re.escape(table_name)
            + r"['\"]\)\s*\}\}"
        )

        sql = re.sub(pattern, replacement, sql)

    if "{{" in sql or "}}" in sql:
        raise ParseError(
            f"Model '{model.name}' contains unsupported or unresolved template syntax"
        )

    return sql.strip().rstrip(";") + ";"

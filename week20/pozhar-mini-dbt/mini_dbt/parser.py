"""
parser.py - reads model files and turns the template syntax into plain SQL.

A model is one .sql file. Four kinds of {{ }} / {% %} markers are understood:

    {{ ref('stg_customers') }}              another model in this project
    {{ source('public', 'fact_events') }}   a table that already exists in the warehouse
    {{ config(materialized='table') }}      settings for this model
    {{ this }} and {% if is_incremental() %} ... {% else %} ... {% endif %}    incremental models

Plus two comment annotations used by the docs:

    -- @description: one sentence about the model
    -- @column customer_id: what this column means

Anything else inside {{ }} or {% %} is rejected with the file and the offending text, instead
of being passed to Postgres as broken SQL.
"""

import ast
import re
from dataclasses import dataclass, field
from pathlib import Path

REF_RE = re.compile(r"\{\{\s*ref\(\s*['\"]([\w]+)['\"]\s*\)\s*\}\}")
SOURCE_RE = re.compile(r"\{\{\s*source\(\s*['\"]([\w]+)['\"]\s*,\s*['\"]([\w]+)['\"]\s*\)\s*\}\}")
CONFIG_RE = re.compile(r"\{\{\s*config\((.*?)\)\s*\}\}", re.DOTALL)
THIS_RE = re.compile(r"\{\{\s*this\s*\}\}")
IF_INCREMENTAL_RE = re.compile(
    r"\{%-?\s*if\s+is_incremental\(\)\s*-?%\}(.*?)(?:\{%-?\s*else\s*-?%\}(.*?))?\{%-?\s*endif\s*-?%\}", re.DOTALL)
COLUMN_RE = re.compile(r"^[ \t]*--[ \t]*@column[ \t]+(\w+)[ \t]*:[ \t]*(.+?)[ \t]*$", re.MULTILINE)
DESCRIPTION_RE = re.compile(r"^[ \t]*--[ \t]*@description[ \t]*:[ \t]*(.+?)[ \t]*$", re.MULTILINE)
LEFTOVER_RE = re.compile(r"\{\{|\{%")
MODEL_NAME_RE = re.compile(r"^[A-Za-z_]\w*$")


class ParseError(Exception):
    """A model file can't be understood. The message names the file."""


@dataclass
class Model:
    name: str
    path: str                      # relative to the project folder, with forward slashes
    folders: tuple                 # the folders between models/ and the file
    raw_sql: str
    refs: list = field(default_factory=list)          # model names, in order of first use
    sources: list = field(default_factory=list)       # (schema, table) pairs
    inline_config: dict = field(default_factory=dict)
    description: str = ""
    columns: dict = field(default_factory=dict)       # column name -> description


def quote_ident(name):
    return '"' + str(name).replace('"', '""') + '"'


def _unique(items):
    seen, out = set(), []
    for item in items:
        if item not in seen:
            seen.add(item)
            out.append(item)
    return out


def parse_config_args(args_text, where):
    """The inside of config(...) as a dict. Only plain keyword arguments with literal values are allowed."""
    try:
        call = ast.parse(f"dict({args_text})", mode="eval").body
    except SyntaxError as e:
        raise ParseError(f"{where}: couldn't read config({args_text.strip()}): {e.msg}") from None
    if call.args:
        raise ParseError(f"{where}: config() only takes keyword arguments, like config(materialized='table')")
    result = {}
    for keyword in call.keywords:
        try:
            result[keyword.arg] = ast.literal_eval(keyword.value)
        except ValueError:
            raise ParseError(f"{where}: in config(), '{keyword.arg}' must be a plain string, number, True/False or list") from None
    return result


def parse_model(path, model_dir, root):
    path, model_dir, root = Path(path), Path(model_dir), Path(root)
    rel = path.relative_to(root).as_posix()
    if not MODEL_NAME_RE.match(path.stem):
        raise ParseError(f"{rel}: the file name '{path.stem}' can't be a model name. Use letters, digits and underscores, "
                         "starting with a letter (it becomes the table or view name).")
    raw = path.read_text(encoding="utf-8")
    inline = {}
    for match in CONFIG_RE.finditer(raw):
        inline.update(parse_config_args(match.group(1), rel))
    description = DESCRIPTION_RE.search(raw)
    return Model(
        name=path.stem,
        path=rel,
        folders=path.relative_to(model_dir).parent.parts,
        raw_sql=raw,
        refs=_unique(REF_RE.findall(raw)),
        sources=_unique(SOURCE_RE.findall(raw)),
        inline_config=inline,
        description=description.group(1) if description else "",
        columns=dict(COLUMN_RE.findall(raw)),
    )


def discover_models(project):
    """Every .sql file under the project's model folders, as Model objects (sorted by name)."""
    models, seen = [], {}
    for model_path in project.model_paths:
        model_dir = project.root / model_path
        if not model_dir.is_dir():
            raise ParseError(f"The model folder '{model_path}' doesn't exist in {project.root}")
        for path in sorted(model_dir.rglob("*.sql")):
            model = parse_model(path, model_dir, project.root)
            if model.name in seen:
                raise ParseError(f"Two models are both called '{model.name}': {seen[model.name]} and {model.path}. "
                                 "Model names must be unique, even across folders.")
            seen[model.name] = model.path
            models.append(model)
    return sorted(models, key=lambda m: m.name)


def render(model, relation_of, this, incremental):
    """The model's SQL with every marker replaced.

    relation_of(name) -> the quoted schema.table of another model; this -> this model's own relation;
    incremental -> whether {% if is_incremental() %} blocks are kept (True) or dropped (False)."""
    sql = CONFIG_RE.sub("", model.raw_sql)
    sql = IF_INCREMENTAL_RE.sub(lambda m: m.group(1) if incremental else (m.group(2) or ""), sql)
    sql = REF_RE.sub(lambda m: relation_of(m.group(1)), sql)
    sql = SOURCE_RE.sub(lambda m: f"{quote_ident(m.group(1))}.{quote_ident(m.group(2))}", sql)
    sql = THIS_RE.sub(lambda m: this, sql)
    leftover = LEFTOVER_RE.search(sql)
    if leftover:
        snippet = sql[leftover.start(): leftover.start() + 40].splitlines()[0]
        line = model.raw_sql[: model.raw_sql.find(snippet)].count("\n") + 1 if snippet in model.raw_sql else "?"
        raise ParseError(f"{model.path}, line {line}: unsupported template syntax near '{snippet}'. "
                         "Supported: ref('model'), source('schema', 'table'), config(...), this, "
                         "and {% if is_incremental() %}...{% endif %}")
    return sql.strip() + "\n"

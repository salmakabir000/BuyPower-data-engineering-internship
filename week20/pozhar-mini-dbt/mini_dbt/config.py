"""
config.py - reads project.yml and profiles.yml.

project.yml says WHAT to build:

    name: my_project
    profile: dev                  # which entry of profiles.yml to connect with
    models:
      +schema: analytics          # settings that start with + apply to every model below them
      staging:                    # a folder name: settings here apply to models in models/staging/
        +materialized: view
      marts:
        +materialized: table

profiles.yml says WHERE to build it (kept separate so passwords stay out of the project):

    dev:
      type: postgres
      host: localhost
      port: 5432
      user: postgres
      password: ${MINI_DBT_PASSWORD:-password}     # ${VAR} and ${VAR:-default} read environment variables
      database: warehouse
      schema: dev_analytics

A model's settings are resolved from least to most specific: built-in defaults, then the
project.yml root, then each folder on the way down, then the model's own {{ config(...) }}.
"""

import os
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

MATERIALIZATIONS = ("view", "table", "incremental")
DEFAULT_CONFIG = {"materialized": "view"}
KNOWN_SETTINGS = {"materialized", "schema", "unique_key"}
ENV_RE = re.compile(r"\$\{(\w+)(?::-([^}]*))?\}")


class ConfigError(Exception):
    """Something is wrong with project.yml, profiles.yml or how mini_dbt was called."""


@dataclass
class Profile:
    name: str
    host: str
    port: int
    user: str
    password: str
    database: str
    schema: str

    def connect_args(self):
        return dict(host=self.host, port=self.port, user=self.user, password=self.password,
                    dbname=self.database, connect_timeout=10)


@dataclass
class Project:
    name: str
    profile: str
    root: Path
    models_config: dict
    model_paths: list


def expand_env(value):
    """Replaces ${VAR} and ${VAR:-default} with environment variables."""
    if not isinstance(value, str):
        return value

    def substitute(match):
        found = os.environ.get(match.group(1))
        if found is not None:
            return found
        if match.group(2) is not None:
            return match.group(2)
        raise ConfigError(f"Your profile uses ${{{match.group(1)}}} but that environment variable isn't set "
                          f"(give it a default with ${{{match.group(1)}:-value}})")

    return ENV_RE.sub(substitute, value)


def load_yaml(path):
    path = Path(path)
    if not path.exists():
        raise ConfigError(f"{path} not found")
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as e:
        raise ConfigError(f"{path} is not valid YAML: {e}") from e
    if not isinstance(data, dict):
        raise ConfigError(f"{path} must contain settings (key: value) at the top level")
    return data


def load_project(project_dir="."):
    root = Path(project_dir).resolve()
    path = root / "project.yml"
    if not path.exists():
        raise ConfigError(f"No project.yml in {root}. Run mini_dbt from your project folder, or use --project-dir.")
    data = load_yaml(path)
    for key in ("name", "profile"):
        if not data.get(key):
            raise ConfigError(f"{path}: missing required setting '{key}'")
    models_config = data.get("models") or {}
    if not isinstance(models_config, dict):
        raise ConfigError(f"{path}: 'models' must be a mapping of settings and folders")
    model_paths = data.get("model-paths") or ["models"]
    return Project(str(data["name"]), str(data["profile"]), root, models_config, list(model_paths))


def load_profile(project, profiles_dir=None, profile_name=None):
    candidates = ([Path(profiles_dir) / "profiles.yml"] if profiles_dir
                  else [project.root / "profiles.yml", Path.home() / ".mini_dbt" / "profiles.yml"])
    path = next((p for p in candidates if p.exists()), None)
    if path is None:
        raise ConfigError("No profiles.yml found. Looked in: " + ", ".join(str(p) for p in candidates))
    data = load_yaml(path)
    name = profile_name or project.profile
    entry = data.get(name)
    if not isinstance(entry, dict):
        raise ConfigError(f"{path} has no profile named '{name}'. It has: {', '.join(data) or '(none)'}")
    if entry.get("type", "postgres") != "postgres":
        raise ConfigError(f"{path}: profile '{name}' has type '{entry.get('type')}', but only postgres is supported")
    entry = {k: expand_env(v) for k, v in entry.items()}
    missing = [k for k in ("host", "user", "database", "schema") if not entry.get(k)]
    if missing:
        raise ConfigError(f"{path}: profile '{name}' is missing: {', '.join(missing)}")
    try:
        port = int(entry.get("port", 5432))
    except (TypeError, ValueError):
        raise ConfigError(f"{path}: profile '{name}' has a port that isn't a number") from None
    return Profile(name, str(entry["host"]), port, str(entry["user"]), str(entry.get("password", "")),
                   str(entry["database"]), str(entry["schema"]))


def _plus_settings(node):
    return {key[1:]: value for key, value in node.items() if key.startswith("+")}


def resolve_config(project, folders, inline=None):
    """The final settings for one model: defaults < project.yml root < each folder < the model's own config()."""
    config = dict(DEFAULT_CONFIG)
    node = project.models_config
    config.update(_plus_settings(node))
    for folder in folders:
        node = node.get(folder) if isinstance(node, dict) else None
        if not isinstance(node, dict):
            break
        config.update(_plus_settings(node))
    config.update(inline or {})

    unknown = set(config) - KNOWN_SETTINGS
    if unknown:
        raise ConfigError(f"Unknown model setting(s): {', '.join(sorted(unknown))}. Known: {', '.join(sorted(KNOWN_SETTINGS))}")
    if config["materialized"] not in MATERIALIZATIONS:
        raise ConfigError(f"materialized='{config['materialized']}' isn't supported. Use one of: {', '.join(MATERIALIZATIONS)}")
    return config


def target_schema(profile, custom_schema=None):
    """dbt's convention: a custom schema is APPENDED to the profile's schema, so each person or
    environment gets its own copy (profile schema dev_analytics + custom 'marts' -> dev_analytics_marts)."""
    return f"{profile.schema}_{custom_schema}" if custom_schema else profile.schema

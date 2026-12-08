from pathlib import Path
import os
import yaml
from .exceptions import ConfigError


def load_project(project_dir="."):
    project_dir = Path(project_dir).resolve()
    path = project_dir / "project.yml"
    if not path.exists():
        raise ConfigError(f"Could not find {path}")
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if not data.get("name"):
        raise ConfigError("project.yml must contain a project name")
    return project_dir, data


def load_profile(project_dir, project_config):
    profiles_path = Path(os.getenv("MINI_DBT_PROFILES_DIR", project_dir))
    path = profiles_path / "profiles.yml"
    if not path.exists():
        raise ConfigError(
            f"Could not find {path}. Copy profiles.example.yml to profiles.yml "
            "and update the connection settings."
        )
    profiles = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    profile_name = project_config.get("profile", "dev")
    if profile_name not in profiles:
        raise ConfigError(f"Profile '{profile_name}' is missing from {path}")
    profile = profiles[profile_name]
    required = ("host", "port", "user", "password", "database")
    missing = [key for key in required if key not in profile]
    if missing:
        raise ConfigError(f"Profile '{profile_name}' is missing: {', '.join(missing)}")
    return profile

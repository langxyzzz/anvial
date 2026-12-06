"""Load global defaults, project settings, and CLI overrides in priority order."""

from copy import deepcopy
from pathlib import Path

import yaml
from pydantic import ValidationError

from anvil.models import GlobalConfig, MergedConfig
from anvil.storage import atomic_write_text


class ConfigError(ValueError):
    """An unreadable or invalid Anvil configuration."""


def deep_merge(base: dict, override: dict) -> dict:
    """Recursively merge dictionaries, replacing other values without aliasing inputs."""
    result = deepcopy(base)
    for key, value in override.items():
        if key in result and isinstance(result[key], dict) and isinstance(value, dict):
            result[key] = deep_merge(result[key], value)
        else:
            result[key] = deepcopy(value)
    return result


def _read_yaml(path: Path, *, optional: bool = False) -> dict:
    try:
        text = path.read_text(encoding="utf-8-sig")
    except FileNotFoundError as exc:
        if optional:
            return {}
        raise ConfigError(f"Project configuration is missing: {path}") from exc
    except (OSError, UnicodeError) as exc:
        raise ConfigError(f"Cannot read configuration {path}: {exc}") from exc
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ConfigError(f"Invalid YAML in {path}: {exc}") from exc
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise ConfigError(f"Configuration {path} must contain a YAML mapping")
    return data


def _runtime_overrides(data: dict, source: str) -> dict:
    """Accept the documented project: wrapper or a direct ProjectConfig mapping.

    Execution settings and role overrides can accompany the project wrapper.
    Roles inside project: are also supported; top-level roles take precedence.
    """
    if not isinstance(data, dict):
        raise ConfigError(f"Configuration {source} must be a mapping")
    remaining = deepcopy(data)
    execution = remaining.pop("execution", {})
    roles = remaining.pop("roles", {})
    if "project" in remaining:
        project = remaining.pop("project")
        if remaining:
            raise ConfigError(f"Unknown configuration keys in {source}: {list(remaining)}")
    else:
        project = remaining
    if not isinstance(project, dict):
        raise ConfigError(f"project in {source} must be a mapping")
    project_roles = project.pop("roles", {})
    for name, value in (
        ("execution", execution),
        ("roles", roles),
        ("project.roles", project_roles),
    ):
        if not isinstance(value, dict):
            raise ConfigError(f"{name} in {source} must be a mapping")
    return {
        "execution": execution,
        "roles": deep_merge(project_roles, roles),
        "project": project,
    }


def load_global_config(global_config_path: Path | None = None) -> GlobalConfig:
    """Load and validate global settings, inheriting all built-in defaults."""
    global_path = (
        Path(global_config_path)
        if global_config_path is not None
        else Path.home() / ".anvil" / "global_config.yaml"
    )
    global_data = deep_merge(GlobalConfig().model_dump(), _read_yaml(global_path, optional=True))
    try:
        return GlobalConfig.model_validate(global_data)
    except ValidationError as exc:
        raise ConfigError(f"Invalid configuration in {global_path}: {exc}") from exc


def load_merged_config(
    project_root: Path,
    global_config_path: Path | None = None,
    cli_overrides: dict | None = None,
    global_config: GlobalConfig | None = None,
) -> MergedConfig:
    """Validate configuration with precedence defaults < global < project < CLI.

    A missing global file uses built-in defaults. A missing project file is an
    error because build commands and test boundaries must be explicitly chosen.
    Partial role overrides inherit unspecified fields from the global role.
    An injected global configuration bypasses global file loading.
    """
    if global_config is None:
        global_config = load_global_config(global_config_path)
    project_path = Path(project_root) / ".pipeline" / "project_config.yaml"
    project_overrides = _runtime_overrides(_read_yaml(project_path), str(project_path))
    cli_data = _runtime_overrides(cli_overrides if cli_overrides is not None else {}, "CLI")
    merged = {
        "execution": global_config.execution.model_dump(),
        "roles": {name: role.model_dump() for name, role in global_config.default_roles.items()},
        "project": {},
    }
    merged = deep_merge(deep_merge(merged, project_overrides), cli_data)
    # ProjectConfig uses complete RoleConfig values as well as the runtime role map.
    overridden_roles = project_overrides["roles"].keys() | cli_data["roles"].keys()
    merged["project"]["roles"] = {name: merged["roles"][name] for name in overridden_roles}
    try:
        return MergedConfig.model_validate(merged)
    except ValidationError as exc:
        raise ConfigError(f"Invalid configuration from {project_path} / CLI: {exc}") from exc


_PROJECT_TEMPLATE = """\
# Anvil project configuration. Priority: global < project < CLI.
# Replace commands and test boundaries with those of this repository.
project:
  # Glob patterns separate tests from business code (including colocated tests).
  test_file_patterns:
    - "tests/**"
    - "**/test_*.py"
    - "**/*_test.py"
  # Add 1-2 existing tests for the test-writing agent to imitate.
  reference_test_files: []
  build_cmd: "python -m compileall -q src"
  unit_test_cmd: "python -m pytest {test_targets}"
  # paths | java_class_names | go_packages | all
  test_target_format: "paths"
  regression_test_cmd: null
  baseline_check_enabled: true
  # Shared dependencies (Windows Junction / Unix symlink), e.g. [".venv"].
  worktree_shared_dirs: []
  # Local ignored configuration copied into worktrees, e.g. [".env"].
  worktree_copy_files: []
  diff_ignore_patterns:
    - "*.lock"
    - "package-lock.json"
    - "*.min.js"
    - "**/generated/**"
  # Partial role overrides inherit global engine/model/escalation settings.
  roles: {}
  # roles:
  #   developer:
  #     model: "default"
# Optional project-specific execution limits:
# execution:
#   max_workers_per_project: 3
"""


def init_default_project_config(project_root: Path) -> Path:
    """Create a commented starter template, preserving an existing configuration."""
    path = Path(project_root) / ".pipeline" / "project_config.yaml"
    if not path.exists():
        atomic_write_text(path, _PROJECT_TEMPLATE)
    return path

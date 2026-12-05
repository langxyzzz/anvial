"""Global local project registry backed by ~/.anvil/projects_registry.json."""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from filelock import FileLock

from anvil.models import ProjectEntry, ProjectRegistryData, validate_project_id
from anvil.storage import atomic_write_text

__all__ = [
    "ProjectEntry",
    "ProjectRegistry",
    "ProjectRegistryData",
    "resolve_anvil_home",
    "validate_project_id",
]


def resolve_anvil_home(anvil_home: Path | None = None) -> Path:
    """Resolve the Anvil home directory: explicit arg > ANVIL_HOME env > ~/.anvil."""
    if anvil_home is not None:
        base = Path(anvil_home)
    else:
        env_home = os.environ.get("ANVIL_HOME", "").strip()
        base = Path(env_home) if env_home else Path.home() / ".anvil"
    return base.expanduser().resolve()


def _normalized_path_key(path: str | Path) -> str:
    return os.path.normcase(str(Path(path).expanduser().resolve()))


class ProjectRegistry:
    """Concurrency-safe global registry mapping project_id -> absolute local directory."""

    def __init__(self, anvil_home: Path | None = None, lock_timeout: float = 10.0) -> None:
        self.anvil_home = resolve_anvil_home(anvil_home)
        self.registry_path = self.anvil_home / "projects_registry.json"
        self.lock_path = self.anvil_home / ".registry.lock"
        self.lock_timeout = lock_timeout
        self._lock = FileLock(self.lock_path, timeout=lock_timeout)

    @contextmanager
    def _locked(self) -> Iterator[None]:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock:
            yield

    def _load_unlocked(self) -> ProjectRegistryData:
        if not self.registry_path.exists():
            return ProjectRegistryData()
        text = self.registry_path.read_text(encoding="utf-8")
        data = ProjectRegistryData.model_validate_json(text)
        for key, entry in data.projects.items():
            if key != entry.project_id:
                raise ValueError(
                    f"Registry key {key!r} does not match entry project_id {entry.project_id!r}"
                )
        return data

    def _save_unlocked(self, data: ProjectRegistryData) -> None:
        atomic_write_text(self.registry_path, data.model_dump_json(indent=2) + "\n")

    def add(self, path: Path, project_id: str | None = None) -> ProjectEntry:
        if isinstance(path, str) and not path.strip():
            raise ValueError("Project path must not be empty")
        resolved = Path(path).expanduser().resolve()
        if not resolved.exists():
            raise ValueError(f"Project path does not exist: {resolved}")
        if not resolved.is_dir():
            raise ValueError(f"Project path is not a directory: {resolved}")

        if project_id is None:
            resolved_id = resolved.name
            if not resolved_id:
                raise ValueError(
                    f"Cannot derive project_id from path {resolved}; pass project_id explicitly"
                )
        else:
            resolved_id = project_id
        resolved_id = validate_project_id(resolved_id)

        target_key = _normalized_path_key(resolved)
        with self._locked():
            data = self._load_unlocked()
            if resolved_id in data.projects:
                raise ValueError(f"Project ID already registered: {resolved_id}")
            for existing in data.projects.values():
                if _normalized_path_key(existing.path) == target_key:
                    raise ValueError(
                        f"Project path is already registered as {existing.project_id!r}: {resolved}"
                    )
            entry = ProjectEntry(
                project_id=resolved_id,
                path=str(resolved),
                registered_at=datetime.now(UTC).isoformat(),
            )
            data.projects[resolved_id] = entry
            self._save_unlocked(data)
            return entry

    def remove(self, project_id: str) -> ProjectEntry:
        with self._locked():
            data = self._load_unlocked()
            entry = data.projects.pop(project_id, None)
            if entry is None:
                raise ValueError(f"Project is not registered: {project_id}")
            self._save_unlocked(data)
            return entry

    def get(self, project_id: str) -> ProjectEntry:
        with self._locked():
            data = self._load_unlocked()
            entry = data.projects.get(project_id)
            if entry is None:
                raise ValueError(f"Project is not registered: {project_id}")
            return entry

    def list_all(self) -> list[ProjectEntry]:
        with self._locked():
            data = self._load_unlocked()
            return [data.projects[key] for key in sorted(data.projects)]

    def resolve_project(self, project_or_id: str | Path) -> Path:
        raw = str(project_or_id)
        if not raw.strip():
            raise ValueError("Project ID or path must not be empty")

        if "/" not in raw and "\\" not in raw and raw not in {".", ".."}:
            with self._locked():
                entry = self._load_unlocked().projects.get(raw)
            if entry is not None:
                registered_path = Path(entry.path).expanduser().resolve()
                if not registered_path.exists() or not registered_path.is_dir():
                    raise ValueError(
                        f"Registered project {raw!r} directory does not exist: {registered_path}"
                    )
                return registered_path

        candidate = Path(project_or_id).expanduser().resolve()
        if not candidate.exists() or not candidate.is_dir():
            raise ValueError(f"Project is neither a registered ID nor an existing directory: {raw}")
        return candidate

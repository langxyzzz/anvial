"""Durable task artifacts and cross-process project locking."""

import hashlib
import os
import tempfile
from pathlib import Path
from typing import Self

from filelock import AcquireReturnProxy, FileLock, Timeout

from anvil.models import AuditRecord, TaskState


def atomic_write_text(path: Path, content: str) -> None:
    """Flush a UTF-8 temporary file before replacing the destination atomically."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary:
            temporary_path = Path(temporary.name)
            temporary.write(content)
            temporary.flush()
            os.fsync(temporary.fileno())
        # Windows requires the temporary file to be closed before replacement.
        os.replace(temporary_path, path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class ProjectLockError(Timeout):
    """A filelock-compatible timeout with the occupied project lock's path."""

    def __str__(self) -> str:
        return f"Project lock is already held by another instance: {self.lock_file}"


class ProjectLock:
    def __init__(self, project_root: Path, timeout: float = 0) -> None:
        self.lock_path = Path(project_root) / ".pipeline" / ".lock"
        self._lock = FileLock(self.lock_path, timeout=timeout)

    @property
    def is_locked(self) -> bool:
        return self._lock.is_locked

    def acquire(self, timeout: float | None = None) -> AcquireReturnProxy:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            return self._lock.acquire(timeout=timeout)
        except Timeout as exc:
            raise ProjectLockError(str(self.lock_path)) from exc

    def release(self) -> None:
        self._lock.release()

    def __enter__(self) -> Self:
        self.acquire()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.release()


def _validate_filename(value: str, label: str) -> None:
    # Reject Windows aliases (trailing dots/spaces, device names, and ADS paths)
    # as well as separators, even when a project is opened on another platform.
    device_names = {"CON", "PRN", "AUX", "NUL"} | {
        f"{prefix}{number}" for prefix in ("COM", "LPT") for number in range(1, 10)
    }
    if (
        not value
        or value.rstrip(" .") != value
        or any(char in value for char in '/\\:<>"|?*')
        or any(ord(char) < 32 for char in value)
        or value.split(".")[0].upper() in device_names
    ):
        raise ValueError(f"{label} must be a single relative filename: {value!r}")


class TaskStore:
    """Task-local storage; callers serialize project mutations with ProjectLock."""

    def __init__(self, project_root: Path, task_id: str) -> None:
        _validate_filename(task_id, "task_id")
        self.project_root = Path(project_root)
        self.task_id = task_id
        self.task_dir = self.project_root / ".pipeline" / "tasks" / task_id
        self.state_path = self.task_dir / "state.json"
        self.audit_path = self.task_dir / "audit.jsonl"
        self.spec_path = self.task_dir / "01_req_spec.md"
        self.rounds_dir = self.task_dir / "rounds"
        self.task_dir.mkdir(parents=True, exist_ok=True)

    def _check_task_id(self, task_id: str) -> None:
        if task_id != self.task_id:
            raise ValueError(f"Task ID {task_id!r} does not match store {self.task_id!r}")

    def save_state(self, state: TaskState) -> None:
        self._check_task_id(state.task_id)
        atomic_write_text(self.state_path, state.model_dump_json(indent=2) + "\n")

    def load_state(self) -> TaskState:
        state = TaskState.model_validate_json(self.state_path.read_text(encoding="utf-8"))
        self._check_task_id(state.task_id)
        return state

    def append_audit(self, record: AuditRecord) -> None:
        self._check_task_id(record.task_id)
        with self.audit_path.open("a", encoding="utf-8", newline="\n") as audit:
            audit.write(record.model_dump_json() + "\n")
            audit.flush()
            os.fsync(audit.fileno())

    def write_spec(self, content: str) -> None:
        atomic_write_text(self.spec_path, content)

    def write_invocation_log(
        self,
        invocation_index: int,
        stage: str,
        role: str,
        engine: str,
        final_text: str,
        raw_stderr: str = "",
        raw_stdout: str = "",
    ) -> Path:
        if (
            isinstance(invocation_index, bool)
            or not isinstance(invocation_index, int)
            or invocation_index < 1
        ):
            raise ValueError("invocation_index must be a positive integer")
        for label, value in (("stage", stage), ("role", role), ("engine", engine)):
            _validate_filename(value, label)
        path = self.task_dir / "logs" / f"{invocation_index:03d}_{stage}_{role}_{engine}.log"
        content = "=== FINAL_TEXT ===\n" + final_text
        if raw_stdout:
            content += "\n=== RAW_STDOUT ===\n" + raw_stdout
        if raw_stderr:
            content += "\n=== STDERR ===\n" + raw_stderr
        atomic_write_text(path, content)
        return path

    def _round_artifact_path(self, round_num: int, filename: str) -> Path:
        if isinstance(round_num, bool) or not isinstance(round_num, int) or round_num < 1:
            raise ValueError("round_num must be a positive integer")
        _validate_filename(filename, "filename")
        return self.rounds_dir / f"r{round_num}" / filename

    def write_round_artifact(self, round_num: int, filename: str, content: str) -> None:
        atomic_write_text(self._round_artifact_path(round_num, filename), content)

    def read_round_artifact(self, round_num: int, filename: str) -> str:
        return self._round_artifact_path(round_num, filename).read_text(encoding="utf-8")

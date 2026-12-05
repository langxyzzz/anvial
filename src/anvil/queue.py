"""Single-project FIFO task queue backed by <project_root>/.pipeline/queue.json."""

from datetime import UTC, datetime
from pathlib import Path

from anvil.models import QueueItem, QueueStatus, TaskQueueData
from anvil.storage import ProjectLock, _validate_filename, atomic_write_text

__all__ = [
    "QueueItem",
    "QueueStatus",
    "TaskQueue",
    "TaskQueueData",
]

_ACTIVE_STATUSES = frozenset({"PENDING", "RUNNING", "PAUSED"})
_FINISHED_STATUSES = frozenset({"DONE", "FAILED"})


def _find_target_index(items: list[QueueItem], task_id: str) -> int:
    """Prefer the latest active item for task_id; fall back to the latest record."""
    for index in range(len(items) - 1, -1, -1):
        item = items[index]
        if item.task_id == task_id and item.status in _ACTIVE_STATUSES:
            return index
    for index in range(len(items) - 1, -1, -1):
        if items[index].task_id == task_id:
            return index
    raise ValueError(f"Task is not in queue: {task_id}")


class TaskQueue:
    """Concurrency-safe per-project FIFO task queue."""

    def __init__(self, project_root: Path) -> None:
        self.project_root = Path(project_root).expanduser().resolve()
        self.queue_path = self.project_root / ".pipeline" / "queue.json"

    def _task_dir(self, task_id: str) -> Path:
        _validate_filename(task_id, "task_id")
        pipeline_dir = (self.project_root / ".pipeline").resolve()
        task_dir = self.project_root / ".pipeline" / "tasks" / task_id
        if not task_dir.resolve().is_relative_to(pipeline_dir):
            raise ValueError(f"Task path escapes .pipeline directory: {task_id!r}")
        return task_dir

    def _load_unlocked(self) -> TaskQueueData:
        if not self.queue_path.exists():
            return TaskQueueData()
        return TaskQueueData.model_validate_json(self.queue_path.read_text(encoding="utf-8"))

    def _save_unlocked(self, data: TaskQueueData) -> None:
        atomic_write_text(self.queue_path, data.model_dump_json(indent=2) + "\n")

    def enqueue(self, task_id: str) -> QueueItem:
        task_dir = self._task_dir(task_id)
        if not task_dir.is_dir():
            raise ValueError(f"Task directory does not exist: {task_id}")
        if not ((task_dir / "01_req_spec.md").is_file() or (task_dir / "state.json").is_file()):
            raise ValueError(f"Task {task_id!r} must contain 01_req_spec.md or state.json")

        with ProjectLock(self.project_root):
            data = self._load_unlocked()
            for existing in data.items:
                if existing.task_id == task_id and existing.status in _ACTIVE_STATUSES:
                    raise ValueError(
                        f"Task {task_id!r} is already active in queue with status {existing.status}"
                    )
            item = QueueItem(
                task_id=task_id,
                enqueued_at=datetime.now(UTC).isoformat(),
                status="PENDING",
            )
            data.items.append(item)
            self._save_unlocked(data)
            return item

    def dequeue_next(self) -> QueueItem | None:
        with ProjectLock(self.project_root):
            data = self._load_unlocked()
            for index, item in enumerate(data.items):
                if item.status == "PENDING":
                    updated = QueueItem(
                        task_id=item.task_id,
                        enqueued_at=item.enqueued_at,
                        status="RUNNING",
                    )
                    data.items[index] = updated
                    self._save_unlocked(data)
                    return updated
            return None

    def mark_status(self, task_id: str, status: QueueStatus) -> QueueItem:
        self._task_dir(task_id)
        with ProjectLock(self.project_root):
            data = self._load_unlocked()
            index = _find_target_index(data.items, task_id)
            current = data.items[index]
            updated = QueueItem(
                task_id=current.task_id,
                enqueued_at=current.enqueued_at,
                status=status,
            )
            data.items[index] = updated
            self._save_unlocked(data)
            return updated

    def remove(self, task_id: str) -> QueueItem:
        self._task_dir(task_id)
        with ProjectLock(self.project_root):
            data = self._load_unlocked()
            index = _find_target_index(data.items, task_id)
            removed = data.items.pop(index)
            self._save_unlocked(data)
            return removed

    def list_items(self) -> list[QueueItem]:
        with ProjectLock(self.project_root):
            return list(self._load_unlocked().items)

    def clear_finished(self) -> int:
        with ProjectLock(self.project_root):
            data = self._load_unlocked()
            remaining = [item for item in data.items if item.status not in _FINISHED_STATUSES]
            removed_count = len(data.items) - len(remaining)
            if removed_count > 0:
                data.items = remaining
                self._save_unlocked(data)
            return removed_count

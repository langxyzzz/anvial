"""Concurrent project queues with shared quotas and asynchronous human approval."""

import asyncio
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from anvil.config import load_merged_config
from anvil.engine import TaskEngine
from anvil.events import AnvilEvent, EventBus
from anvil.execution import ExecutionManager
from anvil.models import GlobalConfig, TaskStage, TaskState
from anvil.queue import TaskQueue
from anvil.registry import ProjectRegistry
from anvil.storage import ProjectLock, TaskStore, _validate_filename, sha256_text


class ProjectScheduler:
    """Consume each project's queue serially while projects run concurrently.

    Results contain task ID lists (done, paused, failed), error messages, and
    pause details for each project started by this scheduler.
    """

    def __init__(
        self,
        registry: ProjectRegistry,
        global_config: GlobalConfig,
        event_bus: EventBus | None = None,
        engine_factory: Callable[..., Any] | None = None,
    ) -> None:
        self.registry = registry
        self.global_config = global_config
        self.event_bus = event_bus or EventBus()
        self.execution_manager = ExecutionManager(global_config.execution)
        self._engine_factory = engine_factory or self._default_engine_factory
        self._tasks: dict[str, asyncio.Task] = {}
        self._active: dict[str, dict[str, Any]] = {}
        self._engines: dict[str, Any] = {}
        self._engine_stages: dict[str, str | None] = {}
        self._approval_events: dict[tuple[str, str], asyncio.Event] = {}
        self._approval_results: dict[tuple[str, str], bool] = {}
        self.results: dict[str, dict[str, Any]] = {}
        # Existing engines emit task_id without project_id. Context follows
        # engine child tasks too, so equal task IDs never identify a project.
        self._event_origin: ContextVar[tuple[str, str] | None] = ContextVar(
            f"anvil_scheduler_origin_{id(self)}", default=None
        )
        self.event_bus.subscribe(self._on_event)

    def _default_engine_factory(
        self,
        *,
        project_id: str,
        project_root: Path,
        task_id: str,
        execution_manager: ExecutionManager,
        approval_callback: Callable[[Path], Awaitable[bool]],
        event_bus: EventBus,
    ) -> TaskEngine:
        _validate_filename(task_id, "task_id")
        task_dir = project_root / ".pipeline" / "tasks" / task_id
        if not task_dir.resolve().is_relative_to((project_root / ".pipeline").resolve()):
            raise ValueError(f"Task path escapes .pipeline directory: {task_id!r}")
        if not task_dir.is_dir():
            raise ValueError(f"Task directory does not exist: {task_id}")
        store = TaskStore(project_root, task_id)
        with ProjectLock(project_root):
            content = store.spec_path.read_text(encoding="utf-8")
            if not content.strip():
                raise ValueError(f"Task requirements must not be empty: {task_id}")
            if (
                not store.state_path.exists()
                and not (task_dir / "engine_checkpoint.json").exists()
            ):
                store.save_state(
                    TaskState(
                        task_id=task_id, stage=TaskStage.INIT, spec_sha256=sha256_text(content)
                    )
                )
        merged_config = load_merged_config(project_root, global_config=self.global_config)
        return TaskEngine(
            project_root=project_root,
            task_id=task_id,
            config=merged_config,
            event_bus=event_bus,
            approval_callback=approval_callback,
            execution_manager=execution_manager,
            project_id=project_id,
        )

    @staticmethod
    def _stage_value(stage: Any) -> str | None:
        if isinstance(stage, TaskStage):
            return stage.value
        return stage if isinstance(stage, str) else None

    def _on_event(self, event: AnvilEvent) -> None:
        if event.event_type != "stage_changed":
            return
        project_id = event.payload.get("project_id")
        if project_id is None:
            origin = self._event_origin.get()
            if origin is None or origin[1] != event.task_id:
                return
            project_id = origin[0]
        runtime = self._active.get(project_id)
        stage = self._stage_value(event.payload.get("stage"))
        if runtime and runtime["task_id"] == event.task_id and stage is not None:
            if not runtime["waiting_approval"]:
                runtime["stage"] = stage
                self._engine_stages[project_id] = self._engine_stage(project_id)

    def _engine_stage(self, project_id: str) -> str | None:
        engine = self._engines.get(project_id)
        return self._stage_value(getattr(getattr(engine, "state", None), "stage", None))

    def _approval_callback(
        self, project_id: str, task_id: str, auto_approve: bool
    ) -> Callable[[Path], Awaitable[bool]]:
        async def approve(plan_path: Path) -> bool:
            if auto_approve:
                return True
            key = (project_id, task_id)
            event = asyncio.Event()
            self._approval_events[key] = event
            self._approval_results.pop(key, None)
            runtime = self._active[project_id]
            runtime.update(
                waiting_approval=True,
                stage=TaskStage.WAIT_APPROVAL.value,
                approval_path=str(plan_path),
            )
            try:
                # No worker/build slot is acquired around an engine or this wait.
                await self.event_bus.emit(
                    AnvilEvent(
                        timestamp=datetime.now(UTC).isoformat(),
                        task_id=task_id,
                        event_type="approval_requested",
                        payload={"project_id": project_id, "plan_path": str(plan_path)},
                    )
                )
                await event.wait()
                return self._approval_results.get(key, False)
            finally:
                self._approval_events.pop(key, None)
                self._approval_results.pop(key, None)
                runtime.update(waiting_approval=False, approval_path=None)

        return approve

    def start_project(self, project_id: str, *, auto_approve: bool = False) -> asyncio.Task:
        existing = self._tasks.get(project_id)
        if existing is not None and not existing.done():
            return existing
        entry = self.registry.get(project_id)
        project_root = Path(entry.path).expanduser().resolve()
        if not project_root.is_dir():
            raise ValueError(
                f"Registered project {project_id!r} directory does not exist: {project_root}"
            )
        loop = asyncio.get_running_loop()
        self.results[project_id] = {
            "done": [],
            "paused": [],
            "failed": [],
            "errors": [],
            "details": [],
        }
        self._active[project_id] = {
            "project_id": project_id,
            "task_id": None,
            "stage": TaskStage.INIT.value,
            "waiting_approval": False,
            "approval_path": None,
        }
        task = loop.create_task(self._consume_project(project_id, project_root, auto_approve))
        self._tasks[project_id] = task
        # A task cancelled before its first step never enters the coroutine's
        # finally block. Also clean that case, without touching a later restart.
        task.add_done_callback(lambda completed: self._task_finished(project_id, completed))
        return task

    async def _consume_project(
        self, project_id: str, project_root: Path, auto_approve: bool
    ) -> None:
        queue: TaskQueue | None = None
        result = self.results[project_id]
        task_id: str | None = None
        try:
            queue = TaskQueue(project_root)
            while (item := queue.dequeue_next()) is not None:
                task_id = item.task_id
                self._active[project_id].update(
                    task_id=task_id,
                    stage=TaskStage.INIT.value,
                    waiting_approval=False,
                    approval_path=None,
                )
                token = self._event_origin.set((project_id, task_id))
                try:
                    engine = self._engine_factory(
                        project_id=project_id,
                        project_root=project_root,
                        task_id=task_id,
                        execution_manager=self.execution_manager,
                        approval_callback=self._approval_callback(project_id, task_id, auto_approve),
                        event_bus=self.event_bus,
                    )
                    self._engines[project_id] = engine
                    state = await engine.run()
                finally:
                    self._event_origin.reset(token)
                    self._engines.pop(project_id, None)
                    self._engine_stages.pop(project_id, None)
                stage = self._stage_value(state.stage)
                if stage == TaskStage.APPROVED.value:
                    queue.mark_status(task_id, "DONE")
                    result["done"].append(task_id)
                    task_id = None
                    continue
                if stage == TaskStage.PAUSED.value:
                    queue.mark_status(task_id, "PAUSED")
                    result["paused"].append(task_id)
                    if reason := getattr(state, "pause_reason", None):
                        result["details"].append(f"{task_id}: {reason}")
                    return
                raise ValueError(f"Task {task_id!r} ended in unexpected stage {stage!r}")
        except asyncio.CancelledError:
            if task_id is not None and queue is not None:
                try:
                    if any(
                        item.task_id == task_id and item.status == "RUNNING"
                        for item in queue.list_items()
                    ):
                        queue.mark_status(task_id, "PAUSED")
                        result["paused"].append(task_id)
                except Exception as exc:
                    result["errors"].append(f"Cannot pause cancelled task {task_id}: {exc}")
            raise
        except Exception as exc:
            message = str(exc) or type(exc).__name__
            result["errors"].append(f"{task_id}: {message}" if task_id else message)
            if task_id is not None and queue is not None:
                result["failed"].append(task_id)
                try:
                    queue.mark_status(task_id, "FAILED")
                except Exception as mark_error:
                    result["errors"].append(f"Cannot mark {task_id} FAILED: {mark_error}")
        finally:
            self._clear_project(project_id)

    def _clear_project(self, project_id: str) -> None:
        self._active.pop(project_id, None)
        self._engines.pop(project_id, None)
        self._engine_stages.pop(project_id, None)
        for key in [key for key in self._approval_events if key[0] == project_id]:
            self._approval_events.pop(key, None)
        for key in [key for key in self._approval_results if key[0] == project_id]:
            self._approval_results.pop(key, None)

    def _task_finished(self, project_id: str, task: asyncio.Task) -> None:
        if self._tasks.get(project_id) is task:
            self._clear_project(project_id)

    def approve_task(self, project_id: str, task_id: str, approved: bool = True) -> None:
        key = (project_id, task_id)
        event = self._approval_events.get(key)
        if event is None:
            raise ValueError(f"No approval is pending for project {project_id!r}, task {task_id!r}")
        self._approval_results[key] = bool(approved)
        event.set()

    async def stop_project(self, project_id: str) -> None:
        task = self._tasks.get(project_id)
        if task is None:
            return
        if not task.done():
            task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        finally:
            self._task_finished(project_id, task)

    async def stop_all(self) -> None:
        tasks = list(self._tasks.items())
        for _, task in tasks:
            if not task.done():
                task.cancel()
        try:
            await asyncio.gather(*(task for _, task in tasks), return_exceptions=True)
        finally:
            for project_id, task in tasks:
                self._task_finished(project_id, task)

    def snapshot(self) -> dict[str, dict]:
        for project_id, runtime in self._active.items():
            if runtime["waiting_approval"]:
                continue
            stage = self._engine_stage(project_id)
            # Preserve a delivered stage event if an injected engine's state
            # has not changed; also notice engines that update state silently.
            if stage is not None and stage != self._engine_stages.get(project_id):
                runtime["stage"] = stage
            self._engine_stages[project_id] = stage
        return {project_id: dict(runtime) for project_id, runtime in self._active.items()}

    def pending_project_ids(self) -> list[str]:
        return [
            entry.project_id
            for entry in self.registry.list_all()
            if Path(entry.path).is_dir()
            and any(item.status == "PENDING" for item in TaskQueue(Path(entry.path)).list_items())
        ]

"""Local HTTP control plane and live events for registered Anvil projects."""

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from starlette.types import Receive, Scope, Send

from anvil import __version__
from anvil.config import load_global_config
from anvil.events import AnvilEvent, EventBus
from anvil.models import GlobalConfig, TaskStage, TaskState
from anvil.queue import TaskQueue
from anvil.registry import ProjectRegistry, resolve_anvil_home
from anvil.scheduler import ProjectScheduler
from anvil.storage import _validate_filename

logger = logging.getLogger(__name__)

_TASK_SUMMARY_FIELDS = {
    "task_id",
    "stage",
    "current_round",
    "current_step_index",
    "total_invocations",
    "total_tokens",
    "total_cost_usd",
    "pause_reason",
    "task_branch",
    "original_branch",
    "base_commit",
    "last_safe_commit",
}


class StartProjectRequest(BaseModel):
    auto_approve: bool = False


class ApproveTaskRequest(BaseModel):
    approved: bool = True


class _DaemonAuditLogger:
    """Append each event independently, including across UTC date boundaries."""

    def __init__(self, anvil_home: Path) -> None:
        self.anvil_home = anvil_home

    def __call__(self, event: AnvilEvent) -> None:
        try:
            log_dir = self.anvil_home / "runtime_logs"
            log_dir.mkdir(parents=True, exist_ok=True)
            path = log_dir / f"daemon_{datetime.now(UTC).strftime('%Y%m%d')}.jsonl"
            with path.open("a", encoding="utf-8", newline="\n") as audit:
                audit.write(event.model_dump_json() + "\n")
                audit.flush()
        except Exception:
            logger.warning("Cannot append daemon audit event %s", event.event_type, exc_info=True)


def _load_task_state_readonly(project_root: Path, task_id: str) -> TaskState:
    """Read existing task files without constructing a directory-creating TaskStore."""
    _validate_filename(task_id, "task_id")
    project_root = Path(project_root).expanduser().resolve()
    pipeline_dir = (project_root / ".pipeline").resolve()
    tasks_dir = (pipeline_dir / "tasks").resolve()
    task_dir = (tasks_dir / task_id).resolve()
    if (
        not pipeline_dir.is_relative_to(project_root)
        or not tasks_dir.is_relative_to(pipeline_dir)
        or not task_dir.is_relative_to(tasks_dir)
    ):
        raise ValueError(f"Task path escapes its project task directory: {task_id!r}")
    if not task_dir.is_dir():
        raise ValueError(f"Task directory does not exist: {task_id}")

    for filename in ("engine_checkpoint.json", "state.json", "01_req_spec.md"):
        path = task_dir / filename
        if not path.exists():
            continue
        if not path.resolve().is_relative_to(task_dir):
            raise ValueError(f"Task state path escapes its task directory: {task_id!r}")
        if filename == "engine_checkpoint.json":
            data = json.loads(path.read_text(encoding="utf-8"))
            state = TaskState.model_validate(data.get("state") if isinstance(data, dict) else None)
        elif filename == "state.json":
            state = TaskState.model_validate_json(path.read_text(encoding="utf-8"))
        else:
            if not path.is_file():
                raise ValueError(f"Task requirements are not a file: {task_id}")
            state = TaskState(task_id=task_id, stage=TaskStage.INIT)
        if state.task_id != task_id:
            raise ValueError(f"Task state ID does not match its directory: {task_id!r}")
        return state
    raise ValueError(f"Task has no checkpoint, state or requirements: {task_id}")


def _read_queue_items(project_root: Path) -> list[dict[str, Any]]:
    """Do not create .pipeline just to inspect a project with no saved queue."""
    try:
        queue = TaskQueue(project_root)
        if not queue.queue_path.is_file():
            return []
        if not queue.queue_path.resolve().is_relative_to(queue.project_root):
            raise ValueError("Queue path escapes its project directory")
        return [item.model_dump(mode="json") for item in queue.list_items()]
    except Exception:
        logger.warning("Cannot read project queue at %s", project_root, exc_info=True)
        return []


def _event_matches(
    event: AnvilEvent,
    project_id: str | None,
    task_id: str | None,
    scheduler: ProjectScheduler,
) -> bool:
    if task_id is not None and event.task_id != task_id:
        return False
    if project_id is not None:
        event_project_id = event.payload.get("project_id")
        if event_project_id is None:
            origin = scheduler._event_origin.get()
            if origin is not None and origin[1] == event.task_id:
                event_project_id = origin[0]
        if event_project_id != project_id:
            return False
    return True


def create_daemon_app(
    registry: ProjectRegistry | None = None,
    global_config: GlobalConfig | None = None,
    event_bus: EventBus | None = None,
    scheduler: ProjectScheduler | None = None,
    heartbeat_sec: float = 15.0,
    anvil_home: Path | None = None,
) -> FastAPI:
    if heartbeat_sec <= 0:
        raise ValueError("heartbeat_sec must be greater than zero")
    if anvil_home is not None:
        resolved_home = resolve_anvil_home(anvil_home)
    elif registry is not None:
        resolved_home = registry.anvil_home
    elif scheduler is not None:
        resolved_home = scheduler.registry.anvil_home
    else:
        resolved_home = resolve_anvil_home(None)

    active_registry = registry or (
        scheduler.registry if scheduler is not None else ProjectRegistry(anvil_home=resolved_home)
    )
    active_config = global_config or (
        scheduler.global_config
        if scheduler is not None
        else load_global_config(active_registry.anvil_home / "global_config.yaml")
    )
    active_bus = event_bus or (scheduler.event_bus if scheduler is not None else EventBus())
    active_scheduler = scheduler or ProjectScheduler(
        active_registry, active_config, event_bus=active_bus
    )
    audit_logger = _DaemonAuditLogger(resolved_home)
    shutdown_event = asyncio.Event()
    sse_subscriptions: set[Callable[[AnvilEvent], None]] = set()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        nonlocal shutdown_event
        shutdown_event = asyncio.Event()
        app.state.shutdown_event = shutdown_event
        active_bus.subscribe(audit_logger)
        try:
            yield
        finally:
            shutdown_event.set()
            try:
                await active_scheduler.stop_all()
            finally:
                active_bus.unsubscribe(audit_logger)
                for callback in tuple(sse_subscriptions):
                    active_bus.unsubscribe(callback)
                sse_subscriptions.clear()

    app = FastAPI(lifespan=lifespan)
    app.state.registry = active_registry
    app.state.global_config = active_config
    app.state.event_bus = active_bus
    app.state.scheduler = active_scheduler
    app.state.anvil_home = resolved_home
    app.state.heartbeat_sec = heartbeat_sec
    app.state.shutdown_event = shutdown_event

    @app.get("/api/health")
    async def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "version": __version__,
            "active_projects": len(active_scheduler.snapshot()),
        }

    @app.get("/api/projects")
    async def list_projects() -> dict[str, Any]:
        snapshot = active_scheduler.snapshot()
        projects = []
        for entry in active_registry.list_all():
            project_root = Path(entry.path)
            try:
                exists = project_root.is_dir()
            except (OSError, ValueError):
                exists = False
            counts = dict.fromkeys(("pending", "running", "paused", "done", "failed"), 0)
            if exists:
                for item in _read_queue_items(project_root):
                    counts[item["status"].lower()] += 1
            projects.append(
                {
                    "project_id": entry.project_id,
                    "path": entry.path,
                    "registered_at": entry.registered_at,
                    "exists": exists,
                    "queue": counts,
                    "scheduler": snapshot.get(entry.project_id),
                }
            )
        return {"projects": projects}

    @app.get("/api/projects/{project_id}/tasks")
    async def list_project_tasks(project_id: str) -> dict[str, Any]:
        try:
            entry = active_registry.get(project_id)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        project_root = Path(entry.path)
        try:
            exists = project_root.is_dir()
        except (OSError, ValueError):
            exists = False
        tasks = []
        queue_items = []
        if exists:
            tasks_dir = project_root / ".pipeline" / "tasks"
            try:
                if tasks_dir.is_dir() and tasks_dir.resolve().is_relative_to(project_root.resolve()):
                    task_dirs = sorted(tasks_dir.iterdir(), key=lambda path: path.name)
                else:
                    task_dirs = []
            except (OSError, ValueError, RuntimeError):
                logger.warning("Cannot scan project tasks at %s", tasks_dir, exc_info=True)
                task_dirs = []
            for task_dir in task_dirs:
                try:
                    if not task_dir.is_dir():
                        continue
                    state = _load_task_state_readonly(project_root, task_dir.name)
                    tasks.append(state.model_dump(mode="json", include=_TASK_SUMMARY_FIELDS))
                except (OSError, ValueError, RuntimeError):
                    logger.warning("Cannot read task state at %s", task_dir, exc_info=True)
            queue_items = _read_queue_items(project_root)
        return {
            "project_id": entry.project_id,
            "path": entry.path,
            "exists": exists,
            "tasks": tasks,
            "queue": queue_items,
            "scheduler": active_scheduler.snapshot().get(project_id),
        }

    @app.post("/api/projects/{project_id}/start")
    async def start_project(
        project_id: str, body: StartProjectRequest | None = None
    ) -> dict[str, Any]:
        try:
            entry = active_registry.get(project_id)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        body = body or StartProjectRequest()
        try:
            if not Path(entry.path).is_dir():
                raise ValueError(f"Registered project directory does not exist: {entry.path}")
            active_scheduler.start_project(project_id, auto_approve=body.auto_approve)
        except (OSError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {
            "status": "started",
            "project_id": project_id,
            "auto_approve": body.auto_approve,
            "scheduler": active_scheduler.snapshot().get(project_id),
        }

    @app.post("/api/projects/{project_id}/stop")
    async def stop_project(project_id: str) -> dict[str, Any]:
        try:
            active_registry.get(project_id)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        await active_scheduler.stop_project(project_id)
        return {"status": "stopped", "project_id": project_id}

    @app.post("/api/projects/{project_id}/tasks/{task_id}/approve")
    async def approve_task(
        project_id: str, task_id: str, body: ApproveTaskRequest | None = None
    ) -> dict[str, Any]:
        try:
            active_registry.get(project_id)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        body = body or ApproveTaskRequest()
        try:
            active_scheduler.approve_task(project_id, task_id, approved=body.approved)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {
            "status": "approved" if body.approved else "rejected",
            "project_id": project_id,
            "task_id": task_id,
            "approved": body.approved,
        }

    @app.get("/api/events")
    async def stream_events(
        request: Request, project_id: str | None = None, task_id: str | None = None
    ) -> StreamingResponse:
        queue: asyncio.Queue[AnvilEvent] = asyncio.Queue(maxsize=256)
        stream_shutdown = shutdown_event

        def on_event(event: AnvilEvent) -> None:
            if stream_shutdown.is_set() or not _event_matches(
                event, project_id, task_id, active_scheduler
            ):
                return
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(event)

        def unsubscribe() -> None:
            active_bus.unsubscribe(on_event)
            sse_subscriptions.discard(on_event)

        async def event_stream() -> AsyncIterator[str]:
            try:
                while not stream_shutdown.is_set():
                    if await request.is_disconnected():
                        break
                    event_wait = asyncio.create_task(queue.get())
                    shutdown_wait = asyncio.create_task(stream_shutdown.wait())
                    wait_tasks = (event_wait, shutdown_wait)
                    try:
                        await asyncio.wait(
                            wait_tasks,
                            timeout=heartbeat_sec,
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                    finally:
                        for task in wait_tasks:
                            if not task.done():
                                task.cancel()
                        await asyncio.gather(*wait_tasks, return_exceptions=True)
                    if stream_shutdown.is_set():
                        break
                    if not event_wait.cancelled():
                        event = event_wait.result()
                        event_type = event.event_type.replace("\r", "").replace("\n", "")
                        yield f"event: {event_type}\ndata: {event.model_dump_json()}\n\n"
                    else:
                        if await request.is_disconnected():
                            break
                        yield ": ping\n\n"
            finally:
                unsubscribe()

        stream = event_stream()

        class EventStreamResponse(StreamingResponse):
            async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
                try:
                    await super().__call__(scope, receive, send)
                finally:
                    # Header-send failure can precede the generator's first step.
                    unsubscribe()
                    await stream.aclose()

        active_bus.subscribe(on_event)
        sse_subscriptions.add(on_event)
        try:
            return EventStreamResponse(
                stream,
                media_type="text/event-stream",
                headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
            )
        except BaseException:
            unsubscribe()
            raise

    return app

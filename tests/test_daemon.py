"""Daemon control-plane contracts with in-memory HTTP/SSE and no external processes."""

import asyncio
import json
import subprocess
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, sentinel

import httpx
import pytest
from rich.console import Console
from typer.testing import CliRunner

from anvil import __version__, cli
from anvil.daemon import _TASK_SUMMARY_FIELDS, create_daemon_app
from anvil.events import AnvilEvent, EventBus
from anvil.models import GlobalConfig, TaskStage, TaskState
from anvil.queue import TaskQueue
from anvil.registry import ProjectRegistry
from anvil.scheduler import ProjectScheduler


@pytest.fixture(autouse=True)
def isolated_environment(tmp_path: Path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setattr(Path, "home", lambda: home)
    for variable in ("HOME", "USERPROFILE"):
        monkeypatch.setenv(variable, str(home))
    monkeypatch.setenv("ANVIL_HOME", str(tmp_path / "anvil_home"))
    process = Mock(side_effect=AssertionError("Daemon tests must not spawn processes"))
    execute = AsyncMock(side_effect=AssertionError("External execution is forbidden"))
    shell = AsyncMock(side_effect=AssertionError("Shell execution is forbidden"))
    monkeypatch.setattr(subprocess, "Popen", process)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", execute)
    monkeypatch.setattr(asyncio, "create_subprocess_shell", shell)
    yield
    for forbidden in (process, execute, shell):
        forbidden.assert_not_called()


@pytest.fixture
def registry(tmp_path: Path) -> ProjectRegistry:
    return ProjectRegistry(tmp_path / "anvil_home")


@pytest.fixture
def task_factory():
    def make(root, task_id, *, spec=True, state=None, checkpoint=None, queued=False):
        directory = root / ".pipeline" / "tasks" / task_id
        directory.mkdir(parents=True)
        if spec:
            (directory / "01_req_spec.md").write_text("# 隔离需求\n", encoding="utf-8")
        if state is not None:
            (directory / "state.json").write_text(state.model_dump_json(), encoding="utf-8")
        if checkpoint is not None:
            (directory / "engine_checkpoint.json").write_text(
                json.dumps({"state": checkpoint.model_dump(mode="json")}), encoding="utf-8"
            )
        if queued:
            TaskQueue(root).enqueue(task_id)
        return directory

    return make


@pytest.fixture
def project_factory(tmp_path: Path, registry, task_factory):
    def make(project_id, *task_ids):
        root = tmp_path / project_id
        root.mkdir()
        registry.add(root, project_id=project_id)
        for task_id in task_ids:
            task_factory(root, task_id, queued=True)
        return root

    return make


def make_event(event_type="stage_changed", task_id="t1", **payload):
    return AnvilEvent(
        timestamp="2026-12-06T00:00:00Z",
        task_id=task_id,
        event_type=event_type,
        payload=payload,
    )


@pytest.fixture
def engine_factory():
    """Control engine completion without loading project config, Git or adapters."""
    modes, engines, decisions, cancelled = {}, {}, {}, set()
    started = asyncio.Queue()

    def make(**kwargs):
        task_id = kwargs["task_id"]
        engine = SimpleNamespace(state=TaskState(task_id=task_id, stage=TaskStage.INIT))
        engines[task_id] = engine

        async def run():
            try:
                engine.state.stage = TaskStage.DEVELOP
                await kwargs["event_bus"].emit(make_event(task_id=task_id, stage="DEVELOP"))
                started.put_nowait(task_id)
                mode = modes.get(task_id, "hold")
                if mode == "hold":
                    await asyncio.Event().wait()
                elif mode == "approval":
                    approved = await kwargs["approval_callback"](kwargs["project_root"] / "plan.md")
                    decisions[task_id] = approved
                    engine.state.stage = TaskStage.APPROVED if approved else TaskStage.PAUSED
                else:
                    engine.state.stage = TaskStage(mode)
                return engine.state
            except asyncio.CancelledError:
                cancelled.add(task_id)
                raise

        engine.run = AsyncMock(side_effect=run)
        return engine

    return SimpleNamespace(
        factory=make,
        modes=modes,
        engines=engines,
        decisions=decisions,
        cancelled=cancelled,
        started=started,
    )


@pytest.fixture
async def app_factory(registry, engine_factory):
    schedulers = []

    def make(*, use_defaults=False, **kwargs):
        if "scheduler" not in kwargs and not use_defaults:
            active_registry = kwargs.get("registry", registry)
            bus = kwargs.get("event_bus", EventBus())
            kwargs["scheduler"] = ProjectScheduler(
                active_registry,
                GlobalConfig(),
                event_bus=bus,
                engine_factory=engine_factory.factory,
            )
        app = create_daemon_app(**kwargs)
        schedulers.append(app.state.scheduler)
        return app

    yield make
    async with asyncio.timeout(5):
        for scheduler in schedulers:
            await scheduler.stop_all()
            assert scheduler.snapshot() == {}
            assert all(task.done() for task in scheduler._tasks.values())
            assert scheduler._approval_events == {}
            assert scheduler._approval_results == {}


@asynccontextmanager
async def client_for(app):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        yield client


async def next_item(queue):
    async with asyncio.timeout(5):
        return await queue.get()


def queue_statuses(root):
    return {item.task_id: item.status for item in TaskQueue(root).list_items()}


class SSEDriver:
    """Drive ASGI chunks directly; gate headers before the stream consumes its queue."""

    def __init__(self, app, query="", *, hold_headers=False, fail_headers=False):
        self.app = app
        self.messages = asyncio.Queue()
        self.disconnect_event = asyncio.Event()
        self.header_gate = asyncio.Event()
        if not hold_headers:
            self.header_gate.set()
        self.fail_headers = fail_headers
        self.request_sent = False
        self.scope = {
            "type": "http",
            "asgi": {"version": "3.0", "spec_version": "2.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": "/api/events",
            "raw_path": b"/api/events",
            "root_path": "",
            "query_string": query.encode(),
            "headers": [],
            "client": ("testclient", 123),
            "server": ("testserver", 80),
        }
        self.task = None

    async def receive(self):
        if not self.request_sent:
            self.request_sent = True
            return {"type": "http.request", "body": b"", "more_body": False}
        await self.disconnect_event.wait()
        return {"type": "http.disconnect"}

    async def send(self, message):
        # Copy because ASGI implementations can reuse message dictionaries.
        self.messages.put_nowait(dict(message))
        if message["type"] == "http.response.start":
            if self.fail_headers:
                raise RuntimeError("simulated header send failure")
            await self.header_gate.wait()

    async def __aenter__(self):
        self.previous_tasks = asyncio.all_tasks()
        self.task = asyncio.create_task(self.app(self.scope, self.receive, self.send))
        try:
            self.response = await next_item(self.messages)
            assert self.response["type"] == "http.response.start"
            return self
        except BaseException:
            await self.close()
            raise

    async def chunk(self):
        message = await next_item(self.messages)
        assert message["type"] == "http.response.body"
        return message["body"].decode("utf-8")

    async def close(self):
        self.disconnect_event.set()
        self.header_gate.set()
        if self.task is not None:
            try:
                async with asyncio.timeout(5):
                    await self.task
            finally:
                if not self.task.done():
                    self.task.cancel()
                    await asyncio.gather(self.task, return_exceptions=True)
                remaining = asyncio.all_tasks() - self.previous_tasks
                assert not remaining, f"SSE left pending tasks: {remaining}"

    async def __aexit__(self, *exc):
        await self.close()


def frame_data(chunk):
    event_line, data_line, ending = chunk.split("\n", 2)
    assert event_line.startswith("event: ")
    assert data_line.startswith("data: ")
    assert ending == "\n"
    return event_line[7:], json.loads(data_line[6:])


@pytest.mark.parametrize("heartbeat", [0, -0.5])
def test_reject_nonpositive_heartbeat(heartbeat):
    with pytest.raises(ValueError, match="heartbeat_sec"):
        create_daemon_app(heartbeat_sec=heartbeat)


async def test_home_precedence(tmp_path, monkeypatch, registry, app_factory):
    scheduler_app = app_factory()
    scheduler = scheduler_app.state.scheduler
    other_registry = ProjectRegistry(tmp_path / "other_registry")
    explicit = tmp_path / "explicit" / ".." / "chosen"
    monkeypatch.setenv("ANVIL_HOME", str(tmp_path / "environment"))
    cases = [
        (
            {"registry": other_registry, "scheduler": scheduler, "anvil_home": explicit},
            explicit.resolve(),
        ),
        ({"registry": other_registry, "scheduler": scheduler}, other_registry.anvil_home),
        ({"scheduler": scheduler}, registry.anvil_home),
    ]
    for kwargs, expected in cases:
        app = app_factory(**kwargs)
        assert app.state.anvil_home == expected
        async with app.router.lifespan_context(app):
            await app.state.event_bus.emit(make_event(payload_text="路径优先级"))
        assert list((expected / "runtime_logs").glob("daemon_*.jsonl"))
    # Exercise the factory's no-registry/no-scheduler branch as well.
    app = app_factory(use_defaults=True, global_config=GlobalConfig())
    assert app.state.anvil_home == (tmp_path / "environment").resolve()
    async with app.router.lifespan_context(app):
        await app.state.event_bus.emit(make_event(text="环境目录"))
    assert app.state.scheduler.snapshot() == {}
    assert list((app.state.anvil_home / "runtime_logs").glob("daemon_*.jsonl"))


async def test_audit_utf8_append_and_write_failure_isolation(app_factory, monkeypatch):
    app = app_factory()
    bus = app.state.event_bus
    delivered = []
    baseline = tuple(bus._subscribers)
    async with app.router.lifespan_context(app):
        # Register after the audit sink: a disk error must not prevent later delivery.
        bus.subscribe(delivered.append)
        events = [make_event(text="中文 🚀"), make_event("task_done", text="完成\n第二行")]
        before = datetime.now(UTC).strftime("%Y%m%d")
        for event in events:
            await bus.emit(event)
        after = datetime.now(UTC).strftime("%Y%m%d")
        log_dir = app.state.anvil_home / "runtime_logs"
        files = sorted(log_dir.glob("daemon_*.jsonl"))
        assert files
        assert all(
            path.name in {f"daemon_{before}.jsonl", f"daemon_{after}.jsonl"} for path in files
        )
        rows = [
            json.loads(line)
            for path in files
            for line in path.read_text(encoding="utf-8").splitlines()
        ]
        assert rows == [event.model_dump(mode="json") for event in events]
        assert "中文 🚀" in "".join(path.read_text(encoding="utf-8") for path in files)
        original_open = Path.open

        def fail_audit(path, *args, **kwargs):
            if path.parent == log_dir:
                raise OSError("disk full")
            return original_open(path, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(Path, "open", fail_audit)
            failed = make_event("task_failed", text="磁盘已满")
            await bus.emit(failed)
        assert delivered == [*events, failed]
        bus.unsubscribe(delivered.append)
    assert tuple(bus._subscribers) == baseline


async def test_audit_directory_failure_does_not_drop_other_subscribers(app_factory):
    app = app_factory()
    home = app.state.anvil_home
    home.mkdir(parents=True, exist_ok=True)
    (home / "runtime_logs").write_text("directory blocked", encoding="utf-8")
    received = []
    async with app.router.lifespan_context(app):
        app.state.event_bus.subscribe(received.append)
        event = make_event(text="仍需广播")
        await app.state.event_bus.emit(event)
        assert received == [event]
        app.state.event_bus.unsubscribe(received.append)


async def test_lifespan_stops_engine_and_unsubscribes_live_stream(
    project_factory,
    app_factory,
    engine_factory,
):
    root = project_factory("project", "t1")
    app = app_factory()
    scheduler, bus = app.state.scheduler, app.state.event_bus
    baseline = tuple(bus._subscribers)
    stream = SSEDriver(app)
    try:
        async with app.router.lifespan_context(app):
            await stream.__aenter__()
            assert len(bus._subscribers) == len(baseline) + 2
            running = scheduler.start_project("project")
            assert await next_item(engine_factory.started) == "t1"
            assert queue_statuses(root) == {"t1": "RUNNING"}
            assert not app.state.shutdown_event.is_set()
            # Exit lifespan while the stream and engine are both still active.
        assert app.state.shutdown_event.is_set()
        assert scheduler.snapshot() == {}
        assert running.done() and running.cancelled()
        assert engine_factory.cancelled == {"t1"}
        assert queue_statuses(root) == {"t1": "PAUSED"}
        assert tuple(bus._subscribers) == baseline
        async with asyncio.timeout(5):
            await stream.task
        assert stream.task.done() and stream.task.exception() is None
    finally:
        await stream.close()


@pytest.mark.parametrize("auto_approve", [False, True])
async def test_health_start_consume_and_idempotent_stop(
    project_factory,
    app_factory,
    engine_factory,
    auto_approve,
):
    root = project_factory("project", "t1")
    app = app_factory()
    async with client_for(app) as client:
        response = await client.get("/api/health")
        assert response.status_code == 200
        assert response.json() == {"status": "ok", "version": __version__, "active_projects": 0}
        kwargs = {"json": {"auto_approve": True}} if auto_approve else {}
        response = await client.post("/api/projects/project/start", **kwargs)
        assert response.status_code == 200
        body = response.json()
        assert body["status"] == "started"
        assert body["project_id"] == "project"
        assert body["auto_approve"] is auto_approve
        assert body["scheduler"]["project_id"] == "project"
        assert await next_item(engine_factory.started) == "t1"
        running = app.state.scheduler._tasks["project"]
        assert queue_statuses(root) == {"t1": "RUNNING"}
        assert app.state.scheduler.snapshot()["project"]["stage"] == "DEVELOP"
        assert (await client.get("/api/health")).json()["active_projects"] == 1
        for _ in range(2):
            stopped = await client.post("/api/projects/project/stop")
            assert stopped.status_code == 200
            assert stopped.json() == {"status": "stopped", "project_id": "project"}
        assert running.cancelled()
        assert engine_factory.cancelled == {"t1"}
        assert queue_statuses(root) == {"t1": "PAUSED"}
        assert app.state.scheduler.snapshot() == {}
        assert (await client.get("/api/health")).json()["active_projects"] == 0


@pytest.mark.parametrize(
    "method,suffix",
    [
        ("GET", "/tasks"),
        ("POST", "/start"),
        ("POST", "/stop"),
        ("POST", "/tasks/t1/approve"),
    ],
)
async def test_unregistered_project_errors(app_factory, method, suffix):
    async with client_for(app_factory()) as client:
        response = await client.request(method, "/api/projects/missing" + suffix)
        assert response.status_code == 404
        assert "missing" in response.json()["detail"]


async def test_deleted_project_and_no_pending_approval(project_factory, app_factory):
    root = project_factory("deleted")
    root.rmdir()
    project_factory("idle")
    async with client_for(app_factory()) as client:
        response = await client.get("/api/projects/deleted/tasks")
        assert response.status_code == 200
        assert response.json()["exists"] is False
        assert response.json()["tasks"] == response.json()["queue"] == []
        response = await client.post("/api/projects/deleted/start")
        assert response.status_code == 400
        assert "does not exist" in response.json()["detail"]
        response = await client.post("/api/projects/idle/tasks/unknown/approve")
        assert response.status_code == 409
        assert "No approval is pending" in response.json()["detail"]
        response = await client.post("/api/projects/idle/stop")
        assert response.status_code == 200
        assert response.json() == {"status": "stopped", "project_id": "idle"}


async def test_project_listing_counts_active_missing_empty_and_corrupt(
    project_factory,
    app_factory,
    engine_factory,
):
    root = project_factory("normal", "working", "pending", "paused", "done", "failed")
    for task_id, status in (("paused", "PAUSED"), ("done", "DONE"), ("failed", "FAILED")):
        TaskQueue(root).mark_status(task_id, status)
    empty = project_factory("empty")
    missing = project_factory("missing")
    missing.rmdir()
    corrupt = project_factory("corrupt", "t1")
    (corrupt / ".pipeline" / "queue.json").write_text("{broken", encoding="utf-8")
    app = app_factory()
    app.state.scheduler.start_project("normal")
    assert await next_item(engine_factory.started) == "working"
    async with client_for(app) as client:
        response = await client.get("/api/projects")
    assert response.status_code == 200
    rows = {row["project_id"]: row for row in response.json()["projects"]}
    assert set(rows) == {"normal", "empty", "missing", "corrupt"}
    assert rows["normal"]["exists"] is True
    assert rows["normal"]["path"] == str(root.resolve())
    assert rows["normal"]["queue"] == dict.fromkeys(
        ("pending", "running", "paused", "done", "failed"), 1
    )
    assert rows["normal"]["scheduler"] == app.state.scheduler.snapshot()["normal"]
    assert rows["normal"]["scheduler"]["task_id"] == "working"
    for name in ("empty", "missing", "corrupt"):
        assert rows[name]["exists"] is (name != "missing")
        assert rows[name]["queue"] == dict.fromkeys(
            ("pending", "running", "paused", "done", "failed"), 0
        )
        assert rows[name]["scheduler"] is None
    assert not (empty / ".pipeline").exists()


async def test_task_summaries_checkpoint_precedence_and_corrupt_task_isolation(
    project_factory,
    task_factory,
    app_factory,
):
    root = project_factory("project")
    state = TaskState(task_id="checkpoint", stage=TaskStage.DEVELOP, current_round=2)
    checkpoint = state.model_copy(update={"current_round": 9, "stage": TaskStage.PAUSED})
    task_factory(root, "checkpoint", state=state, checkpoint=checkpoint, queued=True)
    plain = TaskState(
        task_id="state",
        stage=TaskStage.PAUSED,
        total_tokens=1234,
        total_cost_usd=1.25,
        pause_reason="等待确认",
        total_invocations=7,
        deviation_notes=["private detail"],
        spec_sha256="private hash",
    )
    task_factory(root, "state", spec=False, state=plain, queued=True)
    task_factory(root, "spec", queued=True)
    damaged = task_factory(root, "damaged", spec=False)
    (damaged / "state.json").write_text("{bad", encoding="utf-8")
    broken_checkpoint = task_factory(root, "broken_checkpoint")
    (broken_checkpoint / "engine_checkpoint.json").write_text("[]", encoding="utf-8")
    task_factory(root, "wrong", state=TaskState(task_id="someone_else", stage=TaskStage.INIT))
    task_factory(root, "empty", spec=False)
    # A plain file in tasks is not a task directory.
    (root / ".pipeline" / "tasks" / "README.txt").write_text("ignore", encoding="utf-8")
    files_before = {
        path.relative_to(root): path.read_bytes() for path in root.rglob("*") if path.is_file()
    }
    async with client_for(app_factory()) as client:
        response = await client.get("/api/projects/project/tasks")
    assert response.status_code == 200
    body = response.json()
    assert body["exists"] is True
    summaries = {task["task_id"]: task for task in body["tasks"]}
    assert set(summaries) == {"checkpoint", "state", "spec"}
    assert summaries["checkpoint"] == checkpoint.model_dump(
        mode="json", include=_TASK_SUMMARY_FIELDS
    )
    assert summaries["state"] == plain.model_dump(mode="json", include=_TASK_SUMMARY_FIELDS)
    assert summaries["state"]["total_tokens"] == 1234
    assert summaries["state"]["total_cost_usd"] == 1.25
    assert summaries["state"]["pause_reason"] == "等待确认"
    assert summaries["spec"]["stage"] == "INIT"
    assert all(set(task) == _TASK_SUMMARY_FIELDS for task in body["tasks"])
    assert body["queue"] == [item.model_dump(mode="json") for item in TaskQueue(root).list_items()]
    assert {
        path.relative_to(root): path.read_bytes() for path in root.rglob("*") if path.is_file()
    } == files_before


@pytest.mark.parametrize(
    "approved,body", [(True, None), (True, {"approved": True}), (False, {"approved": False})]
)
async def test_real_async_approval_request_wakes_engine_and_updates_queue(
    project_factory,
    app_factory,
    engine_factory,
    approved,
    body,
):
    root = project_factory("project", "t1")
    engine_factory.modes["t1"] = "approval"
    app = app_factory()
    requested = asyncio.Queue()

    def observe(event):
        if event.event_type == "approval_requested":
            requested.put_nowait(event)

    app.state.event_bus.subscribe(observe)
    try:
        async with client_for(app) as client:
            assert (await client.post("/api/projects/project/start")).status_code == 200
            event = await next_item(requested)
            assert event.task_id == "t1"
            assert event.payload["project_id"] == "project"
            runtime = app.state.scheduler.snapshot()["project"]
            assert runtime["waiting_approval"] is True
            assert runtime["stage"] == "WAIT_APPROVAL"
            assert queue_statuses(root) == {"t1": "RUNNING"}
            running = app.state.scheduler._tasks["project"]
            kwargs = {} if body is None else {"json": body}
            response = await client.post("/api/projects/project/tasks/t1/approve", **kwargs)
            assert response.status_code == 200
            assert response.json() == {
                "status": "approved" if approved else "rejected",
                "project_id": "project",
                "task_id": "t1",
                "approved": approved,
            }
            async with asyncio.timeout(5):
                await running
            assert engine_factory.decisions == {"t1": approved}
            assert engine_factory.engines["t1"].state.stage == (
                TaskStage.APPROVED if approved else TaskStage.PAUSED
            )
            assert queue_statuses(root) == {"t1": "DONE" if approved else "PAUSED"}
            assert app.state.scheduler.snapshot() == {}
            assert app.state.scheduler._approval_events == {}
            assert (await client.post("/api/projects/project/tasks/t1/approve")).status_code == 409
    finally:
        app.state.event_bus.unsubscribe(observe)


async def test_auto_approval_completes_without_human_wait(
    project_factory, app_factory, engine_factory
):
    root = project_factory("project", "t1")
    engine_factory.modes["t1"] = "approval"
    app = app_factory()
    events = []
    app.state.event_bus.subscribe(events.append)
    async with client_for(app) as client:
        response = await client.post("/api/projects/project/start", json={"auto_approve": True})
        assert response.status_code == 200
        async with asyncio.timeout(5):
            await app.state.scheduler._tasks["project"]
    assert engine_factory.decisions == {"t1": True}
    assert queue_statuses(root) == {"t1": "DONE"}
    assert all(event.event_type != "approval_requested" for event in events)


@pytest.mark.parametrize("stage,status", [("APPROVED", "DONE"), ("PAUSED", "PAUSED")])
async def test_engine_terminal_state_is_reflected_in_rest_queue(
    project_factory,
    app_factory,
    engine_factory,
    stage,
    status,
):
    project_factory("project", "t1")
    engine_factory.modes["t1"] = stage
    app = app_factory()
    async with client_for(app) as client:
        assert (await client.post("/api/projects/project/start")).status_code == 200
        async with asyncio.timeout(5):
            await app.state.scheduler._tasks["project"]
        response = await client.get("/api/projects/project/tasks")
        assert response.status_code == 200
        assert [(item["task_id"], item["status"]) for item in response.json()["queue"]] == [
            ("t1", status)
        ]
        assert response.json()["scheduler"] is None
    engine_factory.engines["t1"].run.assert_awaited_once_with()


async def test_sse_headers_standard_frame_sanitization_and_disconnect(app_factory):
    app = app_factory()
    bus = app.state.event_bus
    baseline = tuple(bus._subscribers)
    async with SSEDriver(app) as stream:
        assert stream.response["status"] == 200
        headers = dict(stream.response["headers"])
        assert b"text/event-stream" in headers[b"content-type"]
        assert headers[b"cache-control"] == b"no-cache"
        assert headers[b"x-accel-buffering"] == b"no"
        assert len(bus._subscribers) == len(baseline) + 1
        event = make_event("stage_\r\nchanged", project_id="proj_a", text="中文")
        await bus.emit(event)
        name, data = frame_data(await stream.chunk())
        assert name == "stage_changed"
        assert data == event.model_dump(mode="json")
    assert tuple(bus._subscribers) == baseline
    assert stream.task.done() and stream.task.exception() is None


@pytest.mark.parametrize(
    "query,expected",
    [
        ("project_id=proj_a", [0, 2, 4]),
        ("task_id=t1", [0, 1, 3, 4]),
        ("project_id=proj_a&task_id=t1", [0, 4]),
    ],
)
async def test_sse_filters_payload_and_scheduler_origin(app_factory, query, expected):
    app = app_factory(heartbeat_sec=0.05)
    bus, scheduler = app.state.event_bus, app.state.scheduler
    baseline = tuple(bus._subscribers)
    async with SSEDriver(app, query) as stream:
        for index, (project_id, task_id) in enumerate(
            [
                ("proj_a", "t1"),
                ("proj_b", "t1"),
                ("proj_a", "t2"),
                (None, "t1"),
            ]
        ):
            payload = {"seq": index}
            if project_id is not None:
                payload["project_id"] = project_id
            await bus.emit(make_event(task_id=task_id, **payload))
        token = scheduler._event_origin.set(("proj_a", "t1"))
        try:
            await bus.emit(make_event(seq=4))
            # The origin's task ID must agree even when only project_id is requested.
            await bus.emit(make_event(task_id="other", seq=5))
        finally:
            scheduler._event_origin.reset(token)
        received = [frame_data(await stream.chunk())[1]["payload"]["seq"] for _ in expected]
        assert received == expected
        assert await stream.chunk() == ": ping\n\n"
    assert tuple(bus._subscribers) == baseline


async def test_sse_idle_heartbeat(app_factory):
    app = app_factory(heartbeat_sec=0.05)
    async with SSEDriver(app) as stream:
        assert await stream.chunk() == ": ping\n\n"
        assert await stream.chunk() == ": ping\n\n"


async def test_sse_bounded_queue_drops_oldest_without_blocking_emit(app_factory):
    app = app_factory()
    bus = app.state.event_bus
    baseline = tuple(bus._subscribers)
    async with SSEDriver(app, hold_headers=True) as stream:
        # Header gate prevents even one dequeue, so all 260 events hit the bound.
        async with asyncio.timeout(5):
            for index in range(260):
                await bus.emit(make_event(seq=index))
        assert stream.messages.empty()
        stream.header_gate.set()
        sequences = [frame_data(await stream.chunk())[1]["payload"]["seq"] for _ in range(256)]
        assert sequences == list(range(4, 260))
    assert tuple(bus._subscribers) == baseline


async def test_sse_header_send_failure_unsubscribes_before_generator_starts(app_factory):
    app = app_factory()
    bus = app.state.event_bus
    baseline = tuple(bus._subscribers)
    stream = SSEDriver(app, fail_headers=True)
    # Depending on Starlette/AnyIO, the send exception is direct or grouped.
    with pytest.raises((RuntimeError, ExceptionGroup)) as caught:
        async with stream:
            assert stream.response["status"] == 200

    def leaves(error):
        if isinstance(error, BaseExceptionGroup):
            return [leaf for child in error.exceptions for leaf in leaves(child)]
        return [error]

    assert any(
        isinstance(error, RuntimeError) and "header send failure" in str(error)
        for error in leaves(caught.value)
    )
    assert tuple(bus._subscribers) == baseline
    assert stream.task.done()


@pytest.fixture
def runner(monkeypatch):
    # Wide deterministic console keeps endpoint and long-payload assertions stable.
    monkeypatch.setattr(cli, "console", Console(width=2000, markup=False, highlight=False))
    return CliRunner()


@pytest.mark.parametrize(
    "arguments,host,port,url",
    [
        (["daemon"], "127.0.0.1", 8765, "http://127.0.0.1:8765"),
        (["daemon", "--host", "::1", "--port", "9000"], "::1", 9000, "http://[::1]:9000"),
    ],
)
def test_cli_daemon_prints_endpoints_and_delegates(runner, monkeypatch, arguments, host, port, url):
    create = Mock(return_value=sentinel.app)
    run = Mock()
    monkeypatch.setattr(cli, "create_daemon_app", create)
    monkeypatch.setattr(cli.uvicorn, "run", run)
    result = runner.invoke(cli.app, arguments)
    assert result.exit_code == 0, result.output
    for endpoint in (url, url + "/api/health", url + "/api/events"):
        assert endpoint in result.stdout
    create.assert_called_once_with()
    run.assert_called_once_with(sentinel.app, host=host, port=port)


def test_cli_daemon_rejects_invalid_port_before_startup(runner, monkeypatch):
    create, run = Mock(), Mock()
    monkeypatch.setattr(cli, "create_daemon_app", create)
    monkeypatch.setattr(cli.uvicorn, "run", run)
    result = runner.invoke(cli.app, ["daemon", "--port", "70000"])
    assert result.exit_code != 0
    assert "65535" in result.output
    create.assert_not_called()
    run.assert_not_called()


@pytest.fixture
def watch_stream(monkeypatch):
    def make(lines=(), *, connect_error=None, status_error=None, interrupt=False):
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.raise_for_status.side_effect = status_error

        def iter_lines():
            yield from lines
            if interrupt:
                raise KeyboardInterrupt

        response.iter_lines.side_effect = iter_lines
        client = Mock()
        client.__enter__ = Mock(return_value=client)
        client.__exit__ = Mock(return_value=False)
        client.stream = Mock(return_value=response, side_effect=connect_error)
        constructor = Mock(return_value=client)
        monkeypatch.setattr(cli.httpx, "Client", constructor)
        return constructor, client, response

    return make


def watch_lines():
    events = [
        make_event("stage_changed", project_id="p1", stage="DEVELOP"),
        make_event("approval_requested", project_id="p1", text="请审批"),
        make_event("task_failed", project_id="p1", text="失败"),
        make_event("large", project_id="p1", text="长" * 1100),
    ]
    lines = [": ping", "", "id: ignored", "retry: 1000"]
    for event in events:
        lines.extend([f"event: {event.event_type}", f"data: {event.model_dump_json()}", ""])
    lines.extend(
        [
            "event: multi",
            'data: {"payload":',
            'data: {"text": "多行"}}',
            "",
            "event: plain",
            "data: plain text",
            "",
            "data: final frame",
        ]
    )
    return lines, events


@pytest.mark.parametrize("url", ["http://127.0.0.1:8765/", "http://127.0.0.1:8765/api/events"])
def test_cli_watch_stream_url_filters_and_all_frame_outputs(runner, watch_stream, url):
    lines, events = watch_lines()
    constructor, client, response = watch_stream(lines)
    result = runner.invoke(
        cli.app,
        [
            "watch",
            "--url",
            url,
            "--project-id",
            "p1",
            "--task-id",
            "t1",
        ],
    )
    assert result.exit_code == 0, result.output
    client.stream.assert_called_once_with(
        "GET",
        "http://127.0.0.1:8765/api/events",
        params={"project_id": "p1", "task_id": "t1"},
        headers={"Accept": "text/event-stream"},
    )
    timeout = constructor.call_args.kwargs["timeout"]
    assert timeout.connect == 10 and timeout.read is None
    response.raise_for_status.assert_called_once_with()
    for event in events:
        assert event.event_type in result.stdout
    for expected in (
        "project=p1",
        "task=t1",
        "DEVELOP",
        "请审批",
        "失败",
        "多行",
        "plain | plain text",
        "message | final frame",
        "…",
    ):
        assert expected in result.stdout
    assert "ping" not in result.stdout
    assert "长" * 1100 not in result.stdout
    response.__exit__.assert_called_once()
    client.__exit__.assert_called_once()


def test_sse_parser_multiline_comments_crlf_and_unterminated_tail():
    lines = [
        ": ping\r\n",
        "\r\n",
        "event: stage_changed\r\n",
        "id: 12",
        "retry: 20",
        "data: first\r\n",
        "data:second",
        "",
        "event: empty",
        "",
        "data: tail",
    ]
    assert list(cli._iter_sse_events(lines)) == [
        ("stage_changed", "first\nsecond"),
        (None, "tail"),
    ]
    lines, events = watch_lines()
    frames = list(cli._iter_sse_events(lines))
    assert frames[:4] == [(event.event_type, event.model_dump_json()) for event in events]
    assert frames[4:] == [
        ("multi", '{"payload":\n{"text": "多行"}}'),
        ("plain", "plain text"),
        (None, "final frame"),
    ]


@pytest.mark.parametrize(
    "event_type,style",
    [
        ("stage_changed", "cyan"),
        ("approval_requested", "yellow"),
        ("task_failed", "red"),
        ("task_paused", "yellow"),
        ("task_error", "red"),
        ("task_aborted", "red"),
        ("task_done", None),
    ],
)
def test_watch_formatter_style_and_structured_fields(event_type, style):
    event = make_event(event_type, project_id="p1", text="中文")
    text, actual_style = cli._format_watch_event("fallback", event.model_dump_json())
    assert text == (
        f"2026-12-06T00:00:00Z | project=p1 | task=t1 | {event_type} | "
        '{"project_id": "p1", "text": "中文"}'
    )
    assert actual_style == style


def test_watch_formatter_truncates_only_payload_and_handles_plain_and_json_values():
    payload = {"text": "长" * 1100}
    text, style = cli._format_watch_event("large", json.dumps({"payload": payload}))
    assert text == "large | " + json.dumps(payload, ensure_ascii=False)[:1000] + "…"
    assert style is None
    exact = {"text": "x" * (1000 - len(json.dumps({"text": ""})))}
    assert len(json.dumps(exact)) == 1000
    assert cli._format_watch_event("exact", json.dumps({"payload": exact})) == (
        "exact | " + json.dumps(exact),
        None,
    )
    assert cli._format_watch_event("plain", "not JSON") == ("plain | not JSON", None)
    assert cli._format_watch_event(None, "[1, 2]") == ("message | [1, 2]", None)


def test_cli_watch_keyboard_interrupt_exits_cleanly(runner, watch_stream):
    _, client, response = watch_stream(interrupt=True)
    result = runner.invoke(cli.app, ["watch"])
    assert result.exit_code == 0, result.output
    assert "已停止盯盘" in result.stdout
    response.__exit__.assert_called_once()
    client.__exit__.assert_called_once()


@pytest.mark.parametrize("failure", ["connect", "status"])
def test_cli_watch_reports_connection_and_http_status_errors(runner, watch_stream, failure):
    endpoint = "http://127.0.0.1:8765/api/events"
    request = httpx.Request("GET", endpoint)
    if failure == "connect":
        error = httpx.ConnectError("offline", request=request)
        _, client, response = watch_stream(connect_error=error)
    else:
        error = httpx.HTTPStatusError(
            "unavailable", request=request, response=httpx.Response(503, request=request)
        )
        _, client, response = watch_stream(status_error=error)
    result = runner.invoke(cli.app, ["watch"])
    assert result.exit_code == 1
    assert "连接守护进程失败" in result.stdout
    assert endpoint in result.stdout
    assert str(error) in result.stdout
    response.iter_lines.assert_not_called()
    client.__exit__.assert_called_once()

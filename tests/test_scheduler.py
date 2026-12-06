"""Scheduler contracts with real temporary queues and mocked, subprocess-free engines."""

import asyncio
import json
import shutil
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
import yaml

from anvil import scheduler as scheduler_module
from anvil.engine import TaskEngine
from anvil.events import AnvilEvent, EventBus
from anvil.models import ExecutionConfig, GlobalConfig, TaskStage, TaskState
from anvil.queue import TaskQueue
from anvil.registry import ProjectRegistry
from anvil.scheduler import ProjectScheduler
from anvil.storage import TaskStore, sha256_text

SPEC = "# Scheduler requirements\nRun this isolated task without Git or external agents.\n"


@pytest.fixture(autouse=True)
def isolated_environment(tmp_path: Path, monkeypatch):
    # Neither an accidental default registry nor config lookup may reach ~/.anvil.
    home = tmp_path / "user_home"
    home.mkdir()
    monkeypatch.setattr(Path, "home", lambda: home)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.setenv("ANVIL_HOME", str(tmp_path / "anvil_home"))
    process = Mock(side_effect=AssertionError("Scheduler tests must not spawn processes"))
    exec_process = AsyncMock(side_effect=AssertionError("External CLI execution is forbidden"))
    shell_process = AsyncMock(side_effect=AssertionError("Shell execution is forbidden"))
    monkeypatch.setattr(subprocess, "Popen", process)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", exec_process)
    monkeypatch.setattr(asyncio, "create_subprocess_shell", shell_process)
    yield
    process.assert_not_called()
    exec_process.assert_not_called()
    shell_process.assert_not_called()


@pytest.fixture
def registry(tmp_path: Path) -> ProjectRegistry:
    return ProjectRegistry(tmp_path / "anvil_home")


@pytest.fixture
def project_factory(tmp_path: Path, registry: ProjectRegistry):
    def make(project_id: str, *task_ids: str) -> Path:
        root = tmp_path / project_id
        root.mkdir()
        registry.add(root, project_id=project_id)
        for task_id in task_ids:
            path = root / ".pipeline" / "tasks" / task_id / "01_req_spec.md"
            path.parent.mkdir(parents=True)
            path.write_text(SPEC, encoding="utf-8")
            TaskQueue(root).enqueue(task_id)
        return root

    return make


@pytest.fixture
async def scheduler_factory(registry: ProjectRegistry):
    schedulers = []

    def make(engine_factory, *, config=None, event_bus=None) -> ProjectScheduler:
        scheduler = ProjectScheduler(
            registry,
            config if config is not None else GlobalConfig(),
            event_bus=event_bus,
            engine_factory=engine_factory,
        )
        schedulers.append(scheduler)
        return scheduler

    yield make
    # Failed assertions must also release approval waiters and consumer tasks.
    async with asyncio.timeout(5):
        await asyncio.gather(*(scheduler.stop_all() for scheduler in schedulers))


def statuses(root: Path) -> dict[str, str]:
    return {item.task_id: item.status for item in TaskQueue(root).list_items()}


def stage_event(task_id: str, stage, **payload) -> AnvilEvent:
    return AnvilEvent(
        timestamp="2026-12-06T00:00:00Z",
        task_id=task_id,
        event_type="stage_changed",
        payload={"stage": stage, **payload},
    )


def assert_cleared(scheduler: ProjectScheduler) -> None:
    assert scheduler.snapshot() == {}
    assert scheduler._active == {}
    assert scheduler._engines == {}
    assert scheduler._engine_stages == {}
    assert scheduler._approval_events == {}
    assert scheduler._approval_results == {}


async def test_concurrent_projects_release_quotas_while_waiting_for_human_approval(
    project_factory, scheduler_factory
):
    async with asyncio.timeout(5):
        root_a = project_factory("proj_a", "t1", "t2")
        root_b = project_factory("proj_b", "t1", "t2")
        plan_path = root_a / ".pipeline" / "tasks" / "t1" / "02_dev_prompts.md"
        config = GlobalConfig(
            execution=ExecutionConfig(
                global_max_workers=1, max_workers_per_project=1, max_concurrent_builds=1
            )
        )
        bus = EventBus()
        requested = asyncio.Event()
        approval_events, activities, b_snapshots = [], [], []
        engines = {}

        def observe(event):
            if event.event_type == "approval_requested":
                approval_events.append(event)
                requested.set()

        bus.subscribe(observe)

        def factory(**kwargs):
            project_id, task_id = kwargs["project_id"], kwargs["task_id"]
            manager = kwargs["execution_manager"]

            async def execute():
                if project_id == "proj_b":
                    await requested.wait()
                async with manager.worker_slot(project_id):
                    activities.append((project_id, task_id, "worker"))
                    assert manager.project_semaphore(project_id).locked()
                    assert manager._global_worker_sem.locked()
                    assert manager._build_sem._value == 1
                    await asyncio.sleep(0)
                async with manager.build_slot():
                    activities.append((project_id, task_id, "build"))
                    assert manager._global_worker_sem._value == 1
                    assert manager.project_semaphore(project_id)._value == 1
                    assert manager._build_sem.locked()
                    await asyncio.sleep(0)
                if project_id == "proj_a" and task_id == "t1":
                    await bus.emit(stage_event(task_id, "ANALYZE"))
                    assert await kwargs["approval_callback"](plan_path) is True
                if project_id == "proj_b":
                    # Child tasks inherit the engine's event origin, including equal IDs.
                    await asyncio.create_task(bus.emit(stage_event(task_id, "DEVELOP")))
                    b_snapshots.append(scheduler.snapshot())
                    assert await kwargs["approval_callback"](plan_path) is True
                return TaskState(task_id=task_id, stage=TaskStage.APPROVED)

            engine = Mock(
                state=TaskState(task_id=task_id, stage=TaskStage.INIT),
                run=AsyncMock(side_effect=execute),
            )
            engines[project_id, task_id] = engine
            return engine

        constructor = Mock(side_effect=factory)
        scheduler = scheduler_factory(constructor, config=config, event_bus=bus)
        task_a = scheduler.start_project("proj_a", auto_approve=False)
        task_b = scheduler.start_project("proj_b", auto_approve=True)
        await requested.wait()
        assert len(approval_events) == 1
        assert approval_events[0].task_id == "t1"
        assert approval_events[0].payload == {"project_id": "proj_a", "plan_path": str(plan_path)}
        expected_waiting = {
            "project_id": "proj_a",
            "task_id": "t1",
            "stage": "WAIT_APPROVAL",
            "waiting_approval": True,
            "approval_path": str(plan_path),
        }
        assert scheduler.snapshot()["proj_a"] == expected_waiting
        manager = scheduler.execution_manager
        assert manager.config is config.execution
        assert manager._global_worker_sem._value == manager._build_sem._value == 1
        assert manager.project_semaphore("proj_a")._value == 1
        assert statuses(root_a) == {"t1": "RUNNING", "t2": "PENDING"}

        # B must finish both worker/build sequences before any approval is given to A.
        await task_b
        assert not task_a.done()
        assert statuses(root_b) == {"t1": "DONE", "t2": "DONE"}
        assert scheduler.results["proj_b"] == {
            "done": ["t1", "t2"],
            "paused": [],
            "failed": [],
            "errors": [],
            "details": [],
        }
        assert [snapshot["proj_b"]["stage"] for snapshot in b_snapshots] == ["DEVELOP", "DEVELOP"]
        assert all(snapshot["proj_a"] == expected_waiting for snapshot in b_snapshots)
        snapshot = scheduler.snapshot()
        assert snapshot == {"proj_a": expected_waiting}
        snapshot["proj_a"]["stage"] = "CORRUPTED"
        snapshot["proj_a"]["waiting_approval"] = False
        snapshot["proj_a"]["approval_path"] = "elsewhere"
        snapshot.clear()
        assert scheduler.snapshot() == {"proj_a": expected_waiting}
        assert manager._global_worker_sem._value == manager._build_sem._value == 1
        assert len(approval_events) == 1  # Auto-approval never creates a manual waiter.

        scheduler.approve_task("proj_a", "t1", approved=True)
        await task_a
        assert statuses(root_a) == {"t1": "DONE", "t2": "DONE"}
        assert scheduler.results["proj_a"] == {
            "done": ["t1", "t2"],
            "paused": [],
            "failed": [],
            "errors": [],
            "details": [],
        }
        assert activities == [
            ("proj_a", "t1", "worker"),
            ("proj_a", "t1", "build"),
            ("proj_b", "t1", "worker"),
            ("proj_b", "t1", "build"),
            ("proj_b", "t2", "worker"),
            ("proj_b", "t2", "build"),
            ("proj_a", "t2", "worker"),
            ("proj_a", "t2", "build"),
        ]
        assert constructor.call_count == 4
        for invocation in constructor.call_args_list:
            kwargs = invocation.kwargs
            assert kwargs["execution_manager"] is manager
            assert kwargs["event_bus"] is bus
            assert (
                kwargs["project_root"] == {"proj_a": root_a, "proj_b": root_b}[kwargs["project_id"]]
            )
            engines[kwargs["project_id"], kwargs["task_id"]].run.assert_awaited_once_with()
        assert_cleared(scheduler)


async def test_event_origins_isolate_equal_task_ids_in_two_running_engines(
    project_factory, scheduler_factory
):
    async with asyncio.timeout(5):
        roots = {name: project_factory(name, "t1") for name in ("proj_a", "proj_b")}
        started = {name: asyncio.Event() for name in roots}
        trigger = {name: asyncio.Event() for name in roots}
        emitted = {name: asyncio.Event() for name in roots}
        release = asyncio.Event()
        engines = {}

        def factory(**kwargs):
            project_id = kwargs["project_id"]

            async def execute():
                started[project_id].set()
                await trigger[project_id].wait()
                stage = "ANALYZE" if project_id == "proj_a" else "DEVELOP"
                await asyncio.create_task(kwargs["event_bus"].emit(stage_event("t1", stage)))
                emitted[project_id].set()
                await release.wait()
                return TaskState(task_id="t1", stage=TaskStage.APPROVED)

            engine = Mock(
                state=TaskState(task_id="t1", stage=TaskStage.INIT),
                run=AsyncMock(side_effect=execute),
            )
            engines[project_id] = engine
            return engine

        scheduler = scheduler_factory(Mock(side_effect=factory))
        tasks = [scheduler.start_project(name) for name in roots]
        await asyncio.gather(*(event.wait() for event in started.values()))
        assert {name: runtime["stage"] for name, runtime in scheduler.snapshot().items()} == {
            "proj_a": "INIT",
            "proj_b": "INIT",
        }
        trigger["proj_a"].set()
        await emitted["proj_a"].wait()
        assert {name: runtime["stage"] for name, runtime in scheduler.snapshot().items()} == {
            "proj_a": "ANALYZE",
            "proj_b": "INIT",
        }
        trigger["proj_b"].set()
        await emitted["proj_b"].wait()
        assert {name: runtime["stage"] for name, runtime in scheduler.snapshot().items()} == {
            "proj_a": "ANALYZE",
            "proj_b": "DEVELOP",
        }
        assert all(not runtime["waiting_approval"] for runtime in scheduler.snapshot().values())
        release.set()
        await asyncio.gather(*tasks)
        for name, root in roots.items():
            assert statuses(root) == {"t1": "DONE"}
            assert scheduler.results[name]["done"] == ["t1"]
            assert scheduler.results[name]["errors"] == []
            engines[name].run.assert_awaited_once_with()
        assert_cleared(scheduler)


async def test_declined_approval_pauses_fifo_and_start_is_idempotent(
    project_factory, scheduler_factory
):
    async with asyncio.timeout(5):
        root = project_factory("proj_a", "t1", "t2")
        requested = asyncio.Event()
        bus = EventBus()
        bus.subscribe(
            lambda event: requested.set() if event.event_type == "approval_requested" else None
        )
        decisions = []

        def factory(**kwargs):
            async def execute():
                decision = await kwargs["approval_callback"](root / "plan.md")
                decisions.append(decision)
                return TaskState(
                    task_id=kwargs["task_id"],
                    stage=TaskStage.PAUSED,
                    pause_reason="Human approval declined",
                )

            return Mock(run=AsyncMock(side_effect=execute))

        constructor = Mock(side_effect=factory)
        scheduler = scheduler_factory(constructor, event_bus=bus)
        with pytest.raises(ValueError, match="No approval is pending"):
            scheduler.approve_task("proj_a", "t1")
        task = scheduler.start_project("proj_a", auto_approve=False)
        assert scheduler.start_project("proj_a", auto_approve=True) is task
        await requested.wait()
        assert scheduler.start_project("proj_a") is task
        for project_id, task_id in (("missing", "t1"), ("proj_a", "missing"), ("proj_a", "t2")):
            with pytest.raises(ValueError, match="No approval is pending"):
                scheduler.approve_task(project_id, task_id)
        assert list(scheduler._approval_events) == [("proj_a", "t1")]
        assert scheduler._approval_results == {}
        scheduler.approve_task("proj_a", "t1", approved=False)
        await task
        assert decisions == [False]
        assert constructor.call_count == 1
        assert statuses(root) == {"t1": "PAUSED", "t2": "PENDING"}
        assert scheduler.results["proj_a"] == {
            "done": [],
            "paused": ["t1"],
            "failed": [],
            "errors": [],
            "details": ["t1: Human approval declined"],
        }
        with pytest.raises(ValueError, match="No approval is pending"):
            scheduler.approve_task("proj_a", "t1")
        assert_cleared(scheduler)


async def test_start_rejects_unknown_and_deleted_registered_projects(
    project_factory, scheduler_factory
):
    async with asyncio.timeout(5):
        deleted = project_factory("deleted")
        deleted.rmdir()
        constructor = Mock()
        scheduler = scheduler_factory(constructor)
        with pytest.raises(ValueError, match="not registered"):
            scheduler.start_project("unknown")
        with pytest.raises(ValueError, match="directory does not exist"):
            scheduler.start_project("deleted")
        await scheduler.stop_project("unknown")
        constructor.assert_not_called()
        assert scheduler._tasks == {}
        assert scheduler.results == {}
        assert_cleared(scheduler)


async def test_snapshot_tracks_silent_state_changes_and_preserves_event_only_stages(
    project_factory, scheduler_factory
):
    async with asyncio.timeout(5):
        root = project_factory("proj_a", "t1")
        started, release = asyncio.Event(), asyncio.Event()
        state = TaskState(task_id="t1", stage=TaskStage.INIT)

        async def execute():
            started.set()
            await release.wait()
            return TaskState(task_id="t1", stage=TaskStage.APPROVED)

        engine = Mock(state=state, run=AsyncMock(side_effect=execute))
        scheduler = scheduler_factory(Mock(return_value=engine))
        task = scheduler.start_project("proj_a")
        await started.wait()
        assert scheduler.snapshot()["proj_a"]["stage"] == "INIT"
        state.stage = TaskStage.ANALYZE
        assert scheduler.snapshot()["proj_a"]["stage"] == "ANALYZE"
        state.stage = TaskStage.DEVELOP
        assert scheduler.snapshot()["proj_a"]["stage"] == "DEVELOP"
        assert scheduler.snapshot()["proj_a"]["waiting_approval"] is False
        assert scheduler.snapshot()["proj_a"]["approval_path"] is None

        # An explicit stage event can precede an injected engine's state update.
        await scheduler.event_bus.emit(stage_event("t1", TaskStage.QA_VERIFY, project_id="proj_a"))
        assert scheduler.snapshot()["proj_a"]["stage"] == "QA_VERIFY"
        assert scheduler.snapshot()["proj_a"]["stage"] == "QA_VERIFY"
        for event in (
            stage_event("t1", "ANALYZE"),  # No engine context in this caller.
            stage_event("other", "ANALYZE", project_id="proj_a"),
            stage_event("t1", "ANALYZE", project_id="unknown"),
            stage_event("t1", None, project_id="proj_a"),
            stage_event("t1", 123, project_id="proj_a"),
            AnvilEvent(
                timestamp="now",
                task_id="t1",
                event_type="audit",
                payload={"stage": "ANALYZE", "project_id": "proj_a"},
            ),
        ):
            await scheduler.event_bus.emit(event)
            assert scheduler.snapshot()["proj_a"]["stage"] == "QA_VERIFY"
        state.stage = TaskStage.REGRESSION_GATE
        assert scheduler.snapshot()["proj_a"]["stage"] == "REGRESSION_GATE"
        release.set()
        await task
        engine.run.assert_awaited_once_with()
        assert statuses(root) == {"t1": "DONE"}
        assert_cleared(scheduler)


@pytest.mark.parametrize("wait_kind", ["approval", "engine_event"])
async def test_stop_project_pauses_running_item_and_preserves_pending_fifo(
    project_factory, scheduler_factory, wait_kind
):
    async with asyncio.timeout(5):
        root = project_factory("proj_cancel", "c1", "c2")
        blocked, hold = asyncio.Event(), asyncio.Event()
        cancelled = AsyncMock()
        bus = EventBus()

        def observe(event):
            if event.event_type == "approval_requested":
                blocked.set()

        bus.subscribe(observe)

        def factory(**kwargs):
            async def execute():
                try:
                    if wait_kind == "approval":
                        await kwargs["approval_callback"](root / "plan.md")
                    else:
                        blocked.set()
                        await hold.wait()
                finally:
                    await cancelled()

            return Mock(run=AsyncMock(side_effect=execute))

        constructor = Mock(side_effect=factory)
        scheduler = scheduler_factory(constructor, event_bus=bus)
        task = scheduler.start_project("proj_cancel")
        await blocked.wait()
        assert statuses(root) == {"c1": "RUNNING", "c2": "PENDING"}
        assert scheduler.snapshot()["proj_cancel"]["waiting_approval"] is (wait_kind == "approval")
        await scheduler.stop_project("missing")
        assert not task.done()
        await scheduler.stop_project("proj_cancel")
        assert task.cancelled()
        cancelled.assert_awaited_once_with()
        constructor.assert_called_once()
        assert statuses(root) == {"c1": "PAUSED", "c2": "PENDING"}
        assert scheduler.results["proj_cancel"] == {
            "done": [],
            "paused": ["c1"],
            "failed": [],
            "errors": [],
            "details": [],
        }
        assert_cleared(scheduler)
        await scheduler.stop_project("proj_cancel")
        assert scheduler.results["proj_cancel"]["paused"] == ["c1"]


async def test_stop_all_cleans_running_approval_and_not_yet_started_projects(
    project_factory, scheduler_factory
):
    async with asyncio.timeout(5):
        running = project_factory("running", "r1", "r2")
        unstarted = project_factory("unstarted", "u1")
        requested = asyncio.Event()
        bus = EventBus()
        bus.subscribe(
            lambda event: requested.set() if event.event_type == "approval_requested" else None
        )

        def factory(**kwargs):
            async def run():
                return await kwargs["approval_callback"](running / "plan.md")

            return Mock(run=AsyncMock(side_effect=run))

        constructor = Mock(side_effect=factory)
        scheduler = scheduler_factory(constructor, event_bus=bus)
        running_task = scheduler.start_project("running")
        await requested.wait()
        unstarted_task = scheduler.start_project("unstarted")
        # No yield between start_project and stop_all: the second consumer never dequeues.
        assert scheduler.snapshot()["unstarted"]["task_id"] is None
        await scheduler.stop_all()
        assert running_task.cancelled() and unstarted_task.cancelled()
        assert constructor.call_count == 1
        assert statuses(running) == {"r1": "PAUSED", "r2": "PENDING"}
        assert statuses(unstarted) == {"u1": "PENDING"}
        assert scheduler.results["running"]["paused"] == ["r1"]
        assert scheduler.results["unstarted"] == {
            "done": [],
            "paused": [],
            "failed": [],
            "errors": [],
            "details": [],
        }
        assert_cleared(scheduler)
        await scheduler.stop_all()
        assert_cleared(scheduler)


@pytest.mark.parametrize("failure_at", ["run", "factory"])
async def test_engine_errors_and_unexpected_stages_do_not_crash_other_projects(
    project_factory, scheduler_factory, failure_at
):
    async with asyncio.timeout(5):
        error_root = project_factory("proj_err", "e1", "e2")
        bad_root = project_factory("proj_bad_stage", "b1", "b2")
        good_root = project_factory("proj_good", "g1", "g2")
        good_started = asyncio.Event()
        engines = {}

        def factory(**kwargs):
            project_id, task_id = kwargs["project_id"], kwargs["task_id"]
            if project_id == "proj_err" and failure_at == "factory":
                raise RuntimeError("boom")

            async def execute():
                if project_id == "proj_good":
                    good_started.set()
                    await asyncio.sleep(0)
                    return TaskState(task_id=task_id, stage=TaskStage.APPROVED)
                await good_started.wait()
                if project_id == "proj_err":
                    raise RuntimeError("boom")
                return TaskState(task_id=task_id, stage=TaskStage.DEVELOP)

            engine = Mock(run=AsyncMock(side_effect=execute))
            engines[project_id, task_id] = engine
            return engine

        constructor = Mock(side_effect=factory)
        scheduler = scheduler_factory(constructor)
        tasks = [
            scheduler.start_project(project_id)
            for project_id in ("proj_err", "proj_bad_stage", "proj_good")
        ]
        assert await asyncio.gather(*tasks) == [None, None, None]
        assert all(not task.cancelled() and task.exception() is None for task in tasks)
        assert statuses(error_root) == {"e1": "FAILED", "e2": "PENDING"}
        assert statuses(bad_root) == {"b1": "FAILED", "b2": "PENDING"}
        assert statuses(good_root) == {"g1": "DONE", "g2": "DONE"}
        assert scheduler.results["proj_err"] == {
            "done": [],
            "paused": [],
            "failed": ["e1"],
            "errors": ["e1: boom"],
            "details": [],
        }
        bad_result = scheduler.results["proj_bad_stage"]
        assert bad_result["failed"] == ["b1"]
        assert bad_result["done"] == bad_result["paused"] == []
        assert len(bad_result["errors"]) == 1
        assert "b1" in bad_result["errors"][0]
        assert "unexpected stage 'DEVELOP'" in bad_result["errors"][0]
        assert scheduler.results["proj_good"]["done"] == ["g1", "g2"]
        assert scheduler.results["proj_good"]["errors"] == []
        assert constructor.call_count == 4
        for engine in engines.values():
            engine.run.assert_awaited_once_with()
        assert_cleared(scheduler)


async def test_pending_project_ids_filters_finished_empty_and_deleted_in_registry_order(
    tmp_path: Path, project_factory, scheduler_factory, registry: ProjectRegistry
):
    async with asyncio.timeout(5):
        later = project_factory("z_pending", "z1")
        finished = project_factory("finished", "done", "paused", "failed")
        empty = project_factory("empty")
        earlier = project_factory("a_pending", "a1", "a2")
        deleted = project_factory("deleted", "d1")
        running = project_factory("running", "r1")
        for task_id, status in (("done", "DONE"), ("paused", "PAUSED"), ("failed", "FAILED")):
            TaskQueue(finished).mark_status(task_id, status)
        TaskQueue(earlier).mark_status("a1", "DONE")
        TaskQueue(running).dequeue_next()
        assert deleted.resolve().parent == tmp_path.resolve()
        shutil.rmtree(deleted)
        constructor = Mock()
        scheduler = scheduler_factory(constructor)
        assert registry.anvil_home == tmp_path / "anvil_home"
        assert scheduler.pending_project_ids() == ["a_pending", "z_pending"]
        assert scheduler.pending_project_ids() == ["a_pending", "z_pending"]
        assert statuses(earlier) == {"a1": "DONE", "a2": "PENDING"}
        assert statuses(later) == {"z1": "PENDING"}
        assert TaskQueue(empty).list_items() == []
        assert not deleted.exists()  # Scanning must not recreate the deleted directory.
        constructor.assert_not_called()
        assert scheduler.results == {}
        await scheduler.stop_all()
        assert_cleared(scheduler)


@pytest.fixture
def configured_project(project_factory):
    root = project_factory("configured", "native")
    path = root / ".pipeline" / "project_config.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "project": {
                    "test_file_patterns": ["tests/**"],
                    "reference_test_files": ["tests/test_example.py"],
                    "build_cmd": "python -m compileall -q src",
                    "unit_test_cmd": "python -m pytest {test_targets}",
                }
            }
        ),
        encoding="utf-8",
    )
    return root


async def test_default_engine_factory_initializes_native_spec_and_injects_shared_dependencies(
    configured_project: Path, scheduler_factory, monkeypatch
):
    async with asyncio.timeout(5):
        root = configured_project
        config = GlobalConfig(
            execution=ExecutionConfig(
                global_max_workers=7,
                max_workers_per_project=3,
                max_concurrent_builds=2,
                task_timeout_sec=321,
            )
        )
        config.default_roles["developer"].model = "scheduler-global-model"
        bus, approval = EventBus(), AsyncMock(return_value=True)
        scheduler = scheduler_factory(None, config=config, event_bus=bus)
        assert scheduler._engine_factory == scheduler._default_engine_factory
        store = TaskStore(root, "native")
        assert not store.state_path.exists()
        load_config = Mock(wraps=scheduler_module.load_merged_config)
        global_lookup = Mock(side_effect=AssertionError("Injected global config must be used"))
        git = Mock()
        monkeypatch.setattr(scheduler_module, "load_merged_config", load_config)
        monkeypatch.setattr("anvil.config.load_global_config", global_lookup)
        monkeypatch.setattr("anvil.engine.GitOps", git)
        engine = scheduler._default_engine_factory(
            project_id="configured",
            project_root=root,
            task_id="native",
            execution_manager=scheduler.execution_manager,
            approval_callback=approval,
            event_bus=bus,
        )
        assert isinstance(engine, TaskEngine)
        assert engine.project_root == root.resolve()
        assert engine.project_id == "configured" and engine.task_id == "native"
        assert engine.execution_manager is scheduler.execution_manager
        assert engine.event_bus is bus
        assert engine.approval_callback is approval
        assert scheduler.global_config is config
        load_config.assert_called_once_with(root, global_config=config)
        assert load_config.call_args.kwargs["global_config"] is config
        global_lookup.assert_not_called()
        assert engine.config.execution == config.execution
        assert engine.config.roles["developer"].model == "scheduler-global-model"
        assert engine.config.project.test_file_patterns == ["tests/**"]
        assert engine.config.project.unit_test_cmd == "python -m pytest {test_targets}"
        assert store.load_state() == TaskState(
            task_id="native", stage=TaskStage.INIT, spec_sha256=sha256_text(SPEC)
        )
        assert json.loads(store.state_path.read_text(encoding="utf-8"))["stage"] == "INIT"
        git.assert_called_once_with(root.resolve())
        assert git.return_value.mock_calls == []
        approval.assert_not_awaited()
        assert statuses(root) == {"native": "PENDING"}
        await scheduler.stop_all()
        assert_cleared(scheduler)


@pytest.mark.parametrize("existing", ["state", "checkpoint"])
async def test_default_engine_factory_preserves_existing_state_or_checkpoint(
    configured_project: Path, scheduler_factory, monkeypatch, existing
):
    async with asyncio.timeout(5):
        store = TaskStore(configured_project, "native")
        path = (
            store.state_path if existing == "state" else store.task_dir / "engine_checkpoint.json"
        )
        state = TaskState(task_id="native", stage=TaskStage.PAUSED)
        content = (
            state.model_dump_json()
            if existing == "state"
            else json.dumps(
                {"state": state.model_dump(mode="json"), "resume_stage": "WAIT_APPROVAL"}
            )
        )
        path.write_text(content, encoding="utf-8")
        monkeypatch.setattr("anvil.engine.GitOps", Mock())
        scheduler = scheduler_factory(None)
        scheduler._default_engine_factory(
            project_id="configured",
            project_root=configured_project,
            task_id="native",
            execution_manager=scheduler.execution_manager,
            approval_callback=AsyncMock(),
            event_bus=scheduler.event_bus,
        )
        assert path.read_text(encoding="utf-8") == content
        assert store.state_path.exists() is (existing == "state")
        assert statuses(configured_project) == {"native": "PENDING"}
        await scheduler.stop_all()
        assert_cleared(scheduler)


@pytest.mark.parametrize(
    ("case", "task_id", "reason"),
    [
        ("missing", "missing", "Task directory does not exist"),
        ("empty", "native", "requirements must not be empty"),
        ("whitespace", "native", "requirements must not be empty"),
        ("traversal", "../escape", "task_id"),
        ("traversal", "..\\escape", "task_id"),
    ],
)
async def test_default_engine_factory_rejects_missing_empty_and_escaping_tasks(
    configured_project: Path, scheduler_factory, monkeypatch, case, task_id, reason
):
    async with asyncio.timeout(5):
        root = configured_project
        if case in {"empty", "whitespace"}:
            TaskStore(root, "native").spec_path.write_text(
                "" if case == "empty" else " \n\t\n", encoding="utf-8"
            )
        scheduler = scheduler_factory(None)
        constructor, load_config = Mock(), Mock()
        monkeypatch.setattr(scheduler_module, "TaskEngine", constructor)
        monkeypatch.setattr(scheduler_module, "load_merged_config", load_config)
        with pytest.raises(ValueError, match=reason):
            scheduler._default_engine_factory(
                project_id="configured",
                project_root=root,
                task_id=task_id,
                execution_manager=scheduler.execution_manager,
                approval_callback=AsyncMock(),
                event_bus=scheduler.event_bus,
            )
        constructor.assert_not_called()
        load_config.assert_not_called()
        assert not TaskStore(root, "native").state_path.exists()
        assert sorted(path.name for path in (root / ".pipeline" / "tasks").iterdir()) == ["native"]
        assert not (root / ".pipeline" / "escape").exists()
        assert statuses(root) == {"native": "PENDING"}
        await scheduler.stop_all()
        assert_cleared(scheduler)

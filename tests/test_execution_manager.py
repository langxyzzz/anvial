"""Isolated quota and engine integration tests without real Git or subprocesses."""

import asyncio
from collections import Counter
from contextlib import nullcontext
from pathlib import Path
from unittest.mock import AsyncMock, Mock, call

import pytest

from anvil.adapters import AdapterResult, AgentMode
from anvil.engine import TaskEngine
from anvil.execution import ExecutionManager
from anvil.models import ExecutionConfig, GlobalConfig, MergedConfig, ProjectConfig, TaskStage
from anvil.process import ProcessResult


@pytest.mark.parametrize("limit", [1, 3])
async def test_global_worker_limit_across_projects(limit: int):
    config = ExecutionConfig(global_max_workers=limit, max_workers_per_project=2)
    manager = ExecutionManager(config)
    active = peak = 0

    async def work(index: int):
        nonlocal active, peak
        async with manager.worker_slot(f"project-{index % 3}"):
            active += 1
            peak = max(peak, active)
            try:
                await asyncio.sleep(0)
            finally:
                active -= 1

    async with asyncio.timeout(5):
        await asyncio.gather(*(work(index) for index in range(18)))
    assert peak == limit
    assert active == 0
    assert manager.config is config
    assert manager._global_worker_sem._value == limit


async def test_project_limit_leaves_global_capacity_for_other_projects():
    manager = ExecutionManager(
        ExecutionConfig(global_max_workers=3, max_workers_per_project=2)
    )
    active: Counter[str] = Counter()
    peaks: Counter[str] = Counter()
    release = asyncio.Event()
    full = asyncio.Event()

    async def work(project_id: str):
        async with manager.worker_slot(project_id):
            active[project_id] += 1
            peaks[project_id] = max(peaks[project_id], active[project_id])
            if active["busy"] == 2 and active["other"] == 1:
                full.set()
            try:
                await release.wait()
            finally:
                active[project_id] -= 1

    async with asyncio.timeout(5), asyncio.TaskGroup() as group:
        # Queue this project's excess requests before the other project starts.
        for _ in range(6):
            group.create_task(work("busy"))
        group.create_task(work("other"))
        try:
            await full.wait()
            assert active == {"busy": 2, "other": 1}
        finally:
            release.set()
    assert peaks == {"busy": 2, "other": 1}
    assert not any(active.values())


@pytest.mark.parametrize("limit", [1, 2])
async def test_global_build_limit(limit: int):
    manager = ExecutionManager(ExecutionConfig(max_concurrent_builds=limit))
    active = peak = 0

    async def build():
        nonlocal active, peak
        async with manager.build_slot():
            active += 1
            peak = max(peak, active)
            try:
                await asyncio.sleep(0)
            finally:
                active -= 1

    async with asyncio.timeout(5):
        await asyncio.gather(*(build() for _ in range(12)))
    assert peak == limit
    assert active == 0
    assert manager._build_sem._value == limit


class TracedSemaphore(asyncio.Semaphore):
    def __init__(self, name: str, events: list[str]):
        super().__init__(1)
        self.name = name
        self.events = events

    async def acquire(self):
        self.events.append(f"acquire:{self.name}")
        return await super().acquire()

    def release(self):
        self.events.append(f"release:{self.name}")
        super().release()


@pytest.mark.parametrize("failure", [None, ValueError, asyncio.CancelledError])
async def test_worker_lock_order_and_cleanup(failure):
    manager = ExecutionManager(ExecutionConfig())
    events: list[str] = []
    manager._project_worker_sems["project"] = TracedSemaphore("project", events)
    manager._global_worker_sem = TracedSemaphore("global", events)

    with pytest.raises(failure) if failure else nullcontext():
        async with manager.worker_slot("project"):
            events.append("work")
            if failure:
                raise failure()
    assert events == [
        "acquire:project", "acquire:global", "work", "release:global", "release:project"
    ]
    assert manager.project_semaphore("project")._value == 1
    assert manager._global_worker_sem._value == 1
    async with manager.build_slot():
        pass  # The worker context marker must also have been reset.


async def test_project_semaphores_are_lazy_and_worker_rejects_empty_id():
    manager = ExecutionManager(ExecutionConfig())
    assert manager._project_worker_sems == {}
    async with manager.worker_slot("first"):
        assert list(manager._project_worker_sems) == ["first"]
    first = manager.project_semaphore("first")
    assert manager.project_semaphore("first") is first
    assert manager.project_semaphore("second") is not first
    with pytest.raises(ValueError, match="project_id"):
        async with manager.worker_slot(""):
            pytest.fail("An empty project ID must not acquire a slot")
    assert "" not in manager._project_worker_sems


async def test_cancellation_waiting_for_global_returns_project_slot(monkeypatch):
    manager = ExecutionManager(
        ExecutionConfig(global_max_workers=1, max_workers_per_project=1)
    )
    await manager._global_worker_sem.acquire()
    acquiring_global = asyncio.Event()
    acquire = manager._global_worker_sem.acquire

    async def wait_for_global():
        acquiring_global.set()
        return await acquire()

    monkeypatch.setattr(manager._global_worker_sem, "acquire", wait_for_global)

    async def wait_for_worker():
        async with manager.worker_slot("waiting"):
            pytest.fail("Global capacity is still occupied")

    try:
        async with asyncio.timeout(5), asyncio.TaskGroup() as group:
            waiter = group.create_task(wait_for_worker())
            await acquiring_global.wait()
            assert manager.project_semaphore("waiting").locked()
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
        assert manager.project_semaphore("waiting")._value == 1
        assert manager._global_worker_sem._value == 0
    finally:
        manager._global_worker_sem.release()

    async with asyncio.timeout(5), manager.worker_slot("waiting"):
        pass
    assert manager._global_worker_sem._value == 1


@pytest.mark.parametrize("quota", ["project", "build"])
async def test_cancellation_waiting_for_project_or_build_preserves_capacity(monkeypatch, quota):
    manager = ExecutionManager(
        ExecutionConfig(
            global_max_workers=1, max_workers_per_project=1, max_concurrent_builds=1
        )
    )
    project_sem = manager.project_semaphore("waiting")
    semaphore = project_sem if quota == "project" else manager._build_sem
    await semaphore.acquire()
    acquiring = asyncio.Event()
    acquire = semaphore.acquire

    async def wait_for_capacity():
        acquiring.set()
        return await acquire()

    monkeypatch.setattr(semaphore, "acquire", wait_for_capacity)

    def slot():
        return manager.worker_slot("waiting") if quota == "project" else manager.build_slot()

    async def wait_for_slot():
        async with slot():
            pytest.fail("The occupied quota must block entry")

    try:
        async with asyncio.timeout(5), asyncio.TaskGroup() as group:
            waiter = group.create_task(wait_for_slot())
            await acquiring.wait()
            # Waiting for a project or build never reserves global worker capacity.
            assert manager._global_worker_sem._value == 1
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
        assert semaphore._value == 0
    finally:
        semaphore.release()

    async with asyncio.timeout(5), slot():
        pass
    assert project_sem._value == 1
    assert manager._global_worker_sem._value == 1
    assert manager._build_sem._value == 1


@pytest.mark.parametrize("failure", [OSError, asyncio.CancelledError])
async def test_global_acquire_failure_returns_project_slot(monkeypatch, failure):
    manager = ExecutionManager(ExecutionConfig())
    monkeypatch.setattr(manager._global_worker_sem, "acquire", AsyncMock(side_effect=failure))
    with pytest.raises(failure):
        async with manager.worker_slot("project"):
            pytest.fail("Global acquire failed")
    assert manager.project_semaphore("project")._value == manager.config.max_workers_per_project
    assert manager._global_worker_sem._value == manager.config.global_max_workers


async def test_build_guard_is_immediate_and_tracks_nested_worker_depth(monkeypatch):
    manager = ExecutionManager(
        ExecutionConfig(global_max_workers=2, max_workers_per_project=2)
    )
    acquire = AsyncMock(wraps=manager._build_sem.acquire)
    monkeypatch.setattr(manager._build_sem, "acquire", acquire)
    message = (
        "Cannot acquire build_slot while holding worker_slot; "
        "release worker_slot first to prevent deadlock"
    )

    async def reject_build():
        with pytest.raises(RuntimeError) as exc:
            async with manager.build_slot():
                pytest.fail("A worker must release its slots before building")
        assert str(exc.value) == message
        acquire.assert_not_awaited()

    async with manager.worker_slot("project"):
        async with manager.worker_slot("project"):
            await reject_build()
        await reject_build()
    async with manager.build_slot():
        pass
    acquire.assert_awaited_once()


async def test_worker_context_is_scoped_to_manager_and_current_task():
    manager = ExecutionManager(ExecutionConfig(global_max_workers=2))
    other_manager = ExecutionManager(ExecutionConfig())

    async def child():
        # A child inherits ContextVars, but does not hold the parent's quota.
        async with manager.build_slot():
            pass
        async with manager.worker_slot("child"):
            with pytest.raises(RuntimeError, match="holding worker_slot"):
                async with manager.build_slot():
                    pytest.fail("The child's own worker must be tracked")
        async with manager.build_slot():
            pass

    async with asyncio.timeout(5), manager.worker_slot("parent"):
        async with other_manager.build_slot():
            pass
        await asyncio.create_task(child())
        with pytest.raises(RuntimeError, match="holding worker_slot"):
            async with manager.build_slot():
                pytest.fail("The parent still holds its worker")


@pytest.mark.parametrize("failure", [OSError, asyncio.CancelledError])
async def test_build_body_failure_releases_capacity(failure):
    manager = ExecutionManager(ExecutionConfig(max_concurrent_builds=1))
    with pytest.raises(failure):
        async with manager.build_slot():
            raise failure()
    async with asyncio.timeout(5), manager.build_slot():
        assert manager._build_sem.locked()
    assert manager._build_sem._value == 1


@pytest.fixture
def engine_factory(tmp_path: Path):
    config = MergedConfig(
        execution=ExecutionConfig(global_max_workers=2, max_workers_per_project=1),
        roles=GlobalConfig().default_roles,
        project=ProjectConfig(
            test_file_patterns=["tests/**"],
            reference_test_files=[],
            build_cmd="echo build",
            unit_test_cmd="echo unit {test_targets}",
            regression_test_cmd="echo regression",
        ),
    )

    def make(manager=None, project_id=None):
        adapter = Mock(
            run=AsyncMock(return_value=AdapterResult(
                success=True, final_text="FINAL_APPROVED", raw_stdout="FINAL_APPROVED",
                raw_stderr="", exit_code=0, duration_sec=0.0,
            ))
        )
        task = TaskEngine(
            tmp_path, "quota-task", config, adapter_factory=Mock(return_value=adapter),
            execution_manager=manager, project_id=project_id,
        )
        task.state.task_branch = "anvil/quota-task"
        task.state.base_commit = "baseline"
        task.git = Mock(
            current_branch=AsyncMock(return_value=task.state.task_branch),
            head_commit=AsyncMock(return_value="baseline"),
            status_porcelain=AsyncMock(return_value=[]),
            _revision=Mock(return_value="baseline"),
            _git=AsyncMock(return_value=""),
            _untracked_paths=AsyncMock(return_value=[]),
            diff_stat_filtered=AsyncMock(return_value=""),
            changed_files_since=AsyncMock(return_value=[]),
        )
        task._audit = AsyncMock()
        task.store.write_spec("A task for testing execution quotas.")
        return task, adapter

    return make


@pytest.mark.parametrize("injected", [False, True])
async def test_engine_agent_and_gate_flow_never_holds_both_slots(
    engine_factory, monkeypatch, injected: bool
):
    manager = ExecutionManager(ExecutionConfig(global_max_workers=2, max_workers_per_project=1))
    worker_slot = Mock(wraps=manager.worker_slot)
    build_slot = Mock(wraps=manager.build_slot)
    monkeypatch.setattr(manager, "worker_slot", worker_slot)
    monkeypatch.setattr(manager, "build_slot", build_slot)
    task, adapter = engine_factory(manager if injected else None, "registered-project")
    activities: list[str] = []
    gate_labels: list[str] = []

    def assert_idle():
        assert manager._global_worker_sem._value == manager.config.global_max_workers
        assert manager._build_sem._value == manager.config.max_concurrent_builds

    def outside_slots(result):
        async def checked(*args, **kwargs):
            assert_idle()
            return result
        return checked

    # Both pre-dispatch and post-dispatch Git work must be outside worker slots.
    task.git.current_branch.side_effect = outside_slots(task.state.task_branch)
    task.git.head_commit.side_effect = outside_slots("baseline")
    task.git.status_porcelain.side_effect = outside_slots([])
    task.event_bus.subscribe(lambda event: assert_idle())

    async def audit(*args):
        assert_idle()
        if args[0] == "orchestrator":
            gate_labels.append(args[-1].split(":", 1)[0])

    task._audit.side_effect = audit
    adapter_result = adapter.run.return_value

    async def agent(**kwargs):
        activities.append("agent")
        assert manager._build_sem._value == manager.config.max_concurrent_builds
        expected_workers = manager.config.global_max_workers - int(injected)
        assert manager._global_worker_sem._value == expected_workers
        if injected:
            assert manager.project_semaphore(task.project_id).locked()
        return adapter_result

    async def subprocess(*args, **kwargs):
        activities.append("gate")
        assert manager._global_worker_sem._value == manager.config.global_max_workers
        assert manager._build_sem._value == manager.config.max_concurrent_builds - int(injected)
        return ProcessResult(exit_code=0, stdout="passed", stderr="", duration_sec=0.0)

    adapter.run.side_effect = agent
    run = AsyncMock(side_effect=subprocess)
    monkeypatch.setattr("anvil.engine.run_subprocess_streaming", run)

    async with asyncio.timeout(5):
        for role in ("analyst", "developer", "qa_planner", "qa_executor"):
            await task._invoke_role(role, "prompt", AgentMode.READ_ONLY)
        for label in ("baseline", "build", "qa_compile", "fix_compile"):
            await task._command(task.config.project.build_cmd, label)

        test_path = task.project_root / "tests" / "test_quota.py"
        test_path.parent.mkdir()
        test_path.write_text("def test_quota():\n    assert True\n", encoding="utf-8")
        task._progress.scenario_files = {"r1:1": ["tests/test_quota.py"]}
        task._progress.human_build_pending = True
        task.state.stage = TaskStage.QA_VERIFY
        assert (await task._drive()).stage == TaskStage.APPROVED

    assert activities.count("agent") == adapter.run.await_count == 5
    assert activities.count("gate") == run.await_count == 7
    assert gate_labels == [
        "baseline", "build", "qa_compile", "fix_compile",
        "human_compile", "unit_tests", "regression",
    ]
    assert task.state.total_invocations == 5
    assert adapter.run.call_args_list[0].kwargs == {
        "prompt": "prompt", "cwd": task.project_root, "mode": AgentMode.READ_ONLY,
        "model": "default", "first_token_timeout_sec": 45, "total_timeout_sec": 600,
        "extra_args": [],
    }
    assert worker_slot.call_args_list == [call("registered-project")] * (5 if injected else 0)
    assert build_slot.call_count == (7 if injected else 0)
    assert_idle()
    assert not list((task.project_root / ".pipeline").glob("gate-*.cmd"))


@pytest.mark.parametrize("project_id", [None, "", "registered-project"])
def test_engine_project_id_defaults_to_resolved_root(engine_factory, project_id):
    task, _ = engine_factory(project_id=project_id)
    assert task.project_id == (project_id or str(task.project_root))
    assert task.execution_manager is None


@pytest.mark.parametrize("failure", [OSError, asyncio.CancelledError])
async def test_engine_adapter_failure_releases_worker_before_downstream_work(
    engine_factory, failure
):
    manager = ExecutionManager(ExecutionConfig(global_max_workers=1, max_workers_per_project=1))
    task, adapter = engine_factory(manager)

    async def fail(**kwargs):
        assert manager._global_worker_sem.locked()
        raise failure("adapter failed")

    async def audit(*args):
        assert manager._global_worker_sem._value == 1
        async with manager.build_slot():
            pass

    adapter.run.side_effect = fail
    task._audit.side_effect = audit
    if failure is asyncio.CancelledError:
        with pytest.raises(asyncio.CancelledError):
            await task._invoke_role("developer", "prompt", AgentMode.WORKSPACE_WRITE)
        task._audit.assert_not_awaited()
    else:
        result = await task._invoke_role("developer", "prompt", AgentMode.WORKSPACE_WRITE)
        assert not result.success
        assert result.raw_stderr == "adapter failed"
        task._audit.assert_awaited_once()
    assert manager._global_worker_sem._value == 1
    assert manager.project_semaphore(task.project_id)._value == 1
    async with manager.build_slot():
        pass


@pytest.mark.parametrize("failure", [OSError, asyncio.CancelledError])
async def test_engine_command_failure_releases_build_and_removes_script(
    engine_factory, monkeypatch, failure
):
    manager = ExecutionManager(ExecutionConfig(max_concurrent_builds=1))
    task, _ = engine_factory(manager)

    async def fail(*args, **kwargs):
        assert manager._build_sem.locked()
        raise failure("command failed")

    monkeypatch.setattr("anvil.engine.run_subprocess_streaming", fail)
    with pytest.raises(failure):
        await task._command("echo build", "build")
    assert manager._build_sem._value == 1
    assert not list((task.project_root / ".pipeline").glob("gate-*.cmd"))


async def test_engine_command_inside_worker_rejects_even_when_build_quota_is_full(
    engine_factory, monkeypatch
):
    manager = ExecutionManager(
        ExecutionConfig(
            global_max_workers=1, max_workers_per_project=1, max_concurrent_builds=1
        )
    )
    task, _ = engine_factory(manager)
    run = AsyncMock()
    monkeypatch.setattr("anvil.engine.run_subprocess_streaming", run)
    await manager._build_sem.acquire()
    try:
        # timeout preserves the current task, whose worker ownership must be checked.
        async with asyncio.timeout(5), manager.worker_slot(task.project_id):
            with pytest.raises(
                RuntimeError, match="Cannot acquire build_slot while holding worker_slot"
            ):
                await task._command("echo build", "build")
            assert manager._build_sem._value == 0
            assert manager._global_worker_sem._value == 0
        run.assert_not_awaited()
        task._audit.assert_not_awaited()
        assert not list((task.project_root / ".pipeline").glob("gate-*.cmd"))
    finally:
        manager._build_sem.release()

    async with asyncio.timeout(5), manager.build_slot():
        pass
    assert manager._global_worker_sem._value == 1
    assert manager.project_semaphore(task.project_id)._value == 1
    assert manager._build_sem._value == 1

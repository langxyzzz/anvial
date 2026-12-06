"""Parallel development contracts with scripted agents and real isolated Git repos."""

import asyncio
import json
import os
import re
import subprocess
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from anvil.adapters import AdapterResult, AgentMode, BaseCliAdapter
from anvil.engine import TaskEngine
from anvil.events import EventBus
from anvil.execution import ExecutionManager
from anvil.git_ops import GitOps
from anvil.models import ExecutionConfig, GlobalConfig, MergedConfig, ProjectConfig, TaskStage
from anvil.storage import TaskStore
from anvil.worktree import WorktreeManager


def git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args],
        cwd=root,
        check=True,
        capture_output=True,
        encoding="utf-8",
        timeout=15,
    ).stdout.strip()


def write(root: Path, path: str, content: str) -> None:
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")


def plan(*steps: tuple[int, bool]) -> str:
    return "\n".join(
        f"<!-- ANVIL:STEP id={identifier} parallel={str(parallel).lower()} -->\n"
        f"Implement source slice {identifier}.\n<!-- ANVIL:END_STEP -->"
        for identifier, parallel in steps
    )


def success(text: str = "Completed") -> AdapterResult:
    return AdapterResult(
        success=True,
        final_text=text,
        raw_stdout=text,
        raw_stderr="",
        exit_code=0,
        duration_sec=0.01,
    )


class FakeAdapter(BaseCliAdapter):
    engine_name = "fake"

    def __init__(
        self,
        initial_plan: str,
        develop: Callable[[int, Path], Awaitable[AdapterResult]],
        replan: str | None = None,
        rendezvous: bool = False,
    ) -> None:
        self.initial_plan = initial_plan
        self.develop = develop
        self.replan = replan
        self.rendezvous = rendezvous
        self.calls: list[dict] = []
        self.dev_calls: list[dict] = []
        self.dev_results: dict[int, AdapterResult] = {}
        self.active = 0
        self.max_active = 0
        self.both_started = asyncio.Event()

    def factory(self, engine: str) -> BaseCliAdapter:
        return self

    async def run(self, prompt, cwd, mode, model="default", **kwargs) -> AdapterResult:
        cwd = Path(cwd).resolve()
        self.calls.append({"prompt": prompt, "cwd": cwd, "mode": mode})
        if prompt.startswith("# analyst：功能纵切"):
            assert mode == AgentMode.READ_ONLY
            return success(self.initial_plan)
        if prompt.startswith("# analyst：增量重规划"):
            assert self.replan is not None
            return success(self.replan)
        assert prompt.startswith("# developer：切片开发"), prompt[:200]
        assert mode == AgentMode.WORKSPACE_WRITE
        match = re.search(r"当前切片 id=(\d+)", prompt)
        assert match is not None
        identifier = int(match.group(1))
        self.dev_calls.append(
            {
                "step_id": identifier,
                "cwd": cwd,
                "shared": (cwd / "shared_deps/marker.txt").read_text(encoding="utf-8"),
                "env": (cwd / ".env.local").read_text(encoding="utf-8"),
            }
        )
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            if self.rendezvous and identifier in {1, 2}:
                if self.active >= 2:
                    self.both_started.set()
                # A serialized implementation fails promptly instead of hanging CI.
                await asyncio.wait_for(self.both_started.wait(), timeout=5)
            result = await self.develop(identifier, cwd)
            self.dev_results[identifier] = result
            return result
        finally:
            self.active -= 1


@pytest.fixture
def repo_factory(tmp_path: Path, monkeypatch):
    # Keep real Git operations independent of the developer's global config/hooks.
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "home")

    def create(name: str) -> Path:
        root = (tmp_path / name).resolve()
        root.mkdir()
        git(root, "init", "-b", "main")
        for key, value in (
            ("user.name", "Parallel Engine Tests"),
            ("user.email", "parallel@example.invalid"),
            ("core.autocrlf", "false"),
            ("core.hooksPath", str(root / ".git/disabled-hooks")),
            ("commit.gpgsign", "false"),
            ("merge.gpgsign", "false"),
        ):
            git(root, "config", key, value)
        # Local dependencies/config must survive preflight and rollback git clean.
        write(root, ".gitignore", "shared_deps/\n.env.local\n")
        write(root, "src/shared.txt", "base\n")
        git(root, "add", ".")
        git(root, "commit", "-m", "baseline")
        write(root, "shared_deps/marker.txt", "shared-ok")
        write(root, ".env.local", "TOKEN=secret")
        return root

    return create


async def approve(path: Path) -> bool:
    assert path.is_file()
    return True


def make_engine(repo: Path, task_id: str, fake: FakeAdapter, **kwargs) -> TaskEngine:
    execution = ExecutionConfig(global_max_workers=2, max_workers_per_project=2)
    command = f'"{sys.executable}" -c "pass"'
    config = MergedConfig(
        execution=execution,
        roles=GlobalConfig().default_roles,
        project=ProjectConfig(
            test_file_patterns=["tests/**"],
            reference_test_files=[],
            baseline_check_enabled=False,
            worktree_shared_dirs=["shared_deps"],
            worktree_copy_files=[".env.local"],
            build_cmd=command,
            unit_test_cmd=command,
        ),
    )
    TaskStore(repo, task_id).write_spec("Implement the planned independent source slices.")
    return TaskEngine(
        repo,
        task_id,
        config,
        adapter_factory=fake.factory,
        approval_callback=approve,
        execution_manager=ExecutionManager(execution),
        **kwargs,
    )


class ReachedBuildGate(Exception):
    """Stop outside the development scope without invoking downstream agents/gates."""


async def run_until_build(engine: TaskEngine, monkeypatch, *, resume: bool = False):
    gate = AsyncMock(side_effect=ReachedBuildGate)
    monkeypatch.setattr(engine, "_build_gate", gate)
    with pytest.raises(ReachedBuildGate):
        await (engine.resume() if resume else engine.run())
    gate.assert_awaited_once_with()
    assert engine.state.stage == TaskStage.BUILD_GATE
    assert engine.store.load_state() == engine.state
    return engine.state


def assert_cleaned(repo: Path, task_id: str) -> None:
    slots = repo / ".pipeline_worktrees"
    assert not slots.exists() or not list(slots.iterdir())
    assert git(repo, "branch", "--list", f"anvil-slots/{task_id}/slot_*") == ""
    assert f"{task_id}_slot_" not in git(repo, "worktree", "list", "--porcelain")
    assert (repo / "shared_deps/marker.txt").is_file()
    assert (repo / "shared_deps/marker.txt").read_text(encoding="utf-8") == "shared-ok"


async def test_engine_parallel_batch_merges_cleanly_and_keeps_single_step_serial(
    repo_factory,
    monkeypatch,
) -> None:
    repo = repo_factory("parallel repo")

    async def develop(identifier, cwd):
        letter = {1: "a", 2: "b", 3: "c"}[identifier]
        write(cwd, f"src/mod_{letter}.py", f"VALUE = '{letter}'\n")
        return success(
            f"<!-- ANVIL:DEVIATION -->note-{letter}<!-- ANVIL:END_DEVIATION -->"
            if identifier in {1, 2}
            else "Completed"
        )

    fake = FakeAdapter(plan((1, True), (2, True), (3, False)), develop, rendezvous=True)
    engine = make_engine(repo, "clean", fake)
    state = await run_until_build(engine, monkeypatch)
    calls = {call["step_id"]: call for call in fake.dev_calls}
    assert len(fake.dev_calls) == 3
    assert fake.max_active >= 2
    assert calls[1]["cwd"] != calls[2]["cwd"]
    for identifier in (1, 2):
        assert calls[identifier]["cwd"].parent == repo / ".pipeline_worktrees"
        assert calls[identifier]["shared"] == "shared-ok"
        assert calls[identifier]["env"] == "TOKEN=secret"
    assert calls[3]["cwd"] == repo
    assert state.current_step_index == 3
    assert state.deviation_notes == ["note-a", "note-b"]
    assert git(repo, "branch", "--show-current") == state.task_branch
    for letter in "abc":
        assert (repo / f"src/mod_{letter}.py").read_text(encoding="utf-8") == (
            f"VALUE = '{letter}'\n"
        )
    merges = git(repo, "log", "--merges", "--format=%s").splitlines()
    assert merges == ["merge(dev): r1 step 2", "merge(dev): r1 step 1"]
    assert git(repo, "ls-files", ".env.local") == ""
    assert git(repo, "log", "--format=%H", "--", ".env.local") == ""
    assert (repo / ".env.local").read_text(encoding="utf-8") == "TOKEN=secret"
    assert git(repo, "status", "--porcelain") == ""
    assert_cleaned(repo, engine.task_id)

    single_repo = repo_factory("single repo")
    single_fake = FakeAdapter(plan((1, True)), develop)
    single = make_engine(single_repo, "single", single_fake)
    acquire = AsyncMock(wraps=single.worktrees.acquire_slot)
    monkeypatch.setattr(single.worktrees, "acquire_slot", acquire)
    await run_until_build(single, monkeypatch)
    assert [call["cwd"] for call in single_fake.dev_calls] == [single_repo]
    acquire.assert_not_awaited()
    assert not (single_repo / ".pipeline_worktrees").exists()
    assert (single_repo / "src/mod_a.py").read_text(encoding="utf-8") == "VALUE = 'a'\n"
    assert_cleaned(single_repo, single.task_id)


async def test_engine_parallel_merge_conflict_aborts_and_falls_back_to_serial(
    repo_factory,
    monkeypatch,
) -> None:
    repo = repo_factory("conflict repo")

    async def develop(identifier, cwd):
        if identifier == 1:
            write(cwd, "src/shared.txt", "step1\n")
        elif cwd != repo:
            write(cwd, "src/shared.txt", "step2-conflict\n")
        else:
            assert not await GitOps(repo).has_merge_head()
            previous = (cwd / "src/shared.txt").read_text(encoding="utf-8")
            assert previous == "step1\n"
            write(cwd, "src/shared.txt", previous + "step2-serial\n")
        return success()

    bus, events = EventBus(), []
    bus.subscribe(events.append)
    fake = FakeAdapter(plan((1, True), (2, True)), develop)
    engine = make_engine(repo, "conflict", fake, event_bus=bus)
    abort = AsyncMock(wraps=engine.git.merge_abort)
    monkeypatch.setattr(engine.git, "merge_abort", abort)
    state = await run_until_build(engine, monkeypatch)
    conflicts = [event for event in events if event.event_type == "parallel_merge_conflict"]
    assert len(conflicts) == 1
    assert conflicts[0].payload["step_id"] == 2
    assert conflicts[0].payload["branch"] == f"anvil-slots/{engine.task_id}/slot_2"
    abort.assert_awaited_once_with()
    second_calls = [call["cwd"] for call in fake.dev_calls if call["step_id"] == 2]
    assert second_calls == [repo / ".pipeline_worktrees/conflict_slot_2", repo]
    assert len([call for call in fake.dev_calls if call["step_id"] == 1]) == 1
    assert (repo / "src/shared.txt").read_text(encoding="utf-8") == "step1\nstep2-serial\n"
    assert not await GitOps(repo).has_merge_head()
    assert git(repo, "status", "--porcelain") == ""
    assert state.current_step_index >= 2
    assert_cleaned(repo, engine.task_id)


@pytest.mark.parametrize("blocker", ["replan", "conflict", "timeout"])
async def test_engine_parallel_batch_rollback_on_replan_conflict_and_failure(
    repo_factory,
    monkeypatch,
    blocker: str,
) -> None:
    repo = repo_factory(f"rollback {blocker}")
    batch_base = git(repo, "rev-parse", "HEAD")

    async def develop(identifier, cwd):
        if identifier == 1:
            write(cwd, "src/partial_step1.py", "PARTIAL = 1\n")
            return success()
        if identifier == 3:
            assert cwd == repo
            write(cwd, "src/replanned.py", "REPLANNED = 3\n")
            return success()
        assert identifier == 2
        if blocker == "timeout":
            return AdapterResult(
                success=False,
                final_text="",
                raw_stdout="",
                raw_stderr="timeout",
                exit_code=-1,
                duration_sec=5.0,
                timed_out=True,
                timeout_kind="total",
            )
        kind, detail = (
            ("REPLAN_NEEDED", "schema changed")
            if blocker == "replan"
            else ("SPEC_CONFLICT", "spec contradiction")
        )
        return success(f"<!-- ANVIL:{kind} -->{detail}<!-- ANVIL:END_{kind} -->")

    snapshots = []
    bus = EventBus()

    def capture_boundary(event):
        if event.event_type == "stage_changed" and event.payload["stage"] in {"REPLAN", "PAUSED"}:
            # Subscriber assertions are swallowed by EventBus; inspect snapshots below.
            slots = repo / ".pipeline_worktrees"
            snapshots.append(
                {
                    "stage": event.payload["stage"],
                    "head": git(repo, "rev-parse", "HEAD"),
                    "partial": (repo / "src/partial_step1.py").exists(),
                    "slots": list(slots.iterdir()) if slots.exists() else [],
                    "branches": git(repo, "branch", "--list", "anvil-slots/*"),
                    "marker": (repo / "shared_deps/marker.txt").read_text(encoding="utf-8"),
                }
            )

    bus.subscribe(capture_boundary)
    fake = FakeAdapter(plan((1, True), (2, True)), develop, replan=plan((3, False)))
    engine = make_engine(repo, blocker, fake, event_bus=bus)
    if blocker == "replan":
        state = await run_until_build(engine, monkeypatch)
        assert state.replan_rounds == 1
        assert (repo / "src/replanned.py").read_text(encoding="utf-8") == "REPLANNED = 3\n"
        assert [call["step_id"] for call in fake.dev_calls].count(3) == 1
    else:
        state = await engine.run()
        assert state.stage == TaskStage.PAUSED
        assert ("SPEC_CONFLICT" if blocker == "conflict" else "timed out") in state.pause_reason
        assert await engine.git.head_commit() == batch_base
        assert state.last_safe_commit == batch_base
    assert snapshots == [
        {
            "stage": "REPLAN" if blocker == "replan" else "PAUSED",
            "head": batch_base,
            "partial": False,
            "slots": [],
            "branches": "",
            "marker": "shared-ok",
        }
    ]
    assert sorted(call["step_id"] for call in fake.dev_calls[:2]) == [1, 2]
    assert fake.dev_results[1].success
    assert fake.dev_results[1].exit_code == 0
    assert all(call["cwd"].parent == repo / ".pipeline_worktrees" for call in fake.dev_calls[:2])
    assert not (repo / "src/partial_step1.py").exists()
    assert git(repo, "log", state.task_branch, "--format=%H", "--", "src/partial_step1.py") == ""
    assert git(repo, "status", "--porcelain") == ""
    assert_cleaned(repo, engine.task_id)


async def test_engine_resume_cleans_crashed_worktrees_and_continues(
    repo_factory,
    monkeypatch,
) -> None:
    repo = repo_factory("resume repo")

    async def develop(identifier, cwd):
        assert identifier == 1
        assert cwd == repo
        assert not (repo / "src/dirty_crash.py").exists()
        assert not (repo / ".pipeline_worktrees/resume_slot_1").exists()
        assert git(repo, "branch", "--list", "anvil-slots/resume/slot_1") == ""
        assert (repo / "shared_deps/marker.txt").read_text(encoding="utf-8") == "shared-ok"
        write(cwd, "src/recovered.py", "RECOVERED = 1\n")
        return success()

    fake = FakeAdapter(plan((1, False)), develop)
    crashed = make_engine(repo, "resume", fake)
    # These real transitions persist both the execution cursor and state mirror.
    await crashed._preflight()
    await crashed._analyze()
    await crashed._wait_approval()
    checkpoint = json.loads(crashed.checkpoint_path.read_text(encoding="utf-8"))
    assert checkpoint["state"]["stage"] == "DEVELOP"
    assert checkpoint["steps"][0]["id"] == 1
    assert crashed.store.load_state().stage == TaskStage.DEVELOP
    batch_base = crashed.state.last_safe_commit
    write(repo, "src/dirty_crash.py", "UNFINISHED = 1\n")
    assert "?? src/dirty_crash.py" in git(repo, "status", "--porcelain")
    manager = WorktreeManager(repo)
    slot = await manager.acquire_slot(
        "resume",
        1,
        batch_base,
        shared_dirs=["shared_deps"],
        copy_files=[".env.local"],
    )
    assert slot.path == repo / ".pipeline_worktrees/resume_slot_1"
    assert slot.shared_mounts == [slot.path / "shared_deps"]
    assert (slot.path / "shared_deps/marker.txt").read_text(encoding="utf-8") == "shared-ok"
    assert (
        git(repo, "branch", "--list", "--format=%(refname:short)", slot.branch).strip()
        == slot.branch
    )
    # A new engine must recover from disk, without the old object's in-memory cursor.
    recovered = make_engine(repo, "resume", fake)
    state = await run_until_build(recovered, monkeypatch, resume=True)
    assert state.current_step_index == 1
    assert [call["cwd"] for call in fake.dev_calls] == [repo]
    assert not slot.path.exists()
    assert git(repo, "branch", "--list", slot.branch) == ""
    assert (repo / "shared_deps/marker.txt").read_text(encoding="utf-8") == "shared-ok"
    assert not (repo / "src/dirty_crash.py").exists()
    assert git(repo, "log", "--format=%H", "--", "src/dirty_crash.py") == ""
    assert (repo / "src/recovered.py").read_text(encoding="utf-8") == "RECOVERED = 1\n"
    assert git(repo, "status", "--porcelain") == ""
    assert_cleaned(repo, recovered.task_id)

"""Patch 02 token accounting, persistence, compatibility, and status output."""

import asyncio
import json
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock, Mock, call

import pytest
from pydantic import ValidationError
from typer.testing import CliRunner

from anvil import cli
from anvil.adapters import AdapterResult, AgentMode
from anvil.engine import TaskEngine, _Paused
from anvil.events import EventBus
from anvil.models import (
    ExecutionConfig,
    GlobalConfig,
    MergedConfig,
    ProjectConfig,
    RoleConfig,
    StepSpec,
    TaskStage,
    TaskState,
)
from anvil.process import ProcessResult
from anvil.storage import TaskStore


@pytest.fixture(autouse=True)
def isolated_environment(tmp_path: Path, monkeypatch) -> None:
    # Never consult the developer's home or launch Git/external CLI processes.
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "home")
    message = "Token unit tests must not launch external processes"
    monkeypatch.setattr(subprocess, "Popen", Mock(side_effect=AssertionError(message)))
    monkeypatch.setattr(
        asyncio, "create_subprocess_exec", AsyncMock(side_effect=AssertionError(message))
    )
    monkeypatch.setattr(
        asyncio, "create_subprocess_shell", AsyncMock(side_effect=AssertionError(message))
    )


@pytest.fixture
def cfg() -> MergedConfig:
    return MergedConfig(
        execution=ExecutionConfig(),
        roles=GlobalConfig().default_roles,
        project=ProjectConfig(
            test_file_patterns=["tests/**"],
            reference_test_files=["tests/test_stage1_core.py"],
            build_cmd="python -m compileall -q src",
            unit_test_cmd="python -m pytest {test_targets}",
        ),
    )


def adapter_result(
    *,
    tokens: int | None,
    success: bool = True,
    exit_code: int = 0,
    cost_usd: float | None = None,
    raw_stderr: str = "",
) -> AdapterResult:
    return AdapterResult(
        success=success,
        final_text="token usage",
        raw_stdout="token usage",
        raw_stderr=raw_stderr,
        exit_code=exit_code,
        duration_sec=0.01,
        tokens=tokens,
        cost_usd=cost_usd,
    )


async def test_role_tokens_accumulate_across_failures_and_persist(
    tmp_path: Path, cfg: MergedConfig
):
    adapter = Mock(
        run=AsyncMock(
            side_effect=[
                adapter_result(tokens=1_400_000),
                adapter_result(tokens=None),
                adapter_result(tokens=5_230, success=False, exit_code=1, raw_stderr="cli error"),
                adapter_result(tokens=0, cost_usd=0.0),
                RuntimeError("adapter transport crash"),
            ]
        )
    )
    factory = Mock(return_value=adapter)
    task = TaskEngine(tmp_path, "task-p2-tokens", cfg, adapter_factory=factory)
    task.git = Mock(
        current_branch=AsyncMock(return_value="anvil/task-p2-tokens"),
        head_commit=AsyncMock(return_value="safe-sha"),
        status_porcelain=AsyncMock(return_value=[]),
    )
    task.state.task_branch = "anvil/task-p2-tokens"
    roles = ("analyst", "developer", "qa_executor", "analyst", "developer")
    totals = (1_400_000, 1_400_000, 1_405_230, 1_405_230, 1_405_230)
    results = []
    for index, (role, expected) in enumerate(zip(roles, totals, strict=True), start=1):
        results.append(await task._invoke_role(role, "token usage", AgentMode.READ_ONLY))
        assert task.state.total_tokens == expected
        assert task.state.total_invocations == index
        assert task.state.total_cost_usd == 0.0
        persisted = task.store.load_state()
        assert persisted.total_tokens == expected
        assert persisted.total_invocations == index
        checkpoint = json.loads(task.checkpoint_path.read_text(encoding="utf-8"))
        assert checkpoint["state"]["total_tokens"] == expected
        assert checkpoint["state"]["total_invocations"] == index

    assert task.state.total_tokens == 1_405_230
    assert task.state.total_invocations == 5
    assert [result.success for result in results] == [True, True, False, True, False]
    assert [result.tokens for result in results] == [1_400_000, None, 5_230, 0, None]
    assert results[2].exit_code == 1
    assert results[2].raw_stderr == "cli error"
    assert results[4].raw_stderr == "adapter transport crash"
    assert adapter.run.await_count == 5
    assert [call.args[0] for call in factory.call_args_list] == [
        cfg.roles[role].engine for role in roles
    ]
    assert [call.kwargs["mode"] for call in adapter.run.await_args_list] == [
        AgentMode.READ_ONLY
    ] * 5


def test_legacy_state_json_defaults_tokens_to_zero(tmp_path: Path):
    store = TaskStore(tmp_path, "legacy")
    legacy = {
        "task_id": "legacy",
        "stage": "INIT",
        "total_invocations": 7,
        "total_cost_usd": 1.25,
    }
    store.state_path.write_text(json.dumps(legacy), encoding="utf-8")
    state = TaskState.model_validate_json(store.state_path.read_text(encoding="utf-8"))
    assert state.total_tokens == 0
    assert state.total_invocations == 7
    assert state.total_cost_usd == 1.25
    assert store.load_state() == state


def test_task_state_rejects_negative_tokens():
    with pytest.raises(ValidationError, match="total_tokens"):
        TaskState(task_id="x", stage=TaskStage.INIT, total_tokens=-1)


def test_status_tokens_use_checkpoint_and_default_for_legacy_and_spec_only(tmp_path: Path):
    checkpoint_store = TaskStore(tmp_path, "t_checkpoint")
    state = TaskState(task_id="t_checkpoint", stage=TaskStage.INIT, total_tokens=1_405_230)
    checkpoint_path = checkpoint_store.task_dir / "engine_checkpoint.json"
    checkpoint_path.write_text(
        json.dumps({"state": state.model_dump(mode="json")}), encoding="utf-8"
    )
    checkpoint_store.save_state(state.model_copy(update={"total_tokens": 7}))

    legacy_store = TaskStore(tmp_path, "t_legacy")
    legacy = TaskState(task_id="t_legacy", stage=TaskStage.INIT).model_dump(mode="json")
    del legacy["total_tokens"]
    legacy_store.state_path.write_text(json.dumps(legacy), encoding="utf-8")

    spec_store = TaskStore(tmp_path, "t_spec_only")
    spec_store.write_spec("# Frozen requirements\nToken usage must be visible.\n")
    assert {path.name for path in spec_store.task_dir.iterdir()} == {"01_req_spec.md"}

    result = CliRunner().invoke(
        cli.app, ["status", "--project", str(tmp_path)], terminal_width=160
    )
    assert result.exit_code == 0, f"{result.output}\n{result.exception!r}"
    table_rows = [
        [cell.strip() for cell in line.replace("┃", "│").split("│")[1:-1]]
        for line in result.output.splitlines()
        if line.startswith(("│", "┃"))
    ]
    headers = next(row for row in table_rows if row[0] == "Task")
    assert "Tokens" in headers
    tokens_column = headers.index("Tokens")
    rows = {row[0]: row for row in table_rows if row[0] != "Task"}
    assert set(rows) == {"t_checkpoint", "t_legacy", "t_spec_only"}
    assert rows["t_checkpoint"][tokens_column] == "1,405,230"
    assert "7" not in rows["t_checkpoint"]
    assert rows["t_legacy"][tokens_column] == "0"
    assert rows["t_spec_only"][tokens_column] == "0"


async def test_develop_environment_escalation_retries_and_resets_between_steps(
    tmp_path: Path, cfg: MergedConfig
):
    cfg.execution.max_replan_rounds = 0
    cfg.roles["developer"] = RoleConfig(
        engine="codex",
        model="main-model",
        extra_args=["--primary"],
        escalate_engine="agy",
        escalate_model="fallback-model",
        escalate_extra_args=[],
    )
    blockers = [
        "APP RUNTIME PROVISIONING SERVICE IS UNAVAILABLE\nline2 detail",
        "本地执行环境受阻",
    ]
    responses = iter(
        [
            "<!-- ANVIL:REPLAN_NEEDED -->" + blockers[0],
            "完成切片 1",
            "<!-- ANVIL:REPLAN_NEEDED -->" + blockers[1],
            "完成切片 2",
        ]
    )
    calls = []

    def make_adapter(engine: str):
        async def run(**kwargs):
            calls.append(
                (engine, kwargs["model"], kwargs["mode"], list(kwargs["extra_args"]))
            )
            text = next(responses)
            return AdapterResult(
                success=True,
                final_text=text,
                raw_stdout=text,
                raw_stderr="",
                exit_code=0,
                duration_sec=0.01,
            )

        return Mock(run=AsyncMock(side_effect=run))

    factory = Mock(side_effect=make_adapter)
    bus = EventBus()
    events = []
    bus.subscribe(events.append)
    task = TaskEngine(
        tmp_path, "task-p2-esc", cfg, event_bus=bus, adapter_factory=factory
    )
    task.store.write_spec("spec")
    task.state.stage = TaskStage.DEVELOP
    task.state.task_branch = "anvil/task-p2-esc"
    task.state.base_commit = "base-sha"
    task.state.last_safe_commit = "base-sha"
    task._progress.steps = [StepSpec(id=1, body="切片一"), StepSpec(id=2, body="切片二")]
    task.git = Mock(
        current_branch=AsyncMock(return_value="anvil/task-p2-esc"),
        head_commit=AsyncMock(side_effect=lambda: task.state.last_safe_commit),
        status_porcelain=AsyncMock(return_value=[]),
        diff_stat_filtered=AsyncMock(return_value="src/feature.py | 1 +"),
        changed_files_since=AsyncMock(return_value=["src/feature.py"]),
        reset_hard_and_clean=AsyncMock(),
        commit_wip=AsyncMock(side_effect=["commit-step-1", "commit-step-2"]),
    )

    expected_progress = [
        (TaskStage.DEVELOP, 0, True, "base-sha", 1, 0),
        (TaskStage.DEVELOP, 1, False, "commit-step-1", 1, 1),
        (TaskStage.DEVELOP, 1, True, "commit-step-1", 2, 1),
        (TaskStage.DEVELOP, 2, False, "commit-step-2", 2, 2),
        (TaskStage.BUILD_GATE, 2, False, "commit-step-2", 2, 2),
    ]
    for stage, step_index, escalated, safe_commit, resets, commits in expected_progress:
        await task._develop()
        assert task.state.stage == stage
        assert task.state.current_step_index == step_index
        assert task._progress.dev_step_escalated is escalated
        assert task.state.last_safe_commit == safe_commit
        assert task.state.replan_rounds == 0
        assert task.git.reset_hard_and_clean.await_count == resets
        assert task.git.commit_wip.await_count == commits

    assert factory.call_count == 4
    assert calls == [
        ("codex", "main-model", AgentMode.WORKSPACE_WRITE, ["--primary"]),
        ("agy", "fallback-model", AgentMode.WORKSPACE_WRITE, []),
        ("codex", "main-model", AgentMode.WORKSPACE_WRITE, ["--primary"]),
        ("agy", "fallback-model", AgentMode.WORKSPACE_WRITE, []),
    ]
    assert task.git.reset_hard_and_clean.await_args_list == [
        call("base-sha"),
        call("commit-step-1"),
    ]
    assert task.git.commit_wip.await_args_list == [
        call("wip(dev): r1 step 1"),
        call("wip(dev): r1 step 2"),
    ]
    assert not any(
        event.event_type == "stage_changed" and event.payload["stage"] == "REPLAN"
        for event in events
    )
    escalations = [event for event in events if event.event_type == "engine_escalated"]
    assert len(escalations) == 2
    assert [event.payload for event in escalations] == [
        {
            "role": "developer",
            "step_id": step_id,
            "from_engine": "codex",
            "from_model": "main-model",
            "to_engine": "agy",
            "to_model": "fallback-model",
            "reason": reason,
        }
        for step_id, reason in enumerate(blockers, start=1)
    ]

    records = [
        json.loads(line) for line in task.store.audit_path.read_text(encoding="utf-8").splitlines()
    ]
    assert [record["role"] for record in records if record["role"] != "orchestrator"] == [
        "developer"
    ] * 4
    escalation_records = [record for record in records if record["role"] == "orchestrator"]
    assert len(escalation_records) == 2
    for record, reason in zip(escalation_records, blockers, strict=True):
        assert record["stage"] == "DEVELOP"
        assert record["engine"] == "agy"
        assert record["model"] == "fallback-model"
        assert record["exit_code"] == 0
        assert "\n" not in record["summary"]
        assert "from codex/main-model to agy/fallback-model" in record["summary"]
        assert record["summary"].endswith(" ".join(reason.split()))


@pytest.fixture
def blocked_develop_task(tmp_path: Path, cfg: MergedConfig):
    def make_task(*responses: str):
        adapter = Mock(
            run=AsyncMock(
                side_effect=[
                    AdapterResult(
                        success=True,
                        final_text=text,
                        raw_stdout=text,
                        raw_stderr="",
                        exit_code=0,
                        duration_sec=0.01,
                    )
                    for text in responses
                ]
            )
        )
        factory = Mock(return_value=adapter)
        events = []
        bus = Mock(spec=EventBus, emit=AsyncMock(side_effect=events.append))
        task = TaskEngine(
            tmp_path, "task-p2-boundary", cfg, event_bus=bus, adapter_factory=factory
        )
        task.store.write_spec("spec")
        task.state.stage = TaskStage.DEVELOP
        task.state.task_branch = "anvil/task-p2-boundary"
        task.state.base_commit = "base-sha"
        task.state.last_safe_commit = "base-sha"
        task._progress.steps = [StepSpec(id=1, body="切片一")]
        task.git = Mock(
            current_branch=AsyncMock(return_value="anvil/task-p2-boundary"),
            head_commit=AsyncMock(return_value="base-sha"),
            status_porcelain=AsyncMock(return_value=[]),
            diff_stat_filtered=AsyncMock(return_value="src/feature.py | 1 +"),
            changed_files_since=AsyncMock(return_value=["src/feature.py"]),
            reset_hard_and_clean=AsyncMock(),
            commit_wip=AsyncMock(),
        )
        return task, adapter, factory, events

    return make_task


@pytest.mark.parametrize("max_replan_rounds", [1, 0])
async def test_develop_repeated_environment_blocker_replans_or_pauses(
    cfg: MergedConfig, blocked_develop_task, max_replan_rounds: int
):
    cfg.execution.max_replan_rounds = max_replan_rounds
    cfg.roles["developer"] = RoleConfig(
        engine="codex", escalate_engine="agy", escalate_model="fallback-model"
    )
    task, adapter, factory, events = blocked_develop_task(
        "<!-- ANVIL:REPLAN_NEEDED -->Refusing Helper Fallback",
        "<!-- ANVIL:REPLAN_NEEDED -->sandbox unavailable",
    )

    await task._develop()
    assert task.state.stage == TaskStage.DEVELOP
    assert task.state.replan_rounds == 0
    assert task._progress.dev_step_escalated is True
    factory.assert_called_once_with("codex")
    assert adapter.run.await_count == 1
    task.git.reset_hard_and_clean.assert_awaited_once_with("base-sha")
    first_escalations = [event for event in events if event.event_type == "engine_escalated"]
    assert len(first_escalations) == 1

    if max_replan_rounds == 1:
        await task._develop()
        assert task.state.stage == TaskStage.REPLAN
        assert task._progress.dev_step_escalated is False
        assert task._progress.blocker == "sandbox unavailable"
    else:
        with pytest.raises(_Paused, match="Incremental replan limit reached"):
            await task._develop()
        assert task.state.stage == TaskStage.PAUSED
        assert "Incremental replan limit reached" in task.state.pause_reason
        assert "sandbox unavailable" in task.state.pause_reason

    assert task.state.replan_rounds == max_replan_rounds
    assert task.state.current_step_index == 0
    assert factory.call_args_list == [call("codex"), call("agy")]
    assert adapter.run.await_count == 2
    assert [invocation.kwargs["model"] for invocation in adapter.run.await_args_list] == [
        "default",
        "fallback-model",
    ]
    assert all(
        invocation.kwargs["mode"] == AgentMode.WORKSPACE_WRITE
        for invocation in adapter.run.await_args_list
    )
    assert task.git.reset_hard_and_clean.await_args_list == [call("base-sha")] * 2
    task.git.commit_wip.assert_not_awaited()
    escalations = [event for event in events if event.event_type == "engine_escalated"]
    assert escalations == first_escalations
    assert escalations[0].payload == {
        "role": "developer",
        "step_id": 1,
        "from_engine": "codex",
        "from_model": "default",
        "to_engine": "agy",
        "to_model": "fallback-model",
        "reason": "Refusing Helper Fallback",
    }
    records = [
        json.loads(line) for line in task.store.audit_path.read_text(encoding="utf-8").splitlines()
    ]
    escalation_records = [record for record in records if record["role"] == "orchestrator"]
    assert len(escalation_records) == 1
    record = escalation_records[0]
    assert record["stage"] == "DEVELOP"
    assert record["engine"] == "agy"
    assert record["model"] == "fallback-model"
    assert "escalated from codex/default to agy/fallback-model" in record["summary"]
    assert record["summary"].endswith("Refusing Helper Fallback")


async def test_develop_spec_conflict_with_environment_reason_pauses_without_escalation(
    cfg: MergedConfig, blocked_develop_task
):
    cfg.roles["developer"] = RoleConfig(
        engine="codex", escalate_engine="agy", escalate_model="fallback-model"
    )
    reason = "sandbox unavailable: spec 冲突"
    task, adapter, factory, events = blocked_develop_task(
        "<!-- ANVIL:SPEC_CONFLICT -->" + reason
    )

    with pytest.raises(_Paused, match="SPEC_CONFLICT"):
        await task._develop()

    assert task.state.stage == TaskStage.PAUSED
    assert task.state.pause_reason == "SPEC_CONFLICT: " + reason
    assert task.state.replan_rounds == 0
    assert task.state.current_step_index == 0
    assert task._progress.dev_step_escalated is False
    task.git.reset_hard_and_clean.assert_awaited_once_with("base-sha")
    task.git.commit_wip.assert_not_awaited()
    factory.assert_called_once_with("codex")
    adapter.run.assert_awaited_once()
    assert adapter.run.await_args.kwargs["model"] == "default"
    assert not any(event.event_type == "engine_escalated" for event in events)


@pytest.mark.parametrize(
    ("escalate_engine", "escalate_model", "reason"),
    [
        (None, None, "本地运行服务不可用"),
        ("codex", "default", "sandbox is not available"),
        ("agy", "fallback", "第三方 SDK 缺少批量接口"),
    ],
)
async def test_develop_unavailable_route_or_business_blocker_replans_without_escalation(
    cfg: MergedConfig,
    blocked_develop_task,
    escalate_engine: str | None,
    escalate_model: str | None,
    reason: str,
):
    cfg.execution.max_replan_rounds = 1
    cfg.roles["developer"] = RoleConfig(
        engine="codex",
        model="default",
        extra_args=["--primary"],
        escalate_engine=escalate_engine,
        escalate_model=escalate_model,
        escalate_extra_args=["--alt"],
    )
    task, adapter, factory, events = blocked_develop_task(
        "<!-- ANVIL:REPLAN_NEEDED -->" + reason
    )

    await task._develop()

    assert task.state.stage == TaskStage.REPLAN
    assert task.state.replan_rounds == 1
    assert task.state.current_step_index == 0
    assert task._progress.blocker == reason
    assert task._progress.dev_step_escalated is False
    task.git.reset_hard_and_clean.assert_awaited_once_with("base-sha")
    task.git.commit_wip.assert_not_awaited()
    factory.assert_called_once_with("codex")
    adapter.run.assert_awaited_once()
    assert adapter.run.await_args.kwargs["model"] == "default"
    assert adapter.run.await_args.kwargs["extra_args"] == ["--primary"]
    assert adapter.run.await_args.kwargs["mode"] == AgentMode.WORKSPACE_WRITE
    assert not any(event.event_type == "engine_escalated" for event in events)


async def test_qa_verify_filters_history_and_normalizes_deduplicated_targets_in_order(
    tmp_path: Path, cfg: MergedConfig
):
    cfg.project.test_file_patterns = ["tests/**", "**/*.test.py"]
    task = TaskEngine(tmp_path, "task-p2-qa", cfg)
    task.state.stage = TaskStage.QA_VERIFY
    task.state.base_commit = "base-sha"
    task._progress.test_files = ["tests/test_stage4_engine.py", "tests/test_stage5_cli.py"]
    task._progress.scenario_files = {
        "r1:1": ["tests/test_qa_one.py", "src/anvil/engine.py"],
        "r2:1": ["tests/test_qa_two.py", "tests/test_qa_one.py"],
    }
    task.git = Mock(
        _revision=Mock(return_value="base-sha"),
        _git=AsyncMock(
            return_value="tests\\test_dev_created.py\0tests/test_qa_one.py\0src/anvil/cli.py\0"
        ),
        _untracked_paths=AsyncMock(
            return_value=["tests/test_dev_created.py", "tests/test_untracked.py", "README.md"]
        ),
    )
    expected = [
        "tests/test_qa_one.py",
        "tests/test_qa_two.py",
        "tests/test_dev_created.py",
        "tests/test_untracked.py",
    ]
    for relative_path in expected:
        path = tmp_path / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("# Task test target\n", encoding="utf-8")
    task._command = AsyncMock(
        return_value=ProcessResult(
            exit_code=0, stdout="4 passed", stderr="", duration_sec=0.01
        )
    )

    await task._qa_verify()

    assert task.state.stage == TaskStage.REGRESSION_GATE
    assert task._progress.test_files == expected
    task._command.assert_called_once()
    task._command.assert_awaited_once_with(task._test_command(expected), "unit_tests")
    task.git._revision.assert_called_once_with("base-sha")
    task.git._git.assert_awaited_once_with(
        "diff", "--name-only", "--diff-filter=A", "--no-renames", "-z", "base-sha", "--"
    )
    task.git._untracked_paths.assert_awaited_once_with()


@pytest.mark.parametrize("case", ["missing", "empty"])
async def test_qa_verify_pauses_without_running_missing_or_empty_targets(
    tmp_path: Path, cfg: MergedConfig, case: str
):
    cfg.project.test_file_patterns = ["tests/**", "**/*.test.py"]
    task = TaskEngine(tmp_path, "task-p2-qa", cfg)
    task.state.stage = TaskStage.QA_VERIFY
    task.state.base_commit = "base-sha"
    if case == "missing":
        task._progress.scenario_files = {"r1:1": ["tests/test_deleted.py"]}
        added = ""
        untracked = []
        expected = ["tests/test_deleted.py"]
        expected_reason = "Task test files are missing"
    else:
        task._progress.scenario_files = {"r1:1": ["src/anvil/engine.py"]}
        task._progress.test_files = ["tests/test_stage4_engine.py"]
        added = "src/anvil/models.py\0"
        untracked = ["notes.txt"]
        expected = []
        expected_reason = "No task tests available for deterministic verification"
    task.git = Mock(
        _revision=Mock(return_value="base-sha"),
        _git=AsyncMock(return_value=added),
        _untracked_paths=AsyncMock(return_value=untracked),
    )
    task._command = AsyncMock()

    state = await task._drive()

    assert state.stage == TaskStage.PAUSED
    assert task.state.stage == TaskStage.PAUSED
    assert expected_reason in task.state.pause_reason
    assert task._progress.test_files == expected
    task._command.assert_not_awaited()


def test_select_scenario_prefers_undisputed_and_earliest_match(
    tmp_path: Path, cfg: MergedConfig
) -> None:
    task = TaskEngine(tmp_path, "task-select-scenario", cfg)
    task._progress.round_scenarios = ["r1:1", "r1:2"]
    task._progress.scenario_files = {
        "r1:1": ["tests/test_worktree_and_git_ops.py"],
        "r1:2": ["tests/test_engine_parallel_worktree.py"],
    }
    task._progress.disputed_keys = ["r1:1"]

    dispute_text = (
        "测试路径：tests/test_engine_parallel_worktree.py\n"
        "兄弟测试文件 tests/test_worktree_and_git_ops.py 已修复相同断言。"
    )
    assert task._select_scenario(dispute_text) == "r1:2"
    assert task._select_scenario(dispute_text, prefer_undisputed=True) == "r1:2"

    # Even if the already-disputed sibling is mentioned first, prefer_undisputed picks r1:2.
    reversed_text = (
        "参考 tests/test_worktree_and_git_ops.py，本次争议的是 tests/test_engine_parallel_worktree.py"
    )
    assert task._select_scenario(reversed_text, prefer_undisputed=True) == "r1:2"

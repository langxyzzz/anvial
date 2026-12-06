"""Run-all CLI contracts with real registries/queues and subprocess-free engines."""

import asyncio
import subprocess
from copy import deepcopy
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
import yaml
from rich.console import Console
from typer.testing import CliRunner

from anvil import cli
from anvil.config import ConfigError, load_global_config, load_merged_config
from anvil.events import AnvilEvent
from anvil.models import ExecutionConfig, GlobalConfig, TaskStage, TaskState
from anvil.queue import TaskQueue
from anvil.registry import ProjectRegistry
from anvil.scheduler import ProjectScheduler
from anvil.storage import TaskStore

runner = CliRunner()
PLAN = "<!-- ANVIL:STEP id=1 -->\nImplement the isolated task.\n<!-- ANVIL:END_STEP -->"


@pytest.fixture(autouse=True)
def isolated_environment(tmp_path: Path, monkeypatch):
    # Config's default lookup and the environment-based registry are both isolated.
    home = tmp_path / "user_home"
    home.mkdir()
    monkeypatch.setattr(Path, "home", lambda: home)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    monkeypatch.setenv("ANVIL_HOME", str(tmp_path / "anvil_home"))
    monkeypatch.setattr(cli, "console", Console(width=200, markup=False, highlight=False))
    process = Mock(side_effect=AssertionError("Run-all tests must not spawn processes"))
    exec_process = AsyncMock(side_effect=AssertionError("External CLI execution is forbidden"))
    shell_process = AsyncMock(side_effect=AssertionError("Shell execution is forbidden"))
    monkeypatch.setattr(subprocess, "Popen", process)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", exec_process)
    monkeypatch.setattr(asyncio, "create_subprocess_shell", shell_process)
    yield tmp_path / "anvil_home"
    process.assert_not_called()
    exec_process.assert_not_called()
    shell_process.assert_not_called()


@pytest.fixture
def project_settings() -> dict:
    return {
        "test_file_patterns": ["tests/**"],
        "reference_test_files": ["tests/test_example.py"],
        "build_cmd": "python -m compileall -q src",
        "unit_test_cmd": "python -m pytest {test_targets}",
    }


@pytest.fixture
def registry() -> ProjectRegistry:
    return ProjectRegistry()


@pytest.fixture
def project_factory(tmp_path: Path, registry: ProjectRegistry):
    def make(project_id: str, *task_ids: str) -> Path:
        root = tmp_path / project_id
        root.mkdir()
        registry.add(root, project_id=project_id)
        for task_id in task_ids:
            TaskStore(root, task_id).write_spec("# Isolated run-all requirements\n")
            TaskQueue(root).enqueue(task_id)
        return root

    return make


@pytest.fixture
def engine_factory(monkeypatch):
    def install(execute):
        engines = {}

        def create(**kwargs):
            async def run():
                # Bound approval/concurrency waits so a regression cannot hang a test.
                async with asyncio.timeout(5):
                    return await execute(**kwargs)

            engine = Mock(run=AsyncMock(side_effect=run))
            engines[kwargs["project_id"], kwargs["task_id"]] = engine
            return engine

        factory = Mock(side_effect=create)
        monkeypatch.setattr(ProjectScheduler, "_default_engine_factory", staticmethod(factory))
        return factory, engines

    return install


@pytest.fixture
def event_log(monkeypatch):
    log = Mock(wraps=cli._log_event)
    monkeypatch.setattr(cli, "_log_event", log)
    return log


def write_yaml(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data), encoding="utf-8")


def invoke(*args: str):
    # These callers must stay synchronous: cli.run_all owns asyncio.run().
    return runner.invoke(cli.app, ["run-all", *args], terminal_width=200)


def statuses(root: Path) -> dict[str, str]:
    return {item.task_id: item.status for item in TaskQueue(root).list_items()}


def approval_plan(root: Path, task_id: str) -> Path:
    path = TaskStore(root, task_id).task_dir / "02_dev_prompts.md"
    path.write_text(PLAN, encoding="utf-8")
    return path


def summary_rows(output: str) -> dict[str, list[str]]:
    # Inspect the rendered Rich table, including the column-to-count association.
    rows = [
        [cell.strip() for cell in line.split("│")[1:-1]]
        for line in output.splitlines()
        if line.startswith("│")
    ]
    assert rows and rows[0] == ["Project ID", "Done", "Paused", "Failed", "Detail"], output
    assert all(len(row) == 5 for row in rows), output
    return {row[0]: row[1:] for row in rows[1:]}


def test_load_global_config_missing_path_returns_defaults(isolated_environment: Path):
    path = isolated_environment / "global_config.yaml"
    assert not path.exists()
    assert load_global_config(path) == GlobalConfig()
    assert load_global_config() == GlobalConfig()
    assert not path.exists()


def test_load_global_config_deep_merges_partial_defaults(isolated_environment: Path):
    path = isolated_environment / "global_config.yaml"
    write_yaml(
        path,
        {
            "execution": {"global_max_workers": 2},
            "default_roles": {"developer": {"engine": "claude"}},
        },
    )
    expected = GlobalConfig()
    expected.execution.global_max_workers = 2
    expected.default_roles["developer"].engine = "claude"
    result = load_global_config(path)
    assert result == expected
    assert result.execution.max_workers_per_project == ExecutionConfig().max_workers_per_project
    assert result.default_roles["developer"].escalate_engine == "agy"


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ("execution:\n  global_max_workers: 0\n", "global_max_workers"),
        ("- not-a-mapping\n", "mapping"),
        ("false\n", "mapping"),
        ("execution: [\n", "Invalid YAML"),
    ],
)
def test_load_global_config_rejects_invalid_yaml(
    isolated_environment: Path, text: str, reason: str
):
    path = isolated_environment / "global_config.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ConfigError, match=reason) as caught:
        load_global_config(path)
    assert str(path) in str(caught.value)


def test_injected_global_config_bypasses_disk_and_preserves_override_priority(
    tmp_path: Path, isolated_environment: Path, project_settings: dict, monkeypatch
):
    root = tmp_path / "configured_project"
    write_yaml(
        root / ".pipeline" / "project_config.yaml",
        {
            "execution": {"global_max_workers": 5, "max_workers_per_project": 2},
            "project": {
                **project_settings,
                "worktree_shared_dirs": ["node_modules"],
                "roles": {
                    "developer": {"model": "project-developer", "extra_args": ["--project"]},
                    "analyst": {"model": "project-analyst"},
                },
            },
        },
    )
    damaged_path = isolated_environment / "global_config.yaml"
    damaged_path.parent.mkdir(parents=True)
    damaged_path.write_text("execution: [\n", encoding="utf-8")
    injected = GlobalConfig(
        execution=ExecutionConfig(
            global_max_workers=9, max_workers_per_project=4, task_timeout_sec=901
        )
    )
    injected.default_roles["developer"].engine = "claude"
    injected.default_roles["developer"].model = "global-developer"
    injected.default_roles["developer"].extra_args = ["--global"]
    injected.default_roles["analyst"].model = "global-analyst"
    overrides = {
        "execution": {"global_max_workers": 2},
        "roles": {"developer": {"model": "cli-developer", "extra_args": ["--cli"]}},
        "project": {"worktree_shared_dirs": []},
    }
    original_global, original_cli = injected.model_dump(), deepcopy(overrides)
    global_lookup = Mock(side_effect=AssertionError("Injected global config must bypass disk"))
    monkeypatch.setattr("anvil.config.load_global_config", global_lookup)

    project_only = load_merged_config(root, damaged_path, global_config=injected)
    result = load_merged_config(
        root,
        global_config_path=damaged_path,
        global_config=injected,
        cli_overrides=overrides,
    )

    global_lookup.assert_not_called()
    assert project_only.execution.global_max_workers == 5
    assert project_only.roles["developer"].model == "project-developer"
    assert project_only.roles["developer"].extra_args == ["--project"]
    assert project_only.project.worktree_shared_dirs == ["node_modules"]
    assert result.execution == ExecutionConfig(
        global_max_workers=2, max_workers_per_project=2, task_timeout_sec=901
    )
    assert result.roles["developer"].engine == "claude"
    assert result.roles["developer"].model == "cli-developer"
    assert result.roles["developer"].extra_args == ["--cli"]
    assert result.roles["developer"].escalate_engine == "agy"
    assert result.roles["analyst"].model == "project-analyst"
    assert result.roles["qa_executor"] == GlobalConfig().default_roles["qa_executor"]
    assert result.project.roles == {name: result.roles[name] for name in ("analyst", "developer")}
    assert result.project.worktree_shared_dirs == []
    for name, value in project_settings.items():
        assert getattr(result.project, name) == value
    assert injected.model_dump() == original_global
    assert overrides == original_cli


@pytest.mark.parametrize("registered", [False, True])
def test_run_all_auto_approve_with_no_pending_tasks(
    project_factory, engine_factory, monkeypatch, registered: bool
):
    if registered:
        empty = project_factory("p_empty")
        finished = project_factory("p_done", "finished")
        TaskQueue(finished).mark_status("finished", "DONE")
    factory, engines = engine_factory(AsyncMock(side_effect=AssertionError("No pending tasks")))
    load_config = Mock(wraps=cli.load_global_config)
    monkeypatch.setattr(cli, "load_global_config", load_config)

    result = invoke("--auto-approve")

    assert result.exit_code == 0, f"{result.output}\n{result.exception!r}"
    assert "所有已注册项目中均无待执行的 PENDING 工单。" in result.output
    factory.assert_not_called()
    load_config.assert_not_called()
    assert engines == {}
    if registered:
        assert statuses(empty) == {}
        assert statuses(finished) == {"finished": "DONE"}


def test_run_all_auto_approve_skips_missing_and_runs_projects_concurrently(
    isolated_environment: Path, project_factory, engine_factory, event_log, monkeypatch
):
    write_yaml(
        isolated_environment / "global_config.yaml",
        {
            "execution": {
                "global_max_workers": 2,
                "max_workers_per_project": 1,
                "max_concurrent_builds": 1,
            }
        },
    )
    first = project_factory("p_ok_1", "t1", "t2")
    second = project_factory("p_ok_2", "t1")
    empty = project_factory("p_empty", "finished")
    TaskQueue(empty).mark_status("finished", "DONE")
    missing = project_factory("p_missing")
    missing.rmdir()
    started, timeline = set(), []
    both_started = asyncio.Event()

    async def execute(**kwargs):
        project_id, task_id = kwargs["project_id"], kwargs["task_id"]
        manager = kwargs["execution_manager"]
        async with manager.worker_slot(project_id):
            timeline.append((project_id, task_id, "start"))
            if task_id == "t1":
                started.add(project_id)
                if started == {"p_ok_1", "p_ok_2"}:
                    both_started.set()
                await both_started.wait()
            await kwargs["event_bus"].emit(
                AnvilEvent(
                    timestamp="2026-12-06T00:00:00Z",
                    task_id=task_id,
                    event_type="stage_changed",
                    payload={"project_id": project_id, "stage": TaskStage.DEVELOP.value},
                )
            )
        assert await kwargs["approval_callback"](approval_plan(kwargs["project_root"], task_id))
        timeline.append((project_id, task_id, "done"))
        return TaskState(task_id=task_id, stage=TaskStage.APPROVED)

    factory, engines = engine_factory(execute)
    confirm = Mock(side_effect=AssertionError("Auto approval must not prompt"))
    load_config = Mock(wraps=cli.load_global_config)
    monkeypatch.setattr("anvil.cli.typer.confirm", confirm)
    monkeypatch.setattr(cli, "load_global_config", load_config)

    result = invoke("--auto-approve")

    assert result.exit_code == 0, f"{result.output}\n{result.exception!r}"
    assert "警告: 项目 p_missing" in result.output
    assert "目录不存在，已跳过" in result.output
    load_config.assert_called_once_with(isolated_environment / "global_config.yaml")
    confirm.assert_not_called()
    assert set(engines) == {("p_ok_1", "t1"), ("p_ok_1", "t2"), ("p_ok_2", "t1")}
    assert factory.call_count == 3
    managers = [call.kwargs["execution_manager"] for call in factory.call_args_list]
    assert all(manager is managers[0] for manager in managers)
    assert managers[0].config == ExecutionConfig(
        global_max_workers=2, max_workers_per_project=1, max_concurrent_builds=1
    )
    assert started == {"p_ok_1", "p_ok_2"}
    assert {entry[:2] for entry in timeline[:2]} == {("p_ok_1", "t1"), ("p_ok_2", "t1")}
    assert timeline.index(("p_ok_1", "t1", "done")) < timeline.index(("p_ok_1", "t2", "start"))
    for engine in engines.values():
        engine.run.assert_awaited_once_with()
    assert statuses(first) == {"t1": "DONE", "t2": "DONE"}
    assert statuses(second) == {"t1": "DONE"}
    assert statuses(empty) == {"finished": "DONE"}
    assert summary_rows(result.output) == {
        "p_ok_1": ["2", "0", "0", "—"],
        "p_ok_2": ["1", "0", "0", "—"],
    }
    assert event_log.call_count == 3
    assert "stage_changed" in result.output and "DEVELOP" in result.output


def test_run_all_interactive_approval_decline_and_eof_are_summarized(
    project_factory, engine_factory, event_log, monkeypatch
):
    roots = {
        project_id: project_factory(project_id, "t1")
        for project_id in ("p_approve", "p_decline", "p_eof")
    }
    decisions = {}

    async def execute(**kwargs):
        project_id, task_id = kwargs["project_id"], kwargs["task_id"]
        approved = await kwargs["approval_callback"](approval_plan(kwargs["project_root"], task_id))
        decisions[project_id] = approved
        return TaskState(
            task_id=task_id,
            stage=TaskStage.APPROVED if approved else TaskStage.PAUSED,
            pause_reason=None if approved else f"Human approval declined: {project_id}",
        )

    def answer(prompt, *, default):
        assert default is False
        project_id = prompt.split("/", 1)[0]
        if project_id == "p_eof":
            raise EOFError("stdin closed")
        return {"p_approve": True, "p_decline": False}[project_id]

    factory, engines = engine_factory(execute)
    confirm = Mock(side_effect=answer)
    monkeypatch.setattr("anvil.cli.typer.confirm", confirm)

    result = invoke()

    assert result.exit_code == 0, f"{result.output}\n{result.exception!r}"
    assert decisions == {"p_approve": True, "p_decline": False, "p_eof": False}
    assert confirm.call_count == 3
    assert {call.args[0].split(":", 1)[0] for call in confirm.call_args_list} == {
        f"{project_id}/t1" for project_id in roots
    }
    assert "请在 IDE 中检查或微调开发提示词" in result.output
    assert statuses(roots["p_approve"]) == {"t1": "DONE"}
    assert statuses(roots["p_decline"]) == {"t1": "PAUSED"}
    assert statuses(roots["p_eof"]) == {"t1": "PAUSED"}
    assert summary_rows(result.output) == {
        "p_approve": ["1", "0", "0", "—"],
        "p_decline": ["0", "1", "0", "t1: Human approval declined: p_decline"],
        "p_eof": ["0", "1", "0", "t1: Human approval declined: p_eof"],
    }
    assert set(engines) == {(project_id, "t1") for project_id in roots}
    for engine in engines.values():
        engine.run.assert_awaited_once_with()
    events = [call.args[0] for call in event_log.call_args_list]
    assert len(events) == 3
    assert all(event.event_type == "approval_requested" for event in events)
    assert {event.payload["project_id"] for event in events} == set(roots)
    for event in events:
        assert event.task_id == "t1"
        assert Path(event.payload["plan_path"]).read_text(encoding="utf-8") == PLAN
    buses = [call.kwargs["event_bus"] for call in factory.call_args_list]
    assert all(bus is buses[0] for bus in buses)
    # The CLI must unsubscribe its logger after asyncio.run() returns.
    asyncio.run(
        buses[0].emit(
            AnvilEvent(timestamp="now", task_id="t1", event_type="after_exit", payload={})
        )
    )
    assert event_log.call_count == 3


def test_run_all_engine_failure_marks_failed_and_exits_one(project_factory, engine_factory):
    root = project_factory("p_fail", "t1")
    execute = AsyncMock(side_effect=RuntimeError("engine exploded"))
    factory, engines = engine_factory(execute)

    result = invoke("--auto-approve")

    assert result.exit_code == 1, f"{result.output}\n{result.exception!r}"
    factory.assert_called_once()
    execute.assert_awaited_once()
    engines["p_fail", "t1"].run.assert_awaited_once_with()
    assert statuses(root) == {"t1": "FAILED"}
    assert summary_rows(result.output) == {"p_fail": ["0", "0", "1", "t1: engine exploded"]}

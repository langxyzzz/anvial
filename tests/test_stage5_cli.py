"""Stage 5 command tests: isolated Git projects and scripted agent/engine calls."""

import asyncio
import json
import os
import subprocess
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from typer.testing import CliRunner

from anvil import cli
from anvil.adapters import AdapterResult, AgentMode
from anvil.config import load_merged_config
from anvil.doctor import DoctorCheckItem
from anvil.events import AnvilEvent
from anvil.models import TaskStage, TaskState
from anvil.storage import TaskStore, atomic_write_text, sha256_text

runner = CliRunner()
PLAN = "<!-- ANVIL:STEP id=1 parallel=false -->\n实现需求\n<!-- ANVIL:END_STEP -->"
SPEC = "# 业务目标\n实现已确认需求。\n\n## 验收标准\n支持中文和边界输入。"
SPEC_BLOCK = f"<!-- ANVIL:SPEC -->\n{SPEC}\n<!-- ANVIL:END_SPEC -->"


def git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args],
        cwd=root,
        check=True,
        capture_output=True,
        encoding="utf-8",
        timeout=15,
    ).stdout.strip()


def invoke(*args: str, input: str | None = None):
    return runner.invoke(cli.app, list(args), input=input, terminal_width=160)


def succeeded(result):
    assert result.exit_code == 0, f"{result.output}\n{result.exception!r}"
    return result


@pytest.fixture
def repo(tmp_path: Path, monkeypatch) -> Path:
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("USERPROFILE", str(tmp_path / "home"))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    root = tmp_path / "project with spaces"
    root.mkdir()
    git(root, "init", "-b", "main")
    for key, value in (
        ("user.name", "Anvil CLI Tests"),
        ("user.email", "anvil@example.invalid"),
        ("core.autocrlf", "false"),
        ("core.hooksPath", str(root / ".git" / "disabled-hooks")),
        ("commit.gpgsign", "false"),
    ):
        git(root, "config", key, value)
    (root / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    git(root, "add", ".")
    git(root, "commit", "-m", "baseline")
    monkeypatch.chdir(root)
    return root


@pytest.fixture
def project(repo: Path) -> Path:
    succeeded(invoke("init-project", "--path", str(repo)))
    return repo


def task(project: Path, task_id: str = "task5", **updates) -> TaskStore:
    succeeded(invoke("new", task_id, "--spec", SPEC, "--project", str(project)))
    store = TaskStore(project, task_id)
    state = store.load_state().model_copy(update=updates)
    store.save_state(state)
    return store


def checkpoint(store: TaskStore) -> Path:
    path = store.task_dir / "engine_checkpoint.json"
    atomic_write_text(
        path,
        json.dumps(
            {
                "state": store.load_state().model_dump(mode="json"),
                "resume_stage": "WAIT_APPROVAL",
                "steps": [{"id": 1, "parallel": False, "body": "实现需求"}],
            }
        ),
    )
    return path


def approved_task(project: Path) -> TaskStore:
    return task(
        project,
        stage=TaskStage.APPROVED,
        original_branch="main",
        task_branch="anvil/task5",
        base_commit="baseline",
        last_safe_commit="reviewed",
    )


def test_help_and_init_project_preserve_configuration_and_exclude(repo: Path):
    help_result = succeeded(invoke("--help"))
    assert "chat" in help_result.output and "resume" in help_result.output
    succeeded(invoke("init-project", "--path", str(repo)))
    path = repo / ".pipeline" / "project_config.yaml"
    assert load_merged_config(repo).project.build_cmd
    original = path.read_text(encoding="utf-8") + "\n# user customization\n"
    path.write_text(original, encoding="utf-8")
    succeeded(invoke("init-project"))
    assert path.read_text(encoding="utf-8") == original
    exclude = (repo / ".git" / "info" / "exclude").read_text(encoding="utf-8")
    assert exclude.splitlines().count(".pipeline/") == 1
    assert git(repo, "status", "--porcelain") == ""


def test_new_spec_file_extracts_frozen_body_and_refuses_overwrite(project: Path, tmp_path: Path):
    source = tmp_path / "requirements.md"
    source.write_text(f"解释文字\n{SPEC_BLOCK}\n交接指令", encoding="utf-8-sig")
    succeeded(invoke("new", "task5", "--spec-file", str(source)))
    store = TaskStore(project, "task5")
    state = store.load_state()
    assert store.spec_path.read_text(encoding="utf-8") == SPEC
    assert state.stage == TaskStage.INIT and state.spec_sha256 == sha256_text(SPEC)
    before = store.state_path.read_bytes()
    result = invoke("new", "task5", "--spec", "replacement")
    assert result.exit_code != 0 and "已存在" in result.output
    assert store.spec_path.read_text(encoding="utf-8") == SPEC
    assert store.state_path.read_bytes() == before


@pytest.mark.parametrize("clipboard", [False, True])
def test_new_text_and_clipboard(project: Path, monkeypatch, clipboard: bool):
    monkeypatch.setattr(cli, "_read_clipboard", lambda: SPEC_BLOCK)
    raw = "  plain requirements\n"
    args = ["--from-clipboard"] if clipboard else ["--spec", raw]
    succeeded(invoke("new", "task5", *args))
    assert TaskStore(project, "task5").spec_path.read_text(encoding="utf-8") == (
        SPEC if clipboard else raw
    )


@pytest.mark.parametrize(
    "args",
    [
        ["task5"],
        ["task5", "--spec", "text", "--from-clipboard"],
        ["task5", "--spec", "  "],
        ["task5", "--spec", "<!-- ANVIL:SPEC -->missing end"],
        ["../escape", "--spec", "text"],
        ["task5", "--spec-file", "missing.md"],
    ],
)
def test_invalid_new_input_does_not_create_task(project: Path, args):
    result = invoke("new", *args)
    assert result.exit_code != 0
    tasks = project / ".pipeline" / "tasks"
    assert not tasks.exists() or not list(tasks.iterdir())


def test_status_empty_all_and_single_task(project: Path):
    assert "暂无工单" in succeeded(invoke("status")).output
    task(
        project,
        "first",
        stage=TaskStage.PAUSED,
        current_round=2,
        current_step_index=3,
        total_invocations=7,
        total_cost_usd=1.25,
        pause_reason="Human approval declined",
    )
    task(project, "second")
    result = succeeded(invoke("status"))
    for value in ("first", "second", "PAUSED", "2 / 3", "7", "$1.2500", "Human approval"):
        assert value in result.output
    single = succeeded(invoke("status", "second"))
    assert "second" in single.output and "first" not in single.output
    assert invoke("status", "missing").exit_code != 0
    assert not (project / ".pipeline" / "tasks" / "missing").exists()


@pytest.mark.parametrize("use_checkpoint", [False, True])
def test_status_displays_tokens_with_thousands_separator(project: Path, use_checkpoint: bool):
    store = task(project, total_tokens=1_405_230)
    if use_checkpoint:
        checkpoint(store)
        store.save_state(store.load_state().model_copy(update={"total_tokens": 7}))
    result = succeeded(invoke("status", "task5"))
    assert "Tokens" in result.output
    assert "1,405,230" in result.output


@pytest.mark.parametrize("use_checkpoint", [False, True])
def test_status_legacy_state_defaults_tokens_to_zero(project: Path, use_checkpoint: bool):
    store = task(project, current_round=2, current_step_index=3, total_invocations=7)
    legacy = json.loads(store.state_path.read_text(encoding="utf-8"))
    del legacy["total_tokens"]
    store.state_path.write_text(json.dumps(legacy), encoding="utf-8")
    if use_checkpoint:
        path = store.task_dir / "engine_checkpoint.json"
        path.write_text(json.dumps({"state": legacy}), encoding="utf-8")
    result = succeeded(invoke("status", "task5"))
    assert "Tokens" in result.output
    row = next(line for line in result.output.splitlines() if "task5" in line)
    assert "│ 0 " in row


def test_status_uses_authoritative_checkpoint(project: Path):
    store = approved_task(project)
    checkpoint(store)
    store.save_state(store.load_state().model_copy(update={"stage": TaskStage.PAUSED}))
    result = succeeded(invoke("status", "task5"))
    assert "APPROVED" in result.output and "PAUSED" not in result.output


@pytest.mark.parametrize("live,core_ok", [(False, True), (True, True), (False, False)])
def test_doctor_statuses_and_exit_codes(monkeypatch, live: bool, core_ok: bool):
    check = AsyncMock(
        return_value=[
            DoctorCheckItem(name="git", ok=core_ok, detail="Git core"),
            DoctorCheckItem(name="python", ok=True, detail="Python available"),
            DoctorCheckItem(name="agy", ok=False, warning=True, detail="Optional CLI unavailable"),
        ]
    )
    monkeypatch.setattr(cli, "run_doctor", check)
    result = invoke("doctor", *(["--live"] if live else []))
    assert result.exit_code == (0 if core_ok else 1)
    assert "PASS" in result.output and "WARN" in result.output
    assert ("FAIL" in result.output) == (not core_ok)
    check.assert_awaited_once_with(check_live_cli=live)


@pytest.mark.parametrize("command,auto", [("run", True), ("resume", False)])
def test_run_and_resume_wire_engine_events_and_approval(project: Path, monkeypatch, command, auto):
    store = task(project)
    plan = store.task_dir / "rounds" / "r1" / "02_dev_prompts.md"
    atomic_write_text(plan, PLAN)
    engine = Mock()
    captured = {}
    log = Mock(wraps=cli._log_event)
    monkeypatch.setattr(cli, "_log_event", log)

    async def execute():
        assert await captured["approval_callback"](plan)
        await captured["event_bus"].emit(
            AnvilEvent(
                timestamp="2026-12-05T00:00:00Z",
                task_id="task5",
                event_type="stage_changed",
                payload={"stage": "DEVELOP"},
            )
        )
        return TaskState(task_id="task5", stage=TaskStage.APPROVED)

    engine.run = AsyncMock(side_effect=execute)
    engine.resume = AsyncMock(side_effect=execute)

    def factory(**kwargs):
        captured.update(kwargs)
        return engine

    constructor = Mock(side_effect=factory)
    monkeypatch.setattr(cli, "TaskEngine", constructor)
    result = succeeded(invoke(command, "task5", *(["--auto-approve"] if auto else []), input="y\n"))
    assert "stage_changed" in result.output and "APPROVED" in result.output
    assert captured["project_root"] == project and captured["task_id"] == "task5"
    getattr(engine, command).assert_awaited_once()
    getattr(engine, "resume" if command == "run" else "run").assert_not_awaited()
    # CLI subscriptions must not accumulate when multiple commands share a process.
    assert log.call_count == 1
    asyncio.run(
        captured["event_bus"].emit(
            AnvilEvent(
                timestamp="now",
                task_id="task5",
                event_type="after_exit",
                payload={},
            )
        )
    )
    assert log.call_count == 1


def test_run_bootstraps_native_spec_only_handoff(project: Path, monkeypatch):
    path = project / ".pipeline" / "tasks" / "native" / "01_req_spec.md"
    atomic_write_text(path, SPEC)
    engine = Mock(run=AsyncMock(return_value=TaskState(task_id="native", stage=TaskStage.PAUSED)))
    monkeypatch.setattr(cli, "TaskEngine", Mock(return_value=engine))
    succeeded(invoke("run", "native", "--auto-approve"))
    state = TaskStore(project, "native").load_state()
    assert state.stage == TaskStage.INIT and state.spec_sha256 == sha256_text(SPEC)
    engine.run.assert_awaited_once()


@pytest.mark.parametrize("retry", [False, True])
def test_human_approval_revalidates_and_retries_or_pauses(project: Path, monkeypatch, retry):
    store = task(project)
    plan = store.task_dir / "rounds" / "r1" / "02_dev_prompts.md"
    atomic_write_text(plan, "invalid plan")
    attempts = []

    def confirm(*args, **kwargs):
        attempts.append(1)
        if len(attempts) == 2 and retry:
            atomic_write_text(plan, PLAN)
        return len(attempts) == 1 or retry

    monkeypatch.setattr(cli.typer, "confirm", confirm)

    def factory(**kwargs):
        async def execute():
            approved = await kwargs["approval_callback"](plan)
            return TaskState(
                task_id="task5",
                stage=TaskStage.APPROVED if approved else TaskStage.PAUSED,
                pause_reason=None if approved else "Human approval declined",
            )

        return Mock(run=AsyncMock(side_effect=execute))

    monkeypatch.setattr(cli, "TaskEngine", factory)
    result = succeeded(invoke("run", "task5"))
    assert "02_dev_prompts.md" in result.output and "格式校验失败" in result.output
    assert ("APPROVED" if retry else "PAUSED") in result.output
    assert len(attempts) == 2


def test_abort_yes_updates_checkpoint_and_preserves_audit(project: Path, monkeypatch):
    store = approved_task(project)
    path = checkpoint(store)
    store.audit_path.write_text("audit history\n", encoding="utf-8")
    ops = Mock(
        current_branch=AsyncMock(return_value="anvil/task5"),
        _git=AsyncMock(side_effect=["anvil/task5", "baseline"]),
        abort_task=AsyncMock(),
    )
    monkeypatch.setattr(cli, "GitOps", Mock(return_value=ops))
    succeeded(invoke("abort", "task5", "--yes"))
    ops.abort_task.assert_awaited_once_with("main", "baseline", "anvil/task5")
    assert store.load_state().stage == TaskStage.ABORTED
    assert json.loads(path.read_text(encoding="utf-8"))["state"]["stage"] == "ABORTED"
    assert store.audit_path.read_text(encoding="utf-8") == "audit history\n"
    # Actual engine resume must respect the terminal state from its checkpoint.
    assert "ABORTED" in succeeded(invoke("resume", "task5")).output


def test_abort_decline_and_unstarted_task(project: Path, monkeypatch):
    store = task(project)
    constructor = Mock()
    monkeypatch.setattr(cli, "GitOps", constructor)
    succeeded(invoke("abort", "task5", input="n\n"))
    assert store.load_state().stage == TaskStage.INIT
    succeeded(invoke("abort", "task5", "--yes"))
    assert store.load_state().stage == TaskStage.ABORTED
    constructor.assert_not_called()


@pytest.mark.parametrize(
    "flags,squash", [([], True), (["--squash"], True), (["--no-squash"], False)]
)
def test_finish_squash_and_no_squash(project: Path, monkeypatch, flags, squash):
    store = approved_task(project)
    path = checkpoint(store)
    ops = Mock(
        current_branch=AsyncMock(return_value="anvil/task5"),
        is_clean=AsyncMock(return_value=True),
        head_commit=AsyncMock(return_value="reviewed"),
        finish_squash=AsyncMock(return_value="final-sha"),
    )
    monkeypatch.setattr(cli, "GitOps", Mock(return_value=ops))
    result = succeeded(invoke("finish", "task5", *flags, "--message", "feat: 完成需求"))
    assert "PR" in result.output
    if squash:
        ops.finish_squash.assert_awaited_once_with("baseline", "feat: 完成需求")
        assert store.load_state().last_safe_commit == "final-sha"
        assert (
            json.loads(path.read_text(encoding="utf-8"))["state"]["last_safe_commit"] == "final-sha"
        )
    else:
        ops.finish_squash.assert_not_awaited()
        assert store.load_state().last_safe_commit == "reviewed"


def test_finish_rejects_unapproved_task(project: Path, monkeypatch):
    task(project)
    constructor = Mock()
    monkeypatch.setattr(cli, "GitOps", constructor)
    result = invoke("finish", "task5")
    assert result.exit_code != 0 and "APPROVED" in result.output
    constructor.assert_not_called()


@pytest.mark.parametrize("condition", ["wrong_branch", "dirty_tree", "unreviewed_commit"])
def test_finish_rejects_changes_outside_reviewed_result(project: Path, monkeypatch, condition):
    store = approved_task(project)
    before = store.state_path.read_bytes()
    ops = Mock(
        current_branch=AsyncMock(
            return_value="main" if condition == "wrong_branch" else "anvil/task5"
        ),
        is_clean=AsyncMock(return_value=condition != "dirty_tree"),
        head_commit=AsyncMock(
            return_value="new-head" if condition == "unreviewed_commit" else "reviewed"
        ),
        finish_squash=AsyncMock(),
    )
    monkeypatch.setattr(cli, "GitOps", Mock(return_value=ops))
    assert invoke("finish", "task5").exit_code != 0
    ops.finish_squash.assert_not_awaited()
    assert store.state_path.read_bytes() == before


@pytest.mark.parametrize("condition", ["wrong_branch", "advanced_original"])
def test_abort_does_not_reset_unrelated_branch(project: Path, monkeypatch, condition):
    store = approved_task(project)
    before = store.state_path.read_bytes()
    ops = Mock(
        current_branch=AsyncMock(
            return_value="other" if condition == "wrong_branch" else "anvil/task5"
        ),
        _git=AsyncMock(side_effect=["anvil/task5", "advanced-original"]),
        abort_task=AsyncMock(),
    )
    monkeypatch.setattr(cli, "GitOps", Mock(return_value=ops))
    assert invoke("abort", "task5", "--yes").exit_code != 0
    ops.abort_task.assert_not_awaited()
    assert store.state_path.read_bytes() == before


@pytest.mark.parametrize("action", ["finish", "abort"])
def test_real_git_lifecycle_preserves_audit_and_original_branch(project: Path, action):
    store = task(project)
    base = git(project, "rev-parse", "HEAD")
    git(project, "checkout", "-b", "anvil/task5")
    for number in (2, 3):
        (project / "app.py").write_text(f"VALUE = {number}\n", encoding="utf-8")
        git(project, "add", "app.py")
        git(project, "commit", "-m", f"wip(dev): {number}")
    state = store.load_state().model_copy(
        update={
            "stage": TaskStage.APPROVED,
            "original_branch": "main",
            "task_branch": "anvil/task5",
            "base_commit": base,
            "last_safe_commit": git(project, "rev-parse", "HEAD"),
        }
    )
    store.save_state(state)
    checkpoint(store)
    store.audit_path.write_text("audit\n", encoding="utf-8")
    if action == "finish":
        succeeded(invoke("finish", "task5", "--message", "feat: final result"))
        assert git(project, "rev-list", "--count", f"{base}..HEAD") == "1"
        assert git(project, "log", "-1", "--format=%s") == "feat: final result"
        assert store.load_state().last_safe_commit == git(project, "rev-parse", "HEAD")
        assert (project / "app.py").read_text(encoding="utf-8") == "VALUE = 3\n"
    else:
        (project / "untracked.txt").write_text("task changes", encoding="utf-8")
        succeeded(invoke("abort", "task5", "--yes"))
        assert git(project, "branch", "--show-current") == "main"
        assert not git(project, "branch", "--list", "anvil/task5")
        assert not (project / "untracked.txt").exists()
        assert (project / "app.py").read_text(encoding="utf-8") == "VALUE = 1\n"
    assert git(project, "rev-parse", "main") == base
    assert git(project, "status", "--porcelain") == ""
    assert store.audit_path.read_text(encoding="utf-8") == "audit\n"
    assert ".pipeline" not in git(project, "ls-files")


def adapter_result(text: str, *, success: bool = True) -> AdapterResult:
    return AdapterResult(
        success=success,
        final_text=text,
        raw_stdout=text,
        raw_stderr="" if success else "offline",
        exit_code=0 if success else 1,
        duration_sec=0.01,
    )


@pytest.mark.parametrize("engine", ["codex", "agy"])
def test_chat_retains_history_is_readonly_and_shell_freezes_spec(
    project: Path, monkeypatch, engine
):
    adapter = Mock(
        run=AsyncMock(
            side_effect=[
                adapter_result("明确范围"),
                adapter_result("确认边界"),
                adapter_result(SPEC_BLOCK),
            ]
        )
    )
    factory = Mock(return_value=adapter)
    monkeypatch.setattr(cli, "get_adapter", factory)
    result = succeeded(
        invoke(
            "chat",
            "--engine",
            engine,
            "--task-id",
            "chat-task",
            input="目标是新功能\n边界已确认\n/start\nn\n",
        )
    )
    factory.assert_called_once_with(engine)
    calls = adapter.run.await_args_list
    assert len(calls) == 3
    assert all(call.kwargs["mode"] == AgentMode.READ_ONLY for call in calls)
    if engine == "codex":
        assert all(call.kwargs["cwd"] == project for call in calls)
    else:
        workspace = calls[0].kwargs["cwd"]
        assert workspace != project
        assert all(call.kwargs["cwd"] == workspace for call in calls)
        assert not workspace.exists()
    assert "目标是新功能" in calls[1].kwargs["prompt"]
    assert "明确范围" in calls[1].kwargs["prompt"]
    assert "边界已确认" in calls[2].kwargs["prompt"]
    store = TaskStore(project, "chat-task")
    assert store.spec_path.read_text(encoding="utf-8") == SPEC
    assert store.load_state().stage == TaskStage.INIT
    assert "anvil run chat-task" in result.output
    assert git(project, "status", "--porcelain") == ""


@pytest.mark.parametrize("ending", ["/quit\n", "/exit\n", ""])
def test_chat_exit_and_eof_do_not_create_files(repo: Path, monkeypatch, ending):
    adapter = Mock(run=AsyncMock(return_value=adapter_result("需求说明")))
    monkeypatch.setattr(cli, "get_adapter", Mock(return_value=adapter))
    succeeded(invoke("chat", input="讨论需求\n" + ending))
    assert not (repo / ".pipeline").exists()
    assert (repo / "app.py").read_text(encoding="utf-8") == "VALUE = 1\n"
    assert git(repo, "status", "--porcelain") == ""


def test_chat_start_retries_malformed_handoff_and_can_run_immediately(project: Path, monkeypatch):
    adapter = Mock(
        run=AsyncMock(
            side_effect=[
                adapter_result("offline", success=False),
                adapter_result("确认需求"),
                adapter_result("missing spec block"),
                adapter_result(SPEC_BLOCK),
            ]
        )
    )
    monkeypatch.setattr(cli, "get_adapter", Mock(return_value=adapter))
    engine = Mock(
        run=AsyncMock(return_value=TaskState(task_id="chat-task", stage=TaskStage.PAUSED))
    )
    constructor = Mock(return_value=engine)
    monkeypatch.setattr(cli, "TaskEngine", constructor)
    result = succeeded(
        invoke(
            "chat",
            "--task-id",
            "chat-task",
            input="/start\n最初请求\n最终确认\n/start\n/start\ny\n",
        )
    )
    assert "请先描述" in result.output and "Agent 调用失败" in result.output
    assert "交接格式错误" in result.output
    assert TaskStore(project, "chat-task").spec_path.read_text(encoding="utf-8") == SPEC
    engine.run.assert_awaited_once()
    # Immediate run still offers the normal Stage 1 human approval gate.
    plan = project / ".pipeline" / "tasks" / "chat-task" / "02_dev_prompts.md"
    atomic_write_text(plan, PLAN)
    monkeypatch.setattr(cli.typer, "confirm", lambda *args, **kwargs: False)
    assert not asyncio.run(constructor.call_args.kwargs["approval_callback"](plan))


def test_chat_rejects_invalid_engine_and_preserves_existing_task(project: Path, monkeypatch):
    store = task(project)
    factory = Mock()
    monkeypatch.setattr(cli, "get_adapter", factory)
    assert invoke("chat", "--engine", "unknown").exit_code != 0
    assert invoke("chat", "--task-id", "task5", input="/quit\n").exit_code != 0
    factory.assert_not_called()
    assert store.spec_path.read_text(encoding="utf-8") == SPEC


def test_agy_chat_uses_isolated_snapshot_including_human_edits(repo: Path, monkeypatch):
    (repo / "app.py").write_text("HUMAN_EDIT = True\n", encoding="utf-8")
    (repo / "new.txt").write_text("human untracked file", encoding="utf-8")
    workspaces = []

    async def agent(**kwargs):
        cwd = kwargs["cwd"]
        workspaces.append(cwd)
        assert cwd != repo
        assert (cwd / "app.py").read_text(encoding="utf-8") == "HUMAN_EDIT = True\n"
        assert (cwd / "new.txt").read_text(encoding="utf-8") == "human untracked file"
        (cwd / "app.py").write_text("agent tried to write\n", encoding="utf-8")
        (cwd / "new.txt").unlink()
        return adapter_result("确认需求")

    monkeypatch.setattr(
        cli, "get_adapter", Mock(return_value=Mock(run=AsyncMock(side_effect=agent)))
    )
    succeeded(invoke("chat", "--engine", "agy", input="讨论需求\n/quit\n"))
    assert (repo / "app.py").read_text(encoding="utf-8") == "HUMAN_EDIT = True\n"
    assert (repo / "new.txt").read_text(encoding="utf-8") == "human untracked file"
    assert not (repo / ".pipeline").exists()
    assert workspaces and not workspaces[0].exists()


@pytest.mark.parametrize(
    "platform,command",
    [
        ("win32", "powershell"),
        ("darwin", "pbpaste"),
        ("linux", "wl-paste"),
    ],
)
def test_clipboard_backends_return_unicode_without_shell(monkeypatch, platform, command):
    monkeypatch.setattr(cli.sys, "platform", platform)
    monkeypatch.setattr(cli.shutil, "which", lambda name: name if name == command else None)
    process = Mock(return_value=Mock(stdout=SPEC_BLOCK))
    monkeypatch.setattr(cli.subprocess, "run", process)
    assert cli._read_clipboard() == SPEC_BLOCK
    assert process.call_args.args[0][0] == command
    assert not process.call_args.kwargs.get("shell", False)


def test_handoff_template_contains_fences_and_handoff_instructions():
    path = Path(__file__).resolve().parents[1] / "templates" / "anvil-handoff.md"
    text = path.read_text(encoding="utf-8")
    for required in (
        "/anvil-handoff",
        "task_YYYYMMDD_HHMM",
        ".pipeline/tasks/<task_id>/01_req_spec.md",
        "<!-- ANVIL:SPEC -->",
        "<!-- ANVIL:END_SPEC -->",
        "anvil run <task_id>",
        "anvil new <task_id> --from-clipboard && anvil run <task_id>",
        "业务目标",
        "边界条件",
        "非目标",
        "验收标准",
        "纯只读",
        "被推翻",
    ):
        assert required in text

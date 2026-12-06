"""Phase 2 tests for the global project registry, single-project task queue, and CLI commands."""

import json
import ntpath
import os
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from filelock import FileLock, Timeout
from pydantic import ValidationError
from typer.testing import CliRunner

from anvil import cli, models, queue, registry
from anvil.models import (
    ProjectEntry,
    ProjectRegistryData,
    QueueItem,
    TaskQueueData,
    TaskStage,
    TaskState,
    validate_project_id,
)
from anvil.queue import TaskQueue
from anvil.registry import ProjectRegistry, resolve_anvil_home
from anvil.storage import ProjectLock, ProjectLockError, TaskStore, atomic_write_text

runner = CliRunner()


def invoke(*args: str):
    return runner.invoke(cli.app, list(args), terminal_width=240)


def succeeded(result):
    assert result.exit_code == 0, f"{result.output}\n{result.exception!r}"
    return result


@pytest.fixture
def anvil_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    home = tmp_path / "anvil_home"
    monkeypatch.setenv("ANVIL_HOME", str(home))
    return home


def test_resolve_anvil_home_precedence(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_user_home = tmp_path / "user_home"
    monkeypatch.setattr(Path, "home", lambda: fake_user_home)

    monkeypatch.delenv("ANVIL_HOME", raising=False)
    assert resolve_anvil_home() == (fake_user_home / ".anvil").resolve()

    monkeypatch.setenv("ANVIL_HOME", "   \t ")
    assert resolve_anvil_home() == (fake_user_home / ".anvil").resolve()

    env_dir = tmp_path / "env_anvil"
    monkeypatch.setenv("ANVIL_HOME", f"  {env_dir}  ")
    assert resolve_anvil_home() == env_dir.resolve()

    explicit_dir = tmp_path / "explicit_anvil"
    assert resolve_anvil_home(explicit_dir) == explicit_dir.resolve()


def test_models_reexports_and_valid_project_ids() -> None:
    assert registry.ProjectEntry is models.ProjectEntry
    assert registry.ProjectRegistryData is models.ProjectRegistryData
    assert registry.validate_project_id is models.validate_project_id

    for valid_id in ("anvil", "my-project_1", "v1.2.3", "项目A"):
        assert validate_project_id(valid_id) == valid_id
        entry = ProjectEntry(
            project_id=valid_id,
            path="/tmp/example",
            registered_at="2026-12-05T00:00:00+00:00",
        )
        assert entry.project_id == valid_id

    with pytest.raises(ValidationError):
        ProjectEntry(
            project_id="ok",
            path="/tmp/example",
            registered_at="2026-12-05T00:00:00+00:00",
            unexpected="boom",
        )


@pytest.mark.parametrize(
    "invalid_id",
    [
        "",
        "   ",
        "has space",
        "has\ttab",
        "has\nnewline",
        ".",
        "..",
        "a/b",
        "a\\b",
        "../outside",
        "a:b",
        "a<b",
        "a>b",
        'a"b',
        "a|b",
        "a?b",
        "a*b",
        "bad\x00id",
        "bad\x1fid",
        "trailing.",
        "trailing ",
        "CON",
        "con.txt",
        "PRN",
        "AUX",
        "NUL",
        "COM1",
        "com9",
        "LPT1",
        "lpt9.json",
    ],
)
def test_validate_project_id_rejects_invalid_values(invalid_id: str) -> None:
    with pytest.raises(ValueError, match="project_id"):
        validate_project_id(invalid_id)
    with pytest.raises(ValidationError):
        ProjectEntry(
            project_id=invalid_id,
            path="/tmp/example",
            registered_at="2026-12-05T00:00:00+00:00",
        )


def test_registry_list_empty_does_not_create_registry_json(anvil_home: Path) -> None:
    reg = ProjectRegistry()
    assert reg.anvil_home == anvil_home.resolve()
    assert reg.list_all() == []
    assert not reg.registry_path.exists()


def test_registry_add_get_list_and_remove_preserves_disk_files(
    tmp_path: Path, anvil_home: Path
) -> None:
    zeta = tmp_path / "zeta"
    alpha = tmp_path / "alpha"
    zeta.mkdir()
    alpha.mkdir()
    marker = alpha / "README.md"
    marker.write_text("keep me\n", encoding="utf-8")

    reg = ProjectRegistry()
    zeta_entry = reg.add(zeta)
    alpha_entry = reg.add(alpha, project_id="custom-alpha")

    assert zeta_entry.project_id == "zeta"
    assert zeta_entry.path == str(zeta.resolve())
    assert datetime.fromisoformat(zeta_entry.registered_at).tzinfo is not None

    assert alpha_entry.project_id == "custom-alpha"
    assert alpha_entry.path == str(alpha.resolve())

    assert reg.registry_path.is_file()
    raw_text = reg.registry_path.read_text(encoding="utf-8")
    assert raw_text.endswith("\n")
    parsed = ProjectRegistryData.model_validate_json(raw_text)
    assert set(parsed.projects) == {"custom-alpha", "zeta"}
    assert not list(anvil_home.glob("*.tmp"))

    assert reg.get("zeta") == zeta_entry
    assert reg.get("custom-alpha") == alpha_entry
    with pytest.raises(ValueError, match="not registered"):
        reg.get("missing")

    assert [item.project_id for item in reg.list_all()] == ["custom-alpha", "zeta"]

    removed = reg.remove("custom-alpha")
    assert removed == alpha_entry
    assert [item.project_id for item in reg.list_all()] == ["zeta"]
    assert alpha.is_dir()
    assert marker.read_text(encoding="utf-8") == "keep me\n"

    with pytest.raises(ValueError, match="not registered"):
        reg.remove("custom-alpha")


def test_registry_add_validation_and_deduplication(
    tmp_path: Path, anvil_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reg = ProjectRegistry()

    with pytest.raises(ValueError, match="does not exist"):
        reg.add(tmp_path / "missing_dir")

    file_path = tmp_path / "not_a_dir.txt"
    file_path.write_text("hello", encoding="utf-8")
    with pytest.raises(ValueError, match="not a directory"):
        reg.add(file_path)

    spaced_dir = tmp_path / "dir with spaces"
    spaced_dir.mkdir()
    with pytest.raises(ValueError, match="project_id"):
        reg.add(spaced_dir)
    for bad_id in ("", "   ", "../bad", "CON"):
        with pytest.raises(ValueError, match="project_id"):
            reg.add(spaced_dir, project_id=bad_id)

    anchor = Path(tmp_path.anchor)
    if anchor.exists() and anchor.is_dir() and anchor.name == "":
        with pytest.raises(ValueError, match="project_id"):
            reg.add(anchor)

    proj_a = tmp_path / "proj_a"
    proj_b = tmp_path / "proj_b"
    (proj_a / "nested").mkdir(parents=True)
    proj_b.mkdir()

    reg.add(proj_a, project_id="alpha")

    with pytest.raises(ValueError, match="already registered"):
        reg.add(proj_b, project_id="alpha")

    with pytest.raises(ValueError, match="already registered"):
        reg.add(proj_a, project_id="alpha-2")

    with pytest.raises(ValueError, match="already registered"):
        reg.add(proj_a / "nested" / "..", project_id="alpha-dotted")

    monkeypatch.chdir(tmp_path)
    with pytest.raises(ValueError, match="already registered"):
        reg.add(Path("proj_a"), project_id="alpha-relative")

    if sys.platform == "win32":
        with pytest.raises(ValueError, match="already registered"):
            reg.add(Path(str(proj_a).upper()), project_id="alpha-upper")

    # Verify Windows case-insensitive path deduplication across platforms via normcase.
    stored = json.loads(reg.registry_path.read_text(encoding="utf-8"))
    stored["projects"]["alpha"]["path"] = str(proj_a.resolve()).swapcase()
    reg.registry_path.write_text(json.dumps(stored, indent=2) + "\n", encoding="utf-8")
    monkeypatch.setattr(registry.os.path, "normcase", ntpath.normcase)
    with pytest.raises(ValueError, match="already registered"):
        reg.add(proj_a, project_id="alpha-case-dup")


def test_registry_resolve_project(
    tmp_path: Path, anvil_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    proj_a = tmp_path / "proj_a"
    proj_b = tmp_path / "proj_b"
    proj_a.mkdir()
    proj_b.mkdir()
    plain_file = tmp_path / "plain.txt"
    plain_file.write_text("file", encoding="utf-8")

    reg = ProjectRegistry()
    reg.add(proj_a, project_id="alpha")

    # Resolve by registered project_id
    assert reg.resolve_project("alpha") == proj_a.resolve()
    assert reg.resolve_project(Path("alpha")) == proj_a.resolve()

    # Resolve by local absolute and relative directory paths
    assert reg.resolve_project(proj_b) == proj_b.resolve()
    assert reg.resolve_project(str(proj_b)) == proj_b.resolve()
    monkeypatch.chdir(proj_b)
    assert reg.resolve_project(".") == proj_b.resolve()
    assert reg.resolve_project("..") == tmp_path.resolve()
    assert reg.resolve_project("../proj_a") == proj_a.resolve()

    # Reject empty / whitespace inputs (must not implicitly resolve to cwd)
    for blank in ("", "   ", "\t\n"):
        with pytest.raises(ValueError, match="empty"):
            reg.resolve_project(blank)

    # Reject unknown IDs, missing paths, and files
    with pytest.raises(ValueError):
        reg.resolve_project("unknown-project")
    with pytest.raises(ValueError):
        reg.resolve_project(tmp_path / "does_not_exist")
    with pytest.raises(ValueError):
        reg.resolve_project(plain_file)

    # Reject registered project whose directory has been removed
    shutil.rmtree(proj_a)
    with pytest.raises(ValueError, match="does not exist"):
        reg.resolve_project("alpha")


def test_registry_uses_file_lock(anvil_home: Path) -> None:
    reg = ProjectRegistry(anvil_home=anvil_home, lock_timeout=0)
    reg.lock_path.parent.mkdir(parents=True, exist_ok=True)
    external_lock = FileLock(reg.lock_path, timeout=0)
    with external_lock:
        with pytest.raises(Timeout):
            reg.list_all()
    assert reg.list_all() == []


def test_cli_project_add_list_remove(
    tmp_path: Path, anvil_home: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    empty = succeeded(invoke("project", "list"))
    assert "暂无已注册项目" in empty.output
    assert not (anvil_home / "projects_registry.json").exists()

    proj_a = tmp_path / "service-a"
    proj_b = tmp_path / "service-b"
    proj_c = tmp_path / "service-c"
    for directory in (proj_a, proj_b, proj_c):
        directory.mkdir()
    keep_file = proj_a / "main.py"
    keep_file.write_text("print('ok')\n", encoding="utf-8")

    add_a = succeeded(invoke("project", "add", str(proj_a)))
    assert "service-a" in add_a.output

    add_b = succeeded(invoke("project", "add", str(proj_b), "--id", "beta"))
    assert "beta" in add_b.output

    monkeypatch.chdir(proj_c)
    add_c = succeeded(invoke("project", "add"))
    assert "service-c" in add_c.output

    dup = invoke("project", "add", str(proj_a))
    assert dup.exit_code != 0

    bad_id = invoke("project", "add", str(tmp_path), "--id", "bad/id")
    assert bad_id.exit_code != 0

    shutil.rmtree(proj_b)
    listed = succeeded(invoke("project", "list"))
    for token in ("Project ID", "Path", "Exists", "beta", "service-a", "service-c", "YES", "NO"):
        assert token in listed.output

    removed_b = succeeded(invoke("project", "remove", "beta"))
    assert "beta" in removed_b.output

    removed_a = succeeded(invoke("project", "remove", "service-a"))
    assert "service-a" in removed_a.output
    assert proj_a.is_dir()
    assert keep_file.read_text(encoding="utf-8") == "print('ok')\n"

    missing_remove = invoke("project", "remove", "nonexistent")
    assert missing_remove.exit_code != 0


PLAN = "<!-- ANVIL:STEP id=1 parallel=false -->\n实现队列需求\n<!-- ANVIL:END_STEP -->"
SPEC = "# 业务目标\n实现队列测试工单。\n\n## 验收标准\n覆盖单项目队列全流程。"


def _git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args],
        cwd=root,
        check=True,
        capture_output=True,
        encoding="utf-8",
        timeout=15,
    ).stdout.strip()


@pytest.fixture
def git_project(tmp_path: Path, anvil_home: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("USERPROFILE", str(tmp_path / "home"))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    root = tmp_path / "demo_repo"
    root.mkdir()
    _git(root, "init", "-b", "main")
    for key, value in (
        ("user.name", "Anvil Queue Tests"),
        ("user.email", "anvil@example.invalid"),
        ("core.autocrlf", "false"),
        ("core.hooksPath", str(root / ".git" / "disabled-hooks")),
        ("commit.gpgsign", "false"),
    ):
        _git(root, "config", key, value)
    (root / "app.py").write_text("VALUE = 1\n", encoding="utf-8")
    _git(root, "add", ".")
    _git(root, "commit", "-m", "baseline")
    succeeded(invoke("init-project", "--path", str(root)))
    return root


def _seed_task_dir(
    project_root: Path, task_id: str, *, with_spec: bool = True, with_state: bool = False
) -> Path:
    task_dir = project_root / ".pipeline" / "tasks" / task_id
    task_dir.mkdir(parents=True, exist_ok=True)
    if with_spec:
        (task_dir / "01_req_spec.md").write_text(SPEC, encoding="utf-8")
    if with_state:
        state = TaskState(task_id=task_id, stage=TaskStage.INIT)
        (task_dir / "state.json").write_text(
            state.model_dump_json(indent=2) + "\n", encoding="utf-8"
        )
    return task_dir


def _create_cli_task(project_root: Path, task_id: str) -> TaskStore:
    succeeded(invoke("new", task_id, "--spec", SPEC, "--project", str(project_root)))
    return TaskStore(project_root, task_id)


def test_queue_models_reexports_and_validation() -> None:
    assert queue.QueueItem is models.QueueItem
    assert queue.TaskQueueData is models.TaskQueueData
    assert queue.QueueStatus is models.QueueStatus

    item = QueueItem(task_id="task_1", enqueued_at="2026-12-05T00:00:00+00:00")
    assert item.status == "PENDING"
    assert TaskQueueData().items == []

    with pytest.raises(ValidationError):
        QueueItem(task_id="", enqueued_at="2026-12-05T00:00:00+00:00")
    with pytest.raises(ValidationError):
        QueueItem(task_id="task_1", enqueued_at="2026-12-05T00:00:00+00:00", status="INVALID")
    with pytest.raises(ValidationError):
        QueueItem(
            task_id="task_1",
            enqueued_at="2026-12-05T00:00:00+00:00",
            unexpected="boom",
        )


def test_queue_empty_operations_do_not_create_queue_json(tmp_path: Path) -> None:
    proj = tmp_path / "empty_proj"
    proj.mkdir()
    tq = TaskQueue(proj)

    assert tq.project_root == proj.resolve()
    assert tq.queue_path == proj.resolve() / ".pipeline" / "queue.json"
    assert tq.list_items() == []
    assert tq.dequeue_next() is None
    assert tq.clear_finished() == 0
    assert not tq.queue_path.exists()


def test_queue_enqueue_validates_task_directory_and_files(tmp_path: Path) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    tq = TaskQueue(proj)

    with pytest.raises(ValueError, match="does not exist"):
        tq.enqueue("missing_task")

    _seed_task_dir(proj, "empty_dir", with_spec=False, with_state=False)
    with pytest.raises(ValueError, match="01_req_spec.md"):
        tq.enqueue("empty_dir")

    _seed_task_dir(proj, "spec_only", with_spec=True, with_state=False)
    _seed_task_dir(proj, "state_only", with_spec=False, with_state=True)

    item_spec = tq.enqueue("spec_only")
    item_state = tq.enqueue("state_only")

    assert item_spec.task_id == "spec_only"
    assert item_spec.status == "PENDING"
    assert datetime.fromisoformat(item_spec.enqueued_at).tzinfo is not None
    assert item_state.task_id == "state_only"
    assert item_state.status == "PENDING"

    raw_text = tq.queue_path.read_text(encoding="utf-8")
    assert raw_text.endswith("\n")
    parsed = TaskQueueData.model_validate_json(raw_text)
    assert [item.task_id for item in parsed.items] == ["spec_only", "state_only"]
    assert not list((proj / ".pipeline").glob("*.tmp"))


@pytest.mark.parametrize(
    "invalid_task_id",
    [
        "",
        "   ",
        ".",
        "..",
        "../escape",
        "a/b",
        "a\\b",
        "trailing.",
        "trailing ",
        "a:b",
        "CON",
        "nul.txt",
        "COM1",
        "bad\x00id",
    ],
)
def test_queue_rejects_invalid_task_ids(tmp_path: Path, invalid_task_id: str) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    tq = TaskQueue(proj)

    with pytest.raises(ValueError):
        tq.enqueue(invalid_task_id)
    with pytest.raises(ValueError):
        tq.mark_status(invalid_task_id, "DONE")
    with pytest.raises(ValueError):
        tq.remove(invalid_task_id)


def test_queue_deduplication_and_requeue_after_terminal_status(tmp_path: Path) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    _seed_task_dir(proj, "task_1")
    tq = TaskQueue(proj)

    first = tq.enqueue("task_1")
    assert first.status == "PENDING"

    with pytest.raises(ValueError, match="already active"):
        tq.enqueue("task_1")

    running = tq.dequeue_next()
    assert running is not None and running.status == "RUNNING"
    with pytest.raises(ValueError, match="already active"):
        tq.enqueue("task_1")

    paused = tq.mark_status("task_1", "PAUSED")
    assert paused.status == "PAUSED"
    with pytest.raises(ValueError, match="already active"):
        tq.enqueue("task_1")

    done = tq.mark_status("task_1", "DONE")
    assert done.status == "DONE"

    second = tq.enqueue("task_1")
    assert second.status == "PENDING"
    assert [(i.task_id, i.status) for i in tq.list_items()] == [
        ("task_1", "DONE"),
        ("task_1", "PENDING"),
    ]

    second_running = tq.dequeue_next()
    assert second_running is not None and second_running.status == "RUNNING"
    failed = tq.mark_status("task_1", "FAILED")
    assert failed.status == "FAILED"
    assert [(i.task_id, i.status) for i in tq.list_items()] == [
        ("task_1", "DONE"),
        ("task_1", "FAILED"),
    ]

    third = tq.enqueue("task_1")
    assert third.status == "PENDING"
    assert [(i.task_id, i.status) for i in tq.list_items()] == [
        ("task_1", "DONE"),
        ("task_1", "FAILED"),
        ("task_1", "PENDING"),
    ]


def test_queue_fifo_dequeue_and_exhaustion(tmp_path: Path) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    for name in ("t1", "t2", "t3"):
        _seed_task_dir(proj, name)
    tq = TaskQueue(proj)
    for name in ("t1", "t2", "t3"):
        tq.enqueue(name)

    first = tq.dequeue_next()
    second = tq.dequeue_next()
    third = tq.dequeue_next()
    assert first is not None and (first.task_id, first.status) == ("t1", "RUNNING")
    assert second is not None and (second.task_id, second.status) == ("t2", "RUNNING")
    assert third is not None and (third.task_id, third.status) == ("t3", "RUNNING")

    snapshot = tq.queue_path.read_bytes()
    assert tq.dequeue_next() is None
    assert tq.queue_path.read_bytes() == snapshot


def test_queue_mark_status_remove_and_clear_finished(tmp_path: Path) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    for name in ("t1", "t2", "t3", "t4", "t5"):
        _seed_task_dir(proj, name)
    tq = TaskQueue(proj)

    tq.enqueue("t1")
    tq.mark_status("t1", "DONE")
    tq.enqueue("t1")  # second active PENDING entry for t1

    before_invalid = tq.queue_path.read_bytes()
    with pytest.raises(ValidationError):
        tq.mark_status("t1", "NOT_A_STATUS")  # type: ignore[arg-type]
    assert tq.queue_path.read_bytes() == before_invalid

    # mark_status prefers the active entry over the earlier DONE entry.
    updated = tq.mark_status("t1", "PAUSED")
    assert updated.status == "PAUSED"
    assert [(i.task_id, i.status) for i in tq.list_items()] == [
        ("t1", "DONE"),
        ("t1", "PAUSED"),
    ]

    # remove prefers the active entry first, then falls back to the last historical record.
    removed_active = tq.remove("t1")
    assert removed_active.status == "PAUSED"
    assert [(i.task_id, i.status) for i in tq.list_items()] == [("t1", "DONE")]

    updated_hist = tq.mark_status("t1", "FAILED")
    assert updated_hist.status == "FAILED"
    removed_hist = tq.remove("t1")
    assert removed_hist.status == "FAILED"

    with pytest.raises(ValueError, match="not in queue"):
        tq.remove("t1")
    with pytest.raises(ValueError, match="not in queue"):
        tq.mark_status("t1", "DONE")

    # Populate all five statuses and verify clear_finished keeps only active items.
    for name in ("t1", "t2", "t3", "t4", "t5"):
        tq.enqueue(name)
    tq.mark_status("t1", "DONE")
    tq.mark_status("t2", "RUNNING")
    tq.mark_status("t3", "FAILED")
    tq.mark_status("t4", "PAUSED")
    # t5 remains PENDING

    assert tq.clear_finished() == 2
    assert [(i.task_id, i.status) for i in tq.list_items()] == [
        ("t2", "RUNNING"),
        ("t4", "PAUSED"),
        ("t5", "PENDING"),
    ]
    assert tq.clear_finished() == 0


def test_queue_respects_project_lock(tmp_path: Path) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    _seed_task_dir(proj, "t1")
    tq = TaskQueue(proj)

    with ProjectLock(proj):
        with pytest.raises(ProjectLockError):
            tq.list_items()
        with pytest.raises(ProjectLockError):
            tq.enqueue("t1")

    assert tq.enqueue("t1").status == "PENDING"


def test_cli_queue_add_list_remove_with_project_id_and_path(git_project: Path) -> None:
    succeeded(invoke("project", "add", str(git_project), "--id", "demo"))

    empty_list = succeeded(invoke("queue", "list", "--project", "demo"))
    assert "为空" in empty_list.output
    assert not TaskQueue(git_project).queue_path.exists()

    empty_run = succeeded(invoke("queue", "run", "--project", "demo"))
    assert "PENDING" in empty_run.output

    _create_cli_task(git_project, "task_a")
    _create_cli_task(git_project, "task_b")

    added_a = succeeded(invoke("queue", "add", "task_a", "--project", "demo"))
    assert "task_a" in added_a.output
    added_b = succeeded(invoke("queue", "add", "task_b", "--project", str(git_project)))
    assert "task_b" in added_b.output

    dup = invoke("queue", "add", "task_a", "--project", "demo")
    assert dup.exit_code != 0

    missing_task = invoke("queue", "add", "does_not_exist", "--project", "demo")
    assert missing_task.exit_code != 0

    listed = succeeded(invoke("queue", "list", "--project", "demo"))
    for token in ("Task ID", "Status", "Enqueued At", "task_a", "task_b", "PENDING"):
        assert token in listed.output

    removed = succeeded(invoke("queue", "remove", "task_b", "--project", str(git_project)))
    assert "task_b" in removed.output
    assert [(i.task_id, i.status) for i in TaskQueue(git_project).list_items()] == [
        ("task_a", "PENDING")
    ]

    missing_remove = invoke("queue", "remove", "task_b", "--project", "demo")
    assert missing_remove.exit_code != 0

    unknown_proj = invoke("queue", "list", "--project", "unknown-project-id")
    assert unknown_proj.exit_code != 0


def test_cli_queue_run_serial_approved_with_project_id(
    git_project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    succeeded(invoke("project", "add", str(git_project), "--id", "demo"))
    for name in ("task_1", "task_2", "task_3"):
        _create_cli_task(git_project, name)
        succeeded(invoke("queue", "add", name, "--project", "demo"))

    executed: list[str] = []

    def factory(**kwargs):
        assert kwargs["project_root"] == git_project.resolve()
        task_id = kwargs["task_id"]

        async def run_engine():
            # ProjectLock must not be held across TaskEngine.run() (Windows deadlock guard).
            with ProjectLock(git_project):
                pass
            executed.append(task_id)
            return TaskState(task_id=task_id, stage=TaskStage.APPROVED)

        return Mock(run=AsyncMock(side_effect=run_engine))

    monkeypatch.setattr(cli, "TaskEngine", factory)

    result = succeeded(invoke("queue", "run", "--project", "demo", "--auto-approve"))
    assert executed == ["task_1", "task_2", "task_3"]
    assert "共处理 3 个工单" in result.output
    assert [(i.task_id, i.status) for i in TaskQueue(git_project).list_items()] == [
        ("task_1", "DONE"),
        ("task_2", "DONE"),
        ("task_3", "DONE"),
    ]


def test_cli_queue_run_stops_on_paused_and_preserves_pending(
    git_project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("task_1", "task_2", "task_3"):
        _create_cli_task(git_project, name)
        succeeded(invoke("queue", "add", name, "--project", str(git_project)))

    executed: list[str] = []

    def factory(**kwargs):
        task_id = kwargs["task_id"]

        async def run_engine():
            executed.append(task_id)
            if task_id == "task_1":
                return TaskState(task_id=task_id, stage=TaskStage.APPROVED)
            if task_id == "task_2":
                return TaskState(
                    task_id=task_id,
                    stage=TaskStage.PAUSED,
                    pause_reason="等待人工介入审核",
                )
            raise AssertionError("task_3 must not execute after PAUSED")

        return Mock(run=AsyncMock(side_effect=run_engine))

    monkeypatch.setattr(cli, "TaskEngine", factory)

    result = succeeded(invoke("queue", "run", "--project", str(git_project)))
    assert executed == ["task_1", "task_2"]
    assert "PAUSED" in result.output
    assert "人工介入" in result.output
    assert [(i.task_id, i.status) for i in TaskQueue(git_project).list_items()] == [
        ("task_1", "DONE"),
        ("task_2", "PAUSED"),
        ("task_3", "PENDING"),
    ]


def test_cli_queue_run_marks_failed_on_exception_and_unexpected_stage(
    git_project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("task_1", "task_2", "task_3"):
        _create_cli_task(git_project, name)
    succeeded(invoke("queue", "add", "task_1", "--project", str(git_project)))
    succeeded(invoke("queue", "add", "task_2", "--project", str(git_project)))

    executed: list[str] = []

    def factory_error(**kwargs):
        task_id = kwargs["task_id"]

        async def run_engine():
            executed.append(task_id)
            raise ValueError("engine exploded")

        return Mock(run=AsyncMock(side_effect=run_engine))

    monkeypatch.setattr(cli, "TaskEngine", factory_error)

    failed_result = invoke("queue", "run", "--project", str(git_project))
    assert failed_result.exit_code != 0
    assert "engine exploded" in failed_result.output
    assert executed == ["task_1"]
    assert [(i.task_id, i.status) for i in TaskQueue(git_project).list_items()] == [
        ("task_1", "FAILED"),
        ("task_2", "PENDING"),
    ]

    succeeded(invoke("queue", "add", "task_3", "--project", str(git_project)))

    def factory_aborted(**kwargs):
        task_id = kwargs["task_id"]

        async def run_engine():
            executed.append(task_id)
            return TaskState(task_id=task_id, stage=TaskStage.ABORTED)

        return Mock(run=AsyncMock(side_effect=run_engine))

    monkeypatch.setattr(cli, "TaskEngine", factory_aborted)

    aborted_result = invoke("queue", "run", "--project", str(git_project))
    assert aborted_result.exit_code != 0
    assert "ABORTED" in aborted_result.output
    assert executed == ["task_1", "task_2"]
    assert [(i.task_id, i.status) for i in TaskQueue(git_project).list_items()] == [
        ("task_1", "FAILED"),
        ("task_2", "FAILED"),
        ("task_3", "PENDING"),
    ]


@pytest.mark.parametrize("auto_approve", [True, False])
def test_cli_queue_run_passes_auto_approve_to_approval_callback(
    git_project: Path, monkeypatch: pytest.MonkeyPatch, auto_approve: bool
) -> None:
    store = _create_cli_task(git_project, "task_approval")
    plan_path = store.task_dir / "rounds" / "r1" / "02_dev_prompts.md"
    atomic_write_text(plan_path, PLAN)
    succeeded(invoke("queue", "add", "task_approval", "--project", str(git_project)))

    confirm_mock = Mock(return_value=False)
    monkeypatch.setattr(cli.typer, "confirm", confirm_mock)

    def factory(**kwargs):
        async def run_engine():
            approved = await kwargs["approval_callback"](plan_path)
            return TaskState(
                task_id=kwargs["task_id"],
                stage=TaskStage.APPROVED if approved else TaskStage.PAUSED,
                pause_reason=None if approved else "Human approval declined",
            )

        return Mock(run=AsyncMock(side_effect=run_engine))

    monkeypatch.setattr(cli, "TaskEngine", factory)

    args = ["queue", "run", "--project", str(git_project)]
    if auto_approve:
        args.append("--auto-approve")
    succeeded(invoke(*args))

    if auto_approve:
        confirm_mock.assert_not_called()
        assert [(i.task_id, i.status) for i in TaskQueue(git_project).list_items()] == [
            ("task_approval", "DONE")
        ]
    else:
        confirm_mock.assert_called_once()
        assert [(i.task_id, i.status) for i in TaskQueue(git_project).list_items()] == [
            ("task_approval", "PAUSED")
        ]


def test_finish_syncs_paused_queue_item_to_done(git_project: Path) -> None:
    store = _create_cli_task(git_project, "task_sync_finish")
    tq = TaskQueue(git_project)
    tq.enqueue("task_sync_finish")
    tq.mark_status("task_sync_finish", "PAUSED")

    base = _git(git_project, "rev-parse", "HEAD")
    _git(git_project, "checkout", "-b", "anvil/task_sync_finish")
    (git_project / "app.py").write_text("VALUE = 2\n", encoding="utf-8")
    _git(git_project, "add", "app.py")
    _git(git_project, "commit", "-m", "wip(dev): r1 step 1")
    head = _git(git_project, "rev-parse", "HEAD")

    store.save_state(
        TaskState(
            task_id="task_sync_finish",
            stage=TaskStage.APPROVED,
            original_branch="main",
            task_branch="anvil/task_sync_finish",
            base_commit=base,
            last_safe_commit=head,
        )
    )

    succeeded(invoke("finish", "task_sync_finish", "--project", str(git_project), "--squash"))
    assert [(i.task_id, i.status) for i in TaskQueue(git_project).list_items()] == [
        ("task_sync_finish", "DONE")
    ]

"""QA tests for ProjectRegistry and TaskQueue edge cases, persistence, and corruption handling."""

import json
import shutil
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import ValidationError
from typer.testing import CliRunner

from anvil import cli
from anvil.config import init_default_project_config
from anvil.models import (
    ProjectRegistryData,
    QueueItem,
    TaskQueueData,
    TaskStage,
    TaskState,
)
from anvil.queue import TaskQueue
from anvil.registry import ProjectRegistry
from anvil.storage import ProjectLock, TaskStore, sha256_text

runner = CliRunner()


def invoke(*args: str):
    return runner.invoke(cli.app, list(args), terminal_width=240)


@pytest.fixture
def isolated_anvil_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    # Never read or write the developer's real ~/.anvil directory in tests.
    fake_user_home = tmp_path / "user_home"
    monkeypatch.setattr(Path, "home", lambda: fake_user_home)
    anvil_home = tmp_path / "anvil_home"
    monkeypatch.setenv("ANVIL_HOME", str(anvil_home))
    return anvil_home


def test_registry_resolve_project_id_precedence_and_missing_dir_guard(
    tmp_path: Path,
    isolated_anvil_home: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    registered_dir = tmp_path / "registered_dir"
    registered_dir.mkdir()
    workdir = tmp_path / "workdir"
    local_same_name = workdir / "same-name"
    local_same_name.mkdir(parents=True)

    reg = ProjectRegistry()
    assert reg.anvil_home == isolated_anvil_home.resolve()
    reg.add(registered_dir, project_id="same-name")

    monkeypatch.chdir(workdir)

    # Bare name resolves to the registered project_id rather than the local subdirectory.
    assert reg.resolve_project("same-name") == registered_dir.resolve()
    # Explicit path separator bypasses registry ID lookup and resolves to the local directory.
    assert reg.resolve_project("./same-name") == local_same_name.resolve()

    # Once the registered directory is deleted, bare ID lookup must fail fast without falling back.
    shutil.rmtree(registered_dir)
    assert local_same_name.is_dir()
    with pytest.raises(ValueError, match="does not exist"):
        reg.resolve_project("same-name")
    assert reg.resolve_project("./same-name") == local_same_name.resolve()


def test_registry_rejects_blank_paths_and_persists_utf8_across_instances(
    tmp_path: Path,
    isolated_anvil_home: Path,
) -> None:
    reg = ProjectRegistry()
    assert reg.anvil_home == isolated_anvil_home.resolve()

    for blank_path in ("", "   "):
        with pytest.raises(ValueError, match="empty"):
            reg.add(blank_path)  # type: ignore[arg-type]
    assert not reg.registry_path.exists()

    utf8_dir = tmp_path / "中文项目"
    utf8_dir.mkdir()
    added = reg.add(utf8_dir, project_id="项目_α")

    reloaded = ProjectRegistry()
    entry = reloaded.get("项目_α")
    assert entry == added
    assert entry.project_id == "项目_α"
    assert entry.path == str(utf8_dir.resolve())

    raw_text = reloaded.registry_path.read_text(encoding="utf-8")
    parsed_json = json.loads(raw_text)
    assert parsed_json["projects"]["项目_α"]["project_id"] == "项目_α"
    assert parsed_json["projects"]["项目_α"]["path"] == str(utf8_dir.resolve())
    parsed_model = ProjectRegistryData.model_validate_json(raw_text)
    assert parsed_model.projects["项目_α"].path == str(utf8_dir.resolve())
    assert not list(isolated_anvil_home.rglob("*.tmp"))


def test_registry_fails_fast_on_key_mismatch_and_corrupted_json(
    tmp_path: Path,
    isolated_anvil_home: Path,
) -> None:
    reg = ProjectRegistry()
    assert reg.anvil_home == isolated_anvil_home.resolve()
    dummy_dir = tmp_path / "dummy_project"
    dummy_dir.mkdir()
    reg.registry_path.parent.mkdir(parents=True, exist_ok=True)

    mismatch_text = (
        json.dumps(
            {
                "projects": {
                    "alias-a": {
                        "project_id": "alias-b",
                        "path": str(dummy_dir.resolve()),
                        "registered_at": "2026-12-05T00:00:00+00:00",
                    }
                }
            },
            indent=2,
        )
        + "\n"
    )
    reg.registry_path.write_text(mismatch_text, encoding="utf-8")

    with pytest.raises(ValueError, match="does not match"):
        reg.list_all()
    assert reg.registry_path.read_text(encoding="utf-8") == mismatch_text

    mismatch_cli = invoke("project", "list")
    assert mismatch_cli.exit_code == 1
    assert mismatch_cli.exception is None or (
        isinstance(mismatch_cli.exception, SystemExit) and mismatch_cli.exception.code == 1
    )
    assert "错误" in mismatch_cli.output
    assert "does not match" in mismatch_cli.output
    assert reg.registry_path.read_text(encoding="utf-8") == mismatch_text

    corrupted_text = "{corrupted"
    reg.registry_path.write_text(corrupted_text, encoding="utf-8")

    with pytest.raises(ValidationError):
        reg.list_all()
    assert reg.registry_path.read_text(encoding="utf-8") == corrupted_text

    corrupted_cli = invoke("project", "list")
    assert corrupted_cli.exit_code == 1
    assert corrupted_cli.exception is None or (
        isinstance(corrupted_cli.exception, SystemExit) and corrupted_cli.exception.code == 1
    )
    assert "错误" in corrupted_cli.output
    assert reg.registry_path.read_text(encoding="utf-8") == corrupted_text
    assert not list(isolated_anvil_home.rglob("*.tmp"))


def _seed_spec_task(project_root: Path, task_id: str, spec_text: str = "# Spec\n") -> Path:
    task_dir = project_root / ".pipeline" / "tasks" / task_id
    task_dir.mkdir(parents=True, exist_ok=True)
    (task_dir / "01_req_spec.md").write_text(spec_text, encoding="utf-8")
    return task_dir


def test_queue_rejects_directory_spec_and_persists_non_ascii_task_id(tmp_path: Path) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    tq = TaskQueue(proj)

    fake_spec_dir = proj / ".pipeline" / "tasks" / "bad_spec_dir" / "01_req_spec.md"
    fake_spec_dir.mkdir(parents=True)
    with pytest.raises(ValueError, match="01_req_spec.md"):
        tq.enqueue("bad_spec_dir")
    assert not tq.queue_path.exists()

    _seed_spec_task(proj, "工单_中文_01", "# 中文需求规格\n")
    enqueued = tq.enqueue("工单_中文_01")
    assert enqueued.task_id == "工单_中文_01"
    assert enqueued.status == "PENDING"
    assert enqueued.enqueued_at

    reloaded = TaskQueue(proj)
    items = reloaded.list_items()
    expected = QueueItem(
        task_id="工单_中文_01",
        enqueued_at=enqueued.enqueued_at,
        status="PENDING",
    )
    assert items == [expected]
    assert items[0].enqueued_at == enqueued.enqueued_at

    raw_text = reloaded.queue_path.read_text(encoding="utf-8")
    parsed = TaskQueueData.model_validate_json(raw_text)
    assert parsed.items == [expected]
    assert not list((proj / ".pipeline").rglob("*.tmp"))


def test_queue_fifo_dequeue_skips_done_and_paused_and_preserves_timestamps(
    tmp_path: Path,
) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    for task_id in ("t1", "t2", "t3", "t4"):
        _seed_spec_task(proj, task_id)

    tq = TaskQueue(proj)
    enqueued_items = {task_id: tq.enqueue(task_id) for task_id in ("t1", "t2", "t3", "t4")}
    tq.mark_status("t1", "DONE")
    tq.mark_status("t2", "PAUSED")
    t3_enqueued_at = enqueued_items["t3"].enqueued_at

    dequeued = tq.dequeue_next()
    assert dequeued == QueueItem(
        task_id="t3",
        enqueued_at=t3_enqueued_at,
        status="RUNNING",
    )
    assert dequeued is not None
    assert dequeued.enqueued_at == t3_enqueued_at

    listed = tq.list_items()
    assert [(item.task_id, item.status) for item in listed] == [
        ("t1", "DONE"),
        ("t2", "PAUSED"),
        ("t3", "RUNNING"),
        ("t4", "PENDING"),
    ]
    assert [item.enqueued_at for item in listed] == [
        enqueued_items[task_id].enqueued_at for task_id in ("t1", "t2", "t3", "t4")
    ]


def test_queue_multiple_terminal_records_targeting_and_clear_finished(tmp_path: Path) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    for task_id in ("t1", "t_pending", "t_running", "t_failed", "t_paused"):
        _seed_spec_task(proj, task_id)

    tq = TaskQueue(proj)
    first_t1 = tq.enqueue("t1")
    done_t1 = tq.mark_status("t1", "DONE")
    second_t1 = tq.enqueue("t1")
    failed_t1 = tq.mark_status("t1", "FAILED")

    assert [(item.task_id, item.status) for item in tq.list_items()] == [
        ("t1", "DONE"),
        ("t1", "FAILED"),
    ]
    assert done_t1.enqueued_at == first_t1.enqueued_at
    assert failed_t1.enqueued_at == second_t1.enqueued_at

    removed = tq.remove("t1")
    assert removed == failed_t1
    assert removed.status == "FAILED"
    assert tq.list_items() == [done_t1]

    tq.enqueue("t_pending")
    tq.enqueue("t_running")
    tq.mark_status("t_running", "RUNNING")
    tq.enqueue("t_failed")
    tq.mark_status("t_failed", "FAILED")
    tq.enqueue("t_paused")
    tq.mark_status("t_paused", "PAUSED")

    assert [(item.task_id, item.status) for item in tq.list_items()] == [
        ("t1", "DONE"),
        ("t_pending", "PENDING"),
        ("t_running", "RUNNING"),
        ("t_failed", "FAILED"),
        ("t_paused", "PAUSED"),
    ]

    cleared_count = tq.clear_finished()
    assert cleared_count == 2
    assert [(item.task_id, item.status) for item in tq.list_items()] == [
        ("t_pending", "PENDING"),
        ("t_running", "RUNNING"),
        ("t_paused", "PAUSED"),
    ]
    assert tq.clear_finished() == 0
    assert not list((proj / ".pipeline").rglob("*.tmp"))


@pytest.mark.parametrize(
    "corrupted_content",
    [
        "{not-valid-json",
        json.dumps(
            {
                "items": [
                    {
                        "task_id": "t1",
                        "enqueued_at": "2026-12-05T00:00:00+00:00",
                        "status": "UNKNOWN",
                    }
                ]
            },
            indent=2,
        )
        + "\n",
    ],
    ids=["invalid_json", "invalid_status"],
)
def test_queue_fails_fast_on_corrupted_queue_json_without_overwriting(
    tmp_path: Path,
    corrupted_content: str,
) -> None:
    proj = tmp_path / "proj"
    proj.mkdir()
    tq = TaskQueue(proj)
    tq.queue_path.parent.mkdir(parents=True, exist_ok=True)
    tq.queue_path.write_text(corrupted_content, encoding="utf-8")
    original_bytes = tq.queue_path.read_bytes()

    with pytest.raises(ValidationError):
        tq.list_items()
    assert tq.queue_path.read_bytes() == original_bytes

    with pytest.raises(ValidationError):
        tq.dequeue_next()
    assert tq.queue_path.read_bytes() == original_bytes
    assert not list((proj / ".pipeline").rglob("*.tmp"))


def test_cli_queue_run_native_handoff_running_state_paused_stop_and_second_run(
    tmp_path: Path,
    isolated_anvil_home: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proj = tmp_path / "demo_project"
    proj.mkdir()
    init_default_project_config(proj)

    add_proj = invoke("project", "add", str(proj), "--id", "demo")
    assert add_proj.exit_code == 0, f"{add_proj.output}\n{add_proj.exception!r}"

    t1_spec = "# 原生交接工单 t1\n支持仅含 01_req_spec.md 时自动补齐 state.json。\n"
    _seed_spec_task(proj, "t1", t1_spec)
    _seed_spec_task(proj, "t2", "# 工单 t2\n")
    _seed_spec_task(proj, "t3", "# 工单 t3\n")
    assert not (proj / ".pipeline" / "tasks" / "t1" / "state.json").exists()

    for task_id in ("t1", "t2", "t3"):
        queued = invoke("queue", "add", task_id, "--project", "demo")
        assert queued.exit_code == 0, f"{queued.output}\n{queued.exception!r}"

    executed: list[str] = []

    def engine_factory(**kwargs):
        assert kwargs["project_root"] == proj.resolve()
        task_id = kwargs["task_id"]

        async def run_engine() -> TaskState:
            executed.append(task_id)
            if task_id == "t1":
                assert [(item.task_id, item.status) for item in TaskQueue(proj).list_items()] == [
                    ("t1", "RUNNING"),
                    ("t2", "PENDING"),
                    ("t3", "PENDING"),
                ]
                with ProjectLock(proj, timeout=0) as lock:
                    assert lock.is_locked
                bootstrapped_state = TaskStore(proj, "t1").load_state()
                assert bootstrapped_state.stage == TaskStage.INIT
                assert bootstrapped_state.spec_sha256
                assert bootstrapped_state.spec_sha256 == sha256_text(t1_spec)
                return TaskState(task_id="t1", stage=TaskStage.APPROVED)
            if task_id == "t2":
                return TaskState(
                    task_id="t2",
                    stage=TaskStage.PAUSED,
                    pause_reason="需人工确认",
                )
            if task_id == "t3":
                return TaskState(task_id="t3", stage=TaskStage.APPROVED)
            raise AssertionError(f"Unexpected task_id executed: {task_id}")

        return Mock(run=AsyncMock(side_effect=run_engine))

    monkeypatch.setattr(cli, "TaskEngine", engine_factory)

    first_run = invoke("queue", "run", "--project", "demo", "--auto-approve")
    assert first_run.exit_code == 0, f"{first_run.output}\n{first_run.exception!r}"
    assert executed == ["t1", "t2"]
    assert "PAUSED" in first_run.output
    assert "恢复: anvil resume t2" in first_run.output
    assert [(item.task_id, item.status) for item in TaskQueue(proj).list_items()] == [
        ("t1", "DONE"),
        ("t2", "PAUSED"),
        ("t3", "PENDING"),
    ]

    listed = invoke("queue", "list", "--project", "demo")
    assert listed.exit_code == 0, f"{listed.output}\n{listed.exception!r}"
    for token in ("t1", "t2", "t3", "DONE", "PAUSED", "PENDING"):
        assert token in listed.output

    executed.clear()
    second_run = invoke("queue", "run", "--project", "demo", "--auto-approve")
    assert second_run.exit_code == 0, f"{second_run.output}\n{second_run.exception!r}"
    assert executed == ["t3"]
    assert "共处理 1 个工单" in second_run.output
    assert [(item.task_id, item.status) for item in TaskQueue(proj).list_items()] == [
        ("t1", "DONE"),
        ("t2", "PAUSED"),
        ("t3", "DONE"),
    ]
    assert not list((proj / ".pipeline").rglob("*.tmp"))


def test_cli_queue_run_marks_failed_when_state_only_task_misses_spec(
    tmp_path: Path,
    isolated_anvil_home: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proj = tmp_path / "proj_missing_spec"
    proj.mkdir()
    init_default_project_config(proj)

    no_spec_store = TaskStore(proj, "t_no_spec")
    no_spec_store.save_state(TaskState(task_id="t_no_spec", stage=TaskStage.INIT))
    assert no_spec_store.state_path.is_file()
    assert not no_spec_store.spec_path.exists()

    _seed_spec_task(proj, "t_next", "# 后续待办工单\n")

    for task_id in ("t_no_spec", "t_next"):
        queued = invoke("queue", "add", task_id, "--project", str(proj))
        assert queued.exit_code == 0, f"{queued.output}\n{queued.exception!r}"

    assert [(item.task_id, item.status) for item in TaskQueue(proj).list_items()] == [
        ("t_no_spec", "PENDING"),
        ("t_next", "PENDING"),
    ]

    engine_mock = Mock()
    monkeypatch.setattr(cli, "TaskEngine", engine_mock)

    run_result = invoke("queue", "run", "--project", str(proj), "--auto-approve")
    assert run_result.exit_code != 0
    assert "错误" in run_result.output
    assert engine_mock.call_count == 0
    engine_mock.assert_not_called()
    assert [(item.task_id, item.status) for item in TaskQueue(proj).list_items()] == [
        ("t_no_spec", "FAILED"),
        ("t_next", "PENDING"),
    ]
    assert not list((proj / ".pipeline").rglob("*.tmp"))


def test_cli_queue_default_cwd_full_lifecycle(
    tmp_path: Path,
    isolated_anvil_home: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proj = tmp_path / "cwd_project"
    proj.mkdir()
    init_default_project_config(proj)
    _seed_spec_task(proj, "t1", "# 默认目录工单 t1\n")

    monkeypatch.chdir(proj)

    executed: list[tuple[Path, str]] = []

    def engine_factory(**kwargs):
        project_root = kwargs["project_root"]
        task_id = kwargs["task_id"]

        async def run_engine() -> TaskState:
            executed.append((project_root, task_id))
            return TaskState(task_id=task_id, stage=TaskStage.APPROVED)

        return Mock(run=AsyncMock(side_effect=run_engine))

    monkeypatch.setattr(cli, "TaskEngine", engine_factory)

    add_result = invoke("queue", "add", "t1")
    assert add_result.exit_code == 0, f"{add_result.output}\n{add_result.exception!r}"
    queue_file = proj / ".pipeline" / "queue.json"
    assert queue_file.is_file()
    persisted_after_add = TaskQueueData.model_validate_json(
        queue_file.read_text(encoding="utf-8")
    )
    assert [(item.task_id, item.status) for item in persisted_after_add.items] == [
        ("t1", "PENDING")
    ]
    assert [(item.task_id, item.status) for item in TaskQueue(proj).list_items()] == [
        ("t1", "PENDING")
    ]

    list_result = invoke("queue", "list")
    assert list_result.exit_code == 0, f"{list_result.output}\n{list_result.exception!r}"
    assert "t1" in list_result.output
    assert "PENDING" in list_result.output

    run_result = invoke("queue", "run", "--auto-approve")
    assert run_result.exit_code == 0, f"{run_result.output}\n{run_result.exception!r}"
    assert executed == [(proj.resolve(), "t1")]
    assert "APPROVED" in run_result.output
    assert [(item.task_id, item.status) for item in TaskQueue(proj).list_items()] == [
        ("t1", "DONE")
    ]

    remove_result = invoke("queue", "remove", "t1")
    assert remove_result.exit_code == 0, f"{remove_result.output}\n{remove_result.exception!r}"
    assert TaskQueue(proj).list_items() == []
    assert not list((proj / ".pipeline").rglob("*.tmp"))


def test_cli_project_list_and_queue_commands_when_registered_dir_deleted(
    tmp_path: Path,
    isolated_anvil_home: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proj_gone = tmp_path / "proj_gone"
    proj_gone.mkdir()

    add_proj = invoke("project", "add", str(proj_gone), "--id", "gone")
    assert add_proj.exit_code == 0, f"{add_proj.output}\n{add_proj.exception!r}"

    shutil.rmtree(proj_gone)
    assert not proj_gone.exists()

    engine_mock = Mock()
    monkeypatch.setattr(cli, "TaskEngine", engine_mock)

    list_proj = invoke("project", "list")
    assert list_proj.exit_code == 0, f"{list_proj.output}\n{list_proj.exception!r}"
    assert "Project ID" in list_proj.output
    assert "Exists" in list_proj.output
    assert "gone" in list_proj.output
    assert "NO" in list_proj.output

    queue_commands = (
        ("queue", "list", "--project", "gone"),
        ("queue", "add", "t1", "--project", "gone"),
        ("queue", "remove", "t1", "--project", "gone"),
        ("queue", "run", "--project", "gone"),
    )
    for cmd in queue_commands:
        result = invoke(*cmd)
        assert result.exit_code == 1, f"{cmd}: {result.output}\n{result.exception!r}"
        assert result.exception is None or (
            isinstance(result.exception, SystemExit) and result.exception.code == 1
        )
        assert "错误" in result.output
        assert "does not exist" in result.output

    engine_mock.assert_not_called()
    assert not proj_gone.exists()


def test_cli_queue_all_subcommands_fail_cleanly_under_external_project_lock(
    tmp_path: Path,
    isolated_anvil_home: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proj = tmp_path / "locked_project"
    proj.mkdir()
    init_default_project_config(proj)
    _seed_spec_task(proj, "t1", "# 锁定测试工单 t1\n")
    _seed_spec_task(proj, "t2", "# 锁定测试工单 t2\n")

    pre_add = invoke("queue", "add", "t1", "--project", str(proj))
    assert pre_add.exit_code == 0, f"{pre_add.output}\n{pre_add.exception!r}"

    queue_file = proj / ".pipeline" / "queue.json"
    assert queue_file.is_file()
    snapshot_bytes = queue_file.read_bytes()
    assert [(item.task_id, item.status) for item in TaskQueue(proj).list_items()] == [
        ("t1", "PENDING")
    ]

    engine_mock = Mock()
    monkeypatch.setattr(cli, "TaskEngine", engine_mock)

    locked_commands = (
        ("queue", "list", "--project", str(proj)),
        ("queue", "add", "t2", "--project", str(proj)),
        ("queue", "remove", "t1", "--project", str(proj)),
        ("queue", "run", "--project", str(proj), "--auto-approve"),
    )
    with ProjectLock(proj) as external_lock:
        assert external_lock.is_locked
        for cmd in locked_commands:
            result = invoke(*cmd)
            assert result.exit_code == 1, f"{cmd}: {result.output}\n{result.exception!r}"
            assert result.exception is None or (
                isinstance(result.exception, SystemExit) and result.exception.code == 1
            )
            assert "Project lock" in result.output
            assert "错误" in result.output
            assert queue_file.read_bytes() == snapshot_bytes

    engine_mock.assert_not_called()
    assert queue_file.read_bytes() == snapshot_bytes

    recovered = invoke("queue", "list", "--project", str(proj))
    assert recovered.exit_code == 0, f"{recovered.output}\n{recovered.exception!r}"
    assert "t1" in recovered.output
    assert "PENDING" in recovered.output
    assert [(item.task_id, item.status) for item in TaskQueue(proj).list_items()] == [
        ("t1", "PENDING")
    ]
    assert not list((proj / ".pipeline").rglob("*.tmp"))

"""Real local Git contracts for worktree isolation, safe cleanup, and CLI teardown."""

import os
import subprocess
from pathlib import Path

import pytest

from anvil.cli import _abort_task, _finish_task
from anvil.git_ops import GitOps
from anvil.models import TaskStage, TaskState
from anvil.storage import TaskStore
from anvil.worktree import WorktreeManager, WorktreeSlot


def git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args],
        cwd=root,
        check=True,
        capture_output=True,
        encoding="utf-8",
        timeout=15,
    ).stdout.strip()


@pytest.fixture
def repo(tmp_path: Path, monkeypatch) -> Path:
    # Never inherit the developer's Git identity, hooks, signing, or Anvil config.
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("USERPROFILE", str(tmp_path / "home"))
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "home")
    root = tmp_path / "repo with spaces"
    root.mkdir()
    git(root, "init", "-b", "main")
    for key, value in (
        ("user.name", "Anvil Worktree Tests"),
        ("user.email", "worktree@example.invalid"),
        ("core.autocrlf", "false"),
        ("core.hooksPath", str(root / ".git" / "disabled-hooks")),
        ("commit.gpgsign", "false"),
        ("merge.gpgsign", "false"),
    ):
        git(root, "config", key, value)
    (root / "shared.txt").write_text("baseline\n", encoding="utf-8")
    git(root, "add", "shared.txt")
    git(root, "commit", "-m", "baseline")
    return root.resolve()


@pytest.fixture
def shared_repo(repo: Path) -> Path:
    dependencies = repo / "shared_deps"
    (dependencies / "sub").mkdir(parents=True)
    (dependencies / "marker.txt").write_text("keep-me", encoding="utf-8")
    (dependencies / "sub" / "nested.txt").write_text("nested", encoding="utf-8")
    # Dependencies remain local and survive Git clean during CLI abort.
    with (repo / ".git" / "info" / "exclude").open("a", encoding="utf-8") as stream:
        stream.write("\nshared_deps/\n")
    return repo


def assert_shared_intact(repo: Path) -> None:
    assert (repo / "shared_deps" / "marker.txt").exists()
    assert (repo / "shared_deps" / "marker.txt").read_text(encoding="utf-8") == "keep-me"
    assert (repo / "shared_deps" / "sub" / "nested.txt").read_text(
        encoding="utf-8"
    ) == "nested"


def assert_task_cleaned(repo: Path, task_id: str) -> None:
    root = repo / ".pipeline_worktrees"
    assert not root.exists() or not list(root.glob(f"{task_id}_slot_*"))
    assert git(repo, "branch", "--list", f"anvil-slots/{task_id}/slot_*") == ""
    assert f"{task_id}_slot_" not in git(repo, "worktree", "list", "--porcelain")


async def test_git_ops_repo_exclude_and_merge_lifecycle(repo: Path, tmp_path: Path) -> None:
    non_repo = tmp_path / "non_repo"
    non_repo.mkdir()
    ops = GitOps(repo)
    assert await ops.is_git_repo() is True
    assert await GitOps(non_repo).is_git_repo() is False
    await ops.ensure_git_exclude()
    await ops.ensure_git_exclude()
    lines = (repo / ".git" / "info" / "exclude").read_text(encoding="utf-8").splitlines()
    assert lines.count(".pipeline/") == 1
    assert lines.count(".pipeline_worktrees/") == 1

    git(repo, "checkout", "-b", "feat_ok")
    (repo / "ok.txt").write_text("ok\n", encoding="utf-8")
    git(repo, "add", "ok.txt")
    git(repo, "commit", "-m", "add ok")
    git(repo, "checkout", "main")
    git(repo, "checkout", "-b", "feat_conflict")
    (repo / "shared.txt").write_text("feature\n", encoding="utf-8")
    git(repo, "commit", "-am", "feature changes shared line")
    git(repo, "checkout", "main")
    (repo / "shared.txt").write_text("main\n", encoding="utf-8")
    git(repo, "commit", "-am", "main changes shared line")

    merged, sha = await ops.merge_no_ff("feat_ok", "merge ok")
    assert merged is True
    assert sha == await ops.head_commit()
    assert await ops.has_merge_head() is False
    assert len(git(repo, "rev-list", "--parents", "-n", "1", "HEAD").split()) == 3
    assert git(repo, "log", "-1", "--format=%s") == "merge ok"
    assert (repo / "ok.txt").read_text(encoding="utf-8") == "ok\n"

    merged, detail = await ops.merge_no_ff("feat_conflict")
    assert merged is False
    assert bool(detail.strip()) is True
    assert await ops.has_merge_head() is True
    await ops.merge_abort()
    assert await ops.has_merge_head() is False
    assert await ops.is_clean() is True
    assert await ops.head_commit() == sha
    assert (repo / "shared.txt").read_text(encoding="utf-8") == "main\n"
    await ops.merge_abort()
    assert await ops.is_clean() is True
    with pytest.raises(ValueError):
        await ops.merge_no_ff("-bad")


async def test_worktree_acquire_release_shared_dirs_and_copy_files(shared_repo: Path) -> None:
    repo = shared_repo
    (repo / ".env.local").write_text("SECRET=1", encoding="utf-8")
    (repo / "config").mkdir()
    (repo / "config" / "local.ini").write_text("mode=dev", encoding="utf-8")
    manager = WorktreeManager(repo)
    base_sha = git(repo, "rev-parse", "HEAD")
    slot = await manager.acquire_slot(
        task_id="task_wt",
        slot_index=1,
        base_commit=base_sha,
        shared_dirs=["shared_deps", "missing_dir"],
        copy_files=[".env.local", "config/local.ini", "missing.env"],
    )
    assert isinstance(slot, WorktreeSlot)
    assert slot.slot_name == "slot_1"
    assert slot.path == repo.resolve() / ".pipeline_worktrees" / "task_wt_slot_1"
    assert slot.branch == "anvil-slots/task_wt/slot_1"
    assert slot.path / "shared_deps" in slot.shared_mounts
    assert WorktreeManager._is_link_or_junction(slot.path / "shared_deps") is True
    if os.name != "nt":
        assert os.path.islink(slot.path / "shared_deps") is True
    assert (slot.path / "shared_deps" / "marker.txt").read_text(encoding="utf-8") == "keep-me"
    assert not (slot.path / "missing_dir").exists()
    assert not (slot.path / "missing.env").exists()
    assert (slot.path / ".env.local").read_text(encoding="utf-8") == "SECRET=1"
    assert (slot.path / "config" / "local.ini").read_text(encoding="utf-8") == "mode=dev"
    (slot.path / ".env.local").write_text("SECRET=slot", encoding="utf-8")
    assert (repo / ".env.local").read_text(encoding="utf-8") == "SECRET=1"
    assert git(slot.path, "rev-parse", "HEAD") == base_sha

    await manager.release_slot(slot, delete_branch=True)
    assert_shared_intact(repo)
    assert not slot.path.exists()
    assert slot.shared_mounts == []
    assert not (repo / ".pipeline_worktrees").exists()
    assert git(repo, "branch", "--list", "anvil-slots/task_wt/slot_1") == ""


async def test_worktree_reacquire_cleans_stale_slot_and_branch(shared_repo: Path) -> None:
    repo = shared_repo
    manager = WorktreeManager(repo)
    base_sha = git(repo, "rev-parse", "HEAD")
    slot = await manager.acquire_slot("task_reuse", 1, base_sha, shared_dirs=["shared_deps"])
    (slot.path / "old.txt").write_text("old slot commit", encoding="utf-8")
    git(slot.path, "add", "old.txt")
    git(slot.path, "commit", "-m", "old slot work")
    stale_sha = git(slot.path, "rev-parse", "HEAD")
    await manager.release_slot(slot, delete_branch=False)
    assert not slot.path.exists()
    assert git(repo, "branch", "--list", "--format=%(refname:short)", slot.branch) == slot.branch
    assert git(repo, "rev-parse", slot.branch) == stale_sha
    assert stale_sha != base_sha
    assert_shared_intact(repo)

    # A retained branch has diverged; reacquire must reset it to the requested base.
    replacement = await manager.acquire_slot(
        "task_reuse", 1, base_sha, shared_dirs=["shared_deps"]
    )
    assert replacement.path == slot.path
    assert replacement.branch == slot.branch
    assert git(replacement.path, "rev-parse", "HEAD") == base_sha
    assert not (replacement.path / "old.txt").exists()
    (replacement.path / "stale.txt").write_text("crash leftover", encoding="utf-8")
    # Rebuild an existing registered checkout as well as a retained branch.
    rebuilt = await manager.acquire_slot("task_reuse", 1, base_sha, shared_dirs=["shared_deps"])
    assert not (rebuilt.path / "stale.txt").exists()
    assert git(rebuilt.path, "branch", "--show-current") == rebuilt.branch
    assert (rebuilt.path / "shared_deps" / "marker.txt").read_text(
        encoding="utf-8"
    ) == "keep-me"
    await manager.release_slot(rebuilt, delete_branch=True)
    assert_shared_intact(repo)
    assert_task_cleaned(repo, "task_reuse")
    assert not (repo / ".pipeline_worktrees").exists()


@pytest.mark.parametrize(
    "overrides",
    [
        {"slot_index": 0},
        {"slot_index": -1},
        {"slot_index": True},
        {"task_id": "../bad"},
        {"task_id": "a/b"},
        *[
            {option: [path]}
            for option in ("shared_dirs", "copy_files")
            for path in ("../outside", "/abs/path", "C:/abs/win", ".git/config", "", "bad\0name")
        ],
        {"shared_dirs": ["shared_deps"], "copy_files": ["shared_deps/marker.txt"]},
    ],
)
async def test_worktree_rejects_invalid_inputs_and_escaping_paths(
    shared_repo: Path, overrides: dict
) -> None:
    repo = shared_repo
    arguments = {
        "task_id": "task_invalid",
        "slot_index": 1,
        "base_commit": git(repo, "rev-parse", "HEAD"),
        **overrides,
    }
    with pytest.raises(ValueError):
        await WorktreeManager(repo).acquire_slot(**arguments)
    assert not (repo / ".pipeline_worktrees").exists()
    assert git(repo, "branch", "--list", "anvil-slots/*") == ""
    assert_shared_intact(repo)


async def test_worktree_cleanup_task_removes_orphans_and_preserves_other_tasks(
    shared_repo: Path,
) -> None:
    repo = shared_repo
    manager = WorktreeManager(repo)
    base_sha = git(repo, "rev-parse", "HEAD")
    first = await manager.acquire_slot("task_a", 1, base_sha, shared_dirs=["shared_deps"])
    second = await manager.acquire_slot("task_a", 2, base_sha, shared_dirs=["shared_deps"])
    other = await manager.acquire_slot("task_b", 1, base_sha, shared_dirs=["shared_deps"])
    orphan = repo / ".pipeline_worktrees" / "task_a_slot_99"
    orphan.mkdir()
    mount = orphan / "shared_deps"
    if os.name == "nt":
        subprocess.run(
            [os.environ.get("COMSPEC", "cmd.exe"), "/d", "/c", "mklink", "/J",
             str(mount), str(repo / "shared_deps")],
            cwd=repo,
            check=True,
            capture_output=True,
            timeout=15,
        )
    else:
        os.symlink(repo / "shared_deps", mount, target_is_directory=True)
    assert WorktreeManager._is_link_or_junction(mount) is True
    # A fresh manager has no in-memory mount list after a process crash.
    await WorktreeManager(repo).cleanup_task("task_a")
    assert not first.path.exists()
    assert not second.path.exists()
    assert not orphan.exists()
    assert_task_cleaned(repo, "task_a")
    assert_shared_intact(repo)
    assert other.path.is_dir()
    # Linked worktree branches have a '+' marker in Git's default display format.
    assert git(repo, "branch", "--list", "--format=%(refname:short)", other.branch) == other.branch
    assert git(other.path, "rev-parse", "HEAD") == base_sha
    assert (other.path / "shared_deps" / "marker.txt").read_text(encoding="utf-8") == "keep-me"
    await manager.cleanup_task("task_b")
    assert_task_cleaned(repo, "task_b")
    assert not (repo / ".pipeline_worktrees").exists()
    assert_shared_intact(repo)


@pytest.mark.parametrize("action", ["abort", "finish"])
async def test_cli_abort_and_finish_cleanup_residual_worktrees(
    shared_repo: Path, action: str
) -> None:
    repo = shared_repo
    task_id = f"task_{action}"
    ops = GitOps(repo)
    original_branch = await ops.current_branch()
    base_sha = await ops.head_commit()
    await ops.ensure_git_exclude()
    task_branch = await ops.create_task_branch(task_id)
    # Two WIP commits make the single-commit squash assertion meaningful.
    for index in (1, 2):
        (repo / f"result_{index}.txt").write_text(f"result {index}\n", encoding="utf-8")
        git(repo, "add", f"result_{index}.txt")
        git(repo, "commit", "-m", f"wip: result {index}")
    reviewed_sha = await ops.head_commit()
    store = TaskStore(repo, task_id)
    store.save_state(
        TaskState(
            task_id=task_id,
            stage=TaskStage.PAUSED if action == "abort" else TaskStage.APPROVED,
            original_branch=original_branch,
            task_branch=task_branch,
            base_commit=base_sha,
            last_safe_commit=reviewed_sha,
        )
    )
    slot = await WorktreeManager(repo).acquire_slot(
        task_id, 1, reviewed_sha, shared_dirs=["shared_deps"]
    )
    assert WorktreeManager._is_link_or_junction(slot.path / "shared_deps") is True
    assert await ops.is_clean() is True
    assert await ops.head_commit() == store.load_state().last_safe_commit

    if action == "abort":
        await _abort_task(repo, task_id)
        assert store.load_state().stage == TaskStage.ABORTED
        assert await ops.current_branch() == original_branch
        assert await ops.head_commit() == base_sha
        assert git(repo, "branch", "--list", task_branch) == ""
    else:
        await _finish_task(repo, task_id, squash=True, message="feat: worktree done")
        head = await ops.head_commit()
        assert head != reviewed_sha
        assert store.load_state().stage == TaskStage.APPROVED
        assert store.load_state().last_safe_commit == head
        assert await ops.current_branch() == task_branch
        assert git(repo, "rev-list", "--count", f"{base_sha}..HEAD") == "1"
        assert git(repo, "log", "-1", "--format=%s") == "feat: worktree done"
        assert git(repo, "rev-parse", "HEAD^") == base_sha
        for index in (1, 2):
            assert (repo / f"result_{index}.txt").read_text(
                encoding="utf-8"
            ) == f"result {index}\n"
    assert not slot.path.exists()
    assert_task_cleaned(repo, task_id)
    assert not (repo / ".pipeline_worktrees").exists()
    assert_shared_intact(repo)
    assert await ops.is_clean() is True

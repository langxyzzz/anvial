"""Real Git workflows, bidirectional guards, and subprocess tree watchdogs."""

import asyncio
import ctypes
import json
import os
import socket
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from anvil import process
from anvil.git_ops import GitOps
from anvil.guards import (
    check_tamper,
    check_vacuous_tests,
    format_test_targets,
    is_test_file,
)
from anvil.models import TestTargetFormat as TargetFormat
from anvil.process import kill_process_tree, run_subprocess_streaming


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args],
        cwd=repo,
        env={**os.environ, "PYTHONUTF8": "1"},
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=15,
        check=True,
    ).stdout


@pytest.fixture
def git_repo(tmp_path: Path, monkeypatch) -> Path:
    # Tests must not depend on the developer's Git identity, filters or hooks.
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    root = tmp_path / "repo"
    root.mkdir()
    git(root, "init", "-b", "main")
    for key, value in (
        ("user.name", "Anvil Tests"),
        ("user.email", "anvil@example.invalid"),
        ("core.autocrlf", "false"),
        ("core.hooksPath", str(root / ".git" / "disabled-hooks")),
        ("commit.gpgsign", "false"),
    ):
        git(root, "config", key, value)
    (root / "tracked.txt").write_text("baseline\n", encoding="utf-8")
    (root / ".gitignore").write_text(".venv/\nnode_modules/\n", encoding="utf-8")
    git(root, "add", "-A")
    git(root, "commit", "-m", "baseline")
    return root


async def test_git_task_wip_and_squash_workflow(git_repo: Path) -> None:
    ops = GitOps(git_repo)
    base = await ops.head_commit()
    assert await ops.current_branch() == "main"
    assert await ops.is_clean()
    await ops.ensure_git_exclude()
    exclude = git_repo / ".git" / "info" / "exclude"
    first_exclude = exclude.read_bytes()
    await ops.ensure_git_exclude()
    assert exclude.read_bytes() == first_exclude
    for pattern in (".pipeline/", ".pipeline_worktrees/"):
        assert exclude.read_text(encoding="utf-8").splitlines().count(pattern) == 1
        directory = git_repo / pattern
        directory.mkdir()
        (directory / "keep.txt").write_text("runtime", encoding="utf-8")
    assert await ops.is_clean()
    assert await ops.commit_wip("empty") is None
    assert await ops.head_commit() == base
    branch = await ops.create_task_branch("order-123")
    assert branch == "anvil/order-123"
    assert await ops.current_branch() == branch

    (git_repo / "tracked.txt").write_text("first change\n", encoding="utf-8")
    first = await ops.commit_wip("wip(dev): first")
    assert first and first != base
    (git_repo / "new_test.py").write_text("assert 2 == 2\n", encoding="utf-8")
    second = await ops.commit_wip("wip(test): second")
    assert second and second != first
    assert await ops.commit_wip("empty again") is None
    assert git(git_repo, "rev-list", "--count", f"{base}..HEAD").strip() == "2"

    final = await ops.finish_squash(base, "Implement order handling")
    assert final == await ops.head_commit()
    assert git(git_repo, "rev-list", "--count", f"{base}..HEAD").strip() == "1"
    assert git(git_repo, "log", "-1", "--format=%s").strip() == "Implement order handling"
    assert (git_repo / "tracked.txt").read_text(encoding="utf-8") == "first change\n"
    assert await ops.is_clean()
    tracked = git(git_repo, "ls-files")
    assert ".pipeline" not in tracked


async def test_restore_tracked_untracked_and_staged_tampering(git_repo: Path) -> None:
    ops = GitOps(git_repo)
    (git_repo / "deleted.txt").write_text("restore me\n", encoding="utf-8")
    (git_repo / "literal[1].txt").write_text("literal\n", encoding="utf-8")
    await ops.commit_wip("seed files")
    (git_repo / "tracked.txt").write_text("tampered\n", encoding="utf-8")
    (git_repo / "literal[1].txt").write_text("tampered\n", encoding="utf-8")
    git(git_repo, "rm", "deleted.txt")
    (git_repo / "new tamper 中文.txt").write_text("untracked", encoding="utf-8")
    (git_repo / "staged-new.txt").write_text("staged tamper", encoding="utf-8")
    git(git_repo, "add", "tracked.txt", "staged-new.txt")
    (git_repo / "keep.txt").write_text("unrelated", encoding="utf-8")
    await ops.restore_paths(
        [
            "tracked.txt",
            "new tamper 中文.txt",
            "deleted.txt",
            "staged-new.txt",
            "literal[1].txt",
            "already-missing.txt",
            "tracked.txt",
        ]
    )
    assert (git_repo / "tracked.txt").read_text(encoding="utf-8") == "baseline\n"
    assert (git_repo / "deleted.txt").read_text(encoding="utf-8") == "restore me\n"
    assert (git_repo / "literal[1].txt").read_text(encoding="utf-8") == "literal\n"
    assert not (git_repo / "new tamper 中文.txt").exists()
    assert not (git_repo / "staged-new.txt").exists()
    assert await ops.status_porcelain() == [("??", "keep.txt")]
    await ops.restore_paths([])


async def test_status_handles_spaces_unicode_renames_and_nested_untracked(git_repo: Path) -> None:
    ops = GitOps(git_repo)
    name = "nested/中文 test.py"
    (git_repo / "nested").mkdir()
    (git_repo / name).write_text("assert 1 == 1\n", encoding="utf-8")
    (git_repo / "tracked.txt").write_text("changed\n", encoding="utf-8")
    assert await ops.status_porcelain() == [(" M", "tracked.txt"), ("??", name)]
    await ops.restore_paths(["tracked.txt", name])
    (git_repo / "tests").mkdir()
    git(git_repo, "mv", "tracked.txt", "tests/moved.txt")
    assert set(await ops.status_porcelain()) == {("R ", "tests/moved.txt"), ("R ", "tracked.txt")}
    base = await ops.head_commit()
    assert set(await ops.changed_files_since(base, [])) == {"tracked.txt", "tests/moved.txt"}
    await ops.restore_paths([path for _, path in await ops.status_porcelain()])
    assert await ops.is_clean()


async def test_diff_filters_and_inspects_tests_before_their_first_commit(git_repo: Path) -> None:
    ops = GitOps(git_repo)
    base = await ops.head_commit()
    files = {
        "tracked.txt": "changed\n",
        "tests/new_test.py": "def test_new():\n    assert 1 == 1\n",
        "yarn.lock": "lock\n",
        "nested/other.lock": "lock\n",
        "generated/Root.java": "generated\n",
        "src/generated/deep/Generated.java": "generated\n",
    }
    for name, content in files.items():
        path = git_repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    patterns = ["*.lock", "**/generated/**"]
    expected = {"tracked.txt", "tests/new_test.py"}
    assert set(await ops.changed_files_since(base, patterns)) == expected
    stat = await ops.diff_stat_filtered(base, patterns)
    assert "tracked.txt" in stat and "new_test.py" in stat
    assert ".lock" not in stat and "generated" not in stat
    diff = await ops.diff_content_for_paths(base, ["tests\\new_test.py"])
    assert "+def test_new():" in diff and "+    assert 1 == 1" in diff
    assert check_vacuous_tests(diff) == []
    assert await ops.diff_content_for_paths(base, []) == ""
    await ops.commit_wip("commit both source and ignored diff files")
    assert set(await ops.changed_files_since(base, patterns)) == expected
    assert "new_test.py" in await ops.diff_stat_filtered(base, patterns)
    assert await ops.diff_stat_filtered(base, ["**"]) == ""


async def test_reset_and_abort_keep_ignored_runtime_and_dependencies(git_repo: Path) -> None:
    ops = GitOps(git_repo)
    base = await ops.head_commit()
    branch = await ops.create_task_branch("abort-me")
    for name in (".pipeline", ".pipeline_worktrees", ".venv", "node_modules"):
        directory = git_repo / name
        directory.mkdir()
        (directory / "keep.txt").write_text(name, encoding="utf-8")
    (git_repo / "tracked.txt").write_text("wip\n", encoding="utf-8")
    await ops.commit_wip("wip")
    (git_repo / "untracked.txt").write_text("remove", encoding="utf-8")
    await ops.reset_hard_and_clean(base)
    assert await ops.head_commit() == base
    assert not (git_repo / "untracked.txt").exists()
    assert await ops.is_clean()
    (git_repo / "tracked.txt").write_text("another wip\n", encoding="utf-8")
    await ops.commit_wip("wip to abort")
    (git_repo / "tracked.txt").write_text("dirty at abort\n", encoding="utf-8")
    (git_repo / "new.txt").write_text("remove at abort", encoding="utf-8")
    await ops.abort_task("main", base, branch)
    assert await ops.current_branch() == "main"
    assert await ops.head_commit() == base
    assert await ops.is_clean()
    assert branch not in git(git_repo, "branch", "--list")
    assert (git_repo / "tracked.txt").read_text(encoding="utf-8") == "baseline\n"
    for name in (".pipeline", ".pipeline_worktrees", ".venv", "node_modules"):
        assert (git_repo / name / "keep.txt").read_text(encoding="utf-8") == name


async def test_exclude_works_when_git_is_a_linked_worktree_file(git_repo: Path) -> None:
    linked = git_repo.parent / "linked"
    git(git_repo, "worktree", "add", "--detach", str(linked))
    assert (linked / ".git").is_file()
    ops = GitOps(linked)
    await ops.ensure_git_exclude()
    (linked / ".pipeline").mkdir()
    (linked / ".pipeline" / "state.json").write_text("{}", encoding="utf-8")
    assert await ops.is_clean()
    assert not (linked / ".git" / "info").exists()


@pytest.mark.parametrize(
    "path", ["../outside.txt", "/outside.txt", "C:\\outside.txt", ".git/config"]
)
async def test_restore_rejects_paths_outside_worktree(git_repo: Path, path: str) -> None:
    with pytest.raises(ValueError, match="repository-relative"):
        await GitOps(git_repo).restore_paths([path])


@pytest.mark.parametrize(
    ("path", "pattern", "expected"),
    [
        ("src/test/OrderTest.java", "src/test/**", True),
        ("src/test/org/example/OrderTest.java", "src/test/**", True),
        ("src/main/Order.java", "src/test/**", False),
        ("web/deep/Order.test.ts", "**/*.test.ts", True),
        ("Order.test.ts", "**/*.test.ts", True),
        ("web/Order.test.tsx", "**/*.test.ts", False),
        ("order_test.go", "**/*_test.go", True),
        ("pkg/order/order_test.go", "**/*_test.go", True),
        ("pkg\\order\\order_test.go", "**/*_test.go", True),
        ("tests/deep/test_order.py", "tests/*", False),
        ("src/tests/test_order.py", "tests/**", False),
        ("tests/test_order.py", "**/tests/**/test_*.py", True),
        ("test_order.py", "**/test_*.py", True),
    ],
)
def test_recursive_test_globs(path: str, pattern: str, expected: bool) -> None:
    assert is_test_file(path, [pattern]) is expected


def test_bidirectional_colocated_go_react_and_readonly_guards() -> None:
    paths = ["pkg/order/order.go", "pkg/order/order_test.go", "web/Order.ts", "web/Order.test.ts"]
    patterns = ["**/*_test.go", "**/*.test.ts"]
    assert check_tamper(paths, patterns, "qa_executor") == [paths[0], paths[2]]
    assert check_tamper(paths, patterns, "dev_fix") == [paths[1], paths[3]]
    assert check_tamper(paths, patterns, "readonly") == paths
    assert check_tamper(paths, [], "qa_executor") == paths
    assert check_tamper([], patterns, "dev_fix") == []
    with pytest.raises(ValueError, match="role"):
        check_tamper(paths, patterns, "typo")


@pytest.mark.parametrize(
    "marker",
    [
        "@Disabled",
        "@Ignore",
        "@pytest.mark.skip",
        "@pytest.mark.skipif(True)",
        "pytest.skip('later')",
        "it.skip('later', () => {})",
        "xit('later', () => {})",
        "xdescribe('later', () => {})",
    ],
)
def test_vacuous_tests_reject_skip_markers_even_with_assertions(marker: str) -> None:
    reasons = check_vacuous_tests(f"+++ b/tests/test_order.py\n+{marker}\n+assert result == 1\n")
    assert any("Skip marker" in reason for reason in reasons)


def test_vacuous_tests_require_assertions_in_added_lines() -> None:
    diff = "+++ b/assert_test.py\n-assert old_result == 1\n assert context == 2\n+def test_new():\n+    pass\n"
    assert any("No assertion" in reason for reason in check_vacuous_tests(diff))
    assert check_vacuous_tests("+++ b/empty.py\n-deleted()\n unchanged()\n") == []
    assert check_vacuous_tests("+def test_new():\n+    # assert something\n+    pass\n")


@pytest.mark.parametrize("assertion", ["assert True", "assert (True)", "assertTrue(true)"])
def test_vacuous_tests_reject_trivial_assertions(assertion: str) -> None:
    diff = f"+def test_new():\n+    {assertion}\n+    useful_call()\n"
    assert any("Vacuous" in reason for reason in check_vacuous_tests(diff))


@pytest.mark.parametrize(
    "assertion",
    [
        "assert result == expected",
        "self.assertEqual(actual, expected)",
        "assertEquals(expected, actual)",
        "expect(actual).toBe(expected)",
        "verify(mock).call()",
        "actual should equal(expected)",
        't.Error("unexpected result")',
        't.Fatalf("bad")',
        'fail("unexpected result")',
        "assert True == actual",
    ],
)
def test_vacuous_tests_accept_common_assertions(assertion: str) -> None:
    assert check_vacuous_tests(f"+{assertion}\n") == []


def test_all_four_test_target_formats() -> None:
    assert format_test_targets(["tests\\test_a.py", "tests/test_b.py"], TargetFormat.PATHS) == (
        "tests/test_a.py tests/test_b.py"
    )
    assert (
        format_test_targets(
            ["src/test/OrderTest.java", "src/test/deep/CsvWriterTest.java"],
            TargetFormat.JAVA_CLASS_NAMES,
        )
        == "OrderTest,CsvWriterTest"
    )
    assert (
        format_test_targets(
            ["pkg/order/a_test.go", "pkg/csv/csv_test.go", "pkg/order/b_test.go"],
            TargetFormat.GO_PACKAGES,
        )
        == "./pkg/order ./pkg/csv"
    )
    assert format_test_targets(["root_test.go"], TargetFormat.GO_PACKAGES) == "."
    assert format_test_targets(["tests/test_a.py"], TargetFormat.ALL) == ""
    for fmt in TargetFormat:
        assert format_test_targets([], fmt) == ""


async def test_subprocess_stdin_unicode_environment_and_callbacks(tmp_path: Path) -> None:
    payload = "中文 prompt\n" * 10000
    stdout_lines, stderr_lines = [], []
    script = """
import json, os, sys
from pathlib import Path
print(json.dumps({'input': sys.stdin.read(), 'utf8': os.environ['PYTHONUTF8'],
                  'extra': os.environ['ANVIL_STAGE2_TEST'], 'cwd': str(Path.cwd())}))
print('诊断', file=sys.stderr)
"""
    result = await run_subprocess_streaming(
        [sys.executable, "-c", script],
        tmp_path,
        stdin_text=payload,
        env_extra={"PYTHONUTF8": "0", "ANVIL_STAGE2_TEST": "injected"},
        on_stdout_line=stdout_lines.append,
        on_stderr_line=stderr_lines.append,
    )
    assert result.exit_code == 0 and not result.timed_out
    assert result.timeout_kind is None and result.duration_sec > 0
    data = json.loads(result.stdout)
    assert data == {"input": payload, "utf8": "1", "extra": "injected", "cwd": str(tmp_path)}
    assert stdout_lines == [result.stdout]
    assert stderr_lines == (["诊断\r\n"] if sys.platform == "win32" else ["诊断\n"])
    assert "".join(stderr_lines) == result.stderr


async def test_subprocess_removes_child_environment_without_mutating_parent(tmp_path, monkeypatch):
    monkeypatch.setenv("ANVIL_TEST_REMOVE", "parent-only")
    monkeypatch.setenv("ANVIL_TEST_KEEP", "preserved")
    overrides = {"ANVIL_TEST_REMOVE": None, "ANVIL_TEST_ABSENT": None, "PYTHONUTF8": None}
    result = await run_subprocess_streaming(
        [
            sys.executable,
            "-c",
            (
                "import json, os; print(json.dumps({k: os.getenv(k) for k in "
                "('ANVIL_TEST_REMOVE', 'ANVIL_TEST_KEEP', 'PYTHONUTF8')}))"
            ),
        ],
        tmp_path,
        env_extra=overrides,
    )
    assert result.exit_code == 0
    assert json.loads(result.stdout) == {
        "ANVIL_TEST_REMOVE": None,
        "ANVIL_TEST_KEEP": "preserved",
        "PYTHONUTF8": "1",
    }
    assert os.environ["ANVIL_TEST_REMOVE"] == "parent-only"
    assert os.environ["ANVIL_TEST_KEEP"] == "preserved"
    assert overrides == {"ANVIL_TEST_REMOVE": None, "ANVIL_TEST_ABSENT": None, "PYTHONUTF8": None}


async def test_subprocess_long_lines_invalid_utf8_and_nonzero_exit(tmp_path: Path) -> None:
    script = """
import sys
sys.stdout.buffer.write(('界' * 100000 + '\\nlast').encode('utf-8'))
sys.stdout.buffer.flush()
sys.stderr.buffer.write(b'bad: \\xff\\n')
sys.exit(7)
"""
    lines = []
    result = await run_subprocess_streaming(
        [sys.executable, "-c", script],
        tmp_path,
        on_stdout_line=lines.append,
    )
    assert result.exit_code == 7 and not result.timed_out
    assert result.stdout == "界" * 100000 + "\nlast"
    assert result.stderr == "bad: \ufffd\n"
    assert lines == ["界" * 100000 + "\n", "last"]


async def test_first_token_timeout_preserves_partial_output(tmp_path: Path) -> None:
    result = await asyncio.wait_for(
        run_subprocess_streaming(
            [
                sys.executable,
                "-c",
                "import sys,time; sys.stdout.write('partial'); sys.stdout.flush(); time.sleep(30)",
            ],
            tmp_path,
            first_token_timeout_sec=0.5,
            total_timeout_sec=10,
        ),
        timeout=15,
    )
    assert result.timed_out and result.timeout_kind == "first_token"
    assert result.exit_code != 0
    assert result.stdout == "partial"
    assert result.duration_sec < 12


async def test_stderr_first_line_disarms_first_timeout_but_total_still_fires(
    tmp_path: Path,
) -> None:
    result = await run_subprocess_streaming(
        [
            sys.executable,
            "-c",
            "import sys,time; print('ready', file=sys.stderr, flush=True); time.sleep(30)",
        ],
        tmp_path,
        first_token_timeout_sec=0.8,
        total_timeout_sec=1.4,
    )
    assert result.timed_out and result.timeout_kind == "total"
    assert "ready" in result.stderr and result.exit_code != 0


async def test_total_timeout_can_precede_first_token_timeout(tmp_path: Path) -> None:
    result = await run_subprocess_streaming(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        tmp_path,
        first_token_timeout_sec=10,
        total_timeout_sec=0.3,
    )
    assert result.timed_out and result.timeout_kind == "total"


async def test_blocked_stdin_does_not_block_the_watchdog(tmp_path: Path) -> None:
    result = await asyncio.wait_for(
        run_subprocess_streaming(
            [sys.executable, "-c", "import time; print('ready', flush=True); time.sleep(30)"],
            tmp_path,
            stdin_text="x" * 8_000_000,
            first_token_timeout_sec=1,
            total_timeout_sec=1.5,
        ),
        timeout=15,
    )
    assert result.timed_out and result.timeout_kind == "total"
    assert "ready" in result.stdout


def process_is_alive(pid: int) -> bool:
    if sys.platform == "win32":
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
        kernel.OpenProcess.restype = ctypes.c_void_p
        kernel.WaitForSingleObject.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
        kernel.CloseHandle.argtypes = [ctypes.c_void_p]
        handle = kernel.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
        if not handle:
            return False
        try:
            return kernel.WaitForSingleObject(handle, 0) == 0x00000102  # WAIT_TIMEOUT
        finally:
            kernel.CloseHandle(handle)
    # A zombie has exited even if an external init has not yet reaped it.
    stat = Path(f"/proc/{pid}/stat")
    try:
        if stat.exists() and stat.read_text().rsplit(")", 1)[1].split()[0] == "Z":
            return False
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


async def test_first_token_timeout_kills_child_and_grandchild_without_hanging(
    tmp_path: Path,
) -> None:
    script = tmp_path / "tree.py"
    script.write_text(
        """
import json, os, socket, subprocess, sys, time
from pathlib import Path
mode = sys.argv[1]
Path(mode + '.pid').write_text(str(os.getpid()))
if mode == 'root':
    subprocess.Popen([sys.executable, __file__, 'child'])
elif mode == 'child':
    subprocess.Popen([sys.executable, __file__, 'grandchild'])
else:
    listener = socket.socket()
    listener.bind(('127.0.0.1', 0))
    listener.listen()
    Path('port.json').write_text(json.dumps(listener.getsockname()[1]))
time.sleep(60)
""",
        encoding="utf-8",
    )
    pids = []
    try:
        result = await asyncio.wait_for(
            run_subprocess_streaming(
                [sys.executable, str(script), "root"],
                tmp_path,
                first_token_timeout_sec=2,
                total_timeout_sec=10,
            ),
            timeout=15,
        )
        assert result.timed_out and result.timeout_kind == "first_token"
        assert result.duration_sec < 12
        for name in ("root", "child", "grandchild"):
            pids.append(int((tmp_path / f"{name}.pid").read_text()))
        assert all(not process_is_alive(pid) for pid in pids)
        port = json.loads((tmp_path / "port.json").read_text())
        with socket.socket() as probe:
            probe.settimeout(1)
            assert probe.connect_ex(("127.0.0.1", port)) != 0
    finally:
        for pid in pids:
            if process_is_alive(pid):
                kill_process_tree(pid)


async def test_subprocess_cancellation_and_callback_errors_cleanup(tmp_path: Path) -> None:
    script = "import os,time; from pathlib import Path; Path('pid').write_text(str(os.getpid())); print('ready', flush=True); time.sleep(30)"
    ready = asyncio.Event()
    task = asyncio.create_task(
        run_subprocess_streaming(
            [sys.executable, "-c", script],
            tmp_path,
            on_stdout_line=lambda _: ready.set(),
        )
    )
    await asyncio.wait_for(ready.wait(), timeout=5)
    pid = int((tmp_path / "pid").read_text())
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not process_is_alive(pid)

    def broken_callback(_: str) -> None:
        raise RuntimeError("subscriber failed")

    with pytest.raises(RuntimeError, match="subscriber failed"):
        await run_subprocess_streaming(
            [sys.executable, "-c", script],
            tmp_path,
            on_stdout_line=broken_callback,
        )
    assert not process_is_alive(int((tmp_path / "pid").read_text()))


def test_windows_tree_kill_uses_taskkill_and_tolerates_exited_process(monkeypatch) -> None:
    calls = []
    monkeypatch.setattr(process, "sys", SimpleNamespace(platform="win32"))
    monkeypatch.setattr(
        process.subprocess, "run", lambda *args, **kwargs: calls.append((args, kwargs))
    )
    kill_process_tree(1234)
    assert calls[0][0][0] == ["taskkill", "/PID", "1234", "/T", "/F"]
    assert calls[0][1]["check"] is False
    assert calls[0][1]["stdout"] == subprocess.DEVNULL
    assert calls[0][1]["stderr"] == subprocess.DEVNULL


@pytest.mark.parametrize("root_exited", [False, True])
def test_unix_tree_kill_escalates_even_if_session_leader_exited(monkeypatch, root_exited) -> None:
    signals = []
    monkeypatch.setattr(process, "sys", SimpleNamespace(platform="linux"))
    monkeypatch.setattr(process, "signal", SimpleNamespace(SIGTERM=15, SIGKILL=9))

    def getpgid(pid):
        if root_exited:
            raise ProcessLookupError
        return pid

    monkeypatch.setattr(process.os, "getpgid", getpgid, raising=False)
    monkeypatch.setattr(process.os, "getpgrp", lambda: 999, raising=False)
    monkeypatch.setattr(process.os, "killpg", lambda *args: signals.append(args), raising=False)
    monkeypatch.setattr(process.time, "sleep", lambda _: None)
    kill_process_tree(1234)
    assert signals == [(1234, 15), (1234, 9)]


@pytest.mark.parametrize("timeout", [0, -1, float("inf"), float("nan")])
async def test_subprocess_rejects_invalid_timeouts(tmp_path: Path, timeout: float) -> None:
    with pytest.raises(ValueError, match="positive and finite"):
        await run_subprocess_streaming([sys.executable], tmp_path, first_token_timeout_sec=timeout)

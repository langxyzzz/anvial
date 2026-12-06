"""Isolated local CLI mocks for the optional Claude and Aider adapters."""

import asyncio
import json
import shutil
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from anvil import doctor
from anvil.adapters import (
    AgentMode,
    AiderBatchAdapter,
    BaseCliAdapter,
    ClaudeStreamAdapter,
    __all__ as adapter_exports,
    get_adapter,
)
from anvil.adapters import aider as aider_module
from anvil.adapters import claude as claude_module

MOCK_CLI = r"""
import json
import os
import sys
import time
from pathlib import Path

engine, *args = sys.argv[1:]
if '--version' in args:
    print(engine + ' mock 2.0.0')
    raise SystemExit(0)

stdin = sys.stdin.read()
invocation = {
    'args': args, 'stdin': stdin, 'cwd': str(Path.cwd()),
    'pythonutf8': os.environ.get('PYTHONUTF8'),
}
if engine == 'aider':
    prompt_file = Path(args[args.index('--message-file') + 1])
    prompt = prompt_file.read_text(encoding='utf-8')
    invocation.update(prompt_file=str(prompt_file), prompt=prompt)
else:
    prompt = stdin
Path(engine + '-invocation.json').write_text(
    json.dumps(invocation, ensure_ascii=False), encoding='utf-8',
)
case = next((arg.split('=', 1)[1] for arg in args if arg.startswith('--mock-case=')), 'normal')
if case in ('first_token', 'total'):
    if case == 'total':
        print('started', flush=True)
    time.sleep(60)
    raise SystemExit(0)

print('diagnostic 中文', file=sys.stderr, flush=True)
if engine == 'aider':
    print('Aider 最终消息', flush=True)
    if case == 'exit_error':
        raise SystemExit(7)
    raise SystemExit(0)

def emit(value):
    print(json.dumps(value, ensure_ascii=False), flush=True)

print('non-JSON progress line')
print('{invalid json')
for value in (None, [], 42, 'text'):
    emit(value)
if case == 'raw':
    print('plain output 中文')
    raise SystemExit(0)
if case == 'empty_assistant':
    emit({'type': 'assistant', 'message': {'content': ''}})
    raise SystemExit(0)
if case == 'early_error':
    emit({'type': 'error', 'message': 'failure before a result'})

emit({'type': 'assistant', 'message': {'content': [
    {'type': 'thinking', 'text': 'private'}, {'type': 'text', 'text': '你好 '},
    {'type': 'tool_use', 'text': 'tool output'},
]}})
emit({'type': 'assistant', 'message': {'content': [{'type': 'text', 'text': '世界'}]}})
emit({'usage': {'input_tokens': 2, 'output_tokens': 3}, 'cost_usd': 0.125})
if case == 'untyped_result':
    emit({'type': 'progress', 'result': 'must not override assistant text'})
if case in ('assistant_only', 'untyped_result'):
    raise SystemExit(0)

text = 'ANVIL_DOCTOR_OK' if 'ANVIL_DOCTOR_OK' in prompt else 'Claude 最终消息'
if case == 'empty_result':
    text = ''
elif case == 'content_result':
    text = [{'type': 'text', 'text': '结果 '}, {'type': 'tool_use', 'text': 'hidden'},
            {'type': 'output_text', 'text': '文本'}]
elif case == 'missing_result':
    text = None
emit({'type': 'result', 'result': text, 'total_cost_usd': '0.25',
      'usage': {'input_tokens': 20, 'output_tokens': 7},
      'is_error': case == 'result_error'})
if case == 'result_only':
    raise SystemExit(0)
if case != 'missing_result':
    emit({'type': 'assistant', 'message': {'content': 'late assistant text'}})
# Repeated totals must not be added, and malformed totals must not erase them.
emit({'type': 'usage', 'tokens': 27, 'cost_usd': 0.25})
if case == 'latest_usage':
    emit({'type': 'result', 'result': '最新结果', 'total_cost_usd': 0.5,
          'usage': {'total_tokens': 41, 'input_tokens': 1, 'output_tokens': 2}})
emit({'usage': {'total_tokens': 'bad'}, 'cost_usd': 'NaN'})
if case == 'type_error':
    emit({'type': 'error', 'message': 'CLI error'})
elif case == 'assistant_error':
    emit({'type': 'assistant', 'is_error': True})
elif case == 'truthy_error':
    emit({'type': 'usage', 'is_error': 'true'})
elif case == 'exit_error':
    raise SystemExit(7)
"""


@pytest.fixture
def mock_clis(tmp_path: Path, monkeypatch) -> dict[str, Path]:
    directory = tmp_path / "mock tools"
    directory.mkdir()
    script = directory / "mock.py"
    script.write_text(MOCK_CLI, encoding="utf-8")
    executables = {}
    for engine in ("claude", "aider"):
        if sys.platform == "win32":
            executable = directory / f"{engine}.cmd"
            executable.write_text(
                f'@echo off\n"{sys.executable}" "{script}" {engine} %*\n',
                encoding="utf-8",
            )
        else:
            executable = directory / engine
            executable.write_text(
                f'#!/bin/sh\nexec "{sys.executable}" "{script}" {engine} "$@"\n',
                encoding="utf-8",
            )
            executable.chmod(0o755)
        executables[engine] = executable
    original_which = shutil.which

    def which(name, *args, **kwargs):
        if name in ("claude", "aider"):
            path = executables.get(name)
            return str(path) if path is not None else None
        if name in ("codex", "agy", "git"):
            return None  # Doctor tests never call installed agents or Git.
        return original_which(name, *args, **kwargs)

    monkeypatch.setattr(shutil, "which", which)
    return executables


def read_invocation(cwd: Path, engine: str) -> dict:
    return json.loads((cwd / f"{engine}-invocation.json").read_text(encoding="utf-8"))


@pytest.mark.parametrize(
    "mode,model",
    [
        (AgentMode.READ_ONLY, "test-model"),
        (AgentMode.WORKSPACE_WRITE, "default"),
        ("read_only", "default"),
        ("workspace_write", "test-model"),
    ],
)
async def test_claude_long_stdin_command_and_stream(
    tmp_path: Path, mock_clis, monkeypatch, mode, model
) -> None:
    cwd = tmp_path / "workspace 中文"
    cwd.mkdir()
    prompt = ('长中文 prompt & | <> % ! "\n' * 12_000) + "end"
    extras = ["--mock-extra", "two words"]
    lines = []
    calls = []
    original_run = claude_module.run_subprocess_streaming

    async def record_command(cmd, **kwargs):
        calls.append((cmd, kwargs))
        return await original_run(cmd, **kwargs)

    monkeypatch.setattr(claude_module, "run_subprocess_streaming", record_command)
    monkeypatch.setenv("PYTHONUTF8", "0")
    result = await ClaudeStreamAdapter().run(
        prompt,
        cwd / ".." / cwd.name,
        mode,
        model=model,
        first_token_timeout_sec=10,
        total_timeout_sec=20,
        extra_args=extras,
        on_stream_line=lines.append,
    )
    invocation = read_invocation(cwd, "claude")
    expected = ["-p", "--verbose", "--output-format", "stream-json", "--no-session-persistence"]
    if model != "default":
        expected += ["--model", model]
    if AgentMode(mode) == AgentMode.READ_ONLY:
        expected += ["--allowedTools", "Read,Glob,Grep"]
    expected += extras
    assert invocation["args"] == expected
    assert calls[0][0] == [str(mock_clis["claude"].resolve()), *expected]
    assert invocation["stdin"] == prompt and prompt not in invocation["args"]
    assert invocation["pythonutf8"] == "1"
    assert Path(invocation["cwd"]) == cwd.resolve()
    assert calls[0][1]["cwd"] == cwd.resolve()
    assert calls[0][1]["stdin_text"] == prompt
    assert calls[0][1]["first_token_timeout_sec"] == 10
    assert calls[0][1]["total_timeout_sec"] == 20
    assert extras == ["--mock-extra", "two words"]
    assert result.success and result.exit_code == 0 and not result.timed_out
    assert result.final_text == "Claude 最终消息"
    assert result.tokens == 27 and result.cost_usd == 0.25
    assert result.duration_sec >= 0 and result.timeout_kind is None
    assert "diagnostic 中文" in result.raw_stderr
    assert "{invalid json" in result.raw_stdout
    assert "".join(lines) == result.raw_stdout


@pytest.mark.parametrize(
    "case,expected,tokens,cost",
    [
        ("result_only", "Claude 最终消息", 27, 0.25),
        ("assistant_only", "你好 世界", 5, 0.125),
        ("untyped_result", "你好 世界", 5, 0.125),
        ("missing_result", "你好 世界", 27, 0.25),
        ("empty_result", "", 27, 0.25),
        ("empty_assistant", "", None, None),
        ("content_result", "结果 文本", 27, 0.25),
        ("latest_usage", "最新结果", 41, 0.5),
        ("raw", None, None, None),
    ],
)
async def test_claude_result_fallback_and_latest_usage(
    tmp_path: Path, mock_clis, case, expected, tokens, cost
) -> None:
    result = await ClaudeStreamAdapter().run(
        "hello", tmp_path, AgentMode.READ_ONLY, extra_args=[f"--mock-case={case}"]
    )
    assert result.success
    assert result.final_text == (result.raw_stdout if expected is None else expected)
    assert result.tokens == tokens and result.cost_usd == cost
    assert "{invalid json" in result.raw_stdout
    assert "--model" not in read_invocation(tmp_path, "claude")["args"]


@pytest.mark.parametrize(
    "case,exit_code,success",
    [
        ("result_error", 0, False),
        ("assistant_error", 0, False),
        ("type_error", 0, False),
        ("early_error", 0, False),
        ("exit_error", 7, False),
        ("truthy_error", 0, True),
    ],
)
async def test_claude_reports_structured_and_process_failures(
    tmp_path: Path, mock_clis, case, exit_code, success
) -> None:
    result = await ClaudeStreamAdapter().run(
        "hello", tmp_path, AgentMode.READ_ONLY, extra_args=[f"--mock-case={case}"]
    )
    assert result.success is success and result.exit_code == exit_code
    assert result.final_text == "Claude 最终消息"
    assert not result.timed_out and result.timeout_kind is None


@pytest.mark.parametrize("mode", [AgentMode.READ_ONLY, "read_only"])
async def test_aider_rejects_read_only_before_lookup_or_temporary_files(
    tmp_path: Path, monkeypatch, mode
) -> None:
    def forbidden(*args, **kwargs):
        pytest.fail("read_only must be rejected before executable lookup or temporary files")

    monkeypatch.setattr(AiderBatchAdapter, "_command", forbidden)
    monkeypatch.setattr(shutil, "which", forbidden)
    monkeypatch.setattr(aider_module, "TemporaryDirectory", forbidden)
    with pytest.raises(
        ValueError, match="AiderBatchAdapter.*only supports workspace_write.*read_only"
    ):
        await AiderBatchAdapter().run("hello", tmp_path, mode)


@pytest.mark.parametrize(
    "mode,model,case,exit_code",
    [
        (AgentMode.WORKSPACE_WRITE, "test-model", "normal", 0),
        ("workspace_write", "default", "normal", 0),
        (AgentMode.WORKSPACE_WRITE, "default", "exit_error", 7),
    ],
)
async def test_aider_long_utf8_file_command_and_cleanup(
    tmp_path: Path, mock_clis, monkeypatch, mode, model, case, exit_code
) -> None:
    cwd = tmp_path / "workspace 中文"
    cwd.mkdir()
    prompt = ('长中文 UTF-8 prompt & | <> % ! "\n' * 12_000) + "end"
    extras = ["--mock-extra", "two words", f"--mock-case={case}"]
    original_extras = extras.copy()
    lines = []
    calls = []
    original_run = aider_module.run_subprocess_streaming

    async def record_command(cmd, **kwargs):
        calls.append((cmd, kwargs))
        return await original_run(cmd, **kwargs)

    monkeypatch.setattr(aider_module, "run_subprocess_streaming", record_command)
    monkeypatch.setenv("PYTHONUTF8", "0")
    result = await AiderBatchAdapter().run(
        prompt,
        cwd / ".." / cwd.name,
        mode,
        model=model,
        first_token_timeout_sec=10,
        total_timeout_sec=20,
        extra_args=extras,
        on_stream_line=lines.append,
    )
    invocation = read_invocation(cwd, "aider")
    prompt_file = Path(invocation["prompt_file"])
    expected = ["--message-file", str(prompt_file), "--yes-always", "--no-auto-commits"]
    if model != "default":
        expected += ["--model", model]
    expected += extras
    assert invocation["args"] == expected
    assert calls[0][0] == [str(mock_clis["aider"].resolve()), *expected]
    assert invocation["prompt"] == prompt and prompt not in invocation["args"]
    assert invocation["stdin"] == "" and "stdin_text" not in calls[0][1]
    assert invocation["pythonutf8"] == "1"
    assert Path(invocation["cwd"]) == cwd.resolve()
    assert calls[0][1]["cwd"] == cwd.resolve()
    assert calls[0][1]["first_token_timeout_sec"] == 10
    assert calls[0][1]["total_timeout_sec"] == 20
    assert extras == original_extras
    assert result.success is (exit_code == 0) and result.exit_code == exit_code
    assert result.final_text == result.raw_stdout
    assert result.raw_stdout.splitlines() == ["Aider 最终消息"]
    assert "diagnostic 中文" in result.raw_stderr
    assert "".join(lines) == result.raw_stdout
    assert result.duration_sec >= 0 and not result.timed_out and result.timeout_kind is None
    assert result.tokens is None and result.cost_usd is None
    assert prompt_file.name == "prompt.md" and prompt_file.parent.name.startswith("anvil-aider-")
    assert not prompt_file.exists() and not prompt_file.parent.exists()


@pytest.mark.parametrize("failure_at", ["lookup", "process"])
async def test_aider_cleans_prompt_on_exceptions(tmp_path: Path, monkeypatch, failure_at) -> None:
    paths = []
    prompt = "中文临时文件\n"

    def temporary_directory(**kwargs):
        directory = TemporaryDirectory(dir=tmp_path, **kwargs)
        paths.append(Path(directory.name) / "prompt.md")
        return directory

    def command(self):
        assert paths[0].read_text(encoding="utf-8") == prompt
        if failure_at == "lookup":
            raise FileNotFoundError("missing aider")
        return ["aider"]

    async def broken_process(cmd, **kwargs):
        assert Path(cmd[cmd.index("--message-file") + 1]) == paths[0]
        assert paths[0].read_text(encoding="utf-8") == prompt
        raise RuntimeError("launch failure")

    monkeypatch.setattr(aider_module, "TemporaryDirectory", temporary_directory)
    monkeypatch.setattr(AiderBatchAdapter, "_command", command)
    monkeypatch.setattr(aider_module, "run_subprocess_streaming", broken_process)
    error = FileNotFoundError if failure_at == "lookup" else RuntimeError
    with pytest.raises(error, match="missing aider|launch failure"):
        await AiderBatchAdapter().run(prompt, tmp_path, AgentMode.WORKSPACE_WRITE)
    assert len(paths) == 1
    assert not paths[0].exists() and not paths[0].parent.exists()


async def test_aider_cleans_prompt_on_task_cancellation(tmp_path: Path, monkeypatch) -> None:
    paths = []
    entered = asyncio.Event()

    async def blocked_process(cmd, **kwargs):
        paths.append(Path(cmd[cmd.index("--message-file") + 1]))
        assert paths[0].read_text(encoding="utf-8") == "中文取消"
        entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(AiderBatchAdapter, "_command", lambda self: ["aider"])
    monkeypatch.setattr(aider_module, "run_subprocess_streaming", blocked_process)
    task = asyncio.create_task(
        AiderBatchAdapter().run("中文取消", tmp_path, AgentMode.WORKSPACE_WRITE)
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=5)
        assert paths[0].is_file()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert not paths[0].exists() and not paths[0].parent.exists()


@pytest.mark.parametrize("engine", ["claude", "aider"])
@pytest.mark.parametrize("kind", ["first_token", "total"])
async def test_extended_adapter_timeouts_and_cleanup(
    tmp_path: Path, mock_clis, engine, kind
) -> None:
    mode = AgentMode.READ_ONLY if engine == "claude" else AgentMode.WORKSPACE_WRITE
    result = await get_adapter(engine).run(
        "hello",
        tmp_path,
        mode,
        extra_args=[f"--mock-case={kind}"],
        first_token_timeout_sec=2 if kind == "first_token" else 10,
        total_timeout_sec=10 if kind == "first_token" else 3,
    )
    assert not result.success and result.timed_out and result.timeout_kind == kind
    assert result.exit_code != 0 and result.duration_sec > 0
    assert result.final_text == result.raw_stdout
    if engine == "aider":
        prompt_file = Path(read_invocation(tmp_path, engine)["prompt_file"])
        assert not prompt_file.exists() and not prompt_file.parent.exists()


def test_extended_adapter_factory_exports_and_unknown_engine(mock_clis) -> None:
    for engine, adapter_type in (("claude", ClaudeStreamAdapter), ("aider", AiderBatchAdapter)):
        adapter = get_adapter(engine)
        assert isinstance(adapter, adapter_type) and isinstance(adapter, BaseCliAdapter)
        assert adapter.engine_name == engine
        assert adapter_type.__name__ in adapter_exports
        assert adapter.is_available() == (True, str(mock_clis[engine].resolve()))
    with pytest.raises(ValueError) as error:
        get_adapter("unsupported")
    assert str(error.value) == (
        "Unknown engine 'unsupported'; supported engines: codex, agy, claude, aider"
    )


@pytest.fixture
def doctor_prerequisites(monkeypatch):
    """Stub core probes, leaving optional version checks on the local mocks."""
    calls = []
    original_check = doctor._check_version

    async def check_version(name, optional=False):
        calls.append((name, optional))
        if name in ("claude", "aider"):
            return await original_check(name, optional=optional)
        return doctor.DoctorCheckItem(name=name, ok=True, detail="isolated prerequisite")

    async def check_tree():
        return doctor.DoctorCheckItem(name="process_tree", ok=True, detail="isolated probe")

    monkeypatch.setattr(doctor, "_check_version", check_version)
    monkeypatch.setattr(doctor, "_check_process_tree", check_tree)
    monkeypatch.setattr(
        doctor,
        "_check_utf8",
        lambda: doctor.DoctorCheckItem(name="utf8", ok=True, detail="isolated UTF-8 host"),
    )
    return calls


@pytest.mark.parametrize("live", [False, True])
async def test_doctor_optional_versions_and_claude_only_live_smoke(
    tmp_path: Path, mock_clis, doctor_prerequisites, monkeypatch, live
) -> None:
    workspaces = []
    engines = []
    original_run = ClaudeStreamAdapter.run

    async def record_claude(self, prompt, cwd, mode, **kwargs):
        assert cwd != tmp_path and cwd.is_dir()
        assert mode == AgentMode.READ_ONLY and "ANVIL_DOCTOR_OK" in prompt
        workspaces.append(cwd)
        result = await original_run(self, prompt, cwd, mode, **kwargs)
        invocation = read_invocation(cwd, "claude")
        args = invocation["args"]
        assert args[args.index("--allowedTools") + 1] == "Read,Glob,Grep"
        assert invocation["stdin"] == prompt
        return result

    def record_adapter(engine):
        engines.append(engine)
        assert engine != "aider", "Aider does not support the doctor's read-only smoke test"
        return get_adapter(engine)

    monkeypatch.setattr(ClaudeStreamAdapter, "run", record_claude)
    monkeypatch.setattr(doctor, "get_adapter", record_adapter)
    checks = await doctor.run_doctor(check_live_cli=live)
    assert doctor_prerequisites == [
        ("git", False), ("codex", True), ("agy", True), ("claude", True), ("aider", True)
    ]
    names = [item.name for item in checks]
    expected = ["git", "python", "utf8", "codex", "agy", "claude", "aider", "process_tree"]
    assert names == expected + (["claude_live"] if live else [])
    by_name = {item.name: item for item in checks}
    for engine in ("claude", "aider"):
        check = by_name[engine]
        assert check.ok and not check.warning
        assert f"{engine} mock 2.0.0" in check.detail
        assert str(mock_clis[engine].resolve()) in check.detail
    assert "aider_live" not in by_name
    if live:
        assert by_name["claude_live"].ok, by_name["claude_live"].detail
        assert engines == ["codex", "agy", "claude"]
        assert len(workspaces) == 1 and not workspaces[0].exists()
    else:
        assert engines == [] and workspaces == []
    assert not (tmp_path / "claude-invocation.json").exists()
    assert not (tmp_path / "aider-invocation.json").exists()


@pytest.mark.parametrize("live", [False, True])
async def test_doctor_missing_extended_clis_are_nonfatal_warnings(
    mock_clis, doctor_prerequisites, monkeypatch, live
) -> None:
    mock_clis.clear()

    async def forbidden_live(adapter):
        pytest.fail("missing optional agents must not receive live requests")

    monkeypatch.setattr(doctor, "_check_live_cli", forbidden_live)
    checks = await doctor.run_doctor(check_live_cli=live)
    by_name = {item.name: item for item in checks}
    for engine in ("claude", "aider"):
        check = by_name[engine]
        assert not check.ok and check.warning
        assert check.detail == f"{engine} executable not found on PATH"
    assert not any(item.name.endswith("_live") for item in checks)
    # This is also the CLI's failure-exit predicate: optional misses are nonfatal.
    assert not any(not item.ok and not item.warning for item in checks)

"""Real local CLI mocks, event dispatch, and the doctor's process-tree probe."""

import asyncio
import json
import os
import shutil
import sys
from pathlib import Path

import pytest

from anvil import doctor
from anvil.adapters import AdapterResult, AgentMode, AgyAdapter, CodexAdapter, get_adapter
from anvil.adapters import codex as codex_module
from anvil.adapters.base import _command_for_executable
from anvil.events import AnvilEvent, EventBus

MOCK_CLI = r"""
import json
import os
import sys
import time
from pathlib import Path

engine, *args = sys.argv[1:]
if '--version' in args:
    print(engine + ' mock 1.2.3')
    raise SystemExit(0)

prompt = sys.stdin.read()
invocation = {'args': args, 'stdin': prompt, 'cwd': str(Path.cwd())}
if '--mock-env-probe' in args:
    names = {
        'CODEX_APP_RUNTIME_CLI_PATH', 'CODEX_APP_TOOLS_PIPE_PATH',
        'CODEX_INTERNAL_ORIGINATOR_OVERRIDE', 'CODEX_WINDOWS_REGISTERED_CORE',
        'CODEX_WINDOWS_SANDBOX_PACKAGE_FAMILY', 'CODEX_THREAD_ID',
        'CODEX_SESSION_ID', 'CODEX_TOOL_CALL_ID', 'OPENAI_API_KEY', 'CODEX_API_KEY',
        'CODEX_HOME', 'CODEX_PERMISSION_PROFILE', 'CODEX_TASK_WORKSPACE_VERIFYING_IDENTITY',
        'HTTPS_PROXY', 'PATH',
    }
    invocation['environment'] = {
        key.upper(): value for key, value in os.environ.items() if key.upper() in names
    }
Path(engine + '-invocation.json').write_text(
    json.dumps(invocation, ensure_ascii=False),
    encoding='utf-8',
)
case = next((arg.split('=', 1)[1] for arg in args if arg.startswith('--mock-case=')), 'normal')
if case in ('first_token', 'total'):
    if case == 'total':
        print('started', flush=True)
    time.sleep(60)
    raise SystemExit(0)

def emit(value):
    print(json.dumps(value, ensure_ascii=False), flush=True)

print('diagnostic 中文', file=sys.stderr, flush=True)
if case == 'raw':
    print('plain output 中文')
    print('not JSON either')
    raise SystemExit(0)

if case == 'bad_schema':
    for value in (None, [], 42, 'text', {'usage': 'bad'}, {'tokens': True},
                  {'usage': {'input_tokens': [], 'output_tokens': 'oops'}},
                  {'cost_usd': 'NaN'}, {'tokens': 'Infinity'},
                  {'type': 'assistant', 'message': None}):
        emit(value)
    raise SystemExit(0)

print('non-JSON progress line')
print('{invalid json')
if engine == 'codex':
    if case == 'recovered_error':
        emit({'type': 'error', 'message': 'Reconnecting... 2/5 (workspace routing discovery failed)'})
    emit({'type': 'item.completed', 'item': {'type': 'agent_message', 'text': 'first answer'}})
    emit({'type': 'item.updated', 'item': {'type': 'agent_message', 'text': 'partial'}})
    emit({'type': 'item.completed', 'item': {'type': 'command_execution', 'text': 'tool output'}})
    emit({'type': 'item.completed', 'item': {'type': 'agent_message', 'text': 'JSONL 最终消息'}})
    if case == 'content':
        emit({'type': 'message', 'role': 'assistant', 'content': [
            {'type': 'output_text', 'text': 'content '}, {'type': 'text', 'text': '文本'}]})
    if case != 'unresolved_error':
        emit({'type': 'turn.completed', 'usage': {
            'input_tokens': 12, 'cached_input_tokens': 5, 'output_tokens': 3}, 'cost_usd': 0.125})
    if case in ('unresolved_error', 'late_error'):
        emit({'type': 'error', 'message': 'unresolved CLI failure'})
    emit({'usage': {'tokens': 'bad'}, 'cost_usd': 'NaN'})
    if case not in ('no_file', 'content'):
        output = Path(args[args.index('-o') + 1])
        output.write_text('' if case == 'empty_file' else '文件中的最终消息\n', encoding='utf-8')
else:
    emit({'type': 'assistant', 'message': {'role': 'assistant', 'content': [
        {'type': 'thinking', 'thinking': 'private'}, {'type': 'text', 'text': '你好 '},
        {'type': 'tool_use', 'text': 'not assistant prose'}]}})
    emit({'type': 'assistant', 'message': {'content': [{'type': 'text', 'text': '世界'}]}})
    if case != 'assistant_only':
        emit({'type': 'result', 'result': 'AGY 最终消息', 'total_cost_usd': '0.25',
              'usage': {'input_tokens': 20, 'output_tokens': 7}})
        # The same cumulative usage must not be charged twice.
        emit({'type': 'usage', 'tokens': 27, 'cost_usd': 0.25})

if case == 'structured_error':
    emit({'type': 'turn.failed' if engine == 'codex' else 'result', 'is_error': True})
if case == 'exit_error':
    raise SystemExit(7)
"""


@pytest.fixture
def mock_clis(tmp_path: Path, monkeypatch) -> dict[str, Path]:
    directory = tmp_path / "mock tools"
    directory.mkdir()
    script = directory / "mock.py"
    script.write_text(MOCK_CLI, encoding="utf-8")
    executables = {}
    for engine in ("codex", "agy"):
        if sys.platform == "win32":
            executable = directory / f"{engine}.cmd"
            executable.write_text(
                f'@echo off\n"{sys.executable}" "{script}" {engine} %*\n',
                encoding="utf-8",
            )
        else:
            executable = directory / engine
            # sh only launches the local Python mock; the prompt stays on stdin.
            executable.write_text(
                f'#!/bin/sh\nexec "{sys.executable}" "{script}" {engine} "$@"\n',
                encoding="utf-8",
            )
            executable.chmod(0o755)
        executables[engine] = executable
    original_which = shutil.which

    def which(name, *args, **kwargs):
        if name in executables:
            return str(executables[name])
        return original_which(name, *args, **kwargs)

    monkeypatch.setattr(shutil, "which", which)
    return executables


@pytest.fixture
def event() -> AnvilEvent:
    return AnvilEvent(
        timestamp="2026-12-05T00:00:00Z",
        task_id="test-task",
        event_type="agent_output",
        payload={"text": "你好"},
    )


async def test_event_bus_dispatches_sync_async_and_isolates_errors(event, caplog) -> None:
    bus = EventBus()
    received = []

    def sync_subscriber(value):
        received.append(("sync", value))

    async def async_subscriber(value):
        await asyncio.sleep(0)
        received.append(("async", value))

    def broken_sync(value):
        raise ValueError("sync subscriber failed")

    async def broken_async(value):
        await asyncio.sleep(0)
        raise RuntimeError("async subscriber failed")

    for callback in (broken_sync, sync_subscriber, broken_async, async_subscriber):
        bus.subscribe(callback)
    bus.subscribe(sync_subscriber)
    await bus.emit(event)
    assert received == [("sync", event), ("async", event)]
    assert "sync subscriber failed" in caplog.text
    assert "async subscriber failed" in caplog.text
    bus.unsubscribe(sync_subscriber)
    bus.unsubscribe(sync_subscriber)
    received.clear()
    await bus.emit(event)
    assert received == [("async", event)]


async def test_event_bus_subscription_changes_apply_to_next_event(event) -> None:
    bus = EventBus()
    received = []

    def later(value):
        received.append("later")

    def change(value):
        received.append("change")
        bus.unsubscribe(change)
        bus.subscribe(later)

    bus.subscribe(change)
    await bus.emit(event)
    assert received == ["change"]
    await bus.emit(event)
    assert received == ["change", "later"]


async def test_event_bus_awaits_sync_returned_awaitable(event) -> None:
    bus = EventBus()
    received = []

    async def record(value):
        await asyncio.sleep(0)
        received.append(value)

    bus.subscribe(lambda value: record(value))
    await bus.emit(event)
    assert received == [event]


async def test_event_bus_preserves_cancellation(event) -> None:
    bus = EventBus()

    async def cancelled(value):
        raise asyncio.CancelledError

    bus.subscribe(cancelled)
    with pytest.raises(asyncio.CancelledError):
        await bus.emit(event)


@pytest.mark.parametrize(
    "mode,sandbox",
    [
        (AgentMode.READ_ONLY, "read-only"),
        (AgentMode.WORKSPACE_WRITE, "workspace-write"),
    ],
)
async def test_codex_stdin_file_output_and_command(
    tmp_path: Path,
    mock_clis,
    mode,
    sandbox,
    monkeypatch,
) -> None:
    cwd = tmp_path / "workspace 中文"
    cwd.mkdir()
    prompt = ('中文 prompt & | <> % ! "\n' * 12_000) + "end"
    lines = []
    commands = []
    original_run = codex_module.run_subprocess_streaming

    async def record_command(cmd, **kwargs):
        commands.append(cmd)
        return await original_run(cmd, **kwargs)

    monkeypatch.setattr(codex_module, "run_subprocess_streaming", record_command)
    extra_args = ["--mock-extra", "two words"]
    result = await CodexAdapter().run(
        prompt,
        cwd,
        mode,
        model="test-model",
        extra_args=extra_args,
        on_stream_line=lines.append,
    )
    invocation = json.loads((cwd / "codex-invocation.json").read_text(encoding="utf-8"))
    args = invocation["args"]
    output_path = Path(args[args.index("-o") + 1])
    assert commands[0] == [
        str(mock_clis["codex"].resolve()),
        "exec",
        "--json",
        "--ephemeral",
        "--sandbox",
        sandbox,
        "-C",
        str(cwd.resolve()),
        "-o",
        str(output_path),
        "-m",
        "test-model",
        *extra_args,
        "-",
    ]
    assert invocation["stdin"] == prompt and prompt not in args
    assert Path(invocation["cwd"]) == cwd
    assert result.success and result.exit_code == 0 and not result.timed_out
    assert result.final_text == "文件中的最终消息\n"
    assert result.tokens == 15 and result.cost_usd == 0.125
    assert "diagnostic 中文" in result.raw_stderr
    assert "non-JSON progress" in result.raw_stdout
    assert "".join(lines) == result.raw_stdout
    assert not output_path.exists() and not output_path.parent.exists()
    assert extra_args == ["--mock-extra", "two words"]


@pytest.mark.parametrize("engine", ["codex", "agy"])
@pytest.mark.parametrize("mode", list(AgentMode))
async def test_only_codex_detaches_desktop_context_and_preserves_permissions(
    tmp_path: Path, mock_clis, monkeypatch, engine, mode
) -> None:
    desktop = {
        "CODEX_APP_RUNTIME_CLI_PATH": "stale-runtime",
        "CODEX_APP_TOOLS_PIPE_PATH": "stale-tools-pipe",
        "CODEX_INTERNAL_ORIGINATOR_OVERRIDE": "Codex Desktop",
        "CODEX_WINDOWS_REGISTERED_CORE": "1",
        "CODEX_WINDOWS_SANDBOX_PACKAGE_FAMILY": "stale-package",
        "CODEX_THREAD_ID": "parent-thread",
        "CODEX_SESSION_ID": "parent-session",
        "CODEX_TOOL_CALL_ID": "parent-tool-call",
    }
    preserved = {
        "OPENAI_API_KEY": "test-openai-key",
        "CODEX_API_KEY": "test-codex-key",
        "CODEX_HOME": str(tmp_path / "codex home"),
        "CODEX_PERMISSION_PROFILE": "test-permission-profile",
        "CODEX_TASK_WORKSPACE_VERIFYING_IDENTITY": "test-workspace-identity",
        "HTTPS_PROXY": "http://example.test:3128",
        "PATH": os.environ["PATH"],
    }
    original = desktop | preserved
    for name, value in original.items():
        monkeypatch.setenv(name, value)
    # Windows normalizes names; also cover mixed-case inheritance on Unix.
    monkeypatch.setenv("cOdEx_ApP_ToOlS_PiPe_PaTh", desktop["CODEX_APP_TOOLS_PIPE_PATH"])
    adapter = CodexAdapter() if engine == "codex" else AgyAdapter()
    result = await adapter.run("hello", tmp_path, mode, extra_args=["--mock-env-probe"])
    assert result.success
    invocation = json.loads((tmp_path / f"{engine}-invocation.json").read_text(encoding="utf-8"))
    child = invocation["environment"]
    assert {key: child[key] for key in preserved} == preserved
    if engine == "codex":
        assert not desktop.keys() & child.keys()
    else:
        assert {key: child[key] for key in desktop} == desktop
    assert {name: os.environ[name] for name in original} == original
    assert os.environ["cOdEx_ApP_ToOlS_PiPe_PaTh"] == desktop["CODEX_APP_TOOLS_PIPE_PATH"]


@pytest.mark.parametrize(
    "case,expected",
    [
        ("no_file", "JSONL 最终消息"),
        ("empty_file", ""),
        ("content", "content 文本"),
    ],
)
async def test_codex_fallback_and_empty_file(tmp_path: Path, mock_clis, case, expected) -> None:
    result = await CodexAdapter().run(
        "hello",
        tmp_path,
        AgentMode.READ_ONLY,
        extra_args=[f"--mock-case={case}"],
    )
    assert result.success and result.final_text == expected
    invocation = json.loads((tmp_path / "codex-invocation.json").read_text(encoding="utf-8"))
    assert "-m" not in invocation["args"]
    output = Path(invocation["args"][invocation["args"].index("-o") + 1])
    assert not output.parent.exists()


@pytest.mark.parametrize(
    ("case", "success"),
    [("recovered_error", True), ("unresolved_error", False), ("late_error", False)],
)
async def test_codex_distinguishes_recovered_stream_errors_from_failures(
    tmp_path: Path, mock_clis, case: str, success: bool
) -> None:
    result = await CodexAdapter().run(
        "hello", tmp_path, AgentMode.READ_ONLY, extra_args=[f"--mock-case={case}"]
    )
    assert result.exit_code == 0
    assert result.success is success
    assert result.final_text == "文件中的最终消息\n"
    assert '"type": "error"' in result.raw_stdout


async def test_codex_cleans_temporary_output_when_process_raises(
    tmp_path: Path, mock_clis, monkeypatch
):
    paths = []

    async def broken_process(cmd, **kwargs):
        path = Path(cmd[cmd.index("-o") + 1])
        paths.append(path)
        path.write_text("partial", encoding="utf-8")
        raise RuntimeError("launch failure")

    monkeypatch.setattr(codex_module, "run_subprocess_streaming", broken_process)
    with pytest.raises(RuntimeError, match="launch failure"):
        await CodexAdapter().run("hello", tmp_path, AgentMode.READ_ONLY)
    assert paths and not paths[0].parent.exists()


@pytest.mark.parametrize("mode", list(AgentMode))
async def test_agy_stdin_ndjson_and_command(tmp_path: Path, mock_clis, mode) -> None:
    prompt = "超长中文 stdin\n" * 15_000
    lines = []
    extras = ["--mock-extra", "two words"]
    result = await AgyAdapter().run(
        prompt,
        tmp_path,
        mode,
        model="test-model",
        total_timeout_sec=19.9,
        extra_args=extras,
        on_stream_line=lines.append,
    )
    invocation = json.loads((tmp_path / "agy-invocation.json").read_text(encoding="utf-8"))
    expected_mode = "plan" if mode == AgentMode.READ_ONLY else "accept-edits"
    assert invocation["args"] == [
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--mode",
        expected_mode,
        "--sandbox",
        "--print-timeout",
        "19s",
        "--model",
        "test-model",
        *extras,
    ]
    stdin_event = json.loads(invocation["stdin"].strip())
    assert stdin_event["event"] == "user" and stdin_event["message"]["role"] == "user"
    content = stdin_event["message"]["content"]
    assert content.endswith(prompt)
    assert "--dangerously-skip-permissions" not in invocation["args"]
    if mode == AgentMode.READ_ONLY:
        assert "list_dir、view_file、grep_search、find_by_name" in content
        assert "不要调用 run_command" in content
    else:
        assert "write_to_file、replace_file_content、multi_replace_file_content" in content
        assert "仅可编辑本次角色指令允许的文件" in content
        assert "编译和测试由编排器执行" in content
    assert prompt not in invocation["args"]
    assert result.success and result.exit_code == 0
    assert result.final_text == "AGY 最终消息"
    assert result.tokens == 27 and result.cost_usd == 0.25
    assert "diagnostic 中文" in result.raw_stderr
    assert "{invalid json" in result.raw_stdout
    assert "".join(lines) == result.raw_stdout


async def test_agy_collects_assistant_blocks_without_result(tmp_path: Path, mock_clis) -> None:
    result = await AgyAdapter().run(
        "hello",
        tmp_path,
        AgentMode.READ_ONLY,
        extra_args=["--mock-case=assistant_only"],
    )
    assert result.success and result.final_text == "你好 世界"
    assert result.tokens is None and result.cost_usd is None
    invocation = json.loads((tmp_path / "agy-invocation.json").read_text(encoding="utf-8"))
    assert "--model" not in invocation["args"]


async def test_agy_falls_back_to_raw_stdout(tmp_path: Path, mock_clis) -> None:
    result = await AgyAdapter().run(
        "hello",
        tmp_path,
        AgentMode.READ_ONLY,
        extra_args=["--mock-case=raw"],
    )
    assert result.success
    assert result.final_text == result.raw_stdout
    assert result.raw_stdout.splitlines() == ["plain output 中文", "not JSON either"]


@pytest.mark.parametrize("engine", ["codex", "agy"])
async def test_adapters_tolerate_non_object_events_and_invalid_metrics(
    tmp_path: Path,
    mock_clis,
    engine,
) -> None:
    result = await get_adapter(engine).run(
        "hello",
        tmp_path,
        AgentMode.READ_ONLY,
        extra_args=["--mock-case=bad_schema"],
    )
    assert result.success and result.tokens is None and result.cost_usd is None


@pytest.mark.parametrize("engine", ["codex", "agy"])
@pytest.mark.parametrize("case", ["exit_error", "structured_error"])
async def test_adapters_report_failed_runs(tmp_path: Path, mock_clis, engine, case) -> None:
    result = await get_adapter(engine).run(
        "hello",
        tmp_path,
        AgentMode.READ_ONLY,
        extra_args=[f"--mock-case={case}"],
    )
    assert not result.success
    assert result.exit_code == (7 if case == "exit_error" else 0)
    assert not result.timed_out


@pytest.mark.parametrize("engine", ["codex", "agy"])
@pytest.mark.parametrize("kind", ["first_token", "total"])
async def test_adapters_propagate_timeouts(tmp_path: Path, mock_clis, engine, kind) -> None:
    result = await get_adapter(engine).run(
        "hello",
        tmp_path,
        AgentMode.READ_ONLY,
        extra_args=[f"--mock-case={kind}"],
        first_token_timeout_sec=0.7 if kind == "first_token" else 5,
        total_timeout_sec=5 if kind == "first_token" else 0.9,
    )
    assert not result.success and result.timed_out and result.timeout_kind == kind
    assert result.exit_code != 0
    if engine == "codex":
        invocation = json.loads((tmp_path / "codex-invocation.json").read_text(encoding="utf-8"))
        output = Path(invocation["args"][invocation["args"].index("-o") + 1])
        assert not output.parent.exists()


def test_factory_and_executable_availability(mock_clis) -> None:
    assert isinstance(get_adapter("codex"), CodexAdapter)
    assert isinstance(get_adapter("agy"), AgyAdapter)
    for engine in ("codex", "agy"):
        assert get_adapter(engine).is_available() == (True, str(mock_clis[engine].resolve()))
    with pytest.raises(ValueError, match="Unknown engine.*supported engines: codex, agy"):
        get_adapter("unsupported")


async def test_missing_executable_has_clear_error(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(shutil, "which", lambda name: None)
    assert CodexAdapter().is_available() == (False, "codex executable not found on PATH")
    with pytest.raises(FileNotFoundError, match="codex executable not found on PATH"):
        await CodexAdapter().run("hello", tmp_path, AgentMode.READ_ONLY)


@pytest.mark.skipif(sys.platform != "win32", reason="PowerShell shim is Windows-specific")
async def test_windows_powershell_executable_preserves_stdin(tmp_path: Path, mock_clis) -> None:
    script = mock_clis["codex"].parent / "mock.py"
    executable = script.with_name("codex.ps1")
    executable.write_text(
        f"& '{sys.executable}' '{script}' codex @args\nexit $LASTEXITCODE\n",
        encoding="utf-8",
    )
    mock_clis["codex"] = executable
    command = _command_for_executable(str(executable))
    assert command[-2:] == ["-File", str(executable)]
    prompt = "PowerShell 中文 stdin\n" * 5_000
    result = await CodexAdapter().run(prompt, tmp_path, AgentMode.READ_ONLY)
    assert result.success, result.raw_stderr
    invocation = json.loads((tmp_path / "codex-invocation.json").read_text(encoding="utf-8"))
    assert invocation["stdin"] == prompt


async def test_doctor_real_prerequisites_and_tree_cleanup() -> None:
    checks = {item.name: item for item in await doctor.run_doctor(check_live_cli=False)}
    for name in ("git", "python", "process_tree"):
        assert checks[name].ok, checks[name].detail
        assert not checks[name].warning
    assert "parent, child, grandchild" in checks["process_tree"].detail
    assert "still running=none" in checks["process_tree"].detail
    assert {"codex", "agy", "utf8"} <= checks.keys()
    assert not any(name.endswith("_live") for name in checks)


async def test_doctor_reports_mock_versions_and_does_not_run_live_by_default(
    mock_clis,
    monkeypatch,
) -> None:
    async def no_tree_needed():
        return doctor.DoctorCheckItem(name="process_tree", ok=True, detail="covered by real probe")

    async def forbidden_live(adapter):
        pytest.fail("default doctor must not make live agent requests")

    monkeypatch.setattr(doctor, "_check_process_tree", no_tree_needed)
    monkeypatch.setattr(doctor, "_check_live_cli", forbidden_live)
    checks = {item.name: item for item in await doctor.run_doctor()}
    for engine in ("codex", "agy"):
        assert checks[engine].ok and not checks[engine].warning
        assert f"{engine} mock 1.2.3" in checks[engine].detail
        assert str(mock_clis[engine].resolve()) in checks[engine].detail


async def test_doctor_live_uses_read_only_temp_workspace_and_validates_json(
    tmp_path: Path,
    monkeypatch,
) -> None:
    workspaces = []

    class FakeAdapter:
        def __init__(self, engine):
            self.engine_name = engine

        def is_available(self):
            return self.engine_name == "codex", "mock"

        async def run(self, prompt, cwd, mode, **kwargs):
            workspaces.append(cwd)
            assert cwd != tmp_path and cwd.is_dir()
            assert (cwd / ".git").is_dir()
            assert mode == AgentMode.READ_ONLY
            assert "ANVIL_DOCTOR_OK" in prompt and "Do not use tools" in prompt
            return AdapterResult(
                success=True,
                final_text="ANVIL_DOCTOR_OK",
                exit_code=0,
                duration_sec=0.1,
                raw_stdout=json.dumps(
                    {
                        "type": "item.completed",
                        "item": {"type": "agent_message", "text": "ANVIL_DOCTOR_OK"},
                    }
                ),
                raw_stderr="",
            )

    async def no_tree_needed():
        return doctor.DoctorCheckItem(name="process_tree", ok=True, detail="covered by real probe")

    monkeypatch.setattr(doctor, "get_adapter", FakeAdapter)
    monkeypatch.setattr(doctor, "_check_process_tree", no_tree_needed)
    checks = {item.name: item for item in await doctor.run_doctor(check_live_cli=True)}
    assert checks["codex_live"].ok, checks["codex_live"].detail
    assert "agy_live" not in checks
    assert len(workspaces) == 1 and not workspaces[0].exists()


@pytest.mark.parametrize(
    "stdout,exit_code,success",
    [
        ("not json", 0, True),
        ('{"unrelated": true}', 0, True),
        ('{"type": "result", "result": "ANVIL_DOCTOR_OK"}', 1, False),
    ],
)
async def test_doctor_live_rejects_invalid_json_or_exit_status(stdout, exit_code, success) -> None:
    class FakeAdapter:
        engine_name = "agy"

        async def run(self, *args, **kwargs):
            return AdapterResult(
                success=success,
                final_text="ANVIL_DOCTOR_OK",
                exit_code=exit_code,
                duration_sec=0,
                raw_stdout=stdout,
                raw_stderr="diagnostic",
            )

    check = await doctor._check_live_cli(FakeAdapter())
    assert not check.ok and "diagnostic" in check.detail


async def test_doctor_missing_tools_are_reported_individually(monkeypatch) -> None:
    monkeypatch.setattr(shutil, "which", lambda name: None)
    git = await doctor._check_version("git")
    agy = await doctor._check_version("agy", optional=True)
    assert not git.ok and not git.warning
    assert not agy.ok and agy.warning


def test_doctor_reports_non_utf8_host_without_changing_it(monkeypatch) -> None:
    monkeypatch.setattr(doctor.locale, "getpreferredencoding", lambda do_setlocale=False: "cp936")
    check = doctor._check_utf8()
    assert not check.ok and check.warning and "PYTHONUTF8=1" in check.detail


async def test_agy_and_doctor_parse_event_result_response_dict(tmp_path: Path, monkeypatch) -> None:
    from anvil.adapters import agy as agy_module
    from anvil.process import ProcessResult

    stdout = "\n".join(
        [
            json.dumps({"event": "init", "conversation_id": "abc"}),
            json.dumps(
                {
                    "event": "result",
                    "result": {
                        "conversation_id": "abc",
                        "status": "OK",
                        "response": "ANVIL_DOCTOR_OK",
                        "usage": {"input_tokens": 100, "output_tokens": 23, "total_tokens": 123},
                    },
                }
            ),
        ]
    )

    async def fake_proc(*args, **kwargs):
        return ProcessResult(exit_code=0, stdout=stdout, stderr="", duration_sec=0.2)

    monkeypatch.setattr(AgyAdapter, "_command", lambda self: ["agy"])
    monkeypatch.setattr(agy_module, "run_subprocess_streaming", fake_proc)
    res = await AgyAdapter().run("hi", tmp_path, AgentMode.READ_ONLY)
    assert res.success and res.final_text == "ANVIL_DOCTOR_OK" and res.tokens == 123
    check = await doctor._check_live_cli(AgyAdapter())
    assert check.ok, check.detail

    err_stdout = json.dumps(
        {"event": "result", "result": {"status": "ERROR", "response": "", "error": "boom"}}
    )

    async def fake_err_proc(*args, **kwargs):
        return ProcessResult(exit_code=0, stdout=err_stdout, stderr="", duration_sec=0.2)

    monkeypatch.setattr(agy_module, "run_subprocess_streaming", fake_err_proc)
    err_res = await AgyAdapter().run("hi", tmp_path, AgentMode.READ_ONLY)
    assert not err_res.success


@pytest.mark.parametrize("stderr", ["", "headless mode auto-denied the command permission\n"])
async def test_agy_empty_success_with_denied_actions_is_a_failure(tmp_path, monkeypatch, stderr):
    from anvil.adapters import agy as agy_module
    from anvil.process import ProcessResult

    stdout = json.dumps(
        {
            "event": "result",
            "result": {
                "status": "SUCCESS",
                "response": "",
                "denied_actions": [{"action": "command", "display_name": "Bash"}],
                "usage": {"total_tokens": 20405},
            },
        }
    )

    async def fake_proc(*args, **kwargs):
        return ProcessResult(exit_code=0, stdout=stdout, stderr=stderr, duration_sec=0.2)

    monkeypatch.setattr(AgyAdapter, "_command", lambda self: ["agy"])
    monkeypatch.setattr(agy_module, "run_subprocess_streaming", fake_proc)
    result = await AgyAdapter().run("inspect repository", tmp_path, AgentMode.READ_ONLY)
    assert not result.success and result.exit_code == 0
    assert result.final_text == "" and result.tokens == 20405
    assert result.raw_stdout == stdout
    assert result.raw_stderr.startswith(stderr)
    assert "headless tool permission denied" in result.raw_stderr and "Bash" in result.raw_stderr

"""AGY stream-json adapter with bidirectional NDJSON stdin/stdout."""

import json
from collections.abc import Callable
from pathlib import Path

from anvil.process import run_subprocess_streaming

from .base import (
    AdapterResult,
    AgentMode,
    BaseCliAdapter,
    _assistant_text,
    _json_events,
    _text_content,
    _usage,
)

_READ_ONLY_TOOLS = (
    "AGY 非交互只读任务：检索仓库时仅使用 list_dir、view_file、grep_search、find_by_name 等"
    "只读文件工具。不要调用 run_command、Bash、终端命令或需要交互式权限确认的工具。"
    "自行完成必要的检索，不要启动或委派子代理，不要等待其他代理。"
    "本次调用结束时务必直接输出结果文本，不要调用交互式提问或确认工具。\n\n"
)
_WORKSPACE_WRITE_TOOLS = (
    "AGY 非交互写入任务：使用 list_dir、view_file、read_file、grep_search 等原生工具读取代码，"
    "使用 write_to_file、replace_file_content、multi_replace_file_content 等原生文件工具编辑代码。"
    "仅可编辑本次角色指令允许的文件。不要调用 run_command、Bash、终端命令、交互式提问或确认工具，"
    "不要启动或委派子代理。编译和测试由编排器执行，不要自行运行。"
    "本次调用结束时务必直接输出结果文本。\n\n"
)


class AgyAdapter(BaseCliAdapter):
    engine_name = "agy"

    async def run(
        self,
        prompt: str,
        cwd: Path,
        mode: AgentMode,
        model: str = "default",
        first_token_timeout_sec: float = 45.0,
        total_timeout_sec: float = 600.0,
        extra_args: list[str] | None = None,
        on_stream_line: Callable[[str], None] | None = None,
    ) -> AdapterResult:
        mode = AgentMode(mode)
        agy_mode = {
            AgentMode.READ_ONLY: "plan",
            AgentMode.WORKSPACE_WRITE: "accept-edits",
        }[mode]
        cmd = self._command() + [
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--mode",
            agy_mode,
            "--sandbox",
            "--print-timeout",
            f"{int(total_timeout_sec)}s",
        ]
        if model != "default":
            cmd += ["--model", model]
        cmd += extra_args or []
        prefix = _READ_ONLY_TOOLS if mode == AgentMode.READ_ONLY else _WORKSPACE_WRITE_TOOLS
        prompt = prefix + prompt
        stdin_payload = (
            json.dumps(
                {"event": "user", "message": {"role": "user", "content": prompt}},
                ensure_ascii=False,
            )
            + "\n"
        )
        result = await run_subprocess_streaming(
            cmd,
            cwd=Path(cwd).resolve(),
            stdin_text=stdin_payload,
            first_token_timeout_sec=first_token_timeout_sec,
            total_timeout_sec=total_timeout_sec,
            on_stdout_line=on_stream_line,
        )
        assistant_parts: list[str] = []
        final_text = None
        tokens = None
        cost = None
        failed = False
        denied_actions: list = []
        for event in _json_events(result.stdout):
            text = _assistant_text(event)
            if text is not None:
                assistant_parts.append(text)
            text = _text_content(event.get("result"))
            if text is not None:
                final_text = text
            event_tokens, event_cost = _usage(event)
            if event_tokens is not None:
                tokens = event_tokens
            if event_cost is not None:
                cost = event_cost
            result_obj = event.get("result")
            if isinstance(result_obj, dict) and isinstance(result_obj.get("denied_actions"), list):
                denied_actions.extend(result_obj["denied_actions"])
            result_error = (
                isinstance(result_obj, dict)
                and str(result_obj.get("status", "")).upper() == "ERROR"
            )
            failed |= (
                event.get("type") == "error"
                or event.get("event") == "error"
                or event.get("is_error") is True
                or result_error
            )
        if final_text is None:
            final_text = "".join(assistant_parts) if assistant_parts else result.stdout
        stderr = result.stderr
        if denied_actions and not final_text.strip():
            failed = True
            detail = "AGY returned no final text; headless tool permission denied: " + json.dumps(
                denied_actions, ensure_ascii=False
            )
            stderr = stderr + ("\n" if stderr and not stderr.endswith("\n") else "") + detail
        return AdapterResult(
            success=result.exit_code == 0 and not result.timed_out and not failed,
            final_text=final_text,
            raw_stdout=result.stdout,
            raw_stderr=stderr,
            exit_code=result.exit_code,
            duration_sec=result.duration_sec,
            tokens=tokens,
            cost_usd=cost,
            timed_out=result.timed_out,
            timeout_kind=result.timeout_kind,
        )

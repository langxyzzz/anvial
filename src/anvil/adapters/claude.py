"""Claude stream-json adapter with prompts passed exclusively on stdin."""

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


class ClaudeStreamAdapter(BaseCliAdapter):
    engine_name = "claude"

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
        cmd = self._command() + [
            "-p",
            "--verbose",
            "--output-format",
            "stream-json",
            "--no-session-persistence",
        ]
        if model != "default":
            cmd += ["--model", model]
        if mode == AgentMode.READ_ONLY:
            cmd += ["--allowedTools", "Read,Glob,Grep"]
        cmd += extra_args or []
        result = await run_subprocess_streaming(
            cmd,
            cwd=Path(cwd).resolve(),
            stdin_text=prompt,
            first_token_timeout_sec=first_token_timeout_sec,
            total_timeout_sec=total_timeout_sec,
            on_stdout_line=on_stream_line,
        )
        assistant_parts: list[str] = []
        final_text = None
        tokens = None
        cost = None
        failed = False
        for event in _json_events(result.stdout):
            if event.get("type") == "result":
                text = _text_content(event.get("result"))
                if text is not None:
                    final_text = text
            else:
                text = _assistant_text(event)
                if text is not None:
                    assistant_parts.append(text)
            event_tokens, event_cost = _usage(event)
            if event_tokens is not None:
                tokens = event_tokens
            if event_cost is not None:
                cost = event_cost
            if event.get("type") == "error" or event.get("is_error") is True:
                failed = True
        if final_text is None:
            final_text = "".join(assistant_parts) if assistant_parts else result.stdout
        return AdapterResult(
            success=result.exit_code == 0 and not result.timed_out and not failed,
            final_text=final_text,
            raw_stdout=result.stdout,
            raw_stderr=result.stderr,
            exit_code=result.exit_code,
            duration_sec=result.duration_sec,
            tokens=tokens,
            cost_usd=cost,
            timed_out=result.timed_out,
            timeout_kind=result.timeout_kind,
        )

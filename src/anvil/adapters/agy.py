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
        agy_mode = {
            AgentMode.READ_ONLY: "plan",
            AgentMode.WORKSPACE_WRITE: "accept-edits",
        }[AgentMode(mode)]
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

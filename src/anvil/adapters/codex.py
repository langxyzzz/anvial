"""Codex exec adapter: stdin prompts, JSONL progress and a final-message file."""

import os
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory

from anvil.process import run_subprocess_streaming

from .base import (
    AdapterResult,
    AgentMode,
    BaseCliAdapter,
    _assistant_text,
    _json_events,
    _usage,
)

# A new exec session must not attach to its parent's desktop runtime/session.
# Authentication, permission profiles, and workspace restrictions stay inherited.
_DESKTOP_CONTEXT_ENV = frozenset(
    {
        "CODEX_APP_RUNTIME_CLI_PATH",
        "CODEX_APP_TOOLS_PIPE_PATH",
        "CODEX_INTERNAL_ORIGINATOR_OVERRIDE",
        "CODEX_WINDOWS_REGISTERED_CORE",
        "CODEX_WINDOWS_SANDBOX_PACKAGE_FAMILY",
        "CODEX_THREAD_ID",
        "CODEX_SESSION_ID",
        "CODEX_TOOL_CALL_ID",
    }
)


class CodexAdapter(BaseCliAdapter):
    engine_name = "codex"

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
        sandbox = {
            AgentMode.READ_ONLY: "read-only",
            AgentMode.WORKSPACE_WRITE: "workspace-write",
        }[AgentMode(mode)]
        cwd = Path(cwd).resolve()
        # The path starts absent, so a missing -o write is distinguishable from
        # a deliberately empty final message. Context cleanup also runs on cancel.
        with TemporaryDirectory(prefix="anvil-codex-") as temporary:
            last_message = Path(temporary) / "last-message.txt"
            cmd = self._command() + [
                "exec",
                "--json",
                "--ephemeral",
                "--sandbox",
                sandbox,
                "-C",
                str(cwd),
                "-o",
                str(last_message),
            ]
            if model != "default":
                cmd += ["-m", model]
            cmd += [*(extra_args or []), "-"]
            result = await run_subprocess_streaming(
                cmd,
                cwd=cwd,
                stdin_text=prompt,
                env_extra={
                    name: None for name in os.environ if name.upper() in _DESKTOP_CONTEXT_ENV
                },
                first_token_timeout_sec=first_token_timeout_sec,
                total_timeout_sec=total_timeout_sec,
                on_stdout_line=on_stream_line,
            )
            final_text = ""
            tokens = None
            cost = None
            failed = False
            for event in _json_events(result.stdout):
                text = _assistant_text(event)
                if text is not None:
                    final_text = text
                event_tokens, event_cost = _usage(event)
                if event_tokens is not None:
                    tokens = event_tokens
                if event_cost is not None:
                    cost = event_cost
                if event.get("type") in ("error", "turn.failed"):
                    failed = True
                elif event.get("type") == "turn.completed":
                    # The CLI may emit reconnect errors before successfully finishing.
                    failed = False
            try:
                final_text = last_message.read_text(encoding="utf-8")
            except (OSError, UnicodeError):
                pass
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

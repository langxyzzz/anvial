"""Aider batch adapter with a disposable UTF-8 message file."""

from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory

from anvil.process import run_subprocess_streaming

from .base import AdapterResult, AgentMode, BaseCliAdapter


class AiderBatchAdapter(BaseCliAdapter):
    engine_name = "aider"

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
        if mode != AgentMode.WORKSPACE_WRITE:
            raise ValueError(
                "AiderBatchAdapter only supports workspace_write; read_only is not supported"
            )
        with TemporaryDirectory(prefix="anvil-aider-") as temporary:
            prompt_file = Path(temporary) / "prompt.md"
            prompt_file.write_text(prompt, encoding="utf-8")
            cmd = self._command() + [
                "--message-file",
                str(prompt_file),
                "--yes-always",
                "--no-auto-commits",
            ]
            if model != "default":
                cmd += ["--model", model]
            cmd += extra_args or []
            result = await run_subprocess_streaming(
                cmd,
                cwd=Path(cwd).resolve(),
                first_token_timeout_sec=first_token_timeout_sec,
                total_timeout_sec=total_timeout_sec,
                on_stdout_line=on_stream_line,
            )
            return AdapterResult(
                success=result.exit_code == 0 and not result.timed_out,
                final_text=result.stdout,
                raw_stdout=result.stdout,
                raw_stderr=result.stderr,
                exit_code=result.exit_code,
                duration_sec=result.duration_sec,
                timed_out=result.timed_out,
                timeout_kind=result.timeout_kind,
            )

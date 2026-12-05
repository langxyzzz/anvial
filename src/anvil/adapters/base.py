"""Shared CLI contracts and tolerant stream parsing helpers."""

import json
import logging
import math
import shutil
import sys
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator
from enum import Enum
from pathlib import Path
from typing import Any

from pydantic import BaseModel

logger = logging.getLogger(__name__)


class AgentMode(str, Enum):
    READ_ONLY = "read_only"
    WORKSPACE_WRITE = "workspace_write"


class AdapterResult(BaseModel):
    success: bool
    final_text: str
    raw_stdout: str
    raw_stderr: str
    exit_code: int
    duration_sec: float
    cost_usd: float | None = None
    tokens: int | None = None
    timed_out: bool = False
    timeout_kind: str | None = None


class BaseCliAdapter(ABC):
    engine_name: str

    @abstractmethod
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
        """Run a noninteractive agent, sending its prompt exclusively on stdin."""

    def is_available(self) -> tuple[bool, str]:
        executable = shutil.which(self.engine_name)
        if executable is None:
            return False, f"{self.engine_name} executable not found on PATH"
        return True, str(Path(executable).resolve())

    def _command(self) -> list[str]:
        available, executable = self.is_available()
        if not available:
            raise FileNotFoundError(executable)
        return _command_for_executable(executable)


def _command_for_executable(executable: str) -> list[str]:
    # Windows can launch .cmd/.bat shims through CreateProcess. PowerShell
    # scripts need an explicit interpreter; -File keeps arguments out of code.
    if sys.platform == "win32" and Path(executable).suffix.lower() == ".ps1":
        powershell = shutil.which("pwsh") or shutil.which("powershell")
        if powershell is None:
            raise FileNotFoundError(f"PowerShell is required to launch {executable}")
        return [
            powershell,
            "-NoLogo",
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            executable,
        ]
    return [executable]


def _json_events(stdout: str) -> Iterator[dict[str, Any]]:
    for line in stdout.splitlines():
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except (ValueError, RecursionError):
            logger.debug("Skipping a non-JSON CLI output line")
            continue
        if isinstance(event, dict):
            yield event


def _text_content(value: Any) -> str | None:
    """Read text content without accidentally including tool/thinking blocks."""
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        parts = [_text_content(part) for part in value]
        text = [part for part in parts if part is not None]
        return "".join(text) if text else None
    if isinstance(value, dict):
        if value.get("type") not in (None, "text", "output_text", "text_delta"):
            return None
        for key in ("text", "content", "response"):
            if key in value:
                return _text_content(value[key])
        return None
    return None


def _assistant_text(event: dict[str, Any]) -> str | None:
    if event.get("type") == "item.completed":
        item = event.get("item")
        if isinstance(item, dict) and item.get("type") in ("agent_message", "assistant_message"):
            return _text_content(item.get("text", item.get("content")))
    message = event.get("message", event)
    if isinstance(message, dict) and (
        event.get("type") == "assistant" or message.get("role") == "assistant"
    ):
        return _text_content(message.get("content", message.get("text")))
    return None


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return None
    try:
        number = float(value)
    except (ValueError, OverflowError):
        return None
    return number if math.isfinite(number) and number >= 0 else None


def _usage(event: dict[str, Any]) -> tuple[int | None, float | None]:
    """Use the latest reported totals, never add repeated cumulative events."""
    sources = [event]
    for key in ("message", "result", "step_update"):
        if isinstance(event.get(key), dict):
            sources.append(event[key])
    for source in tuple(sources):
        for key in ("usage", "tokens", "usageMetadata"):
            if isinstance(source.get(key), dict):
                sources.append(source[key])

    tokens = None
    cost = None
    for source in sources:
        for key in ("cost_usd", "total_cost_usd"):
            value = _number(source.get(key))
            if value is not None:
                cost = value
                break
        total = None
        for key in ("total_tokens", "totalTokenCount", "tokens"):
            value = _number(source.get(key))
            if value is not None and value.is_integer():
                total = int(value)
                break
        if total is None:
            # cached_input_tokens is already included in Codex input_tokens.
            counts = [
                _number(source.get(key))
                for key in (
                    "input_tokens",
                    "output_tokens",
                    "promptTokenCount",
                    "candidatesTokenCount",
                )
                if key in source
            ]
            if counts and all(value is not None and value.is_integer() for value in counts):
                total = sum(int(value) for value in counts)
        if total is not None:
            tokens = total
    return tokens, cost

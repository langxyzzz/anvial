"""Supported CLI engines and their common contracts."""

from .agy import AgyAdapter
from .aider import AiderBatchAdapter
from .base import AdapterResult, AgentMode, BaseCliAdapter
from .claude import ClaudeStreamAdapter
from .codex import CodexAdapter

__all__ = [
    "AdapterResult",
    "AgentMode",
    "AgyAdapter",
    "AiderBatchAdapter",
    "BaseCliAdapter",
    "ClaudeStreamAdapter",
    "CodexAdapter",
    "get_adapter",
]


def get_adapter(engine: str) -> BaseCliAdapter:
    adapters = {
        "codex": CodexAdapter,
        "agy": AgyAdapter,
        "claude": ClaudeStreamAdapter,
        "aider": AiderBatchAdapter,
    }
    try:
        adapter_type = adapters[engine]
    except KeyError:
        raise ValueError(
            f"Unknown engine {engine!r}; supported engines: codex, agy, claude, aider"
        ) from None
    return adapter_type()

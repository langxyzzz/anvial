"""Supported CLI engines and their common contracts."""

from .agy import AgyAdapter
from .base import AdapterResult, AgentMode, BaseCliAdapter
from .codex import CodexAdapter

__all__ = [
    "AdapterResult",
    "AgentMode",
    "AgyAdapter",
    "BaseCliAdapter",
    "CodexAdapter",
    "get_adapter",
]


def get_adapter(engine: str) -> BaseCliAdapter:
    adapters = {"codex": CodexAdapter, "agy": AgyAdapter}
    try:
        adapter_type = adapters[engine]
    except KeyError:
        raise ValueError(f"Unknown engine {engine!r}; supported engines: codex, agy") from None
    return adapter_type()

"""Parse Anvil HTML-comment fences without interpreting fenced code examples."""

import re

from anvil.models import EscapeSignal, StepSpec


class ProtocolParseError(ValueError):
    """A malformed handoff, with details suitable for an upstream repair prompt."""


_FENCE_OPEN = re.compile(r"^[ \t]*(?P<fence>`{3,}|~{3,})(?P<info>[^\r\n]*)$")
_CONTAINER_PREFIX = re.compile(r"^[ \t]*(?:(?:>[ \t]*)|(?:(?:[-+*]|[0-9]+[.)])[ \t]+))*")
_QUOTE_PREFIX = re.compile(r"^[ \t]*>[ \t]?")
_MARKER = re.compile(r"<!--\s*ANVIL:(?P<name>[A-Z_]+)\b(?P<attributes>[^<>]*?)-->")
_BARE_SIGNAL = re.compile(r"^[ \t]*(DISPUTE_TEST|FINAL_APPROVED)[ \t]*\r?$", re.MULTILINE)
_ESCAPE_KINDS = {"REPLAN_NEEDED", "SPEC_CONFLICT", "DISPUTE_TEST", "FINAL_APPROVED"}


def strip_fenced_code_blocks(text: str) -> str:
    """Mask fenced code with spaces while retaining offsets and line endings.

    Both Markdown fence types are supported, including longer enclosing fences.
    A closing fence must use the opener's character, be at least as long, and
    have no trailing information string. An unclosed fence extends to EOF.
    """
    fence_char: str | None = None
    fence_length = 0
    quote_depth = 0
    visible: list[str] = []
    for line in text.splitlines(keepends=True):
        stripped_line = line.rstrip("\r\n")
        if fence_char is not None:
            content = stripped_line
            for _ in range(quote_depth):
                quote = _QUOTE_PREFIX.match(content)
                if quote is None:
                    # Leaving a blockquote also ends a fence inside that quote.
                    fence_char = None
                    break
                content = content[quote.end() :]
            if fence_char is not None:
                closing = content.strip(" \t")
                if len(closing) >= fence_length and set(closing) == {fence_char}:
                    fence_char = None
                visible.append("".join(char if char in "\r\n" else " " for char in line))
                continue
        # Fences may start inside Markdown quotes or list items as well.
        prefix = _CONTAINER_PREFIX.match(stripped_line)
        opening = _FENCE_OPEN.fullmatch(stripped_line[prefix.end() :])
        if opening is None or (opening["fence"][0] == "`" and "`" in opening["info"]):
            visible.append(line)
            continue
        fence_char = opening["fence"][0]
        fence_length = len(opening["fence"])
        quote_depth = prefix[0].count(">")
        visible.append("".join(char if char in "\r\n" else " " for char in line))
    return "".join(visible)


def _markers(text: str) -> list[re.Match[str]]:
    return list(_MARKER.finditer(strip_fenced_code_blocks(text)))


def _no_attributes(marker: re.Match[str]) -> None:
    if marker["attributes"].strip():
        raise ProtocolParseError(f"ANVIL:{marker['name']} does not accept attributes")


def _step_attributes(marker: re.Match[str]) -> tuple[int, bool]:
    attributes: dict[str, str] = {}
    for token in marker["attributes"].split():
        name, separator, value = token.partition("=")
        if not separator or name not in {"id", "parallel"} or name in attributes:
            raise ProtocolParseError(f"Invalid or duplicate STEP attribute: {token!r}")
        attributes[name] = value
    identifier = attributes.get("id", "")
    if not re.fullmatch(r"[0-9]+", identifier) or int(identifier) < 1:
        raise ProtocolParseError("STEP id must be a positive integer")
    parallel = attributes.get("parallel", "false")
    if parallel not in {"true", "false"}:
        raise ProtocolParseError(f"STEP id={identifier}: parallel must be true or false")
    return int(identifier), parallel == "true"


def _unwrap_plan_fence(markdown: str) -> str | None:
    """Unwrap one whole-response fence, never a code example within prose."""
    lines = markdown.strip().splitlines(keepends=True)
    if len(lines) < 2:
        return None
    opening = re.fullmatch(r"(?P<fence>`{3,}|~{3,})[a-zA-Z0-9_-]*[ \t]*", lines[0].rstrip("\r\n"))
    if opening is None:
        return None
    fence = opening["fence"]
    for index, line in enumerate(lines[1:], start=1):
        closing = line.strip(" \t\r\n")
        if len(closing) >= len(fence) and set(closing) == {fence[0]}:
            if index == len(lines) - 1:
                return "".join(lines[1:-1])
            return None
    return None


def parse_steps(markdown: str) -> list[StepSpec]:
    steps = _parse_steps(markdown)
    if not steps:
        unwrapped = _unwrap_plan_fence(markdown)
        if unwrapped is not None:
            steps = _parse_steps(unwrapped)
    if not steps:
        raise ProtocolParseError("No STEP blocks found; the step list must not be empty")
    return steps


def _parse_steps(markdown: str) -> list[StepSpec]:
    steps: list[StepSpec] = []
    seen_ids: set[int] = set()
    current: tuple[int, bool, int] | None = None
    for marker in _markers(markdown):
        if marker["name"] == "STEP":
            if current is not None:
                raise ProtocolParseError(
                    f"STEP id={current[0]} is missing END_STEP before next STEP"
                )
            identifier, parallel = _step_attributes(marker)
            if identifier in seen_ids:
                raise ProtocolParseError(f"Duplicate STEP id={identifier}")
            seen_ids.add(identifier)
            current = identifier, parallel, marker.end()
        elif marker["name"] == "END_STEP":
            _no_attributes(marker)
            if current is None:
                raise ProtocolParseError("END_STEP has no matching STEP")
            identifier, parallel, body_start = current
            body = markdown[body_start : marker.start()].strip()
            if not body:
                raise ProtocolParseError(f"STEP id={identifier} has an empty body")
            steps.append(StepSpec(id=identifier, parallel=parallel, body=body))
            current = None
    if current is not None:
        raise ProtocolParseError(f"STEP id={current[0]} is missing END_STEP")
    return steps


def _extract_block(text: str, name: str) -> str | None:
    start: int | None = None
    for marker in _markers(text):
        if marker["name"] == name:
            _no_attributes(marker)
            if start is not None:
                raise ProtocolParseError(f"ANVIL:{name} is missing END_{name} before nested block")
            start = marker.end()
        elif marker["name"] == f"END_{name}":
            _no_attributes(marker)
            if start is None:
                raise ProtocolParseError(f"END_{name} has no matching {name}")
            return text[start : marker.start()].strip()
    if start is not None:
        raise ProtocolParseError(f"ANVIL:{name} is missing END_{name}")
    return None


def extract_spec_block(text: str) -> str | None:
    """Return the first SPEC body, or None if absent; reject incomplete blocks."""
    return _extract_block(text, "SPEC")


def extract_escape_signal(text: str) -> EscapeSignal | None:
    """Return the first signal and its body, ending at the next visible marker.

    DISPUTE_TEST and FINAL_APPROVED may also appear alone on a line, as used by
    the arbitration/final-review handoffs. Substrings in ordinary prose do not
    constitute these bare signals.
    """
    visible = strip_fenced_code_blocks(text)
    markers = list(_MARKER.finditer(visible))
    candidates = [
        (marker.start(), marker.end(), marker["name"])
        for marker in markers
        if marker["name"] in _ESCAPE_KINDS
    ]
    candidates.extend(
        (match.start(), match.end(), match[1]) for match in _BARE_SIGNAL.finditer(visible)
    )
    if not candidates:
        return None
    start, body_start, kind = min(candidates)
    body_end = min(
        [marker.start() for marker in markers if marker.start() >= body_start]
        + [position for position, _, _ in candidates if position > start]
        + [len(text)]
    )
    return EscapeSignal(kind=kind, content=text[body_start:body_end].strip())


def extract_deviation_note(text: str) -> str | None:
    return _extract_block(text, "DEVIATION")

"""Glob-based role boundaries and lightweight checks for newly added tests."""

import re
from fnmatch import fnmatchcase
from functools import cache
from pathlib import PurePosixPath
from typing import Literal

from anvil.models import TestTargetFormat


def _matches_glob(rel_path: str, pattern: str) -> bool:
    """Match whole path segments; ** consumes zero or more directories.

    A basename-only pattern also matches nested files, as with ``*.lock``.
    Multi-segment patterns are relative to the repository root.
    """
    path = PurePosixPath(rel_path.replace("\\", "/"))
    glob = PurePosixPath(pattern.replace("\\", "/"))
    if not glob.parts:
        return False
    if len(glob.parts) == 1 and glob.parts[0] != "**":
        return fnmatchcase(path.name, glob.parts[0])

    @cache
    def match(path_index: int, glob_index: int) -> bool:
        if glob_index == len(glob.parts):
            return path_index == len(path.parts)
        if glob.parts[glob_index] == "**":
            return match(path_index, glob_index + 1) or (
                path_index < len(path.parts) and match(path_index + 1, glob_index)
            )
        return (
            path_index < len(path.parts)
            and fnmatchcase(path.parts[path_index], glob.parts[glob_index])
            and match(path_index + 1, glob_index + 1)
        )

    return match(0, 0)


def is_test_file(rel_path: str, test_file_patterns: list[str]) -> bool:
    return any(_matches_glob(rel_path, pattern) for pattern in test_file_patterns)


def check_tamper(
    changed_paths: list[str],
    test_file_patterns: list[str],
    role: Literal["readonly", "qa_executor", "dev_fix"],
) -> list[str]:
    if role == "readonly":
        return list(changed_paths)
    if role not in {"qa_executor", "dev_fix"}:
        raise ValueError(f"Unknown guard role: {role!r}")
    return [
        path
        for path in changed_paths
        if is_test_file(path, test_file_patterns) == (role == "dev_fix")
    ]


_SKIP_MARKERS = (
    ("@Disabled", r"@Disabled\b"),
    ("@Ignore", r"@Ignore\b"),
    ("@pytest.mark.skip", r"@pytest\.mark\.skip(?:if)?\b"),
    ("pytest.skip(", r"\bpytest\.skip\s*\("),
    (".skip(", r"\.skip\s*\("),
    ("xit(", r"\bxit\s*\("),
    ("xdescribe(", r"\bxdescribe\s*\("),
)
_ASSERTION = re.compile(
    r"\bassert\w*\b|\bexpect\s*\(|\bverify\s*\(|\bshould\w*\b|"
    r"\bt\.(?:Error|Fatal)(?:f)?\s*\(|\bfail\s*\("
)
_TRIVIAL_ASSERTIONS = (
    (
        "assert True",
        re.compile(r"\bassert\s+(?:\(\s*)?True\b(?=\s*(?:\)|,|;|#|$))", re.MULTILINE),
    ),
    ("assertTrue(true)", re.compile(r"\bassertTrue\s*\(\s*true\s*\)")),
)


def check_vacuous_tests(added_test_diff: str) -> list[str]:
    """Inspect added lines only; this is a heuristic, not a language parser."""
    added = [
        line[1:]
        for line in added_test_diff.splitlines()
        if line.startswith("+") and not line.startswith("+++")
    ]
    # Diff headers, deletions and unchanged assertions must not satisfy the check.
    code = "\n".join(
        line for line in added if line.strip() and not line.lstrip().startswith(("#", "//"))
    )
    if not code:
        return []
    reasons = [
        f"Skip marker found: {label}"
        for label, pattern in _SKIP_MARKERS
        if re.search(pattern, code)
    ]
    reasons.extend(
        f"Vacuous assertion found: {label}"
        for label, pattern in _TRIVIAL_ASSERTIONS
        if pattern.search(code)
    )
    if not _ASSERTION.search(code):
        reasons.append("No assertion keywords found in added test code")
    return reasons


def format_test_targets(test_files: list[str], fmt: TestTargetFormat) -> str:
    paths = [PurePosixPath(path.replace("\\", "/")) for path in test_files]
    if fmt == TestTargetFormat.PATHS:
        return " ".join(path.as_posix() for path in paths)
    if fmt == TestTargetFormat.JAVA_CLASS_NAMES:
        return ",".join(path.name.removesuffix(".java") for path in paths)
    if fmt == TestTargetFormat.GO_PACKAGES:
        parents = dict.fromkeys(path.parent.as_posix() for path in paths)
        return " ".join("." if parent == "." else f"./{parent}" for parent in parents)
    if fmt == TestTargetFormat.ALL:
        return ""
    raise ValueError(f"Unknown test target format: {fmt!r}")

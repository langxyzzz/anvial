"""Local prerequisites, CLI compatibility and a real process-tree kill probe."""

import asyncio
import codecs
import ctypes
import locale
import logging
import os
import shutil
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from pydantic import BaseModel

from anvil.adapters import AgentMode, BaseCliAdapter, get_adapter
from anvil.adapters.base import (
    _assistant_text,
    _command_for_executable,
    _json_events,
    _text_content,
)
from anvil.process import kill_process_tree, run_subprocess_streaming

logger = logging.getLogger(__name__)


class DoctorCheckItem(BaseModel):
    name: str
    ok: bool
    detail: str
    warning: bool = False


async def _check_version(name: str, optional: bool = False) -> DoctorCheckItem:
    executable = shutil.which(name)
    if executable is None:
        return DoctorCheckItem(
            name=name,
            ok=False,
            detail=f"{name} executable not found on PATH",
            warning=optional,
        )
    executable = str(Path(executable).resolve())
    try:
        result = await run_subprocess_streaming(
            _command_for_executable(executable) + ["--version"],
            cwd=Path.cwd(),
            first_token_timeout_sec=5,
            total_timeout_sec=10,
        )
        version = (result.stdout or result.stderr).strip()
        ok = result.exit_code == 0 and not result.timed_out and bool(version)
        detail = f"{executable}: {version or 'no version output'}"
        if not ok:
            detail += f" (exit={result.exit_code}, timeout={result.timeout_kind})"
        return DoctorCheckItem(name=name, ok=ok, detail=detail, warning=optional and not ok)
    except Exception as exc:
        logger.exception("Version check failed for %s", name)
        return DoctorCheckItem(
            name=name,
            ok=False,
            detail=f"{executable}: {exc}",
            warning=optional,
        )


def _check_utf8() -> DoctorCheckItem:
    encodings = {
        "locale": locale.getpreferredencoding(False),
        "filesystem": sys.getfilesystemencoding(),
    }
    for name in ("stdin", "stdout", "stderr"):
        encoding = getattr(getattr(sys, name), "encoding", None)
        if encoding:
            encodings[name] = encoding
    ok = all(codecs.lookup(value).name in ("utf-8", "utf-8-sig") for value in encodings.values())
    detail = ", ".join(f"{name}={value}" for name, value in encodings.items())
    if not ok:
        detail += "; use PYTHONUTF8=1 for the host; Anvil already sets it for subprocesses"
    return DoctorCheckItem(name="utf8", ok=ok, detail=detail, warning=not ok)


def _process_is_alive(pid: int) -> bool:
    if sys.platform == "win32":
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
        kernel.OpenProcess.restype = ctypes.c_void_p
        kernel.WaitForSingleObject.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
        kernel.WaitForSingleObject.restype = ctypes.c_uint32
        kernel.CloseHandle.argtypes = [ctypes.c_void_p]
        kernel.CloseHandle.restype = ctypes.c_int
        handle = kernel.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
        if not handle:
            error = ctypes.get_last_error()
            if error in (87, 1168):  # invalid PID / not found
                return False
            raise ctypes.WinError(error)
        try:
            state = kernel.WaitForSingleObject(handle, 0)
            if state == 0xFFFFFFFF:
                raise ctypes.WinError(ctypes.get_last_error())
            return state == 0x00000102  # WAIT_TIMEOUT
        finally:
            kernel.CloseHandle(handle)
    try:
        stat = Path(f"/proc/{pid}/stat")
        if stat.exists() and stat.read_text().rsplit(")", 1)[1].split()[0] == "Z":
            return False  # An exited zombie no longer executes or holds pipes.
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except FileNotFoundError:
        return False
    return True


_TREE_SCRIPT = """
import os
import subprocess
import sys
import time
from pathlib import Path

role = sys.argv[1]
Path(role + '.pid').write_text(str(os.getpid()), encoding='utf-8')
if role == 'parent':
    subprocess.Popen([sys.executable, __file__, 'child'])
elif role == 'child':
    subprocess.Popen([sys.executable, __file__, 'grandchild'])
time.sleep(60)
"""


def _probe_pids(directory: Path) -> dict[str, int]:
    pids = {}
    for role in ("parent", "child", "grandchild"):
        path = directory / f"{role}.pid"
        if path.exists():
            pids[role] = int(path.read_text(encoding="utf-8"))
    return pids


async def _check_process_tree() -> DoctorCheckItem:
    with TemporaryDirectory(prefix="anvil-doctor-tree-") as temporary:
        directory = Path(temporary)
        script = directory / "probe.py"
        script.write_text(_TREE_SCRIPT, encoding="utf-8")
        cmd = [sys.executable, str(script), "parent"]
        if sys.platform == "win32":
            # Exercise taskkill through a batch shim, as installed CLIs often do.
            launcher = directory / "probe.cmd"
            launcher.write_text(
                f'@echo off\n"{sys.executable}" "{script}" parent\n',
                encoding="utf-8",
            )
            cmd = [str(launcher)]
        try:
            result = await run_subprocess_streaming(
                cmd,
                cwd=directory,
                first_token_timeout_sec=5,
                total_timeout_sec=3,
            )
            pids = _probe_pids(directory)
            alive = [role for role, pid in pids.items() if _process_is_alive(pid)]
            # Allow the OS a short interval to finish asynchronous termination.
            for _ in range(20):
                if not alive:
                    break
                await asyncio.sleep(0.05)
                alive = [role for role, pid in pids.items() if _process_is_alive(pid)]
            ok = result.timed_out and result.exit_code != 0 and len(pids) == 3 and not alive
            return DoctorCheckItem(
                name="process_tree",
                ok=ok,
                detail=(
                    f"timeout={result.timeout_kind}; observed={', '.join(pids) or 'none'}; "
                    f"still running={', '.join(alive) or 'none'}; exit={result.exit_code}"
                ),
            )
        except Exception as exc:
            logger.exception("Process-tree probe failed")
            return DoctorCheckItem(name="process_tree", ok=False, detail=str(exc))
        finally:
            # Also clean up on cancellation or if a broken tree killer leaves an
            # orphan behind. Only PIDs recorded by our temporary script are used.
            for pid in _probe_pids(directory).values():
                try:
                    if _process_is_alive(pid):
                        await asyncio.to_thread(kill_process_tree, pid)
                except Exception:
                    logger.exception("Failed to clean up doctor probe PID %s", pid)


async def _check_live_cli(adapter: BaseCliAdapter) -> DoctorCheckItem:
    name = f"{adapter.engine_name}_live"
    try:
        with TemporaryDirectory(prefix=f"anvil-doctor-{adapter.engine_name}-") as temporary:
            directory = Path(temporary)
            # Codex's default trust check expects a Git repository. This repo is
            # disposable and is never created in the user's workspace.
            git = shutil.which("git")
            if git is not None:
                initialized = await run_subprocess_streaming(
                    [git, "init", "--quiet"],
                    cwd=directory,
                    first_token_timeout_sec=5,
                    total_timeout_sec=10,
                )
                if initialized.exit_code != 0 or initialized.timed_out:
                    raise RuntimeError(
                        f"Cannot initialize smoke-test repository: {initialized.stderr}"
                    )
            result = await adapter.run(
                "Reply with exactly ANVIL_DOCTOR_OK. Do not use tools or create, edit, or delete files.",
                cwd=directory,
                mode=AgentMode.READ_ONLY,
                first_token_timeout_sec=15,
                total_timeout_sec=45,
            )
            structured = any(
                _assistant_text(event) is not None or _text_content(event.get("result")) is not None
                for event in _json_events(result.raw_stdout)
            )
            ok = (
                result.success
                and result.exit_code == 0
                and not result.timed_out
                and structured
                and "ANVIL_DOCTOR_OK" in result.final_text
            )
            detail = (
                f"stdin smoke test: exit={result.exit_code}, structured_output={structured}, "
                f"timeout={result.timeout_kind}, final_text={result.final_text[:200]!r}"
            )
            if not ok and result.raw_stderr:
                detail += f"; stderr={result.raw_stderr[:500]}"
            return DoctorCheckItem(name=name, ok=ok, detail=detail)
    except Exception as exc:
        logger.exception("Live CLI check failed for %s", adapter.engine_name)
        return DoctorCheckItem(name=name, ok=False, detail=str(exc))


async def run_doctor(check_live_cli: bool = False) -> list[DoctorCheckItem]:
    """Check prerequisites without making agent requests unless explicitly enabled.

    Missing optional agents and non-UTF-8 host streams are warnings. Python,
    Git and process-tree termination are core requirements. Live CLI failures
    are errors because they indicate an installed agent cannot be used.
    """
    git, codex, agy, claude, aider = await asyncio.gather(
        _check_version("git"),
        _check_version("codex", optional=True),
        _check_version("agy", optional=True),
        _check_version("claude", optional=True),
        _check_version("aider", optional=True),
    )
    checks = [
        git,
        DoctorCheckItem(
            name="python",
            ok=sys.version_info >= (3, 12),
            detail=f"Python {sys.version.split()[0]} ({sys.executable}); requires >= 3.12",
        ),
        _check_utf8(),
        codex,
        agy,
        claude,
        aider,
        await _check_process_tree(),
    ]
    if check_live_cli:
        for engine in ("codex", "agy", "claude"):
            adapter = get_adapter(engine)
            if adapter.is_available()[0]:
                checks.append(await _check_live_cli(adapter))
    return checks

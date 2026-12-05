"""Asynchronous UTF-8 subprocess streams with deadlines and process-tree cleanup."""

import asyncio
import codecs
import math
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path
from typing import Literal

from pydantic import BaseModel


class ProcessResult(BaseModel):
    exit_code: int
    stdout: str
    stderr: str
    duration_sec: float
    timed_out: bool = False
    timeout_kind: Literal["first_token", "total"] | None = None


def kill_process_tree(pid: int) -> None:
    """Kill a tree launched by this module, tolerating an already exited root."""
    if pid <= 0:
        raise ValueError("pid must be positive")
    if sys.platform == "win32":
        subprocess.run(
            ["taskkill", "/PID", str(pid), "/T", "/F"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env={**os.environ, "PYTHONUTF8": "1"},
            timeout=10,
            check=False,
        )
        return

    try:
        group = os.getpgid(pid)
    except ProcessLookupError:
        # A session leader may exit while its descendants still hold our pipes.
        group = pid
    if group == os.getpgrp():
        raise ValueError("Refusing to kill the caller's own process group")
    try:
        os.killpg(group, signal.SIGTERM)
    except ProcessLookupError:
        return
    time.sleep(0.15)
    with suppress(ProcessLookupError):
        os.killpg(group, signal.SIGKILL)


async def run_subprocess_streaming(
    cmd: list[str],
    cwd: Path,
    stdin_text: str | None = None,
    env_extra: dict[str, str | None] | None = None,
    first_token_timeout_sec: float = 45.0,
    total_timeout_sec: float = 600.0,
    on_stdout_line: Callable[[str], None] | None = None,
    on_stderr_line: Callable[[str], None] | None = None,
) -> ProcessResult:
    """Capture both streams; callbacks receive lines including their terminators.

    A final unterminated line is emitted at EOF. Stdin is fed concurrently, so a
    child that does not consume input cannot prevent either watchdog firing.
    An env_extra value of None removes that inherited variable in the child;
    the parent environment is unchanged. PYTHONUTF8 is always forced to 1.
    """
    for value in (first_token_timeout_sec, total_timeout_sec):
        if not math.isfinite(value) or value <= 0:
            raise ValueError("Subprocess timeouts must be positive and finite")
    started = time.monotonic()
    env = dict(os.environ)
    for name, value in (env_extra or {}).items():
        if value is None:
            env.pop(name, None)
        else:
            env[name] = value
    env["PYTHONUTF8"] = "1"
    group_options = (
        {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
        if sys.platform == "win32"
        else {"start_new_session": True}
    )
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        cwd=cwd,
        env=env,
        stdin=asyncio.subprocess.PIPE if stdin_text is not None else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        **group_options,
    )
    first_line = asyncio.Event()
    stdout: list[str] = []
    stderr: list[str] = []

    async def read_stream(
        stream: asyncio.StreamReader,
        output: list[str],
        callback: Callable[[str], None] | None,
    ) -> None:
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        pending = ""
        while True:
            chunk = await stream.read(65536)
            decoded = decoder.decode(chunk, final=not chunk)
            output.append(decoded)
            pending += decoded
            while "\n" in pending:
                line, pending = pending.split("\n", 1)
                first_line.set()
                if callback is not None:
                    callback(line + "\n")
            if not chunk:
                if pending:
                    first_line.set()
                    if callback is not None:
                        callback(pending)
                return

    async def feed_stdin() -> None:
        if proc.stdin is None:
            return
        try:
            proc.stdin.write(stdin_text.encode("utf-8"))
            await proc.stdin.drain()
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            proc.stdin.close()
        with suppress(BrokenPipeError, ConnectionResetError):
            await proc.stdin.wait_closed()

    workers = [
        asyncio.create_task(read_stream(proc.stdout, stdout, on_stdout_line)),
        asyncio.create_task(read_stream(proc.stderr, stderr, on_stderr_line)),
        asyncio.create_task(feed_stdin()),
        asyncio.create_task(proc.wait()),
    ]
    completion = asyncio.gather(*workers)
    first_output = asyncio.create_task(first_line.wait())

    async def stop_and_drain() -> None:
        # taskkill and the Unix TERM grace period must not block the event loop.
        await asyncio.to_thread(kill_process_tree, proc.pid)
        draining = asyncio.gather(*workers, return_exceptions=True)
        try:
            await asyncio.wait_for(asyncio.shield(draining), timeout=3.0)
        except TimeoutError:
            for worker in workers:
                worker.cancel()
            await draining
        # Retrieve exceptions even if a callback failed before cleanup began.
        await asyncio.gather(completion, return_exceptions=True)
        if proc.returncode is None:
            with suppress(ProcessLookupError):
                proc.kill()
            with suppress(TimeoutError):
                await asyncio.wait_for(proc.wait(), timeout=3.0)

    timeout_kind: Literal["first_token", "total"] | None = None
    first_deadline = started + first_token_timeout_sec
    total_deadline = started + total_timeout_sec
    try:
        while not completion.done():
            deadline = total_deadline
            waiting = {completion}
            if not first_line.is_set():
                deadline = min(deadline, first_deadline)
                waiting.add(first_output)
            await asyncio.wait(
                waiting,
                timeout=max(0.0, deadline - time.monotonic()),
                return_when=asyncio.FIRST_COMPLETED,
            )
            if completion.done():
                break
            if time.monotonic() >= total_deadline:
                timeout_kind = "total"
                break
            if not first_line.is_set() and time.monotonic() >= first_deadline:
                timeout_kind = "first_token"
                break
        if timeout_kind is not None:
            await stop_and_drain()
        else:
            await completion
    except BaseException:
        await stop_and_drain()
        raise
    finally:
        first_output.cancel()
        await asyncio.gather(first_output, return_exceptions=True)

    return ProcessResult(
        exit_code=proc.returncode if proc.returncode is not None else -1,
        stdout="".join(stdout),
        stderr="".join(stderr),
        duration_sec=time.monotonic() - started,
        timed_out=timeout_kind is not None,
        timeout_kind=timeout_kind,
    )

"""Typer entry point and the read-only requirements conversation shell."""

import asyncio
import json
import shutil
import subprocess
import sys
from collections.abc import Iterable, Iterator
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime
from enum import Enum
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated

import httpx
import typer
import uvicorn
from rich.console import Console
from rich.table import Column, Table

from anvil.adapters import AgentMode, get_adapter
from anvil.config import init_default_project_config, load_global_config, load_merged_config
from anvil.daemon import create_daemon_app
from anvil.doctor import run_doctor
from anvil.engine import TaskEngine
from anvil.events import AnvilEvent, EventBus
from anvil.git_ops import GitOps
from anvil.models import TaskStage, TaskState
from anvil.protocol import extract_spec_block, parse_steps
from anvil.queue import TaskQueue
from anvil.registry import ProjectRegistry
from anvil.scheduler import ProjectScheduler
from anvil.storage import (
    ProjectLock,
    ProjectLockError,
    TaskStore,
    _validate_filename,
    atomic_write_text,
    sha256_text,
)
from anvil.worktree import WorktreeManager

app = typer.Typer(name="anvil", help="Anvil — 多 Agent 闭环研发编排工作台")
project_app = typer.Typer(help="管理全局注册的本地项目")
queue_app = typer.Typer(help="管理并串行执行单项目工单队列")
app.add_typer(project_app, name="project")
app.add_typer(queue_app, name="queue")
console = Console(markup=False, highlight=False)
ProjectOption = Annotated[
    Path, typer.Option("--project", exists=True, file_okay=False, resolve_path=True)
]
QueueProjectOption = Annotated[
    str, typer.Option("--project", help="已注册的 project_id 或本地项目目录路径")
]


@contextmanager
def _cli_errors():
    try:
        yield
    except subprocess.CalledProcessError as exc:
        console.print(f"Git/命令失败: {exc.stderr or exc}", style="red")
        raise typer.Exit(1) from exc
    except (OSError, ValueError, ProjectLockError) as exc:
        console.print(f"错误: {exc}", style="red")
        raise typer.Exit(1) from exc


def _build_daemon_base_url(host: str, port: int) -> str:
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    return f"http://{host}:{port}"


def _iter_sse_events(lines: Iterable[str]) -> Iterator[tuple[str | None, str]]:
    event_name: str | None = None
    data_lines: list[str] = []
    for line in lines:
        line = line.rstrip("\r\n")
        if not line:
            if data_lines:
                yield event_name, "\n".join(data_lines)
            event_name = None
            data_lines = []
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        if value.startswith(" "):
            value = value[1:]
        if field == "event":
            event_name = value
        elif field == "data":
            data_lines.append(value)
    if data_lines:
        yield event_name, "\n".join(data_lines)


def _format_watch_event(event_name: str | None, data: str) -> tuple[str, str | None]:
    try:
        event = json.loads(data)
    except json.JSONDecodeError:
        event = None

    event_type = event_name or "message"
    parts: list[str] = []
    if isinstance(event, dict):
        event_type = str(event.get("event_type") or event_type)
        if event.get("timestamp") is not None:
            parts.append(str(event["timestamp"]))
        payload = event.get("payload", {})
        if isinstance(payload, dict) and payload.get("project_id") is not None:
            parts.append(f"project={payload['project_id']}")
        if event.get("task_id") is not None:
            parts.append(f"task={event['task_id']}")
        parts.append(event_type)
        summary = json.dumps(payload, ensure_ascii=False)
        parts.append(summary if len(summary) <= 1000 else summary[:1000] + "…")
    else:
        parts.extend((event_type, data))

    normalized_type = event_type.lower()
    style = None
    if normalized_type in {"approval_requested", "paused"} or normalized_type.endswith("_paused"):
        style = "yellow"
    elif normalized_type == "stage_changed":
        style = "cyan"
    elif any(marker in normalized_type for marker in ("error", "fail", "abort")):
        style = "red"
    return " | ".join(parts), style


@app.command("daemon")
def daemon(
    host: Annotated[str, typer.Option("--host", help="监听地址")] = "127.0.0.1",
    port: Annotated[int, typer.Option("--port", min=1, max=65535)] = 8765,
) -> None:
    """启动本地 HTTP 控制面与 SSE 事件流服务。"""
    with _cli_errors():
        base_url = _build_daemon_base_url(host, port)
        console.print(f"监听地址: {base_url}")
        console.print(f"健康检查: {base_url}/api/health")
        console.print(f"SSE 事件流: {base_url}/api/events")
        uvicorn.run(create_daemon_app(), host=host, port=port)


@app.command("watch")
def watch(
    url: Annotated[str, typer.Option("--url")] = "http://127.0.0.1:8765",
    project_id: Annotated[str | None, typer.Option("--project-id")] = None,
    task_id: Annotated[str | None, typer.Option("--task-id")] = None,
) -> None:
    """实时盯盘守护进程事件，支持按项目或工单过滤。"""
    with _cli_errors():
        endpoint = url.rstrip("/")
        if not endpoint.endswith("/api/events"):
            endpoint += "/api/events"
        params = {}
        if project_id is not None:
            params["project_id"] = project_id
        if task_id is not None:
            params["task_id"] = task_id
        try:
            timeout = httpx.Timeout(connect=10.0, read=None, write=10.0, pool=10.0)
            with httpx.Client(timeout=timeout) as client:
                with client.stream(
                    "GET", endpoint, params=params, headers={"Accept": "text/event-stream"}
                ) as response:
                    response.raise_for_status()
                    for event_name, data in _iter_sse_events(response.iter_lines()):
                        line, style = _format_watch_event(event_name, data)
                        console.print(line, style=style)
        except KeyboardInterrupt:
            console.print("\n已停止盯盘。")
            return
        except (httpx.HTTPError, OSError) as exc:
            console.print(f"连接守护进程失败 ({endpoint}): {exc}", style="red")
            raise typer.Exit(1) from exc


def _task_path(project: Path, task_id: str) -> Path:
    _validate_filename(task_id, "task_id")
    tasks = project / ".pipeline" / "tasks"
    path = tasks / task_id
    # Do not read or write a task routed outside its project via a symlink.
    if not path.resolve().is_relative_to((project / ".pipeline").resolve()):
        raise ValueError("工单路径超出当前项目的 .pipeline 目录")
    return path


def _existing_store(project: Path, task_id: str) -> TaskStore:
    path = _task_path(project, task_id)
    if not path.is_dir():
        raise ValueError(f"工单不存在: {task_id}")
    return TaskStore(project, task_id)


def _load_state(store: TaskStore) -> TaskState:
    checkpoint = store.task_dir / "engine_checkpoint.json"
    if checkpoint.exists():
        data = json.loads(checkpoint.read_text(encoding="utf-8"))
        state = TaskState.model_validate(data.get("state") if isinstance(data, dict) else None)
        if state.task_id != store.task_id:
            raise ValueError("检查点的 task_id 与工单目录不一致")
        return state
    if store.state_path.exists():
        return store.load_state()
    if store.spec_path.is_file():
        # Native handoff sessions may write only the frozen requirements file.
        return TaskState(task_id=store.task_id, stage=TaskStage.INIT)
    raise ValueError(f"工单缺少 state.json 和 01_req_spec.md: {store.task_id}")


def _save_state(store: TaskStore, state: TaskState) -> None:
    checkpoint = store.task_dir / "engine_checkpoint.json"
    if checkpoint.exists():
        data = json.loads(checkpoint.read_text(encoding="utf-8"))
        data["state"] = state.model_dump(mode="json")
        if state.stage == TaskStage.ABORTED:
            data["resume_stage"] = None
        atomic_write_text(checkpoint, json.dumps(data, ensure_ascii=False, indent=2) + "\n")
    store.save_state(state)


def _spec_text(text: str, *, require_block: bool = False) -> str:
    block = extract_spec_block(text)
    if require_block and block is None:
        raise ValueError("Agent 必须输出 <!-- ANVIL:SPEC --> ... <!-- ANVIL:END_SPEC -->")
    content = block if block is not None else text
    if not content.strip():
        raise ValueError("需求正文不能为空")
    return content


def _create_task(project: Path, task_id: str, content: str) -> TaskStore:
    with ProjectLock(project):
        path = _task_path(project, task_id)
        if path.exists():
            raise ValueError(f"工单已存在，冻结需求不可覆盖: {task_id}")
        store = TaskStore(project, task_id)
        store.write_spec(content)
        store.save_state(
            TaskState(task_id=task_id, stage=TaskStage.INIT, spec_sha256=sha256_text(content))
        )
    console.print(f"已冻结需求: {store.spec_path}")
    return store


def _read_clipboard() -> str:
    """Use OS tools or the standard-library Tk interface, without dependencies."""
    if sys.platform == "win32":
        commands = [
            [
                "powershell",
                "-NoLogo",
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                (
                    "[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false); "
                    "Get-Clipboard -Raw"
                ),
            ]
        ]
    elif sys.platform == "darwin":
        commands = [["pbpaste"]]
    else:
        commands = [
            ["wl-paste", "--no-newline"],
            ["xclip", "-selection", "clipboard", "-o"],
            ["xsel", "--clipboard", "--output"],
        ]
    for command in commands:
        if shutil.which(command[0]) is None:
            continue
        try:
            return subprocess.run(
                command,
                check=True,
                capture_output=True,
                encoding="utf-8",
                timeout=10,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            ).stdout
        except (OSError, subprocess.SubprocessError, UnicodeError):
            continue
    try:
        import tkinter

        root = tkinter.Tk()
        try:
            root.withdraw()
            return root.clipboard_get()
        finally:
            root.destroy()
    except Exception as exc:  # Tk may be absent or have no display/clipboard owner.
        raise ValueError("无法读取系统剪贴板；请使用 --spec-file 或 --spec") from exc


@app.command()
def doctor(live: Annotated[bool, typer.Option("--live")] = False) -> None:
    """检查环境；--live 额外调用已安装的 Agent。"""
    with _cli_errors():
        checks = asyncio.run(run_doctor(check_live_cli=live))
        table = Table("Check", "Status", "Detail", title="Anvil doctor")
        for item in checks:
            status = "PASS" if item.ok else "WARN" if item.warning else "FAIL"
            style = {"PASS": "green", "WARN": "yellow", "FAIL": "red"}[status]
            table.add_row(item.name, status, item.detail, style=style)
        console.print(table)
        if any(not item.ok and not item.warning for item in checks):
            raise typer.Exit(1)


@app.command("init", hidden=True)
@app.command("init-project")
def init_project(
    path: Annotated[
        Path, typer.Option("--path", exists=True, file_okay=False, resolve_path=True)
    ] = Path("."),
) -> None:
    """初始化项目配置和本地 Git 排除规则，保留已有配置。"""
    with _cli_errors(), ProjectLock(path):
        asyncio.run(GitOps(path).ensure_git_exclude())
        config = init_default_project_config(path)
        console.print(f"项目配置: {config}")


@app.command("new")
def new_task(
    task_id: str,
    spec_file: Annotated[Path | None, typer.Option("--spec-file", dir_okay=False)] = None,
    from_clipboard: Annotated[bool, typer.Option("--from-clipboard")] = False,
    spec: Annotated[str | None, typer.Option("--spec")] = None,
    project: ProjectOption = Path("."),
) -> None:
    """从文件、剪贴板或文本创建工单并冻结需求。"""
    if sum((spec_file is not None, from_clipboard, spec is not None)) != 1:
        raise typer.BadParameter("请且仅请选择 --spec-file、--from-clipboard、--spec 之一")
    with _cli_errors():
        if spec_file is not None:
            text = spec_file.read_text(encoding="utf-8-sig")
        elif from_clipboard:
            text = _read_clipboard()
        else:
            text = spec
        _create_task(project.resolve(), task_id, _spec_text(text))
        console.print(f"下一步: anvil run {task_id}")


def _log_event(event: AnvilEvent) -> None:
    payload = ", ".join(f"{key}={str(value)[:1000]}" for key, value in event.payload.items())
    console.log(f"{event.task_id} | {event.event_type} | {payload}")


def _approval_callback(auto_approve: bool):
    async def approve(path: Path) -> bool:
        if auto_approve:
            return True  # TaskEngine still reparses the plan before developing.
        console.print(f"请在 IDE 中检查或微调开发提示词: {path}")
        while True:
            try:
                if not typer.confirm("输入 y 放行，n 挂起", default=False):
                    return False
            except (typer.Abort, KeyboardInterrupt, EOFError):
                return False
            try:
                parse_steps(path.read_text(encoding="utf-8"))
                return True
            except (OSError, ValueError) as exc:
                console.print(f"格式校验失败: {exc}；修改文件后可输入 y 重试。", style="red")

    return approve


async def _execute_task(
    project: Path, task_id: str, *, resume: bool, auto_approve: bool
) -> TaskState:
    store = _existing_store(project, task_id)
    if not resume:
        with ProjectLock(project):
            content = store.spec_path.read_text(encoding="utf-8")
            if not content.strip():
                raise ValueError("需求正文不能为空")
            if (
                not store.state_path.exists()
                and not (store.task_dir / "engine_checkpoint.json").exists()
            ):
                store.save_state(
                    TaskState(
                        task_id=task_id, stage=TaskStage.INIT, spec_sha256=sha256_text(content)
                    )
                )
    config = load_merged_config(project)
    bus = EventBus()
    bus.subscribe(_log_event)
    engine = TaskEngine(
        project_root=project,
        task_id=task_id,
        config=config,
        event_bus=bus,
        approval_callback=_approval_callback(auto_approve),
    )
    try:
        state = await (engine.resume() if resume else engine.run())
    finally:
        bus.unsubscribe(_log_event)
    console.print(f"{task_id}: {state.stage.value}")
    if state.pause_reason:
        console.print(f"挂起原因: {state.pause_reason}")
        console.print(f"恢复: anvil resume {task_id}")
    return state


@app.command()
def run(
    task_id: str,
    project: ProjectOption = Path("."),
    auto_approve: Annotated[bool, typer.Option("--auto-approve")] = False,
) -> None:
    """启动工单，默认在开发提示词生成后等待人工确认。"""
    with _cli_errors():
        asyncio.run(
            _execute_task(project.resolve(), task_id, resume=False, auto_approve=auto_approve)
        )


@app.command()
def resume(
    task_id: str,
    project: ProjectOption = Path("."),
    auto_approve: Annotated[bool, typer.Option("--auto-approve")] = False,
) -> None:
    """恢复工单；引擎自动将挂起期间的手动修改提交为 wip(human)。"""
    with _cli_errors():
        asyncio.run(
            _execute_task(project.resolve(), task_id, resume=True, auto_approve=auto_approve)
        )


@app.command()
def status(
    ctx: typer.Context,
    task_id: Annotated[str | None, typer.Argument()] = None,
    project: ProjectOption = Path("."),
) -> None:
    """展示项目工单的阶段、轮次/步数、调用、Token、费用与挂起原因。"""
    with _cli_errors():
        root = project.resolve()
        if task_id is not None:
            stores = [_existing_store(root, task_id)]
        else:
            tasks = root / ".pipeline" / "tasks"
            stores = (
                [
                    _existing_store(root, path.name)
                    for path in sorted(tasks.iterdir())
                    if path.is_dir()
                ]
                if tasks.is_dir()
                else []
            )
        output_console = (
            Console(markup=False, highlight=False, width=ctx.terminal_width)
            if ctx.terminal_width is not None
            else console
        )
        # Keep identifiers and counters intact in an 80-column terminal.
        table = Table(
            Column("Task", no_wrap=True),
            Column("Stage", no_wrap=True),
            Column("Round / Step", no_wrap=True),
            Column("Calls", no_wrap=True),
            Column("Tokens", no_wrap=True),
            Column("Cost (USD)", no_wrap=True),
            "Pause reason",
            pad_edge=False,
        )
        for store in stores:
            state = _load_state(store)
            table.add_row(
                state.task_id,
                state.stage.value,
                f"{state.current_round} / {state.current_step_index}",
                str(state.total_invocations),
                f"{state.total_tokens:,}",
                f"${state.total_cost_usd:.4f}",
                state.pause_reason or "—",
            )
        output_console.print(table)
        if not stores:
            output_console.print("当前项目暂无工单。")


async def _abort_task(project: Path, task_id: str) -> None:
    with ProjectLock(project):
        store = _existing_store(project, task_id)
        state = _load_state(store)
        if state.stage == TaskStage.ABORTED:
            await WorktreeManager(project).cleanup_task(task_id)
            console.print(f"{task_id}: ABORTED")
            return
        if state.task_branch:
            if not state.original_branch or not state.base_commit:
                raise ValueError("工单缺少原分支或基线提交，无法安全中止")
            git = GitOps(project)
            branch = await git.current_branch()
            task_exists = (await git._git("branch", "--list", state.task_branch)).strip()
            preflight_interrupted = branch == state.original_branch and not task_exists
            if not preflight_interrupted:
                if branch != state.task_branch:
                    raise ValueError("中止前请切换到工单分支")
                original = (await git._git("rev-parse", state.original_branch)).strip()
                if original != state.base_commit:
                    raise ValueError("原分支已前进，无法按基线恢复；请先处理分支差异")
            await WorktreeManager(project).cleanup_task(task_id)
            if not preflight_interrupted:
                await git.abort_task(state.original_branch, state.base_commit, state.task_branch)
        else:
            await WorktreeManager(project).cleanup_task(task_id)
        state.stage = TaskStage.ABORTED
        state.pause_reason = None
        _save_state(store, state)
        console.print(f"{task_id}: ABORTED；审计日志保留在 {store.task_dir}")


@app.command()
def abort(
    task_id: str,
    project: ProjectOption = Path("."),
    yes: Annotated[bool, typer.Option("--yes")] = False,
) -> None:
    """丢弃工单修改并恢复原分支，保留审计资料。"""
    with _cli_errors():
        root = project.resolve()
        _existing_store(root, task_id)
        if not yes and not typer.confirm(f"中止 {task_id} 并丢弃工单分支上的修改？", default=False):
            console.print("已取消中止。")
            return
        asyncio.run(_abort_task(root, task_id))


async def _finish_task(project: Path, task_id: str, squash: bool, message: str | None) -> None:
    with ProjectLock(project):
        store = _existing_store(project, task_id)
        state = _load_state(store)
        if state.stage != TaskStage.APPROVED:
            raise ValueError("只有 APPROVED 工单可以 finish")
        if not state.base_commit or not state.task_branch:
            raise ValueError("工单缺少任务分支或基线提交")
        git = GitOps(project)
        if await git.current_branch() != state.task_branch:
            raise ValueError("finish 前请切换到工单分支")
        if not await git.is_clean():
            raise ValueError("finish 需要干净的工作区，请先处理未提交修改")
        head = await git.head_commit()
        if state.last_safe_commit and head != state.last_safe_commit:
            raise ValueError("终审后提交已变更，请重新确认任务结果")
        await WorktreeManager(project).cleanup_task(task_id)
        if squash:
            commit_message = message if message is not None else f"feat: {task_id}"
            if not commit_message.strip():
                raise ValueError("提交说明不能为空")
            head = await git.finish_squash(state.base_commit, commit_message)
            state.last_safe_commit = head
            _save_state(store, state)
    # Release ProjectLock before syncing TaskQueue, which acquires ProjectLock internally.
    queue = TaskQueue(project)
    if queue.queue_path.exists():
        try:
            queue.mark_status(task_id, "DONE")
        except ValueError:
            pass
    console.print(f"已完成 {task_id}: {head}")
    console.print(f"下一步: 从 {state.task_branch} 向原分支提交 PR 或手动合并。")


@app.command()
def finish(
    task_id: str,
    project: ProjectOption = Path("."),
    squash: Annotated[bool, typer.Option("--squash/--no-squash")] = True,
    message: Annotated[str | None, typer.Option("--message")] = None,
) -> None:
    """收尾已通过终审的工单，默认将 WIP 压缩成一条整洁提交。"""
    with _cli_errors():
        asyncio.run(_finish_task(project.resolve(), task_id, squash, message))


class ChatEngine(str, Enum):
    codex = "codex"
    agy = "agy"


def _new_task_id(project: Path) -> str:
    base = datetime.now().astimezone().strftime("task_%Y%m%d_%H%M")
    task_id = base
    suffix = 2
    while _task_path(project, task_id).exists():
        task_id = f"{base}_{suffix}"
        suffix += 1
    return task_id


async def _chat(project: Path, engine: str, task_id: str | None) -> None:
    if task_id is not None and _task_path(project, task_id).exists():
        raise ValueError(f"工单已存在，冻结需求不可覆盖: {task_id}")
    async with _chat_workspace(project, engine) as workspace:
        await _chat_loop(project, workspace, engine, task_id)


@asynccontextmanager
async def _chat_workspace(project: Path, engine: str):
    if engine == "codex":
        yield project
        return
    # AGY's sandbox has no read-only mode flag in the adapter contract. Supply
    # a detached copy of tracked and untracked source, including human edits.
    # Copy file contents rather than linking back into the real project.
    with TemporaryDirectory(prefix="anvil-chat-") as temporary:
        workspace = Path(temporary)
        files = await GitOps(project)._git(
            "ls-files", "-z", "--cached", "--others", "--exclude-standard"
        )
        for name in dict.fromkeys(files.split("\0")):
            if not name:
                continue
            source = project / name
            if source.is_file():
                target = workspace / name
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, target)
        await GitOps(workspace)._git("init", "--quiet")
        yield workspace


async def _chat_loop(project: Path, workspace: Path, engine: str, task_id: str | None) -> None:
    adapter = get_adapter(engine)
    history: list[dict[str, str]] = []
    console.print("只读需求对话：/start 冻结需求，/quit 或 /exit 退出。")
    while True:
        try:
            text = typer.prompt("你", default="", show_default=False, prompt_suffix="> ").strip()
        except (typer.Abort, KeyboardInterrupt, EOFError):
            return
        if text in {"/quit", "/exit"}:
            return
        if not text:
            continue
        starting = text == "/start"
        if starting and not history:
            console.print("请先描述并确认需求，再输入 /start。")
            continue
        instruction = (
            "用户已输入 /start。整理全部最终拍板的业务目标、边界条件、非目标和验收标准，"
            "剔除已推翻的方案，不臆造未确认事项。仅输出一个未被 Markdown 代码块包裹的 "
            "<!-- ANVIL:SPEC --> ... <!-- ANVIL:END_SPEC --> 块。由外壳写入，禁止自行落盘。"
            if starting
            else text
        )
        prompt = (
            "你是 Anvil 需求澄清助手。保持只读，只查阅项目和讨论需求；禁止修改任何文件、"
            "执行写操作或 Git 提交。当前是需求确认阶段。\n"
            "以下 JSON 是此前的完整对话（保留最终确认与推翻的上下文）：\n"
            + json.dumps(history, ensure_ascii=False)
            + "\n当前用户请求：\n"
            + instruction
        )
        result = await adapter.run(prompt=prompt, cwd=workspace, mode=AgentMode.READ_ONLY)
        if not result.success or result.exit_code != 0 or result.timed_out:
            console.print(f"Agent 调用失败: {result.raw_stderr or result.final_text}", style="red")
            continue
        if starting:
            try:
                content = _spec_text(result.final_text, require_block=True)
            except ValueError as exc:
                console.print(f"交接格式错误: {exc}；可输入 /start 重试。", style="red")
                continue
            chosen_id = task_id or _new_task_id(project)
            _create_task(project, chosen_id, content)
            console.print(f"下一步: anvil run {chosen_id}")
            try:
                start_now = typer.confirm(f"立即启动 anvil run {chosen_id}？", default=False)
            except (typer.Abort, KeyboardInterrupt, EOFError):
                return
            if start_now:
                await _execute_task(project, chosen_id, resume=False, auto_approve=False)
            return
        history.extend(
            [
                {"role": "user", "content": text},
                {"role": "assistant", "content": result.final_text},
            ]
        )
        console.print(result.final_text)


@app.command()
def chat(
    project: ProjectOption = Path("."),
    engine: Annotated[ChatEngine, typer.Option("--engine")] = ChatEngine.codex,
    task_id: Annotated[str | None, typer.Option("--task-id")] = None,
) -> None:
    """与 Codex / AGY 只读澄清需求，/start 后由外壳原子冻结工单。"""
    with _cli_errors():
        asyncio.run(_chat(project.resolve(), engine.value, task_id))


@project_app.command("add")
def project_add(
    path: Annotated[Path, typer.Argument()] = Path("."),
    project_id: Annotated[str | None, typer.Option("--id")] = None,
) -> None:
    """将本地项目目录注册到全局项目注册表。"""
    with _cli_errors():
        entry = ProjectRegistry().add(path, project_id=project_id)
        console.print(f"已注册项目: {entry.project_id} -> {entry.path}")


@project_app.command("list")
def project_list() -> None:
    """列出全局注册表中的全部本地项目。"""
    with _cli_errors():
        entries = ProjectRegistry().list_all()
        if not entries:
            console.print("当前暂无已注册项目。")
            return
        table = Table("Project ID", "Path", "Exists")
        for entry in entries:
            exists = Path(entry.path).is_dir()
            table.add_row(
                entry.project_id,
                entry.path,
                "YES" if exists else "NO",
                style=None if exists else "red",
            )
        console.print(table)


@project_app.command("remove")
def project_remove(project_id: str) -> None:
    """从全局注册表移除项目（不删除磁盘上的项目代码）。"""
    with _cli_errors():
        entry = ProjectRegistry().remove(project_id)
        console.print(f"已移除项目注册: {entry.project_id} ({entry.path})；磁盘文件未删除。")


async def _run_queue(project_root: Path, *, auto_approve: bool) -> None:
    queue = TaskQueue(project_root)
    processed = 0
    while True:
        item = queue.dequeue_next()
        if item is None:
            if processed == 0:
                console.print("当前队列中没有待执行的 PENDING 工单。")
            else:
                console.print(f"队列消费完成，共处理 {processed} 个工单。")
            return
        processed += 1
        console.print(f"开始执行队列工单: {item.task_id}")
        try:
            state = await _execute_task(
                project_root, item.task_id, resume=False, auto_approve=auto_approve
            )
        except Exception:
            try:
                queue.mark_status(item.task_id, "FAILED")
            except Exception:
                pass
            raise
        if state.stage == TaskStage.APPROVED:
            queue.mark_status(item.task_id, "DONE")
            continue
        if state.stage == TaskStage.PAUSED:
            queue.mark_status(item.task_id, "PAUSED")
            console.print(
                f"工单 {item.task_id} 已挂起（PAUSED），队列已停止消费，等待人工介入；剩余 PENDING 工单已保留。"
            )
            return
        queue.mark_status(item.task_id, "FAILED")
        raise ValueError(
            f"工单 {item.task_id} 结束于非预期阶段 {state.stage.value}，已标记为 FAILED 并中止队列消费"
        )


@queue_app.command("add")
def queue_add(
    task_id: str,
    project: QueueProjectOption = ".",
) -> None:
    """将已创建工单加入项目执行队列。"""
    with _cli_errors():
        project_root = ProjectRegistry().resolve_project(project)
        item = TaskQueue(project_root).enqueue(task_id)
        console.print(f"已入队: {item.task_id} ({item.status}) -> {project_root}")


@queue_app.command("list")
def queue_list(
    project: QueueProjectOption = ".",
) -> None:
    """列出项目工单队列状态。"""
    with _cli_errors():
        project_root = ProjectRegistry().resolve_project(project)
        items = TaskQueue(project_root).list_items()
        if not items:
            console.print("当前项目工单队列为空。")
            return
        table = Table("Task ID", "Status", "Enqueued At")
        status_styles = {
            "PENDING": None,
            "RUNNING": "cyan",
            "DONE": "green",
            "PAUSED": "yellow",
            "FAILED": "red",
        }
        for item in items:
            table.add_row(
                item.task_id,
                item.status,
                item.enqueued_at,
                style=status_styles.get(item.status),
            )
        console.print(table)


@queue_app.command("remove")
def queue_remove(
    task_id: str,
    project: QueueProjectOption = ".",
) -> None:
    """从项目工单队列移除指定工单。"""
    with _cli_errors():
        project_root = ProjectRegistry().resolve_project(project)
        item = TaskQueue(project_root).remove(task_id)
        console.print(f"已移出队列: {item.task_id} ({item.status})")


@queue_app.command("run")
def queue_run(
    project: QueueProjectOption = ".",
    auto_approve: Annotated[bool, typer.Option("--auto-approve")] = False,
) -> None:
    """按入队顺序串行执行队列中的 PENDING 工单。"""
    with _cli_errors():
        project_root = ProjectRegistry().resolve_project(project)
        asyncio.run(_run_queue(project_root, auto_approve=auto_approve))


@app.command("run-all")
def run_all(auto_approve: Annotated[bool, typer.Option("--auto-approve")] = False) -> None:
    """并发执行所有已注册项目的待办队列，并汇总执行结果。"""
    with _cli_errors():
        registry = ProjectRegistry()
        project_ids = []
        for entry in registry.list_all():
            project_root = Path(entry.path)
            if not project_root.is_dir():
                console.print(
                    f"警告: 项目 {entry.project_id} 的目录不存在，已跳过: {project_root}",
                    style="yellow",
                )
                continue
            if any(item.status == "PENDING" for item in TaskQueue(project_root).list_items()):
                project_ids.append(entry.project_id)
        if not project_ids:
            console.print("所有已注册项目中均无待执行的 PENDING 工单。")
            return

        global_config = load_global_config(registry.anvil_home / "global_config.yaml")
        bus = EventBus()
        bus.subscribe(_log_event)

        async def run_projects() -> dict[str, dict]:
            scheduler = ProjectScheduler(registry, global_config, event_bus=bus)
            approval_lock = asyncio.Lock()
            approval_tasks: set[asyncio.Task] = set()

            async def confirm_approval(event: AnvilEvent) -> None:
                project_id = event.payload["project_id"]
                async with approval_lock:
                    runtime = scheduler.snapshot().get(project_id)
                    if (
                        runtime is None
                        or runtime["task_id"] != event.task_id
                        or not runtime["waiting_approval"]
                    ):
                        return  # The project may have stopped while awaiting the prompt lock.
                    console.print(
                        f"请在 IDE 中检查或微调开发提示词 ({project_id}/{event.task_id}): "
                        f"{event.payload['plan_path']}"
                    )
                    try:
                        approved = await asyncio.to_thread(
                            typer.confirm,
                            f"{project_id}/{event.task_id}: 输入 y 放行，n 挂起",
                            default=False,
                        )
                    except (EOFError, typer.Abort, KeyboardInterrupt):
                        approved = False
                    try:
                        scheduler.approve_task(project_id, event.task_id, approved=approved)
                    except ValueError:
                        pass  # A cancellation or an external approval already cleared the wait.

            def on_approval_requested(event: AnvilEvent) -> None:
                if event.event_type == "approval_requested" and not auto_approve:
                    # EventBus awaits async subscribers; only enqueue prompt work here.
                    task = asyncio.create_task(confirm_approval(event))
                    approval_tasks.add(task)
                    task.add_done_callback(approval_tasks.discard)

            bus.subscribe(on_approval_requested)
            try:
                tasks = [
                    scheduler.start_project(project_id, auto_approve=auto_approve)
                    for project_id in project_ids
                ]
                await asyncio.gather(*tasks)
            except (KeyboardInterrupt, asyncio.CancelledError):
                console.print("已停止多项目调度；运行中的工单已尽量挂起。", style="yellow")
                await scheduler.stop_all()
            finally:
                await scheduler.stop_all()
                bus.unsubscribe(on_approval_requested)
                prompts = list(approval_tasks)
                for task in prompts:
                    task.cancel()
                await asyncio.gather(*prompts, return_exceptions=True)
            return scheduler.results

        try:
            results = asyncio.run(run_projects())
        finally:
            bus.unsubscribe(_log_event)
        table = Table("Project ID", "Done", "Paused", "Failed", "Detail")
        for project_id, result in results.items():
            table.add_row(
                project_id,
                str(len(result["done"])),
                str(len(result["paused"])),
                str(len(result["failed"])),
                "; ".join(result["errors"] + result["details"]) or "—",
            )
        console.print(table)
        if any(result["failed"] or result["errors"] for result in results.values()):
            raise typer.Exit(1)


if __name__ == "__main__":
    app()

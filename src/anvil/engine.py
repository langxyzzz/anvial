"""Durable task orchestration with isolated development and deterministic gates.

The atomic checkpoint holds TaskState and its execution cursor together; the
public state.json is a compatible TaskStore mirror. A crash between a Git commit
and a checkpoint safely discards/replays only the unfinished operation.
"""

import asyncio
import logging
import os
import re
import shlex
import tempfile
import time
from collections.abc import Awaitable, Callable
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

from anvil import prompts
from anvil.adapters import AdapterResult, AgentMode, BaseCliAdapter, get_adapter
from anvil.events import AnvilEvent, EventBus
from anvil.execution import ExecutionManager
from anvil.git_ops import GitOps
from anvil.guards import check_tamper, check_vacuous_tests, format_test_targets, is_test_file
from anvil.models import (
    AuditRecord,
    EscapeSignal,
    MergedConfig,
    StepSpec,
    TaskStage,
    TaskState,
    TestTargetFormat,
)
from anvil.process import ProcessResult, run_subprocess_streaming
from anvil.protocol import (
    ProtocolParseError,
    extract_deviation_note,
    extract_escape_signal,
    parse_steps,
    strip_fenced_code_blocks,
)
from anvil.storage import ProjectLock, TaskStore, atomic_write_text, sha256_text
from anvil.worktree import WorktreeManager, WorktreeSlot

logger = logging.getLogger(__name__)


class _Checkpoint(BaseModel):
    model_config = ConfigDict(extra="forbid")

    state: TaskState
    resume_stage: TaskStage | None = None
    steps: list[StepSpec] = Field(default_factory=list)
    scenarios: dict[str, StepSpec] = Field(default_factory=dict)
    round_scenarios: list[str] = Field(default_factory=list)
    scenario_files: dict[str, list[str]] = Field(default_factory=dict)
    qa_index: int = 0
    qa_attempts: int = 0
    qa_error: str | None = None
    rewrite_key: str | None = None
    test_files: list[str] = Field(default_factory=list)
    active_scenario: str | None = None
    disputed_keys: list[str] = Field(default_factory=list)
    dispute_reason: str = ""
    failure_output: str = ""
    blocker: str = ""
    dev_step_escalated: bool = False
    build_fix_rounds: int = 0
    fix_build_rounds: int = 0
    fix_tamper_attempts: int = 0
    fix_mode: str = "unit"
    parse_attempts: dict[str, int] = Field(default_factory=dict)
    parse_errors: dict[str, str] = Field(default_factory=dict)
    test_summary: str = ""
    human_build_pending: bool = False
    manual_qa_files: list[str] = Field(default_factory=list)
    manual_qa_base: str | None = None


class _Paused(Exception):
    """Internal control flow: a persisted pause is a normal run outcome."""


class _DeferredPause(Exception):
    """Return an invocation guard failure to the parallel batch coordinator."""

    def __init__(self, reason: str, result: AdapterResult | None = None) -> None:
        super().__init__(reason)
        self.result = result


@dataclass
class _ParallelSlotResult:
    result: AdapterResult | None = None
    signal: EscapeSignal | None = None
    deviation_note: str | None = None
    pause_reason: str | None = None

    @property
    def healthy(self) -> bool:
        return (
            self.result is not None
            and self.result.success
            and self.result.exit_code == 0
            and not self.result.timed_out
            and self.signal is None
            and self.pause_reason is None
        )


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _steps_md(steps: list[StepSpec]) -> str:
    return (
        "\n\n".join(
            f"<!-- ANVIL:STEP id={s.id} parallel={str(s.parallel).lower()} -->\n"
            f"{s.body}\n<!-- ANVIL:END_STEP -->"
            for s in steps
        )
        + "\n"
    )


class TaskEngine:
    def __init__(
        self,
        project_root: Path,
        task_id: str,
        config: MergedConfig,
        event_bus: EventBus | None = None,
        adapter_factory: Callable[[str], BaseCliAdapter] | None = None,
        approval_callback: Callable[[Path], Awaitable[bool]] | None = None,
        execution_manager: ExecutionManager | None = None,
        project_id: str | None = None,
    ) -> None:
        self.project_root = Path(project_root).resolve()
        self.task_id = task_id
        self.config = config
        self.event_bus = event_bus or EventBus()
        self.adapter_factory = adapter_factory or get_adapter
        self.approval_callback = approval_callback
        self.store = TaskStore(self.project_root, task_id)
        self.git = GitOps(self.project_root)
        self.worktrees = WorktreeManager(self.project_root, self.git)
        self.lock = ProjectLock(self.project_root)
        self.checkpoint_path = self.store.task_dir / "engine_checkpoint.json"
        self._progress = _Checkpoint(state=TaskState(task_id=task_id, stage=TaskStage.INIT))
        self._resuming = False
        self.execution_manager = execution_manager
        self.project_id = project_id or str(self.project_root)

    @property
    def state(self) -> TaskState:
        return self._progress.state

    @property
    def spec_md(self) -> str:
        return self.store.spec_path.read_text(encoding="utf-8")

    def _save(self) -> None:
        atomic_write_text(self.checkpoint_path, self._progress.model_dump_json(indent=2) + "\n")
        self.store.save_state(self.state)

    def _load(self) -> None:
        if self.checkpoint_path.exists():
            self._progress = _Checkpoint.model_validate_json(
                self.checkpoint_path.read_text(encoding="utf-8")
            )
            if self.state.task_id != self.task_id:
                raise ValueError("Checkpoint task ID does not match task store")
        elif self.store.state_path.exists():
            state = self.store.load_state()
            if state.stage not in {TaskStage.INIT, TaskStage.PREFLIGHT}:
                raise ValueError("Execution checkpoint is missing; cannot safely infer progress")
            self._progress = _Checkpoint(state=state)

    async def _emit(self, event_type: str, **payload) -> None:
        await self.event_bus.emit(
            AnvilEvent(
                timestamp=_now(), task_id=self.task_id, event_type=event_type, payload=payload
            )
        )

    async def _transition(self, stage: TaskStage) -> None:
        self.state.stage = stage
        self._save()
        await self._emit("stage_changed", stage=stage.value)

    async def _pause(self, reason: str) -> None:
        self._progress.resume_stage = self.state.stage
        self.state.pause_reason = reason
        await self._transition(TaskStage.PAUSED)
        await self._emit("paused", reason=reason)
        raise _Paused(reason)

    async def _audit(
        self,
        role: str,
        engine: str,
        model: str,
        result: AdapterResult | ProcessResult,
        summary: str,
    ) -> None:
        record = AuditRecord(
            timestamp=_now(),
            task_id=self.task_id,
            stage=self.state.stage.value,
            role=role,
            engine=engine,
            model=model,
            exit_code=result.exit_code,
            duration_sec=max(0, result.duration_sec),
            cost_usd=getattr(result, "cost_usd", None),
            tokens=getattr(result, "tokens", None),
            summary=summary,
        )
        self.store.append_audit(record)
        await self._emit("audit", **record.model_dump(exclude={"timestamp", "task_id"}))

    async def _invoke_role(
        self,
        role: str,
        prompt: str,
        mode: AgentMode,
        round_num: int = 1,
        *,
        cwd: Path | None = None,
        expected_branch: str | None = None,
        worker_semaphore: asyncio.Semaphore | None = None,
        defer_pause: bool = False,
    ) -> AdapterResult:
        async def pause(reason: str, result: AdapterResult | None = None) -> None:
            if defer_pause:
                raise _DeferredPause(reason, result)
            await self._pause(reason)

        target_cwd = cwd or self.project_root
        target_git = self.git if cwd is None else GitOps(target_cwd)
        target_branch = expected_branch or self.state.task_branch
        limits = self.config.execution
        if self.state.total_cost_usd >= limits.max_cost_usd_per_task:
            await pause("Task cost budget reached")
        if self.state.total_invocations >= limits.max_invocations_per_task:
            await pause("Task invocation budget reached")
        route = self.config.roles[role]
        engine = (route.escalate_engine if round_num >= 2 else None) or route.engine
        model = (route.escalate_model if round_num >= 2 else None) or route.model
        if await target_git.current_branch() != target_branch:
            await pause("Agent invocation requires the task branch")
        before_head = await target_git.head_commit()
        # Branch probes yield; recheck before reserving parallel invocations so
        # several workers cannot all consume the final remaining call.
        if defer_pause:
            if self.state.total_cost_usd >= limits.max_cost_usd_per_task:
                await pause("Task cost budget reached")
            if self.state.total_invocations >= limits.max_invocations_per_task:
                await pause("Task invocation budget reached")
        # Reserve a call durably before dispatch, so a killed process cannot evade
        # the invocation fuse. Completed usage is recorded before downstream work.
        self.state.total_invocations += 1
        invocation_index = self.state.total_invocations
        self._save()
        started = time.monotonic()
        try:
            # Only the adapter holds worker capacity; Git, audit and gates follow
            # after the context exits, including when the adapter raises.
            slot = (
                self.execution_manager.worker_slot(self.project_id)
                if self.execution_manager is not None
                else (worker_semaphore if worker_semaphore is not None else nullcontext())
            )
            async with slot:
                if defer_pause and self.state.total_cost_usd >= limits.max_cost_usd_per_task:
                    await pause("Task cost budget reached")
                result = await self.adapter_factory(engine).run(
                    prompt=prompt,
                    cwd=target_cwd,
                    mode=mode,
                    model=model,
                    first_token_timeout_sec=limits.first_token_timeout_sec,
                    total_timeout_sec=limits.task_timeout_sec,
                    extra_args=(
                        route.escalate_extra_args
                        if round_num >= 2 and route.escalate_extra_args is not None
                        else route.extra_args
                    ),
                )
        except _DeferredPause:
            raise
        except Exception as exc:  # noqa: BLE001 - external adapter boundary; audit failed calls
            result = AdapterResult(
                success=False,
                final_text="",
                raw_stdout="",
                raw_stderr=str(exc),
                exit_code=-1,
                duration_sec=time.monotonic() - started,
            )
        self.state.total_cost_usd += max(0.0, result.cost_usd or 0.0)
        if result.tokens is not None:
            self.state.total_tokens += max(0, result.tokens)
        self._save()
        log_path = self.store.write_invocation_log(
            invocation_index,
            self.state.stage.value,
            role,
            engine,
            result.final_text,
            result.raw_stderr,
            result.raw_stdout,
        )
        summary = " ".join(result.final_text.split())[:160]
        if not summary:
            summary = "(empty final_text)"
            if result.raw_stderr:
                summary += " " + " ".join(result.raw_stderr.split())[:160]
        if not result.success or result.exit_code != 0 or result.timed_out:
            summary += f" | exit_code={result.exit_code}"
            if result.timed_out:
                summary += f" timeout_kind={result.timeout_kind or 'unknown'}"
        summary += f" | log={log_path.relative_to(self.project_root).as_posix()}"
        await self._audit(role, engine, model, result, summary)
        if await target_git.current_branch() != target_branch:
            # Never reset another branch, even if an agent checked it out.
            await pause(f"{role} switched away from the task branch", result)
        if await target_git.head_commit() != before_head:
            if not defer_pause:
                await target_git.reset_hard_and_clean(before_head)
            await pause(f"{role} changed Git history; agent commits are forbidden", result)
        if mode == AgentMode.READ_ONLY:
            changed = [path for _, path in await target_git.status_porcelain()]
            if changed:
                await target_git.restore_paths(changed)
                await self._emit("guard_failed", role=role, paths=changed)
                await pause(f"Read-only role {role} modified files: {changed}", result)
        if defer_pause and self.state.total_cost_usd > limits.max_cost_usd_per_task:
            await pause("Task cost budget reached", result)
        return result

    async def _require_success(self, result: AdapterResult) -> None:
        if result.timed_out:
            kind = result.timeout_kind or "unknown"
            detail = result.raw_stderr or result.final_text
            msg = f"Agent timed out ({kind}={result.duration_sec:.1f}s)"
            if detail:
                msg += f": {detail}"
            await self._pause(msg)
        if not result.success or result.exit_code != 0:
            detail = result.raw_stderr or result.final_text or f"exit_code={result.exit_code}"
            await self._pause(f"Agent failed: {detail}")

    async def _command(self, command: str, label: str) -> ProcessResult:
        # Commands are trusted project configuration; a native shell preserves
        # quoted arguments, environment assignments and pipelines on each OS.
        script: Path | None = None
        if os.name == "nt":
            # CreateProcess/list2cmdline escapes quotes inside a /c argument using
            # backslashes, which cmd.exe does not understand. A short relative
            # batch path avoids that extra parsing layer, even in spaced roots.
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                newline="\r\n",
                suffix=".cmd",
                prefix="gate-",
                dir=self.project_root / ".pipeline",
                delete=False,
            ) as stream:
                script = Path(stream.name)
                stream.write("@echo off\n@chcp 65001 >nul\n" + command + "\n")
            cmd = [
                os.environ.get("COMSPEC", "cmd.exe"),
                "/d",
                "/c",
                str(script.relative_to(self.project_root)),
            ]
        else:
            cmd = ["/bin/sh", "-c", command]
        try:
            # Every gate shares build capacity. The manager rejects entry from a
            # task that still holds worker capacity before waiting for a build.
            slot = (
                self.execution_manager.build_slot()
                if self.execution_manager is not None
                else nullcontext()
            )
            async with slot:
                result = await run_subprocess_streaming(
                    cmd,
                    self.project_root,
                    first_token_timeout_sec=self.config.execution.task_timeout_sec,
                    total_timeout_sec=self.config.execution.task_timeout_sec,
                )
        finally:
            if script:
                script.unlink(missing_ok=True)
        await self._audit("orchestrator", "shell", "", result, f"{label}: {command}")
        await self._emit(
            "gate_result", gate=label, exit_code=result.exit_code, timed_out=result.timed_out
        )
        return result

    @staticmethod
    def _output(result: ProcessResult) -> str:
        return "\n".join((result.stdout + "\n" + result.stderr).splitlines()[-150:])

    @staticmethod
    def _is_env_or_runtime_blocker(text: str) -> bool:
        normalized = text.casefold()
        return any(
            marker in normalized
            for marker in (
                "runtime provisioning service",
                "refusing helper fallback",
                "sandbox unavailable",
                "sandbox is unavailable",
                "sandbox is not available",
                "sandbox initialization failed",
                "failed to initialize sandbox",
                "execution environment unavailable",
                "execution environment is unavailable",
                "本地执行环境受阻",
                "本地运行服务不可用",
                "执行环境不可用",
                "沙箱不可用",
            )
        )

    def _has_escalation(self, role: str) -> bool:
        route = self.config.roles[role]
        return ((route.escalate_engine or route.engine) != route.engine) or (
            (route.escalate_model or route.model) != route.model
        )

    async def _changes(self) -> list[str]:
        return await self.git.changed_files_since(self.state.last_safe_commit, [])

    async def _rollback(self) -> None:
        await self.git.reset_hard_and_clean(self.state.last_safe_commit)

    async def _commit(self, message: str) -> None:
        commit = await self.git.commit_wip(message)
        if commit:
            self.state.last_safe_commit = commit
        else:
            await self._emit("warning", message=f"Empty change: {message}")

    async def _summary(self) -> tuple[str, list[str]]:
        ignored = self.config.project.diff_ignore_patterns
        return (
            await self.git.diff_stat_filtered(self.state.base_commit, ignored),
            await self.git.changed_files_since(self.state.base_commit, ignored),
        )

    async def run(self) -> TaskState:
        """Start a new task; its frozen spec must already exist in TaskStore."""
        with self.lock:
            self._load()
            if self.state.stage != TaskStage.INIT:
                raise ValueError("Task has already started; use resume()")
            self.state.spec_sha256 = sha256_text(self.spec_md)
            await self._transition(TaskStage.PREFLIGHT)
            return await self._drive()

    async def resume(self) -> TaskState:
        """Preserve manual paused edits; roll crashed operations back to safety."""
        with self.lock:
            self._load()
            if self.state.stage in {TaskStage.APPROVED, TaskStage.ABORTED}:
                return self.state
            if self.state.stage == TaskStage.INIT:
                raise ValueError("Task has not started; use run()")
            await self.worktrees.cleanup_task(self.task_id)
            self._resuming = True
            human_changed = False
            manual_tests: list[str] = []
            manual_base = self.state.last_safe_commit
            if self.state.last_safe_commit:
                branch = await self.git.current_branch()
                # A crash may occur after persisting branch-creation intent,
                # before checkout -b. Preflight itself validates the clean tree.
                preflight_intent = (
                    self.state.stage == TaskStage.PREFLIGHT and branch == self.state.original_branch
                )
                if branch != self.state.task_branch and not preflight_intent:
                    raise ValueError("Resume requires the task branch to be checked out")
                if self.state.stage == TaskStage.PAUSED:
                    manual_tests = [
                        path
                        for path in await self._changes()
                        if is_test_file(path, self.config.project.test_file_patterns)
                    ]
                    human_changed = await self.git.head_commit() != self.state.last_safe_commit
                    if not await self.git.is_clean():
                        await self._commit("wip(human): manual intervention")
                        human_changed = True
                    # Also accept manual commits made while explicitly paused.
                    self.state.last_safe_commit = await self.git.head_commit()
                elif not preflight_intent:
                    await self._rollback()
            if self.state.stage == TaskStage.PAUSED:
                stage = self._progress.resume_stage
                if stage is None:
                    raise ValueError("Paused task is missing its resume stage")
                if human_changed and stage in {TaskStage.DEV_FIX, TaskStage.ARBITRATE}:
                    # Validate a human fix before spending another agent call.
                    stage = TaskStage.QA_VERIFY
                if human_changed and manual_tests and stage == TaskStage.QA_WRITE:
                    self._progress.manual_qa_files = manual_tests
                    self._progress.manual_qa_base = manual_base
                if human_changed and stage in {
                    TaskStage.QA_VERIFY,
                    TaskStage.REGRESSION_GATE,
                    TaskStage.FINAL_REVIEW,
                }:
                    self._progress.human_build_pending = True
                self.state.pause_reason = None
                self.state.spec_sha256 = sha256_text(self.spec_md)
                # Explicit human resumption allows a fresh format-repair cycle.
                self._progress.parse_attempts.clear()
                self._progress.parse_errors.clear()
                await self._transition(stage)
            return await self._drive()

    async def _drive(self) -> TaskState:
        handlers = {
            TaskStage.PREFLIGHT: self._preflight,
            TaskStage.ANALYZE: self._analyze,
            TaskStage.WAIT_APPROVAL: self._wait_approval,
            TaskStage.DEVELOP: self._develop,
            TaskStage.REPLAN: self._replan,
            TaskStage.BUILD_GATE: self._build_gate,
            TaskStage.QA_PLAN: self._qa_plan,
            TaskStage.QA_WRITE: self._qa_write,
            TaskStage.QA_VERIFY: self._qa_verify,
            TaskStage.DEV_FIX: self._dev_fix,
            TaskStage.ARBITRATE: self._arbitrate,
            TaskStage.REGRESSION_GATE: self._regression_gate,
            TaskStage.FINAL_REVIEW: self._final_review,
        }
        try:
            while self.state.stage not in {TaskStage.APPROVED, TaskStage.PAUSED, TaskStage.ABORTED}:
                if self._progress.human_build_pending:
                    result = await self._command(self.config.project.build_cmd, "human_compile")
                    if result.exit_code or result.timed_out:
                        await self._pause(
                            "Human intervention build failed:\n" + self._output(result)
                        )
                    self._progress.human_build_pending = False
                    self._save()
                await handlers[self.state.stage]()
        except _Paused:
            pass
        return self.state

    async def _preflight(self) -> None:
        await self.git.ensure_git_exclude()
        if not await self.git.is_clean():
            raise ValueError("Preflight requires a clean Git working tree")
        if not self.state.base_commit:
            task_branch = f"anvil/{self.task_id}"
            if (await self.git._git("branch", "--list", task_branch)).strip():
                raise ValueError(f"Task branch already exists: {task_branch}")
            self.state.original_branch = await self.git.current_branch()
            if self.state.original_branch == "HEAD":
                raise ValueError("Preflight requires a named original branch")
            self.state.base_commit = await self.git.head_commit()
            self.state.last_safe_commit = self.state.base_commit
            self.state.task_branch = f"anvil/{self.task_id}"
            self._save()  # branch creation intent survives a crash
        branch = await self.git.current_branch()
        if branch == self.state.original_branch:
            if (await self.git._git("branch", "--list", self.state.task_branch)).strip():
                # checkout -b may have created the ref just before a crash. Only
                # reuse our persisted creation intent when it still points at base.
                target = await self.git._git("rev-parse", f"refs/heads/{self.state.task_branch}")
                if target.strip() != self.state.base_commit:
                    raise ValueError("Interrupted task branch no longer points at its baseline")
                await self.git._git("checkout", self.state.task_branch)
            else:
                await self.git.create_task_branch(self.task_id)
        elif branch != self.state.task_branch:
            raise ValueError("Preflight found an unexpected checked-out branch")
        if self.config.project.baseline_check_enabled:
            result = await self._command(self.config.project.build_cmd, "baseline")
            if result.exit_code or result.timed_out:
                await self._pause("Baseline build failed:\n" + self._output(result))
        await self._transition(TaskStage.ANALYZE)

    async def _parse_plan(
        self,
        key: str,
        role: str,
        make_prompt: Callable[[str | None], str],
        forbidden_ids: set[int] | None = None,
    ) -> tuple[str, list[StepSpec]]:
        p = self._progress
        while p.parse_attempts.get(key, 0) < 3:
            result = await self._invoke_role(
                role, make_prompt(p.parse_errors.get(key)), AgentMode.READ_ONLY
            )
            await self._require_success(result)
            signal = extract_escape_signal(result.final_text)
            if signal and signal.kind == "SPEC_CONFLICT":
                await self._pause("SPEC_CONFLICT: " + signal.content)
            try:
                steps = parse_steps(result.final_text)
                if forbidden_ids and any(s.id in forbidden_ids for s in steps):
                    raise ProtocolParseError("Replan reused a completed step id")
                return result.final_text, steps
            except ProtocolParseError as exc:
                p.parse_attempts[key] = p.parse_attempts.get(key, 0) + 1
                p.parse_errors[key] = str(exc)
                self._save()
        await self._pause("Plan parsing failed after 2 retries: " + p.parse_errors[key])

    async def _analyze(self) -> None:
        path = self.store._round_artifact_path(self.state.current_round, "02_dev_prompts.md")
        if path.exists():
            # Handoff may include a pre-sliced plan; approval still reparses it.
            try:
                self._progress.steps = parse_steps(path.read_text(encoding="utf-8"))
            except ProtocolParseError as exc:
                await self._pause(f"Invalid handoff plan: {exc}")
        else:
            text, steps = await self._parse_plan(
                f"analyze:{self.state.current_round}",
                "analyst",
                lambda error: prompts.build_analyst_slice_prompt(self.spec_md, error),
            )
            self.store.write_round_artifact(self.state.current_round, path.name, text)
            self._progress.steps = steps
        await self._transition(TaskStage.WAIT_APPROVAL)

    async def _wait_approval(self) -> None:
        path = self.store._round_artifact_path(self.state.current_round, "02_dev_prompts.md")
        if self.approval_callback:
            if not await self.approval_callback(path):
                await self._pause("Human approval declined")
        elif not self._resuming:
            await self._pause(f"Human approval required: {path}")
        try:
            text = path.read_text(encoding="utf-8")
            self._progress.steps = parse_steps(text)
        except ProtocolParseError as exc:
            await self._pause(f"Edited plan is invalid: {exc}")
        self.state.prompts_sha256 = sha256_text(text)
        await self._transition(TaskStage.DEVELOP)

    async def _develop(self) -> None:
        p = self._progress
        if self.state.current_step_index >= len(p.steps):
            p.dev_step_escalated = False
            await self._transition(TaskStage.BUILD_GATE)
            return
        batch = self._collect_parallel_batch()
        if len(batch) >= 2:
            await self._develop_parallel_batch(batch)
        else:
            await self._develop_serial_step(p.steps[self.state.current_step_index])

    def _collect_parallel_batch(self) -> list[StepSpec]:
        batch = []
        for step in self._progress.steps[self.state.current_step_index :]:
            if not step.parallel:
                break
            batch.append(step)
        return batch

    async def _develop_serial_step(self, step: StepSpec) -> None:
        p = self._progress
        stat, files = await self._summary()
        result = await self._invoke_role(
            "developer",
            prompts.build_dev_step_prompt(
                self.spec_md, step, stat, files, self.state.deviation_notes
            ),
            AgentMode.WORKSPACE_WRITE,
            round_num=2 if p.dev_step_escalated else 1,
        )
        await self._require_success(result)
        signal = extract_escape_signal(result.final_text)
        if signal and signal.kind in {"SPEC_CONFLICT", "REPLAN_NEEDED"}:
            await self._rollback()
            await self._handle_dev_escape_signal(step, signal)
            return
        try:
            note = extract_deviation_note(result.final_text)
        except ProtocolParseError as exc:
            await self._rollback()
            await self._pause(f"Invalid deviation note: {exc}")
        if note:
            self.state.deviation_notes.append(note)
        await self._commit(f"wip(dev): r{self.state.current_round} step {step.id}")
        self.state.current_step_index += 1
        p.dev_step_escalated = False
        self._save()

    async def _handle_dev_escape_signal(self, step: StepSpec, signal: EscapeSignal) -> None:
        p = self._progress
        if signal.kind == "SPEC_CONFLICT":
            await self._pause("SPEC_CONFLICT: " + signal.content)
        if (
            not p.dev_step_escalated
            and self._is_env_or_runtime_blocker(signal.content)
            and self._has_escalation("developer")
        ):
            route = self.config.roles["developer"]
            next_engine = route.escalate_engine or route.engine
            next_model = route.escalate_model or route.model
            p.dev_step_escalated = True
            self._save()
            reason = " ".join(signal.content.split())[:160]
            await self._audit(
                "orchestrator",
                next_engine,
                next_model,
                ProcessResult(exit_code=0, stdout="", stderr="", duration_sec=0.0),
                f"Environment/runtime failure: developer step {step.id} escalated "
                f"from {route.engine}/{route.model} to {next_engine}/{next_model}: {reason}",
            )
            await self._emit(
                "engine_escalated",
                role="developer",
                step_id=step.id,
                from_engine=route.engine,
                from_model=route.model,
                to_engine=next_engine,
                to_model=next_model,
                reason=signal.content,
            )
            return
        if self.state.replan_rounds >= self.config.execution.max_replan_rounds:
            await self._pause("Incremental replan limit reached: " + signal.content)
        self.state.replan_rounds += 1
        p.blocker = signal.content
        p.dev_step_escalated = False
        await self._transition(TaskStage.REPLAN)

    async def _run_parallel_slot(
        self,
        step: StepSpec,
        slot: WorktreeSlot,
        batch_base: str,
        stat: str,
        files: list[str],
        deviations: list[str],
        commit_lock: asyncio.Lock,
        worker_semaphore: asyncio.Semaphore | None,
    ) -> _ParallelSlotResult:
        outcome = _ParallelSlotResult()
        try:
            outcome.result = await self._invoke_role(
                "developer",
                prompts.build_dev_step_prompt(self.spec_md, step, stat, files, deviations),
                AgentMode.WORKSPACE_WRITE,
                round_num=2 if self._progress.dev_step_escalated else 1,
                cwd=slot.path,
                expected_branch=slot.branch,
                worker_semaphore=worker_semaphore,
                defer_pause=True,
            )
        except _DeferredPause as exc:
            outcome.result = exc.result
            outcome.pause_reason = str(exc)
        if outcome.result is None:
            return outcome
        signal = extract_escape_signal(outcome.result.final_text)
        if signal and signal.kind in {"SPEC_CONFLICT", "REPLAN_NEEDED"}:
            outcome.signal = signal
            return outcome
        try:
            outcome.deviation_note = extract_deviation_note(outcome.result.final_text)
        except ProtocolParseError as exc:
            outcome.pause_reason = outcome.pause_reason or f"Invalid deviation note: {exc}"
        if not outcome.healthy:
            return outcome

        # Detach shared dependencies before add -A, and discard only copies
        # absent from the baseline so local credentials/config cannot be staged.
        await self.worktrees.unmount_shared_dirs(slot)
        slot_git = GitOps(slot.path)
        for value in self.config.project.worktree_copy_files:
            relative = slot_git._relative_path(value)
            tracked = await slot_git._git(
                "ls-tree", "-r", "--name-only", batch_base, "--", relative
            )
            if not tracked.strip():
                (slot.path / relative).unlink(missing_ok=True)
        async with commit_lock:
            await slot_git.commit_wip(f"wip(dev): r{self.state.current_round} step {step.id}")
        return outcome

    async def _develop_parallel_batch(self, batch: list[StepSpec]) -> None:
        if await self.git.current_branch() != self.state.task_branch:
            await self._pause("Agent invocation requires the task branch")
        batch_base = self.state.last_safe_commit
        if not batch_base or await self.git.head_commit() != batch_base:
            await self._pause("Parallel development requires a valid last safe commit")
        stat, files = await self._summary()
        deviations = list(self.state.deviation_notes)
        acquired_slots: list[WorktreeSlot] = []
        released_slots: set[str] = set()
        merging = False
        rolled_back = False

        async def release(slot: WorktreeSlot) -> None:
            if slot.slot_name in released_slots:
                return
            try:
                await self.worktrees.release_slot(slot, delete_branch=True)
            except Exception:
                # A broken slot must not prevent the other slots from detaching.
                logger.exception("Failed to release worktree slot %s", slot.branch)
            else:
                released_slots.add(slot.slot_name)

        async def release_all() -> None:
            for slot in acquired_slots:
                await release(slot)

        async def rollback_batch() -> None:
            nonlocal rolled_back
            await release_all()
            self.state.last_safe_commit = batch_base
            await self.git.reset_hard_and_clean(batch_base)
            self._save()
            rolled_back = True

        try:
            for slot_index, _ in enumerate(batch, start=1):
                acquired_slots.append(
                    await self.worktrees.acquire_slot(
                        self.task_id,
                        slot_index,
                        batch_base,
                        shared_dirs=self.config.project.worktree_shared_dirs,
                        copy_files=self.config.project.worktree_copy_files,
                    )
                )
            commit_lock = asyncio.Lock()
            fallback_sem = (
                asyncio.Semaphore(self.config.execution.max_workers_per_project)
                if self.execution_manager is None
                else None
            )
            outcomes = await asyncio.gather(
                *(
                    self._run_parallel_slot(
                        step, slot, batch_base, stat, files, deviations, commit_lock, fallback_sem
                    )
                    for step, slot in zip(batch, acquired_slots, strict=True)
                ),
                return_exceptions=True,
            )
            for outcome in outcomes:
                if isinstance(outcome, BaseException) and not isinstance(outcome, Exception):
                    await rollback_batch()
                    raise outcome
            if any(isinstance(outcome, Exception) or not outcome.healthy for outcome in outcomes):
                await rollback_batch()
                # Signals take precedence over ordinary invocation failures,
                # retaining plan order when multiple workers report blockers.
                for step, outcome in zip(batch, outcomes, strict=True):
                    if isinstance(outcome, _ParallelSlotResult) and outcome.signal is not None:
                        await self._handle_dev_escape_signal(step, outcome.signal)
                        return
                for outcome in outcomes:
                    if isinstance(outcome, Exception):
                        await self._pause(f"Parallel developer failed: {outcome}")
                    if outcome.pause_reason:
                        await self._pause(outcome.pause_reason)
                    if outcome.result is not None:
                        await self._require_success(outcome.result)
                return

            merging = True
            for step, slot, outcome in zip(batch, acquired_slots, outcomes, strict=True):
                merged, detail = await self.git.merge_no_ff(
                    slot.branch, f"merge(dev): r{self.state.current_round} step {step.id}"
                )
                if merged:
                    self.state.last_safe_commit = await self.git.head_commit()
                    if outcome.deviation_note:
                        self.state.deviation_notes.append(outcome.deviation_note)
                    self.state.current_step_index += 1
                    self._save()
                    await release(slot)
                else:
                    await self.git.merge_abort()
                    await release(slot)
                    await self._emit(
                        "parallel_merge_conflict", step_id=step.id, branch=slot.branch, detail=detail
                    )
                    previous_index = self.state.current_step_index
                    await self._develop_serial_step(step)
                    if (
                        self.state.stage != TaskStage.DEVELOP
                        or self.state.current_step_index <= previous_index
                    ):
                        return
            self._progress.dev_step_escalated = False
            self._save()
        except BaseException:
            if not merging and not rolled_back:
                await rollback_batch()
            raise
        finally:
            await release_all()

    async def _replan(self) -> None:
        p = self._progress
        completed = p.steps[: self.state.current_step_index]
        remaining = _steps_md(p.steps[self.state.current_step_index :])
        stat, _ = await self._summary()
        text, steps = await self._parse_plan(
            f"replan:{self.state.current_round}:{self.state.replan_rounds}",
            "analyst",
            lambda error: prompts.build_analyst_replan_prompt(
                self.spec_md, stat, p.blocker + (f"\n格式错误：{error}" if error else ""), remaining
            ),
            {s.id for s in completed},
        )
        self.store.write_round_artifact(
            self.state.current_round, f"02_replan_{self.state.replan_rounds}.md", text
        )
        p.steps = completed + steps
        text = _steps_md(p.steps)
        self.store.write_round_artifact(self.state.current_round, "02_dev_prompts.md", text)
        self.state.prompts_sha256 = sha256_text(text)
        await self._transition(TaskStage.DEVELOP)

    async def _guard_fix(self, result: AdapterResult) -> bool:
        changed = await self._changes()
        violations = check_tamper(changed, self.config.project.test_file_patterns, "dev_fix")
        if violations:
            # Reject the whole attempt, including otherwise valid business edits.
            await self.git.restore_paths(changed)
            self._progress.fix_tamper_attempts += 1
            self._progress.failure_output += f"\nForbidden test changes: {violations}"
            self._save()
            await self._emit("guard_failed", role="dev_fix", paths=violations)
            if self._progress.fix_tamper_attempts >= 3:
                await self._pause(f"Developer test tampering after 2 retries: {violations}")
            return False
        await self._require_success(result)
        return True

    async def _build_gate(self) -> None:
        p = self._progress
        result = await self._command(self.config.project.build_cmd, "build")
        if not result.exit_code and not result.timed_out:
            await self._commit(f"wip(dev): r{self.state.current_round} build fix")
            p.build_fix_rounds = 0
            p.fix_tamper_attempts = 0
            await self._transition(TaskStage.QA_PLAN)
            return
        if p.build_fix_rounds >= self.config.execution.max_dev_fix_rounds:
            await self._pause("Build repair limit reached:\n" + self._output(result))
        response = await self._invoke_role(
            "developer",
            prompts.build_build_fix_prompt(self.spec_md, self._output(result)),
            AgentMode.WORKSPACE_WRITE,
            round_num=p.build_fix_rounds + 1,
        )
        if await self._guard_fix(response):
            p.build_fix_rounds += 1
            self._save()

    async def _qa_plan(self) -> None:
        stat, files = await self._summary()
        text, scenarios = await self._parse_plan(
            f"qa:{self.state.current_round}",
            "qa_planner",
            lambda error: (
                prompts.build_qa_plan_prompt(self.spec_md, stat, files)
                + (f"\n上次格式错误，请完整重写：{error}" if error else "")
            ),
        )
        self.store.write_round_artifact(self.state.current_round, "03_test_prompts.md", text)
        p = self._progress
        p.round_scenarios = []
        for scenario in scenarios:
            key = f"r{self.state.current_round}:{scenario.id}"
            p.scenarios[key] = scenario
            p.round_scenarios.append(key)
        p.qa_index = p.qa_attempts = 0
        p.qa_error = None
        await self._transition(TaskStage.QA_WRITE)

    def _references(self) -> str:
        content = []
        for value in self.config.project.reference_test_files:
            path = (self.project_root / value).resolve()
            if not path.is_relative_to(self.project_root):
                raise ValueError(f"Reference test escapes project: {value}")
            content.append(f"### {value}\n{path.read_text(encoding='utf-8')}")
        return "\n\n".join(content)

    async def _qa_reject(self, changed: list[str], error: str) -> None:
        if self._progress.manual_qa_files:
            # Human commits are preserved, but still face static and build gates.
            await self._pause("Manual QA validation failed: " + error)
        await self.git.restore_paths(changed)
        self._progress.qa_attempts += 1
        self._progress.qa_error = error
        self._save()
        await self._emit("guard_failed", role="qa_executor", reason=error)
        if self._progress.qa_attempts >= 3:
            await self._pause("QA write failed after 2 retries: " + error)

    async def _qa_write(self) -> None:
        p = self._progress
        if p.rewrite_key is None and p.qa_index >= len(p.round_scenarios):
            await self._transition(TaskStage.QA_VERIFY)
            return
        key = p.rewrite_key or p.round_scenarios[p.qa_index]
        manual = bool(p.manual_qa_files)
        if manual:
            changed = p.manual_qa_files
        else:
            result = await self._invoke_role(
                "qa_executor",
                prompts.build_qa_write_prompt(
                    self.spec_md, p.scenarios[key], self._references(), p.qa_error
                ),
                AgentMode.WORKSPACE_WRITE,
                round_num=p.qa_attempts + 1,
            )
            changed = await self._changes()
        violations = check_tamper(changed, self.config.project.test_file_patterns, "qa_executor")
        if violations:
            await self._qa_reject(changed, f"Forbidden business changes: {violations}")
            return
        if not manual and (not result.success or result.exit_code or result.timed_out):
            await self._qa_reject(changed, result.raw_stderr or "QA agent failed")
            return
        if not changed:
            await self._qa_reject(changed, "No test changes produced")
            return
        for path in changed:
            if not (self.project_root / path).is_file():
                await self._qa_reject(changed, f"Deleting tests is forbidden: {path}")
                return
            diff = await self.git.diff_content_for_paths(
                p.manual_qa_base if manual else self.state.last_safe_commit, [path]
            )
            reasons = check_vacuous_tests(diff)
            if reasons:
                await self._qa_reject(changed, f"{path}: " + "; ".join(reasons))
                return
        build = await self._command(self.config.project.build_cmd, "qa_compile")
        if build.exit_code or build.timed_out:
            await self._qa_reject(changed, self._output(build))
            return
        if not manual:
            await self._commit(f"wip(test): scenario {p.scenarios[key].id}")
        p.scenario_files[key] = list(dict.fromkeys(p.scenario_files.get(key, []) + changed))
        p.test_files = list(dict.fromkeys(p.test_files + changed))
        p.qa_attempts = 0
        p.qa_error = None
        p.manual_qa_files = []
        p.manual_qa_base = None
        if p.rewrite_key:
            p.rewrite_key = None
            await self._transition(TaskStage.QA_VERIFY)
        else:
            p.qa_index += 1
            self._save()

    def _select_scenario(
        self, output: str, default: str | None = None, *, prefer_undisputed: bool = False
    ) -> str:
        # Prefer a scenario whose file is named by the deterministic runner.
        # When multiple scenarios appear (e.g. a sibling test cited as a reference),
        # prefer undisputed scenarios (for DISPUTE_TEST) and earliest mention.
        p = self._progress
        normalized = output.replace("\\", "/")
        failure_lines = "\n".join(
            line
            for line in normalized.splitlines()
            if re.search(r"FAIL|ERROR|FAILED", line, re.IGNORECASE)
        )
        for text in (failure_lines, normalized):
            if not text:
                continue
            matches: list[tuple[int, int, str]] = []
            for key, paths in p.scenario_files.items():
                positions = [
                    pos
                    for path in paths
                    for needle in (path, Path(path).stem)
                    if (pos := text.find(needle)) != -1
                ]
                if positions:
                    disputed_rank = 1 if (prefer_undisputed and key in p.disputed_keys) else 0
                    matches.append((disputed_rank, min(positions), key))
            if matches:
                matches.sort(key=lambda item: (item[0], item[1]))
                return matches[0][2]
        return default or p.round_scenarios[0]

    def _test_command(self, files: list[str]) -> str:
        fmt = self.config.project.test_target_format
        targets = format_test_targets(files, fmt)
        if fmt == TestTargetFormat.PATHS:
            # The formatter returns plain paths. Quote each argument at the
            # shell boundary so spaced filenames remain individual targets.
            if os.name == "nt":
                targets = " ".join(
                    path
                    if re.fullmatch(r"[\w./\\:-]+", path)
                    else '"' + path.replace("%", "%%") + '"'
                    for path in files
                )
            else:
                targets = shlex.join(files)
        return self.config.project.unit_test_cmd.replace("{test_targets}", targets)

    async def _qa_verify(self) -> None:
        p = self._progress
        patterns = self.config.project.test_file_patterns
        qa_tests = [
            path
            for paths in p.scenario_files.values()
            for path in paths
            if is_test_file(path, patterns)
        ]
        added = await self.git._git(
            "diff",
            "--name-only",
            "--diff-filter=A",
            "--no-renames",
            "-z",
            self.git._revision(self.state.base_commit),
            "--",
        )
        added_paths = [path.replace("\\", "/") for path in added.split("\0") if path]
        added_paths.extend(await self.git._untracked_paths())
        added_tests = [path for path in added_paths if is_test_file(path, patterns)]
        files = list(dict.fromkeys(qa_tests + added_tests))
        p.test_files = files
        missing = [path for path in files if not (self.project_root / path).is_file()]
        if missing:
            await self._pause(f"Task test files are missing: {missing}")
        if not files:
            await self._pause("No task tests available for deterministic verification")
        result = await self._command(self._test_command(files), "unit_tests")
        p.test_summary = "unit_tests:\n" + self._output(result)
        if not result.exit_code and not result.timed_out:
            await self._transition(TaskStage.REGRESSION_GATE)
            return
        if self.state.dev_fix_rounds >= self.config.execution.max_dev_fix_rounds:
            await self._pause("Unit test repair limit reached:\n" + self._output(result))
        self.state.dev_fix_rounds += 1
        p.failure_output = self._output(result)
        p.active_scenario = self._select_scenario(p.failure_output)
        p.fix_mode = "unit"
        p.fix_build_rounds = p.fix_tamper_attempts = 0
        await self._transition(TaskStage.DEV_FIX)

    async def _dev_fix(self) -> None:
        p = self._progress
        allow_dispute = p.fix_mode == "unit" and p.active_scenario not in p.disputed_keys
        round_num = (
            self.state.dev_fix_rounds if p.fix_mode == "unit" else self.state.regression_fix_rounds
        )
        prompt = prompts.build_dev_bugfix_prompt(self.spec_md, p.failure_output, allow_dispute)
        self.store.write_round_artifact(self.state.current_round, "04_fix_prompts.md", prompt)
        result = await self._invoke_role(
            "developer",
            prompt,
            AgentMode.WORKSPACE_WRITE,
            round_num=max(round_num, p.fix_build_rounds + 1),
        )
        if not await self._guard_fix(result):
            return
        signal = extract_escape_signal(result.final_text)
        if signal and signal.kind == "DISPUTE_TEST":
            await self._rollback()  # arbitration always starts from a clean safe commit
            p.active_scenario = self._select_scenario(
                signal.content, p.active_scenario, prefer_undisputed=True
            )
            allow_dispute = p.fix_mode == "unit" and p.active_scenario not in p.disputed_keys
            if allow_dispute:
                p.dispute_reason = signal.content
                await self._transition(TaskStage.ARBITRATE)
            else:
                await self._pause("Repeated or ineligible DISPUTE_TEST: " + signal.content)
            return
        build = await self._command(self.config.project.build_cmd, "fix_compile")
        if build.exit_code or build.timed_out:
            await self._rollback()
            p.fix_build_rounds += 1
            p.failure_output += "\nRepair compile failure:\n" + self._output(build)
            self._save()
            if p.fix_build_rounds >= self.config.execution.max_dev_fix_rounds:
                await self._pause("Bugfix compile repair limit reached: " + self._output(build))
            return
        await self._commit(f"wip(fix): {p.fix_mode} round {round_num}")
        await self._transition(TaskStage.QA_VERIFY)

    async def _arbitrate(self) -> None:
        p = self._progress
        result = await self._invoke_role(
            "analyst",
            prompts.build_arbitrate_prompt(self.spec_md, p.failure_output, p.dispute_reason),
            AgentMode.READ_ONLY,
        )
        await self._require_success(result)
        verdicts = re.findall(
            r"^VERDICT:\s*(FIX_CODE|FIX_TEST)\s*$",
            strip_fenced_code_blocks(result.final_text),
            re.MULTILINE,
        )
        if len(verdicts) != 1:
            await self._pause("Arbitration must return exactly one explicit verdict")
        p.disputed_keys.append(p.active_scenario)
        scenario_id = p.scenarios[p.active_scenario].id
        if scenario_id not in self.state.disputed_scenarios:
            self.state.disputed_scenarios.append(scenario_id)
        if verdicts[0] == "FIX_TEST":
            p.rewrite_key = p.active_scenario
            p.qa_attempts = 0
            p.qa_error = "Arbitration FIX_TEST:\n" + result.final_text + "\n" + p.failure_output
            await self._transition(TaskStage.QA_WRITE)
        else:
            p.failure_output += "\nArbitration FIX_CODE:\n" + result.final_text
            await self._transition(TaskStage.DEV_FIX)

    async def _regression_gate(self) -> None:
        p = self._progress
        command = self.config.project.regression_test_cmd
        if command:
            result = await self._command(command, "regression")
            p.test_summary += "\nregression:\n" + self._output(result)
            if result.exit_code or result.timed_out:
                if (
                    self.state.regression_fix_rounds
                    >= self.config.execution.max_regression_fix_rounds
                ):
                    await self._pause("Regression repair limit reached:\n" + self._output(result))
                self.state.regression_fix_rounds += 1
                p.fix_mode = "regression"
                p.failure_output = self._output(result)
                p.fix_build_rounds = p.fix_tamper_attempts = 0
                await self._transition(TaskStage.DEV_FIX)
                return
        await self._transition(TaskStage.FINAL_REVIEW)

    async def _final_review(self) -> None:
        stat, files = await self._summary()
        p = self._progress
        result = await self._invoke_role(
            "analyst",
            prompts.build_final_review_prompt(self.spec_md, stat, files, p.test_summary),
            AgentMode.READ_ONLY,
        )
        await self._require_success(result)
        self.store.write_round_artifact(
            self.state.current_round, "05_final_review.md", result.final_text
        )
        signal = extract_escape_signal(result.final_text)
        if signal and signal.kind == "FINAL_APPROVED":
            await self._transition(TaskStage.APPROVED)
            return
        if self.state.final_review_rounds >= self.config.execution.max_final_review_rounds:
            await self._pause("Final review round limit reached")
        try:
            steps = parse_steps(result.final_text)
        except ProtocolParseError as exc:
            await self._pause(f"Invalid final review supplement: {exc}")
        self.state.final_review_rounds += 1
        self.state.current_round += 1
        self.state.current_step_index = self.state.dev_fix_rounds = 0
        p.dev_step_escalated = False
        p.steps = steps
        self.store.write_round_artifact(
            self.state.current_round, "02_dev_prompts.md", result.final_text
        )
        self.state.prompts_sha256 = sha256_text(result.final_text)
        await self._transition(TaskStage.DEVELOP)

"""Stage 4 integration tests: scripted agents, real Git and real Python gates."""

import asyncio
import json
import subprocess
import sys
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from pydantic import ValidationError

from anvil import prompts
from anvil.adapters import AdapterResult, AgentMode, BaseCliAdapter
from anvil.engine import TaskEngine, _Checkpoint
from anvil.events import EventBus
from anvil.models import (
    ExecutionConfig,
    GlobalConfig,
    MergedConfig,
    ProjectConfig,
    StepSpec,
    TaskStage,
    TaskState,
)
from anvil.process import ProcessResult
from anvil.storage import ProjectLock, ProjectLockError, TaskStore


def fence(body: str = "实现计算行为", identifier: int = 1) -> str:
    return f"<!-- ANVIL:STEP id={identifier} parallel=false -->\n{body}\n<!-- ANVIL:END_STEP -->"


GOOD_CODE = "def compute(value):\n    return value + 1\n"
BAD_CODE = "def compute(value):\n    return value\n"
GOOD_TEST = "from app import compute\n\ndef test_compute():\n    assert compute(2) == 3\n"
OTHER_TEST = "from app import compute\n\ndef test_boundary():\n    assert compute(-1) == 0\n"
PLAN = fence("写 tests/test_feature.py，验证 compute(2) == 3")


def write(path: str, content: str) -> Callable[[Path], None]:
    def action(root: Path) -> None:
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")

    return action


def git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=root, check=True, capture_output=True, encoding="utf-8"
    ).stdout.strip()


@dataclass
class Reply:
    contains: str
    text: str = "完成"
    action: Callable[[Path], None] | None = None
    cost: float | None = None
    success: bool = True
    tokens: int | None = 10


class FakeAdapter(BaseCliAdapter):
    engine_name = "fake"

    def __init__(self, replies: list[Reply]):
        self.replies = deque(replies)
        self.calls: list[dict] = []
        self.engine = ""

    def factory(self, engine: str) -> BaseCliAdapter:
        self.engine = engine
        return self

    async def run(self, prompt, cwd, mode, model="default", **kwargs) -> AdapterResult:
        assert self.replies, f"Unexpected agent call: {prompt[:150]}"
        reply = self.replies.popleft()
        assert reply.contains in prompt, f"Expected {reply.contains!r}, got {prompt[:150]}"
        self.calls.append(
            {"prompt": prompt, "mode": mode, "model": model, "engine": self.engine, **kwargs}
        )
        if reply.action:
            reply.action(cwd)
        return AdapterResult(
            success=reply.success,
            final_text=reply.text,
            raw_stdout=reply.text,
            raw_stderr="" if reply.success else "fake CLI failed",
            exit_code=0 if reply.success else 1,
            duration_sec=0.01,
            cost_usd=reply.cost,
            tokens=reply.tokens,
        )


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "target repo"
    root.mkdir()
    git(root, "init", "-b", "main")
    git(root, "config", "user.name", "Stage4 Test")
    git(root, "config", "user.email", "stage4@example.test")
    git(root, "config", "core.autocrlf", "false")
    write(".gitignore", "__pycache__/\n.pytest_cache/\n")(root)
    write("app.py", BAD_CODE)(root)
    write("tests/test_reference.py", "def test_reference():\n    assert 2 + 2 == 4\n")(root)
    write("pytest.ini", "[pytest]\npythonpath = .\n")(root)
    # compile() checks every Python file without generating bytecode artifacts.
    write(
        "build.py",
        (
            "from pathlib import Path\n"
            "for p in Path('.').rglob('*.py'):\n"
            "    if '.pipeline' not in p.parts:\n"
            "        compile(p.read_text(encoding='utf-8'), str(p), 'exec')\n"
            "print('BUILD_OK')\n"
        ),
    )(root)
    git(root, "add", ".")
    git(root, "commit", "-m", "baseline")
    TaskStore(root, "task4").write_spec("compute(value) 必须返回 value + 1，保留已有行为。")
    return root


def config(**limits) -> MergedConfig:
    python = f'"{sys.executable}"'
    return MergedConfig(
        execution=ExecutionConfig(**limits),
        roles=GlobalConfig().default_roles,
        project=ProjectConfig(
            test_file_patterns=["tests/**", "**/*.test.py"],
            reference_test_files=["tests/test_reference.py"],
            build_cmd=f"{python} build.py",
            unit_test_cmd=f"{python} -m pytest -q {{test_targets}}",
            regression_test_cmd=f"{python} -m pytest -q tests/test_reference.py",
        ),
    )


async def approve(path: Path) -> bool:
    assert path.is_file()
    return True


def happy_replies(code: str = GOOD_CODE, plan: str = PLAN) -> list[Reply]:
    return [
        Reply("功能纵切", fence()),
        Reply("切片开发", action=write("app.py", code)),
        Reply("测试场景规划", plan),
        Reply("编写测试", action=write("tests/test_feature.py", GOOD_TEST)),
        Reply("需求终审", "FINAL_APPROVED"),
    ]


def engine(repo: Path, fake: FakeAdapter, cfg: MergedConfig | None = None, **kwargs) -> TaskEngine:
    return TaskEngine(
        repo,
        "task4",
        cfg or config(),
        adapter_factory=fake.factory,
        approval_callback=approve,
        **kwargs,
    )


def audits(repo: Path) -> list[dict]:
    return [
        json.loads(line)
        for line in TaskStore(repo, "task4").audit_path.read_text(encoding="utf-8").splitlines()
    ]


async def test_happy_path_real_gates_events_and_artifacts(repo: Path):
    fake = FakeAdapter(
        happy_replies(plan=PLAN + "\n" + fence("写 tests/test_boundary.py，覆盖负数边界", 2))
    )
    fake.replies.insert(4, Reply("编写测试", action=write("tests/test_boundary.py", OTHER_TEST)))
    bus = EventBus()
    events = []
    bus.subscribe(events.append)
    task = engine(repo, fake, event_bus=bus)
    state = await task.run()
    assert state.stage == TaskStage.APPROVED
    assert state.current_step_index == 1
    assert state.total_invocations == 6
    assert not fake.replies
    assert git(repo, "branch", "--show-current") == "anvil/task4"
    assert git(repo, "status", "--porcelain") == ""
    assert git(repo, "show", "main:app.py") == BAD_CODE.strip()
    stages = [e.payload["stage"] for e in events if e.event_type == "stage_changed"]
    assert stages == [
        "PREFLIGHT",
        "ANALYZE",
        "WAIT_APPROVAL",
        "DEVELOP",
        "BUILD_GATE",
        "QA_PLAN",
        "QA_WRITE",
        "QA_VERIFY",
        "REGRESSION_GATE",
        "FINAL_REVIEW",
        "APPROVED",
    ]
    records = audits(repo)
    agent_records = [r for r in records if r["role"] != "orchestrator"]
    logs = sorted((task.store.task_dir / "logs").glob("*.log"))
    assert len(logs) == state.total_invocations
    for index, (record, log) in enumerate(zip(agent_records, logs, strict=True), start=1):
        assert log.name == f"{index:03d}_{record['stage']}_{record['role']}_{record['engine']}.log"
        assert "=== FINAL_TEXT ===\n" in log.read_text(encoding="utf-8")
        assert record["summary"] and "\n" not in record["summary"]
        assert f"log={log.relative_to(repo).as_posix()}" in record["summary"]
    assert {r["summary"].split(":")[0] for r in records if r["role"] == "orchestrator"} >= {
        "baseline",
        "build",
        "qa_compile",
        "unit_tests",
        "regression",
    }
    unit = next(r for r in records if r["summary"].startswith("unit_tests:"))
    assert "tests/test_feature.py tests/test_boundary.py" in unit["summary"]
    assert all(
        c["mode"] == AgentMode.READ_ONLY
        for c in fake.calls
        if "analyst：" in c["prompt"] or "qa_planner：" in c["prompt"]
    )
    assert "def test_reference" in fake.calls[3]["prompt"]
    assert (task.store.rounds_dir / "r1/05_final_review.md").is_file()
    assert task.store.load_state() == state
    assert not task.lock.is_locked


@pytest.mark.parametrize("staged", [False, True])
async def test_qa_business_tamper_rejects_entire_attempt(repo: Path, staged: bool):
    def tamper(root):
        write("app.py", "CHEATED = True\n")(root)
        write("rogue.py", "ROGUE = True\n")(root)
        write("tests/test_feature.py", GOOD_TEST)(root)
        if staged:
            git(root, "add", "-A")

    def corrected(root):
        assert (root / "app.py").read_text() == GOOD_CODE
        assert not (root / "rogue.py").exists()
        assert not (root / "tests/test_feature.py").exists()
        write("tests/test_feature.py", GOOD_TEST)(root)

    replies = happy_replies()
    replies[3:4] = [Reply("编写测试", action=tamper), Reply("Forbidden business", action=corrected)]
    fake = FakeAdapter(replies)
    assert (await engine(repo, fake).run()).stage == TaskStage.APPROVED
    assert git(repo, "log", "--oneline").count("wip(test)") == 1


async def test_developer_test_tamper_is_rolled_back_before_retry(repo: Path):
    def cheat(root):
        write("tests/test_feature.py", "def test_cheat():\n    assert True\n")(root)
        write("tests/new.test.py", "# rogue test\n")(root)
        write("app.py", GOOD_CODE)(root)
        git(root, "add", "-A")

    def fix(root):
        assert (root / "tests/test_feature.py").read_text() == GOOD_TEST
        assert not (root / "tests/new.test.py").exists()
        assert (root / "app.py").read_text() == BAD_CODE
        write("app.py", GOOD_CODE)(root)

    replies = happy_replies(BAD_CODE)
    replies[4:4] = [Reply("修复业务缺陷", action=cheat), Reply("Forbidden test", action=fix)]
    task = engine(repo, FakeAdapter(replies))
    state = await task.run()
    assert state.stage == TaskStage.APPROVED
    assert state.dev_fix_rounds == 1
    assert (repo / "tests/test_feature.py").read_text() == GOOD_TEST


async def test_incremental_replan_keeps_completed_commit_and_deviations(repo: Path):
    def blocker(root):
        assert "kept.txt" in git(root, "ls-files")
        write("partial.py", "BROKEN = True\n")(root)

    def finish(root):
        assert (root / "kept.txt").read_text() == "step 1\n"
        assert not (root / "partial.py").exists()
        write("app.py", GOOD_CODE)(root)

    fake = FakeAdapter(
        [
            Reply("功能纵切", fence("先完成独立成果", 1) + "\n" + fence("原方案", 2)),
            Reply(
                "id=1",
                "<!-- ANVIL:DEVIATION -->接口名使用 compute<!-- ANVIL:END_DEVIATION -->",
                action=write("kept.txt", "step 1\n"),
            ),
            Reply("id=2", "<!-- ANVIL:REPLAN_NEEDED -->技术库不支持原方案", action=blocker),
            Reply("增量重规划", fence("替代方案", 3)),
            Reply("id=3", action=finish),
            Reply("测试场景规划", PLAN),
            Reply("编写测试", action=write("tests/test_feature.py", GOOD_TEST)),
            Reply("需求终审", "FINAL_APPROVED"),
        ]
    )
    task = engine(repo, fake)
    state = await task.run()
    assert state.stage == TaskStage.APPROVED
    assert state.replan_rounds == 1
    assert state.current_step_index == 2
    assert state.deviation_notes == ["接口名使用 compute"]
    assert "kept.txt" in fake.calls[2]["prompt"]
    assert "接口名使用 compute" in fake.calls[4]["prompt"]
    replan = fake.calls[3]["prompt"]
    assert "kept.txt" in replan and "原方案" in replan
    assert "先完成独立成果" not in replan
    assert git(repo, "log", "--oneline").count("step 1") == 1


@pytest.mark.parametrize(
    "reason, expected",
    [
        ("APP RUNTIME PROVISIONING SERVICE IS UNAVAILABLE", True),
        ("runtime provisioning service failed", True),
        ("Refusing Helper Fallback", True),
        ("sandbox unavailable", True),
        ("Sandbox Is Unavailable", True),
        ("sandbox is not available", True),
        ("sandbox initialization failed", True),
        ("failed to initialize sandbox", True),
        ("execution environment unavailable", True),
        ("execution environment is unavailable", True),
        ("本地执行环境受阻", True),
        ("本地运行服务不可用", True),
        ("执行环境不可用", True),
        ("沙箱不可用", True),
        ("技术库不支持原方案", False),
        ("技术受阻", False),
        ("unsupported", False),
        ("unsupported sandbox option", False),
        ("", False),
    ],
)
def test_env_or_runtime_blocker_matches_infrastructure_only(reason: str, expected: bool):
    assert TaskEngine._is_env_or_runtime_blocker(reason) is expected


@pytest.mark.parametrize(
    "escalate_engine, escalate_model, expected",
    [
        (None, None, False),
        ("codex", None, False),
        (None, "default", False),
        ("codex", "default", False),
        ("agy", None, True),
        (None, "strong-model", True),
        ("agy", "strong-model", True),
    ],
)
def test_has_escalation_requires_a_different_engine_or_model(
    escalate_engine: str | None, escalate_model: str | None, expected: bool
):
    task = TaskEngine.__new__(TaskEngine)
    task.config = config()
    route = task.config.roles["developer"]
    route.escalate_engine = escalate_engine
    route.escalate_model = escalate_model
    route.escalate_extra_args = ["--fallback"]
    assert task._has_escalation("developer") is expected


def test_legacy_checkpoint_defaults_dev_step_escalated_to_false():
    checkpoint = _Checkpoint.model_validate_json(
        '{"state": {"task_id": "task4", "stage": "DEVELOP"}}'
    )
    assert checkpoint.dev_step_escalated is False
    checkpoint.dev_step_escalated = True
    assert _Checkpoint.model_validate_json(checkpoint.model_dump_json()).dev_step_escalated


@pytest.mark.parametrize(
    "reason",
    [
        "app runtime provisioning service is unavailable\n" + "runtime detail; " * 20,
        "本地执行环境受阻",
    ],
)
@pytest.mark.parametrize(
    "escalate_engine, escalate_model, escalate_extra_args",
    [("agy", "strong-model", ["--fallback"]), ("agy", None, None), (None, "strong-model", [])],
)
async def test_develop_environment_failure_escalates_in_place_without_replan(
    repo: Path,
    reason: str,
    escalate_engine: str | None,
    escalate_model: str | None,
    escalate_extra_args: list[str] | None,
):
    def blocked(root):
        write("app.py", "PARTIAL = True\n")(root)
        write("partial.py", "BROKEN = True\n")(root)

    def finish(root):
        assert (root / "app.py").read_text() == BAD_CODE
        assert not (root / "partial.py").exists()
        assert task.state.stage == TaskStage.DEVELOP
        assert task.state.current_step_index == task.state.replan_rounds == 0
        checkpoint = json.loads(task.checkpoint_path.read_text(encoding="utf-8"))
        assert checkpoint["dev_step_escalated"] is True
        write("app.py", GOOD_CODE)(root)

    replies = happy_replies()
    replies[1:2] = [
        Reply("切片开发", "<!-- ANVIL:REPLAN_NEEDED -->" + reason, action=blocked),
        Reply("切片开发", action=finish),
    ]
    fake = FakeAdapter(replies)
    cfg = config(max_replan_rounds=0)
    route = cfg.roles["developer"]
    route.model = "main-model"
    route.escalate_engine = escalate_engine
    route.escalate_model = escalate_model
    route.extra_args = ["--primary"]
    route.escalate_extra_args = escalate_extra_args
    bus = EventBus()
    events = []
    bus.subscribe(events.append)
    task = engine(repo, fake, cfg, event_bus=bus)

    assert (await task.run()).stage == TaskStage.APPROVED
    assert task.state.replan_rounds == 0
    assert task._progress.dev_step_escalated is False
    assert not fake.replies
    assert not any("增量重规划" in call["prompt"] for call in fake.calls)
    assert fake.calls[1]["engine"] == "codex"
    assert fake.calls[1]["model"] == "main-model"
    assert fake.calls[1]["extra_args"] == ["--primary"]
    assert fake.calls[2]["engine"] == (escalate_engine or "codex")
    assert fake.calls[2]["model"] == (escalate_model or "main-model")
    assert fake.calls[2]["mode"] == AgentMode.WORKSPACE_WRITE
    assert fake.calls[2]["extra_args"] == (
        route.extra_args if escalate_extra_args is None else escalate_extra_args
    )
    escalations = [event for event in events if event.event_type == "engine_escalated"]
    assert len(escalations) == 1
    assert escalations[0].payload == {
        "role": "developer",
        "step_id": 1,
        "from_engine": "codex",
        "from_model": "main-model",
        "to_engine": escalate_engine or "codex",
        "to_model": escalate_model or "main-model",
        "reason": reason.strip(),
    }
    assert not any(
        event.event_type == "stage_changed" and event.payload["stage"] == "REPLAN"
        for event in events
    )
    records = [record for record in audits(repo) if " escalated from " in record["summary"]]
    assert len(records) == 1
    record = records[0]
    assert record["role"] == "orchestrator" and record["stage"] == "DEVELOP"
    assert record["engine"] == (escalate_engine or "codex")
    assert record["model"] == (escalate_model or "main-model")
    assert record["exit_code"] == record["duration_sec"] == 0
    assert "from codex/main-model to " in record["summary"]
    assert record["summary"].endswith(" ".join(reason.split())[:160])
    assert "\n" not in record["summary"]


@pytest.mark.parametrize("max_replan_rounds", [0, 1])
async def test_develop_escalated_environment_failure_falls_back_to_replan_or_pause(
    repo: Path, max_replan_rounds: int
):
    blocked = Reply(
        "切片开发",
        "<!-- ANVIL:REPLAN_NEEDED -->sandbox unavailable",
        action=write("partial.py", "BROKEN = True\n"),
    )
    replies = [happy_replies()[0], blocked, blocked]
    if max_replan_rounds:
        replies += [Reply("增量重规划", fence("改用其他方案")), *happy_replies()[1:]]
    cfg = config(max_replan_rounds=max_replan_rounds)
    cfg.roles["developer"].escalate_model = "strong-model"
    fake = FakeAdapter(replies)
    task = engine(repo, fake, cfg)
    state = await task.run()
    assert fake.calls[1]["engine"] == "codex"
    assert fake.calls[2]["engine"] == "agy"
    assert fake.calls[2]["model"] == "strong-model"
    assert state.replan_rounds == max_replan_rounds
    assert not (repo / "partial.py").exists()
    assert not fake.replies
    assert sum(" escalated from " in record["summary"] for record in audits(repo)) == 1
    if max_replan_rounds:
        assert state.stage == TaskStage.APPROVED
        assert "增量重规划" in fake.calls[3]["prompt"]
        assert fake.calls[4]["engine"] == "codex"
        assert fake.calls[4]["model"] == "default"
        assert task._progress.dev_step_escalated is False
    else:
        assert state.stage == TaskStage.PAUSED
        assert "Incremental replan limit" in state.pause_reason
        assert task._progress.resume_stage == TaskStage.DEVELOP
        assert task._progress.dev_step_escalated is True


@pytest.mark.parametrize("escalate_engine, escalate_model", [(None, None), ("codex", "default")])
async def test_develop_environment_failure_without_different_route_replans(
    repo: Path, escalate_engine: str | None, escalate_model: str | None
):
    cfg = config()
    cfg.roles["developer"].escalate_engine = escalate_engine
    cfg.roles["developer"].escalate_model = escalate_model
    cfg.roles["developer"].escalate_extra_args = ["--fallback"]
    fake = FakeAdapter(
        [
            happy_replies()[0],
            Reply("切片开发", "<!-- ANVIL:REPLAN_NEEDED -->本地运行服务不可用"),
            Reply("增量重规划", fence("替代方案")),
            *happy_replies()[1:],
        ]
    )
    task = engine(repo, fake, cfg)
    assert (await task.run()).stage == TaskStage.APPROVED
    assert task.state.replan_rounds == 1
    assert "增量重规划" in fake.calls[2]["prompt"]
    assert not any(" escalated from " in record["summary"] for record in audits(repo))
    assert not fake.replies


async def test_develop_escalation_survives_crash_and_resume(repo: Path):
    def crash(root):
        write("draft.py", "BROKEN = True\n")(root)
        raise asyncio.CancelledError()

    reason = "<!-- ANVIL:REPLAN_NEEDED -->sandbox is unavailable"
    fake = FakeAdapter(
        [happy_replies()[0], Reply("切片开发", reason), Reply("切片开发", action=crash)]
    )
    task = engine(repo, fake)
    with pytest.raises(asyncio.CancelledError):
        await task.run()
    checkpoint = json.loads(task.checkpoint_path.read_text(encoding="utf-8"))
    assert checkpoint["dev_step_escalated"] is True
    assert checkpoint["state"]["stage"] == "DEVELOP"

    def blocked_after_resume(root):
        assert not (root / "draft.py").exists()

    fake = FakeAdapter(
        [
            Reply("切片开发", reason, action=blocked_after_resume),
            Reply("增量重规划", fence("替代方案")),
            *happy_replies()[1:],
        ]
    )
    resumed = engine(repo, fake)
    assert (await resumed.resume()).stage == TaskStage.APPROVED
    assert fake.calls[0]["engine"] == "agy"
    assert "增量重规划" in fake.calls[1]["prompt"]
    assert resumed.state.replan_rounds == 1
    assert sum(" escalated from " in record["summary"] for record in audits(repo)) == 1
    assert not fake.replies


@pytest.mark.parametrize("analyst_conflict", [False, True])
async def test_spec_conflict_pauses_and_discards_partial_only(repo: Path, analyst_conflict: bool):
    replies = [
        Reply("功能纵切", fence("已完成", 1) + "\n" + fence("冲突切片", 2)),
        Reply("id=1", action=write("kept.txt", "safe\n")),
        Reply(
            "id=2",
            "<!-- ANVIL:REPLAN_NEEDED -->技术受阻"
            if analyst_conflict
            else "<!-- ANVIL:SPEC_CONFLICT -->同时要求保留和删除",
            action=write("partial.py", "x=1"),
        ),
    ]
    if analyst_conflict:
        replies.append(
            Reply("增量重规划", "<!-- ANVIL:SPEC_CONFLICT -->方案一：保留；方案二：删除")
        )
    task = engine(repo, FakeAdapter(replies))
    state = await task.run()
    assert state.stage == TaskStage.PAUSED
    assert "SPEC_CONFLICT" in state.pause_reason
    assert (repo / "kept.txt").read_text() == "safe\n"
    assert not (repo / "partial.py").exists()
    assert git(repo, "status", "--porcelain") == ""
    assert git(repo, "rev-parse", "HEAD") == state.last_safe_commit


async def test_role_token_usage_accumulates_and_persists(tmp_path: Path):
    fake = FakeAdapter(
        [
            Reply("token usage", tokens=1_400_000),
            Reply("token usage", tokens=None),
            Reply("token usage", tokens=5_230, success=False),
            Reply("token usage", tokens=0),
        ]
    )
    task = engine(tmp_path, fake)
    task.state.task_branch = "anvil/task4"
    task.git = Mock(
        current_branch=AsyncMock(return_value="anvil/task4"),
        head_commit=AsyncMock(return_value="safe"),
        status_porcelain=AsyncMock(return_value=[]),
    )
    roles = ("analyst", "developer", "qa_executor", "analyst")
    totals = (1_400_000, 1_400_000, 1_405_230, 1_405_230)
    for role, expected in zip(roles, totals, strict=True):
        await task._invoke_role(role, "token usage", AgentMode.READ_ONLY)
        assert task.state.total_tokens == expected
        assert task.store.load_state().total_tokens == expected
        checkpoint = json.loads(task.checkpoint_path.read_text(encoding="utf-8"))
        assert checkpoint["state"]["total_tokens"] == expected

    restored = engine(tmp_path, FakeAdapter([]))
    restored._load()
    assert restored.state.total_tokens == task.state.total_tokens
    assert not fake.replies


@pytest.mark.parametrize("filename", ["state.json", "engine_checkpoint.json"])
def test_legacy_state_json_defaults_total_tokens_to_zero(tmp_path: Path, filename: str):
    task = engine(tmp_path, FakeAdapter([]))
    legacy = {
        "task_id": "task4",
        "stage": "INIT",
        "total_cost_usd": 1.25,
        "total_invocations": 7,
    }
    assert TaskState.model_validate_json(json.dumps(legacy)).total_tokens == 0
    payload = {"state": legacy} if filename == "engine_checkpoint.json" else legacy
    (task.store.task_dir / filename).write_text(json.dumps(payload), encoding="utf-8")
    task._load()
    assert task.state.total_tokens == 0
    assert task.state.total_cost_usd == 1.25
    assert task.state.total_invocations == 7
    if filename == "state.json":
        assert task.store.load_state().total_tokens == 0


def test_task_state_rejects_negative_total_tokens():
    with pytest.raises(ValidationError, match="total_tokens"):
        TaskState(task_id="task4", stage=TaskStage.INIT, total_tokens=-1)


@pytest.mark.parametrize("kind", ["cost", "invocations"])
async def test_budget_fuses_persist_usage_without_next_call(repo: Path, kind: str):
    fake = FakeAdapter([Reply("功能纵切", fence(), cost=0.75)])
    cfg = config(
        **({"max_cost_usd_per_task": 0.75} if kind == "cost" else {"max_invocations_per_task": 1})
    )
    task = engine(repo, fake, cfg)
    state = await task.run()
    assert state.stage == TaskStage.PAUSED
    assert "budget" in state.pause_reason
    assert state.total_invocations == 1 and state.total_cost_usd == 0.75
    assert len(fake.calls) == 1
    assert task.store.load_state() == state
    record = next(r for r in audits(repo) if r["role"] == "analyst")
    assert record["cost_usd"] == 0.75 and record["tokens"] == 10


async def test_manual_intervention_commit_and_resume(repo: Path):
    first = FakeAdapter([Reply("功能纵切", fence())])

    async def decline(_):
        return False

    task = TaskEngine(
        repo, "task4", config(), adapter_factory=first.factory, approval_callback=decline
    )
    state = await task.run()
    assert state.stage == TaskStage.PAUSED
    write("human.txt", "manual intervention\n")(repo)
    fake = FakeAdapter(happy_replies()[1:])
    resumed = engine(repo, fake)
    final = await resumed.resume()
    assert final.stage == TaskStage.APPROVED
    assert "wip(human): manual intervention" in git(repo, "log", "--format=%s")
    assert (repo / "human.txt").read_text() == "manual intervention\n"
    assert final.total_invocations == 5


async def test_no_callback_requires_approval_and_resume_revalidates_edits(repo: Path):
    fake = FakeAdapter(happy_replies())
    task = TaskEngine(repo, "task4", config(), adapter_factory=fake.factory)
    assert (await task.run()).stage == TaskStage.PAUSED
    path = task.store.rounds_dir / "r1/02_dev_prompts.md"
    path.write_text("invalid plan", encoding="utf-8")
    assert (await task.resume()).stage == TaskStage.PAUSED
    assert "invalid" in task.state.pause_reason
    path.write_text(fence(), encoding="utf-8")
    assert (await task.resume()).stage == TaskStage.APPROVED


async def test_crash_resume_cleans_draft_and_does_not_repeat_completed_step(repo: Path):
    def crash(root):
        write("app.py", "CRASHED = True\n")(root)
        write("draft.py", "x=1\n")(root)
        raise asyncio.CancelledError()

    fake = FakeAdapter(
        [
            Reply("功能纵切", fence("完成第一步", 1) + "\n" + fence("实现第二步", 2)),
            Reply("id=1", action=write("kept.txt", "safe\n")),
            Reply("id=2", action=crash),
        ]
    )
    task = engine(repo, fake)
    with pytest.raises(asyncio.CancelledError):
        await task.run()
    assert not task.lock.is_locked
    assert task.store.load_state().stage == TaskStage.DEVELOP

    def finish(root):
        assert not (root / "draft.py").exists()
        assert (root / "kept.txt").read_text() == "safe\n"
        assert (root / "app.py").read_text() == BAD_CODE
        write("app.py", GOOD_CODE)(root)

    fake = FakeAdapter([Reply("id=2", action=finish), *happy_replies()[2:]])
    final = await engine(repo, fake).resume()
    assert final.stage == TaskStage.APPROVED
    assert git(repo, "log", "--oneline").count("step 1") == 1
    assert final.total_invocations == 7


@pytest.mark.parametrize("verdict", ["FIX_CODE", "FIX_TEST"])
async def test_dispute_arbitration_routes_to_correct_role(repo: Path, verdict: str):
    bad_test = GOOD_TEST.replace("== 3", "== 99")
    replies = happy_replies(BAD_CODE if verdict == "FIX_CODE" else GOOD_CODE)
    if verdict == "FIX_TEST":
        replies[3] = Reply("编写测试", action=write("tests/test_feature.py", bad_test))
    fix = (
        Reply("禁止再次提出", action=write("app.py", GOOD_CODE))
        if verdict == "FIX_CODE"
        else Reply("Arbitration FIX_TEST", action=write("tests/test_feature.py", GOOD_TEST))
    )
    replies[4:4] = [
        Reply("修复业务缺陷", "<!-- ANVIL:DISPUTE_TEST -->tests/test_feature.py 断言有误"),
        Reply("争议仲裁", f"VERDICT: {verdict}\n理由：以权威需求为准"),
        fix,
    ]
    task = engine(repo, FakeAdapter(replies))
    state = await task.run()
    assert state.stage == TaskStage.APPROVED
    assert state.disputed_scenarios == [1]
    assert state.dev_fix_rounds == 1


async def test_regression_repair_reruns_all_new_tests(repo: Path):
    write("legacy.py", "def legacy():\n    return 7\n")(repo)
    write(
        "tests/test_legacy.py",
        "from legacy import legacy\ndef test_legacy():\n    assert legacy() == 7\n",
    )(repo)
    git(repo, "add", ".")
    git(repo, "commit", "-m", "legacy behavior")
    cfg = config()
    cfg.project.regression_test_cmd = f'"{sys.executable}" -m pytest -q tests/test_legacy.py'

    def dev(root):
        write("app.py", GOOD_CODE)(root)
        write("legacy.py", "def legacy():\n    return 0\n")(root)

    replies = happy_replies()
    replies[1] = Reply("切片开发", action=dev)
    replies.insert(
        4, Reply("修复业务缺陷", action=write("legacy.py", "def legacy():\n    return 7\n"))
    )
    task = engine(repo, FakeAdapter(replies), cfg)
    state = await task.run()
    assert state.stage == TaskStage.APPROVED
    assert state.regression_fix_rounds == 1 and state.dev_fix_rounds == 0
    records = audits(repo)
    assert sum(r["summary"].startswith("unit_tests:") for r in records) == 2
    assert sum(r["summary"].startswith("regression:") for r in records) == 2


async def test_final_review_supplement_archives_round_and_retains_all_test_targets(repo: Path):
    fake = FakeAdapter(
        [
            *happy_replies()[:4],
            Reply("需求终审", fence("补充边界实现", 2)),
            Reply("id=2", action=write("extra.py", "VALUE = 1\n")),
            Reply("测试场景规划", fence("写 tests/test_boundary.py", 2)),
            Reply("编写测试", action=write("tests/test_boundary.py", OTHER_TEST)),
            Reply("需求终审", "FINAL_APPROVED"),
        ]
    )
    task = engine(repo, fake)
    state = await task.run()
    assert state.stage == TaskStage.APPROVED
    assert state.current_round == 2 and state.final_review_rounds == 1
    assert (task.store.rounds_dir / "r1/02_dev_prompts.md").read_text(encoding="utf-8") == fence()
    assert (task.store.rounds_dir / "r2/02_dev_prompts.md").is_file()
    units = [r["summary"] for r in audits(repo) if r["summary"].startswith("unit_tests:")]
    assert "tests/test_feature.py tests/test_boundary.py" in units[-1]


@pytest.mark.parametrize(
    "bad",
    [
        "import pytest\n@pytest.mark.skip\ndef test_skip():\n    assert 1 == 1\n",
        "def test_empty():\n    pass\n",
        "def test_trivial():\n    assert True\n",
        "def test_syntax(\n    assert 1 == 1\n",
    ],
)
async def test_vacuous_and_noncompiling_tests_are_rejected_and_rewritten(repo: Path, bad: str):
    def rewrite(root):
        assert not (root / "tests/test_feature.py").exists()
        write("tests/test_feature.py", GOOD_TEST)(root)

    replies = happy_replies()
    replies[3:4] = [
        Reply("编写测试", action=write("tests/test_feature.py", bad)),
        Reply("上次失败", action=rewrite),
    ]
    task = engine(repo, FakeAdapter(replies))
    assert (await task.run()).stage == TaskStage.APPROVED


async def test_plan_format_retries_are_bounded(repo: Path):
    fake = FakeAdapter(
        [Reply("功能纵切", "bad"), Reply("No STEP", "bad again"), Reply("No STEP", "still bad")]
    )
    task = engine(repo, fake)
    assert (await task.run()).stage == TaskStage.PAUSED
    assert len(list((task.store.task_dir / "logs").glob("*.log"))) == 3
    assert "2 retries" in task.state.pause_reason
    assert len(fake.calls) == 3


async def test_wrapped_plan_resumes_format_failure_and_stops_for_human_approval(repo: Path):
    fake = FakeAdapter([Reply("功能纵切", "bad")] * 3)
    task = engine(repo, fake)
    assert (await task.run()).stage == TaskStage.PAUSED
    first_log = task.store.task_dir / "logs/001_ANALYZE_analyst_agy.log"
    original_bytes = first_log.read_bytes()

    async def decline(path):
        assert path.read_text(encoding="utf-8") == f"```markdown\n{fence()}\n```"
        return False

    fake = FakeAdapter([Reply("功能纵切", f"```markdown\n{fence()}\n```")])
    resumed = TaskEngine(
        repo, "task4", config(), adapter_factory=fake.factory, approval_callback=decline
    )
    state = await resumed.resume()
    assert state.stage == TaskStage.PAUSED
    assert state.pause_reason == "Human approval declined"
    assert state.total_invocations == 4
    assert first_log.read_bytes() == original_bytes
    assert (task.store.task_dir / "logs/004_ANALYZE_analyst_agy.log").is_file()
    assert len(fake.calls) == 1 and not fake.replies


async def test_plan_format_retry_carries_error_and_recovers(repo: Path):
    fake = FakeAdapter([Reply("功能纵切", "bad"), *happy_replies()])
    task = engine(repo, fake)
    assert (await task.run()).stage == TaskStage.APPROVED
    assert "No STEP" in fake.calls[1]["prompt"]


@pytest.mark.parametrize("role", ["analyst", "qa_planner", "final"])
async def test_every_readonly_role_is_guarded(repo: Path, role: str):
    replies = happy_replies()
    index = {"analyst": 0, "qa_planner": 2, "final": 4}[role]
    replies[index].action = write("readonly_rogue.txt", "forbidden\n")
    replies = replies[: index + 1]
    task = engine(repo, FakeAdapter(replies))
    assert (await task.run()).stage == TaskStage.PAUSED
    assert "Read-only" in task.state.pause_reason
    assert not (repo / "readonly_rogue.txt").exists()
    assert git(repo, "status", "--porcelain") == ""


@pytest.mark.parametrize("escalate_engine", ["agy", "codex"])
@pytest.mark.parametrize("escalate_extra_args", [None, []])
async def test_build_fix_escalates_from_second_round(
    repo: Path, escalate_engine: str, escalate_extra_args: list[str] | None
):
    fake = FakeAdapter(
        [
            Reply("功能纵切", fence()),
            Reply("切片开发", action=write("app.py", "def broken(\n")),
            Reply("修复编译", action=write("app.py", "def still_broken(\n")),
            Reply("修复编译", action=write("app.py", GOOD_CODE)),
            *happy_replies()[2:],
        ]
    )
    cfg = config()
    cfg.roles["developer"].escalate_engine = escalate_engine
    cfg.roles["developer"].escalate_model = "strong-model"
    cfg.roles["developer"].extra_args = ["-c", "windows.sandbox=mxc"]
    cfg.roles["developer"].escalate_extra_args = escalate_extra_args
    task = engine(repo, fake, cfg)
    assert (await task.run()).stage == TaskStage.APPROVED
    assert fake.calls[2]["engine"] == "codex"
    assert fake.calls[3]["engine"] == escalate_engine
    assert fake.calls[3]["model"] == "strong-model"
    assert fake.calls[2]["extra_args"] == ["-c", "windows.sandbox=mxc"]
    expected_args = (
        cfg.roles["developer"].extra_args if escalate_extra_args is None else escalate_extra_args
    )
    assert fake.calls[3]["extra_args"] == expected_args


@pytest.mark.parametrize("guard", ["qa", "dev"])
async def test_repeated_tampering_pauses_after_two_retries(repo: Path, guard: str):
    replies = happy_replies(BAD_CODE if guard == "dev" else GOOD_CODE)
    if guard == "qa":
        replies = replies[:3] + [Reply("编写测试", action=write("rogue.py", "x=1\n"))] * 3
    else:
        replies = (
            replies[:4]
            + [
                Reply(
                    "修复业务缺陷",
                    action=write("tests/test_feature.py", "def test_cheat():\n    assert True\n"),
                )
            ]
            * 3
        )
    task = engine(repo, FakeAdapter(replies))
    assert (await task.run()).stage == TaskStage.PAUSED
    assert "2 retries" in task.state.pause_reason
    assert git(repo, "status", "--porcelain") == ""


@pytest.mark.parametrize("gate", ["build", "unit", "regression", "final", "replan"])
async def test_loop_limits_pause_deterministically(repo: Path, gate: str):
    kwargs = {
        "build": {"max_dev_fix_rounds": 0},
        "unit": {"max_dev_fix_rounds": 0},
        "regression": {"max_regression_fix_rounds": 0},
        "final": {"max_final_review_rounds": 0},
        "replan": {"max_replan_rounds": 0},
    }[gate]
    cfg = config(**kwargs)
    replies = happy_replies()
    if gate == "build":
        replies = replies[:2]
        replies[1].action = write("app.py", "def broken(\n")
    elif gate == "unit":
        replies = replies[:4]
        replies[1].action = write("app.py", BAD_CODE)
    elif gate == "regression":
        replies = replies[:4]
        cfg.project.regression_test_cmd = f'"{sys.executable}" -c "raise SystemExit(1)"'
    elif gate == "final":
        replies[4].text = fence("还缺功能", 2)
    else:
        replies = replies[:2]
        replies[1].text = "<!-- ANVIL:REPLAN_NEEDED -->unsupported"
    task = engine(repo, FakeAdapter(replies), cfg)
    assert (await task.run()).stage == TaskStage.PAUSED
    assert "limit" in task.state.pause_reason


async def test_dirty_preflight_does_not_switch_or_change_user_files(repo: Path):
    write("user_work.py", "KEEP = True\n")(repo)
    task = engine(repo, FakeAdapter([]))
    with pytest.raises(ValueError, match="clean"):
        await task.run()
    assert git(repo, "branch", "--show-current") == "main"
    assert (repo / "user_work.py").read_text() == "KEEP = True\n"
    assert not task.lock.is_locked


async def test_baseline_failure_pauses_before_any_agent(repo: Path):
    cfg = config()
    cfg.project.build_cmd = f'"{sys.executable}" -c "raise SystemExit(1)"'
    task = engine(repo, FakeAdapter([]), cfg)
    assert (await task.run()).stage == TaskStage.PAUSED
    assert "Baseline" in task.state.pause_reason
    assert task.state.total_invocations == 0


async def test_project_lock_and_branch_ownership_protect_resume(repo: Path):
    task = engine(repo, FakeAdapter(happy_replies()), config(max_invocations_per_task=1))
    with ProjectLock(repo), pytest.raises(ProjectLockError):
        await task.run()
    assert (await task.run()).stage == TaskStage.PAUSED
    git(repo, "checkout", "main")
    write("user_work.py", "KEEP = True\n")(repo)
    with pytest.raises(ValueError, match="task branch"):
        await task.resume()
    assert (repo / "user_work.py").exists()


def test_prompts_are_self_contained_and_build_errors_are_bounded():
    spec = "权威需求标记"
    step = StepSpec(id=1, body="测试切片")
    texts = [
        prompts.build_analyst_slice_prompt(spec, "PARSE_ERROR"),
        prompts.build_analyst_replan_prompt(spec, "STAT", "BLOCKER", fence()),
        prompts.build_dev_step_prompt(spec, step, "STAT", ["app.py"], ["NOTE"]),
        prompts.build_build_fix_prompt(spec, "\n".join(f"ERROR{i}" for i in range(200))),
        prompts.build_qa_plan_prompt(spec, "STAT", ["app.py"]),
        prompts.build_qa_write_prompt(spec, step, "GOLDEN_TEST", "PREV_ERROR"),
        prompts.build_dev_bugfix_prompt(spec, "FAILURE", True),
        prompts.build_dev_bugfix_prompt(spec, "FAILURE", False),
        prompts.build_arbitrate_prompt(spec, "FAILURE", "REASON"),
        prompts.build_final_review_prompt(spec, "STAT", ["app.py"], "TEST_SUMMARY"),
    ]
    assert all(spec in text for text in texts)
    assert "ERROR49\n" not in texts[3] and "ERROR50\n" in texts[3]
    assert "ERROR199" in texts[3]
    assert "GOLDEN_TEST" in texts[5] and "PREV_ERROR" in texts[5]
    assert "禁止再次提出" in texts[7]


async def test_preflight_crash_before_branch_creation_resumes_safely(repo: Path, monkeypatch):
    task = engine(repo, FakeAdapter([]))

    async def crash(_):
        raise asyncio.CancelledError()

    monkeypatch.setattr(task.git, "create_task_branch", crash)
    with pytest.raises(asyncio.CancelledError):
        await task.run()
    assert git(repo, "branch", "--show-current") == "main"
    assert task.store.load_state().base_commit == git(repo, "rev-parse", "HEAD")
    resumed = engine(repo, FakeAdapter(happy_replies()))
    assert (await resumed.resume()).stage == TaskStage.APPROVED
    assert git(repo, "branch", "--show-current") == "anvil/task4"


async def test_crash_during_test_write_replays_only_uncommitted_scenario(repo: Path):
    def crash(root):
        write("tests/test_boundary.py", "def broken(\n")(root)
        raise asyncio.CancelledError()

    plan = PLAN + "\n" + fence("写 tests/test_boundary.py", 2)
    replies = happy_replies(plan=plan)[:4] + [Reply("id=2", action=crash)]
    task = engine(repo, FakeAdapter(replies))
    with pytest.raises(asyncio.CancelledError):
        await task.run()
    assert task.store.load_state().stage == TaskStage.QA_WRITE

    def finish(root):
        assert not (root / "tests/test_boundary.py").exists()
        assert (root / "tests/test_feature.py").read_text() == GOOD_TEST
        write("tests/test_boundary.py", OTHER_TEST)(root)

    fake = FakeAdapter([Reply("id=2", action=finish), Reply("需求终审", "FINAL_APPROVED")])
    assert (await engine(repo, fake).resume()).stage == TaskStage.APPROVED
    assert git(repo, "log", "--format=%s").count("wip(test): scenario 1") == 1


async def test_human_fix_at_exhausted_unit_gate_is_compiled_and_verified(repo: Path):
    task = engine(repo, FakeAdapter(happy_replies(BAD_CODE)[:4]), config(max_dev_fix_rounds=0))
    assert (await task.run()).stage == TaskStage.PAUSED
    assert "Unit test repair limit" in task.state.pause_reason
    write("app.py", GOOD_CODE)(repo)
    fake = FakeAdapter([Reply("需求终审", "FINAL_APPROVED")])
    resumed = engine(repo, fake, config(max_dev_fix_rounds=0))
    assert (await resumed.resume()).stage == TaskStage.APPROVED
    assert "wip(human): manual intervention" in git(repo, "log", "--format=%s")
    assert any(r["summary"].startswith("human_compile:") for r in audits(repo))
    assert len(fake.calls) == 1


async def test_human_fix_while_paused_in_dev_fix_rechecks_gates_first(repo: Path):
    replies = happy_replies(BAD_CODE)[:4]
    task = engine(repo, FakeAdapter(replies), config(max_invocations_per_task=4))
    assert (await task.run()).stage == TaskStage.PAUSED
    assert "invocation budget" in task.state.pause_reason
    write("app.py", GOOD_CODE)(repo)
    fake = FakeAdapter([Reply("需求终审", "FINAL_APPROVED")])
    assert (await engine(repo, fake).resume()).stage == TaskStage.APPROVED
    assert len(fake.calls) == 1


async def test_spaced_test_filename_is_one_target(repo: Path):
    replies = happy_replies(plan=fence("写 tests/test feature.py"))
    replies[3].action = write("tests/test feature.py", GOOD_TEST)
    task = engine(repo, FakeAdapter(replies))
    assert (await task.run()).stage == TaskStage.APPROVED
    unit = next(r for r in audits(repo) if r["summary"].startswith("unit_tests:"))
    assert "test feature.py" in unit["summary"]


async def test_agent_branch_switch_cannot_reset_original_branch(repo: Path):
    baseline = git(repo, "rev-parse", "main")
    replies = happy_replies()[:3]
    replies[2].action = lambda root: git(root, "checkout", "main")
    task = engine(repo, FakeAdapter(replies))
    assert (await task.run()).stage == TaskStage.PAUSED
    assert "switched away" in task.state.pause_reason
    assert git(repo, "rev-parse", "main") == baseline
    assert git(repo, "show", "main:app.py") == BAD_CODE.strip()
    assert git(repo, "show", "anvil/task4:app.py") == GOOD_CODE.strip()


async def test_agent_commit_is_rejected_and_reset_on_task_branch(repo: Path):
    def commit(root):
        write("app.py", GOOD_CODE)(root)
        git(root, "add", ".")
        git(root, "commit", "-m", "unauthorized agent commit")

    replies = happy_replies()[:2]
    replies[1].action = commit
    task = engine(repo, FakeAdapter(replies))
    assert (await task.run()).stage == TaskStage.PAUSED
    assert "changed Git history" in task.state.pause_reason
    assert git(repo, "rev-parse", "HEAD") == task.state.last_safe_commit
    assert "unauthorized agent commit" not in git(repo, "log", "--format=%s")


async def test_replan_cannot_repeat_completed_ids(repo: Path):
    fake = FakeAdapter(
        [
            Reply("功能纵切", fence("完成步骤", 1) + "\n" + fence("受阻步骤", 2)),
            Reply("id=1", action=write("kept.txt", "safe\n")),
            Reply("id=2", "<!-- ANVIL:REPLAN_NEEDED -->技术受阻"),
            Reply("增量重规划", fence("错误重复已完成切片", 1)),
            Reply("Replan reused", fence("剩余新方案", 3)),
            Reply("id=3", action=write("app.py", GOOD_CODE)),
            *happy_replies()[2:],
        ]
    )
    task = engine(repo, fake)
    assert (await task.run()).stage == TaskStage.APPROVED
    assert task.state.replan_rounds == 1
    assert git(repo, "log", "--format=%s").count("wip(dev): r1 step 1") == 1


async def test_arbitration_readonly_and_repeated_dispute_are_enforced(repo: Path):
    fake = FakeAdapter(
        [
            *happy_replies(BAD_CODE)[:4],
            Reply("修复业务缺陷", "<!-- ANVIL:DISPUTE_TEST -->tests/test_feature.py 不合理"),
            Reply("争议仲裁", "VERDICT: FIX_CODE"),
            Reply("禁止再次提出", "<!-- ANVIL:DISPUTE_TEST -->再次争辩"),
        ]
    )
    task = engine(repo, fake)
    assert (await task.run()).stage == TaskStage.PAUSED
    assert "Repeated" in task.state.pause_reason
    assert sum("争议仲裁" in c["prompt"] for c in fake.calls) == 1
    assert fake.calls[5]["mode"] == AgentMode.READ_ONLY


async def test_bugfix_compile_retry_escalates_and_preserves_tests(repo: Path):
    replies = happy_replies(BAD_CODE)
    replies[4:4] = [
        Reply("修复业务缺陷", action=write("app.py", "def broken(\n")),
        Reply("Repair compile failure", action=write("app.py", GOOD_CODE)),
    ]
    fake = FakeAdapter(replies)
    cfg = config()
    cfg.roles["developer"].escalate_model = "strong-model"
    task = engine(repo, fake, cfg)
    assert (await task.run()).stage == TaskStage.APPROVED
    assert fake.calls[4]["engine"] == "codex"
    assert fake.calls[5]["model"] == "strong-model"
    assert (repo / "tests/test_feature.py").read_text() == GOOD_TEST


async def test_disabled_baseline_and_optional_regression(repo: Path):
    cfg = config()
    cfg.project.baseline_check_enabled = False
    cfg.project.regression_test_cmd = None
    task = engine(repo, FakeAdapter(happy_replies()), cfg)
    assert (await task.run()).stage == TaskStage.APPROVED
    assert not any(r["summary"].startswith(("baseline:", "regression:")) for r in audits(repo))


async def test_failed_adapter_is_audited_and_paused(repo: Path):
    fake = FakeAdapter([Reply("功能纵切", success=False, cost=0.1)])
    task = engine(repo, fake)
    assert (await task.run()).stage == TaskStage.PAUSED
    assert task.state.total_invocations == 1 and task.state.total_cost_usd == 0.1
    record = next(r for r in audits(repo) if r["role"] == "analyst")
    assert record["exit_code"] == 1
    assert "exit_code=1" in record["summary"]
    log = task.store.task_dir / "logs/001_ANALYZE_analyst_agy.log"
    assert "=== STDERR ===\nfake CLI failed" in log.read_text(encoding="utf-8")


@pytest.mark.parametrize("failure", ["empty", "exception", "timeout"])
async def test_empty_and_failed_agent_responses_have_diagnostic_logs(
    repo: Path, monkeypatch, failure
):
    task = engine(repo, FakeAdapter([]))

    async def run(*args, **kwargs):
        if failure == "exception":
            raise OSError("CLI 启动失败")
        return AdapterResult(
            success=failure == "empty",
            final_text="",
            raw_stdout='{"event":"result","response":""}\n',
            raw_stderr="等待超时" if failure == "timeout" else "",
            exit_code=-1 if failure == "timeout" else 0,
            duration_sec=0.01,
            timed_out=failure == "timeout",
            timeout_kind="first_token" if failure == "timeout" else None,
        )

    monkeypatch.setattr(FakeAdapter, "run", run)
    # Empty successful output reaches the format retry limit; failures pause immediately.
    assert (await task.run()).stage == TaskStage.PAUSED
    record = next(r for r in audits(repo) if r["role"] == "analyst")
    assert record["summary"].startswith("(empty final_text)")
    log = task.store.task_dir / "logs/001_ANALYZE_analyst_agy.log"
    content = log.read_text(encoding="utf-8")
    if failure == "empty":
        assert '=== RAW_STDOUT ===\n{"event":"result","response":""}' in content
        assert "=== STDERR ===" not in content
    elif failure == "exception":
        assert "exit_code=-1" in record["summary"]
        assert "=== STDERR ===\nCLI 启动失败" in content
    else:
        assert "exit_code=-1 timeout_kind=first_token" in record["summary"]
        assert "=== STDERR ===\n等待超时" in content


async def test_preflight_crash_after_ref_creation_reuses_only_baseline_branch(
    repo: Path, monkeypatch
):
    task = engine(repo, FakeAdapter([]))

    async def partial_checkout(task_id):
        git(repo, "branch", f"anvil/{task_id}")
        raise asyncio.CancelledError()

    monkeypatch.setattr(task.git, "create_task_branch", partial_checkout)
    with pytest.raises(asyncio.CancelledError):
        await task.run()
    assert git(repo, "branch", "--show-current") == "main"
    resumed = engine(repo, FakeAdapter(happy_replies()))
    assert (await resumed.resume()).stage == TaskStage.APPROVED
    assert git(repo, "branch", "--show-current") == "anvil/task4"


async def test_manual_test_write_after_qa_limit_uses_gates_without_another_agent(repo: Path):
    replies = (
        happy_replies()[:3]
        + [
            Reply(
                "编写测试", action=write("tests/test_feature.py", "def test_empty():\n    pass\n")
            )
        ]
        * 3
    )
    task = engine(repo, FakeAdapter(replies))
    assert (await task.run()).stage == TaskStage.PAUSED
    assert "QA write failed" in task.state.pause_reason
    write("tests/test_feature.py", GOOD_TEST)(repo)
    fake = FakeAdapter([Reply("需求终审", "FINAL_APPROVED")])
    assert (await engine(repo, fake).resume()).stage == TaskStage.APPROVED
    assert len(fake.calls) == 1
    assert "wip(human): manual intervention" in git(repo, "log", "--format=%s")


async def test_all_task_tests_include_files_created_during_development(repo: Path):
    def dev(root):
        write("app.py", GOOD_CODE)(root)
        write("tests/test_dev_added.py", OTHER_TEST)(root)

    replies = happy_replies()
    replies[1].action = dev
    task = engine(repo, FakeAdapter(replies))
    assert (await task.run()).stage == TaskStage.APPROVED
    unit = next(r for r in audits(repo) if r["summary"].startswith("unit_tests:"))
    assert "tests/test_dev_added.py" in unit["summary"]
    assert "tests/test_feature.py" in unit["summary"]


async def test_qa_verify_excludes_existing_tests_modified_only_during_development(repo: Path):
    existing = "tests/test_stage_existing.py"
    write(existing, "def test_existing():\n    assert 3 + 3 == 6\n")(repo)
    git(repo, "add", existing)
    git(repo, "commit", "-m", "existing test baseline")

    def dev(root):
        write("app.py", GOOD_CODE)(root)
        write(existing, "def test_existing():\n    assert 4 + 4 == 8\n")(root)
        reference = root / "tests/test_reference.py"
        reference.write_text(reference.read_text() + "\n# Touched during development\n")
        write("tests/test_dev_added.py", OTHER_TEST)(root)
        # Older checkpoints can retain historical test targets.
        task._progress.test_files = [existing, "tests/test_reference.py", "tests/test_feature.py"]

    replies = happy_replies()
    replies[1].action = dev
    cfg = config()
    cfg.project.regression_test_cmd += f" {existing}"
    task = engine(repo, FakeAdapter(replies), cfg)
    assert (await task.run()).stage == TaskStage.APPROVED
    records = audits(repo)
    units = [r for r in records if r["summary"].startswith("unit_tests:")]
    expected = ["tests/test_feature.py", "tests/test_dev_added.py"]
    assert [unit["summary"] for unit in units] == ["unit_tests: " + task._test_command(expected)]
    assert task._progress.test_files == expected
    assert existing not in units[0]["summary"]
    assert "tests/test_reference.py" not in units[0]["summary"]
    regressions = [r for r in records if r["summary"].startswith("regression:")]
    assert len(regressions) == 1
    assert "tests/test_reference.py" in regressions[0]["summary"]
    assert existing in regressions[0]["summary"]
    assert regressions[0]["exit_code"] == 0


async def test_qa_verify_deduplicates_archived_added_and_untracked_tests_in_order(tmp_path: Path):
    task = engine(tmp_path, FakeAdapter([]))
    task.state.stage = TaskStage.QA_VERIFY
    task.state.base_commit = "baseline"
    task._progress.scenario_files = {
        "r1:1": ["tests/test_existing.py", "tests/test_feature.py", "notes.txt"],
        "r2:1": ["tests/test_boundary.py", "tests/test_feature.py"],
    }
    task._progress.test_files = ["tests/test_reference.py"]
    task.git = Mock(
        _revision=Mock(return_value="baseline"),
        _git=AsyncMock(return_value="tests/test_dev_added.py\0tests/test_feature.py\0app.py\0"),
        _untracked_paths=AsyncMock(
            return_value=["tests/test_dev_added.py", "tests/test_untracked.py", "notes.txt"]
        ),
    )
    expected = [
        "tests/test_existing.py",
        "tests/test_feature.py",
        "tests/test_boundary.py",
        "tests/test_dev_added.py",
        "tests/test_untracked.py",
    ]
    for path in expected:
        write(path, GOOD_TEST)(tmp_path)
    task._command = AsyncMock(
        return_value=ProcessResult(exit_code=0, stdout="passed", stderr="", duration_sec=0.0)
    )
    await task._qa_verify()
    assert task.state.stage == TaskStage.REGRESSION_GATE
    assert task._progress.test_files == expected
    task._command.assert_awaited_once_with(task._test_command(expected), "unit_tests")
    task.git._git.assert_awaited_once_with(
        "diff", "--name-only", "--diff-filter=A", "--no-renames", "-z", "baseline", "--"
    )
    task.git._untracked_paths.assert_awaited_once_with()


@pytest.mark.parametrize("missing", [False, True])
async def test_qa_verify_pauses_for_missing_or_empty_targets(tmp_path: Path, missing: bool):
    task = engine(tmp_path, FakeAdapter([]))
    task.state.stage = TaskStage.QA_VERIFY
    task.state.base_commit = "baseline"
    task._progress.scenario_files = {"r1:1": ["tests/test_missing.py"]} if missing else {}
    task._progress.test_files = ["tests/test_reference.py"]
    task.git = Mock(
        _revision=Mock(return_value="baseline"),
        _git=AsyncMock(return_value=""),
        _untracked_paths=AsyncMock(return_value=[]),
    )
    task._command = AsyncMock()
    assert (await task._drive()).stage == TaskStage.PAUSED
    assert task._progress.test_files == (["tests/test_missing.py"] if missing else [])
    expected_reason = "Task test files are missing" if missing else "No task tests available"
    assert expected_reason in task.state.pause_reason
    task._command.assert_not_awaited()

"""Shared data contracts for configuration, protocol messages, and task storage."""

from enum import Enum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", validate_default=True, allow_inf_nan=False)


class TaskStage(str, Enum):
    INIT = "INIT"
    PREFLIGHT = "PREFLIGHT"
    ANALYZE = "ANALYZE"
    WAIT_APPROVAL = "WAIT_APPROVAL"
    DEVELOP = "DEVELOP"
    REPLAN = "REPLAN"
    BUILD_GATE = "BUILD_GATE"
    QA_PLAN = "QA_PLAN"
    QA_WRITE = "QA_WRITE"
    QA_VERIFY = "QA_VERIFY"
    DEV_FIX = "DEV_FIX"
    ARBITRATE = "ARBITRATE"
    REGRESSION_GATE = "REGRESSION_GATE"
    FINAL_REVIEW = "FINAL_REVIEW"
    PAUSED = "PAUSED"
    APPROVED = "APPROVED"
    ABORTED = "ABORTED"


class TestTargetFormat(str, Enum):
    PATHS = "paths"
    JAVA_CLASS_NAMES = "java_class_names"
    GO_PACKAGES = "go_packages"
    ALL = "all"


class RoleConfig(_Model):
    engine: Literal["codex", "agy", "claude", "aider"]
    model: str = "default"
    escalate_engine: str | None = None
    escalate_model: str | None = None
    extra_args: list[str] = Field(default_factory=list)
    # None keeps existing arguments; [] explicitly sends no escalation arguments.
    escalate_extra_args: list[str] | None = None


class ExecutionConfig(_Model):
    global_max_workers: int = Field(default=6, gt=0)
    max_workers_per_project: int = Field(default=3, gt=0)
    max_concurrent_builds: int = Field(default=2, gt=0)
    first_token_timeout_sec: int = Field(default=45, gt=0)
    task_timeout_sec: int = Field(default=600, gt=0)
    max_dev_fix_rounds: int = Field(default=3, ge=0)
    max_replan_rounds: int = Field(default=2, ge=0)
    max_regression_fix_rounds: int = Field(default=2, ge=0)
    max_final_review_rounds: int = Field(default=2, ge=0)
    max_cost_usd_per_task: float = Field(default=10.0, gt=0)
    max_invocations_per_task: int = Field(default=40, gt=0)


def _default_roles() -> dict[str, RoleConfig]:
    return {
        "analyst": RoleConfig(engine="agy"),
        "developer": RoleConfig(engine="codex", escalate_engine="agy", escalate_model="default"),
        "qa_planner": RoleConfig(engine="agy"),
        "qa_executor": RoleConfig(engine="codex"),
    }


class GlobalConfig(_Model):
    execution: ExecutionConfig = Field(default_factory=ExecutionConfig)
    default_roles: dict[str, RoleConfig] = Field(default_factory=_default_roles)


class ProjectConfig(_Model):
    test_file_patterns: list[str]
    reference_test_files: list[str]
    build_cmd: str = Field(min_length=1, pattern=r"\S")
    unit_test_cmd: str = Field(min_length=1, pattern=r"\S")
    test_target_format: TestTargetFormat = TestTargetFormat.PATHS
    regression_test_cmd: str | None = None
    baseline_check_enabled: bool = True
    worktree_shared_dirs: list[str] = Field(default_factory=list)
    worktree_copy_files: list[str] = Field(default_factory=list)
    diff_ignore_patterns: list[str] = Field(
        default_factory=lambda: ["*.lock", "package-lock.json", "*.min.js", "**/generated/**"]
    )
    roles: dict[str, RoleConfig] = Field(default_factory=dict)


class MergedConfig(_Model):
    execution: ExecutionConfig
    roles: dict[str, RoleConfig]
    project: ProjectConfig


class StepSpec(_Model):
    id: int = Field(gt=0)
    parallel: bool = False
    body: str


class EscapeSignal(_Model):
    kind: Literal["REPLAN_NEEDED", "SPEC_CONFLICT", "DISPUTE_TEST", "FINAL_APPROVED"]
    content: str


class TaskState(_Model):
    task_id: str = Field(min_length=1)
    stage: TaskStage
    original_branch: str | None = None
    task_branch: str | None = None
    base_commit: str | None = None
    last_safe_commit: str | None = None
    current_round: int = Field(default=1, ge=1)
    current_step_index: int = Field(default=0, ge=0)
    dev_fix_rounds: int = Field(default=0, ge=0)
    replan_rounds: int = Field(default=0, ge=0)
    regression_fix_rounds: int = Field(default=0, ge=0)
    final_review_rounds: int = Field(default=0, ge=0)
    disputed_scenarios: list[int] = Field(default_factory=list)
    deviation_notes: list[str] = Field(default_factory=list)
    total_cost_usd: float = Field(default=0.0, ge=0)
    total_tokens: int = Field(default=0, ge=0)
    total_invocations: int = Field(default=0, ge=0)
    pause_reason: str | None = None
    spec_sha256: str | None = None
    prompts_sha256: str | None = None


class AuditRecord(_Model):
    timestamp: str
    task_id: str
    stage: str
    role: str
    engine: str
    model: str
    exit_code: int
    duration_sec: float = Field(ge=0)
    cost_usd: float | None = Field(default=None, ge=0)
    tokens: int | None = Field(default=None, ge=0)
    summary: str = ""


_WINDOWS_DEVICE_NAMES = frozenset(
    {"CON", "PRN", "AUX", "NUL"}
    | {f"{prefix}{number}" for prefix in ("COM", "LPT") for number in range(1, 10)}
)


def validate_project_id(value: str) -> str:
    """Validate a cross-platform, whitespace-free single-segment project identifier."""
    if (
        not isinstance(value, str)
        or not value
        or any(char.isspace() for char in value)
        or value in {".", ".."}
        or value.rstrip(" .") != value
        or any(char in value for char in '/\\:<>"|?*')
        or any(ord(char) < 32 for char in value)
        or value.split(".")[0].upper() in _WINDOWS_DEVICE_NAMES
    ):
        raise ValueError(
            f"Invalid project_id {value!r}: must be a non-empty identifier without "
            "whitespace, path separators, control/illegal filename characters, "
            "trailing dots, or reserved Windows device names"
        )
    return value


class ProjectEntry(_Model):
    project_id: str
    path: str
    registered_at: str

    @field_validator("project_id")
    @classmethod
    def _validate_project_id(cls, value: str) -> str:
        return validate_project_id(value)


class ProjectRegistryData(_Model):
    projects: dict[str, ProjectEntry] = Field(default_factory=dict)


QueueStatus = Literal["PENDING", "RUNNING", "DONE", "PAUSED", "FAILED"]


class QueueItem(_Model):
    task_id: str = Field(min_length=1)
    enqueued_at: str
    status: QueueStatus = "PENDING"


class TaskQueueData(_Model):
    items: list[QueueItem] = Field(default_factory=list)

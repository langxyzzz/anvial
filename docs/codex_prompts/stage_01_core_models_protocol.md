# Stage 1 Codex 开发提示词：核心数据模型、两级配置、围栏协议解析器与持久化底座

## 背景与目标
你正在开发 **Anvil**（多 Agent 闭环研发编排工作台，详见 `docs/architecture.md`）。本阶段（Stage 1）需完成整个系统的基础数据契约、配置合并、围栏协议解析器与原子持久化/项目文件锁底座，确保后续所有模块基于强类型模型运行。

## 涉及文件（全部新建）
1. `src/anvil/models.py`
2. `src/anvil/config.py`
3. `src/anvil/protocol.py`
4. `src/anvil/storage.py`
5. `tests/test_stage1_core.py`

## 具体实现要求

### 1. `src/anvil/models.py`（Pydantic v2 强类型模型）
定义以下核心模型与枚举：
* `TaskStage(str, Enum)`: `INIT`, `PREFLIGHT`, `ANALYZE`, `WAIT_APPROVAL`, `DEVELOP`, `REPLAN`, `BUILD_GATE`, `QA_PLAN`, `QA_WRITE`, `QA_VERIFY`, `DEV_FIX`, `ARBITRATE`, `REGRESSION_GATE`, `FINAL_REVIEW`, `PAUSED`, `APPROVED`, `ABORTED`
* `TestTargetFormat(str, Enum)`: `PATHS = "paths"`, `JAVA_CLASS_NAMES = "java_class_names"`, `GO_PACKAGES = "go_packages"`, `ALL = "all"`
* `RoleConfig(BaseModel)`: `engine: Literal["codex", "agy", "claude", "aider"]`, `model: str = "default"`, `escalate_engine: str | None = None`, `escalate_model: str | None = None`, `extra_args: list[str] = Field(default_factory=list)`
* `ExecutionConfig(BaseModel)`: `global_max_workers: int = 6`, `max_workers_per_project: int = 3`, `max_concurrent_builds: int = 2`, `first_token_timeout_sec: int = 45`, `task_timeout_sec: int = 600`, `max_dev_fix_rounds: int = 3`, `max_replan_rounds: int = 2`, `max_regression_fix_rounds: int = 2`, `max_final_review_rounds: int = 2`, `max_cost_usd_per_task: float = 10.0`, `max_invocations_per_task: int = 40`
* `GlobalConfig(BaseModel)`: `execution: ExecutionConfig`, `default_roles: dict[str, RoleConfig]`（默认配置 `analyst`/`qa_planner` 用 `agy`，`developer`/`qa_executor` 用 `codex`）
* `ProjectConfig(BaseModel)`: `test_file_patterns: list[str]`, `reference_test_files: list[str]`, `build_cmd: str`, `unit_test_cmd: str`, `test_target_format: TestTargetFormat = TestTargetFormat.PATHS`, `regression_test_cmd: str | None = None`, `baseline_check_enabled: bool = True`, `worktree_shared_dirs: list[str] = []`, `worktree_copy_files: list[str] = []`, `diff_ignore_patterns: list[str] = [...]`, `roles: dict[str, RoleConfig] = {}`（项目级角色覆盖）
* `MergedConfig(BaseModel)`: 合并后的运行时配置（含 `execution`, `roles`, `project`）
* `StepSpec(BaseModel)`: `id: int`, `parallel: bool = False`, `body: str`
* `EscapeSignal(BaseModel)`: `kind: Literal["REPLAN_NEEDED", "SPEC_CONFLICT", "DISPUTE_TEST", "FINAL_APPROVED"]`, `content: str`
* `TaskState(BaseModel)`: `task_id: str`, `stage: TaskStage`, `original_branch: str | None`, `task_branch: str | None`, `base_commit: str | None`, `last_safe_commit: str | None`, `current_round: int = 1`, `current_step_index: int = 0`, `dev_fix_rounds: int = 0`, `replan_rounds: int = 0`, `regression_fix_rounds: int = 0`, `final_review_rounds: int = 0`, `disputed_scenarios: list[int] = Field(default_factory=list)`, `deviation_notes: list[str] = Field(default_factory=list)`, `total_cost_usd: float = 0.0`, `total_invocations: int = 0`, `pause_reason: str | None = None`, `spec_sha256: str | None = None`, `prompts_sha256: str | None = None`
* `AuditRecord(BaseModel)`: `timestamp: str`, `task_id: str`, `stage: str`, `role: str`, `engine: str`, `model: str`, `exit_code: int`, `duration_sec: float`, `cost_usd: float | None = None`, `tokens: int | None = None`, `summary: str = ""`

### 2. `src/anvil/config.py`（两级配置深合并）
* 实现 `deep_merge(base: dict, override: dict) -> dict`（字典递归合并，列表和标量直接覆盖）。
* 实现 `load_merged_config(project_root: Path, global_config_path: Path | None = None, cli_overrides: dict | None = None) -> MergedConfig`：
  * 默认读取 `~/.anvil/global_config.yaml`（不存在时回退代码内置默认值）与 `<project_root>/.pipeline/project_config.yaml`。
  * 校验非法配置时抛出清晰异常（`ConfigError`）。
* 提供 `init_default_project_config(project_root: Path) -> Path` 生成带注释的 `.pipeline/project_config.yaml` 模板。

### 3. `src/anvil/protocol.py`（防冲突围栏解析器）
* 实现 `strip_fenced_code_blocks(text: str) -> str` 或行级状态机扫描：解析围栏标记时**必须完全忽略 Markdown 代码块（`` ``` `` 或 `~~~`）内部的伪标记**。
* 实现 `parse_steps(markdown: str) -> list[StepSpec]`：
  * 解析 `<!-- ANVIL:STEP id=1 parallel=false -->` 到 `<!-- ANVIL:END_STEP -->` 之间的内容。
  * 严格校验：列表不可为空、`id` 不可重复、每个 `STEP` 必须有对应 `END_STEP`、正文不可为空；违规抛出 `ProtocolParseError` 并附带具体原因（供上游重试修复）。
* 实现 `extract_spec_block(text: str) -> str | None`：提取 `<!-- ANVIL:SPEC -->` ... `<!-- ANVIL:END_SPEC -->`。
* 实现 `extract_escape_signal(text: str) -> EscapeSignal | None`：识别 `<!-- ANVIL:REPLAN_NEEDED -->`、`<!-- ANVIL:SPEC_CONFLICT -->`、`DISPUTE_TEST`、`FINAL_APPROVED`（同样忽略代码块内部）。
* 实现 `extract_deviation_note(text: str) -> str | None`：提取 `<!-- ANVIL:DEVIATION -->` ... `<!-- ANVIL:END_DEVIATION -->`（如无则返回 `None`）。

### 4. `src/anvil/storage.py`（原子落盘与项目文件锁）
* 实现 `atomic_write_text(path: Path, content: str) -> None`：在同目录写入临时文件，调用 `flush()` + `os.fsync()` 后用 `os.replace()` 原子替换，兼容 Windows。
* 实现 `sha256_text(text: str) -> str`。
* 实现 `ProjectLock`（封装 `filelock.FileLock` 对 `<project_root>/.pipeline/.lock` 加排他锁，支持 `timeout=0` 快速失败并提示锁被占用）。
* 实现 `TaskStore(project_root: Path, task_id: str)`：
  * 管理目录：`.pipeline/tasks/<task_id>/`、`state.json`、`audit.jsonl`、`01_req_spec.md`、`rounds/r<N>/02_dev_prompts.md` 等。
  * 提供 `save_state(state)`、`load_state() -> TaskState`、`append_audit(record)`、`write_spec(content)`、`write_round_artifact(round_num, filename, content)`、`read_round_artifact(round_num, filename)`。

## 验收标准
编写 `tests/test_stage1_core.py`，覆盖：
1. 三级配置深合并、缺失全局配置自动回退、非法配置报错；
2. 围栏解析器正常解析、**忽略 Markdown 代码块内伪标记**、缺少 `END_STEP`/重复 ID/空内容抛 `ProtocolParseError`、逃生信号与 `SPEC` 提取；
3. `atomic_write_text`、`TaskStore` 读写与 `audit.jsonl` 追加、`ProjectLock` 互斥加锁失败测试。

完成后运行：
```powershell
uv run pytest tests/test_stage1_core.py -v
```
确保 100% 通过且无 ruff 严重警告，仅修改本阶段涉及文件。

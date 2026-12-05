# Stage 4 Codex 开发提示词：六阶段双闭环状态机、三级遇阻重规划与崩溃恢复

## 背景与目标
本阶段（Stage 4）实现 Anvil 的核心大脑：系统 Prompt 模板库与确定性六阶段双闭环状态机 `TaskEngine`。必须完整落地 `docs/architecture.md` 中的所有护栏：独立任务分支、基线编译门禁、只读零落盘、人工卡点、跨步 `deviation_note` 传递、三级遇阻响应（`REPLAN_NEEDED` 增量重规划 / `SPEC_CONFLICT` 挂起）、测试编写与确定性执行分离、Glob 双向防篡改、空壳测试静态防线、`DISPUTE_TEST` 仲裁、存量回归门禁、单任务费用/次数熔断及崩溃/人工介入恢复。

## 涉及文件（全部新建）
1. `src/anvil/prompts.py`
2. `src/anvil/engine.py`
3. `tests/test_stage4_engine.py`

## 具体实现要求

### 1. `src/anvil/prompts.py`（角色 Prompt 模板）
提供纯函数生成各阶段自包含 Prompt（中文指令为主，结构清晰）：
* `build_analyst_slice_prompt(spec_md: str, parse_error: str | None = None) -> str`：要求按粗粒度功能纵切（优先 1~3 步，严禁按 DTO/Enum/Service 机械横切），严格输出 `<!-- ANVIL:STEP id=N parallel=false --> ... <!-- ANVIL:END_STEP -->` 到 stdout，严禁修改任何文件。
* `build_analyst_replan_prompt(spec_md: str, completed_diff_stat: str, blocker_detail: str, remaining_steps_md: str) -> str`：只重排剩余未完成步骤；若判定属于业务需求矛盾，输出 `<!-- ANVIL:SPEC_CONFLICT -->` 及 2 个备选方案。
* `build_dev_step_prompt(spec_md: str, step: StepSpec, prev_diff_stat: str, prev_files: list[str], prev_deviations: list[str]) -> str`：说明当前切片、前序变更摘要、允许局部微调并输出 `<!-- ANVIL:DEVIATION -->`，技术受阻输出 `<!-- ANVIL:REPLAN_NEEDED -->`，业务规格冲突输出 `<!-- ANVIL:SPEC_CONFLICT -->`。
* `build_build_fix_prompt(spec_md: str, build_error_tail: str) -> str`：截断报错栈（如最后 150 行）交由 `developer` 修复编译。
* `build_qa_plan_prompt(spec_md: str, diff_stat: str, changed_files: list[str]) -> str`：要求优先设计 Mock 隔离单测，输出 2~4 个测试场景围栏步骤至 stdout。
* `build_qa_write_prompt(spec_md: str, scenario: StepSpec, reference_tests_content: str, prev_error: str | None = None) -> str`：注入黄金单测范例，严禁修改业务文件、严禁写 skip/空壳断言。
* `build_dev_bugfix_prompt(spec_md: str, test_failure_output: str, allow_dispute: bool) -> str`：严禁修改测试文件；当 `allow_dispute=True` 时说明可提出 `DISPUTE_TEST`（并附理由）。
* `build_arbitrate_prompt(spec_md: str, test_failure_output: str, dispute_reason: str) -> str`：要求输出明确裁决 `VERDICT: FIX_CODE` 或 `VERDICT: FIX_TEST`。
* `build_final_review_prompt(spec_md: str, diff_stat: str, changed_files: list[str], test_summary: str) -> str`：要求核对需求覆盖度并抽检新增测试有效性；通过输出 `FINAL_APPROVED`，有遗漏则输出补充 `<!-- ANVIL:STEP ... -->`。

### 2. `src/anvil/engine.py`（`TaskEngine` 状态机）
实现 `TaskEngine(project_root: Path, task_id: str, config: MergedConfig, event_bus: EventBus | None = None, adapter_factory: Callable[[str], BaseCliAdapter] | None = None, approval_callback: Callable[[Path], Awaitable[bool]] | None = None)`：
* **全局调用包装 `_invoke_role(...)`**：
  * 调用前检查预算熔断：`state.total_cost_usd >= max_cost_usd_per_task` 或 `state.total_invocations >= max_invocations_per_task`，触发则置 `PAUSED` 并持久化。
  * 根据 `round_num >= 2` 自动切换 `escalate_engine` / `escalate_model`（若已配置）。
  * 调用完成后更新 `total_invocations`、`total_cost_usd`、写入 `audit.jsonl` 并通过 `EventBus` 发射事件。
* **完整流转实现**：
  * **Stage 0 (`PREFLIGHT`)**：获取 `ProjectLock` → `ensure_git_exclude` → 检查 `is_clean()`（不干净直接报错）→ 记录 `original_branch` & `base_commit` → 切出 `anvil/<task_id>` → 若 `baseline_check_enabled` 则运行 `build_cmd` 验证基线健康。
  * **Stage 1 (`ANALYZE` + `WAIT_APPROVAL`)**：调用 `analyst`（`READ_ONLY`）→ 零变更校验 → `parse_steps`（失败自动重试最多 2 次）→ 原子写入 `rounds/rN/02_dev_prompts.md` → 触发人工卡点（`approval_callback` 若返回 `False` 则置 `PAUSED` 退出，放行时重新读取并 `parse_steps` 校验格式）。
  * **Stage 2 (`DEVELOP` + `REPLAN` + `BUILD_GATE`)**：
    * 按序遍历切片：注入前序 `diff_stat`、`changed_files` 与 `deviation_notes`。
    * 检查逃生信号：
      * `SPEC_CONFLICT` → 回滚当前半成品至 `last_safe_commit`，置 `PAUSED`（附冲突内容）。
      * `REPLAN_NEEDED` → 回滚当前半成品至 `last_safe_commit`；若 `replan_rounds < max_replan_rounds`，递增计数并唤起 `analyst` 增量重规划剩余步骤（若 `analyst` 返回 `SPEC_CONFLICT` 则 `PAUSED`），否则超限 `PAUSED`。
    * 正常完成则提取 `deviation_note`，执行 `commit_wip(f"wip(dev): r{r} step {step.id}")` 更新 `last_safe_commit`。
    * 全部切片完成后跑 `build_cmd`（编译门禁）；失败则打回 `developer` 修复（上限 `max_dev_fix_rounds`，第 2 轮起升档），超限 `PAUSED`。
  * **Stage 3 (`QA_PLAN`)**：调用 `qa_planner`（`READ_ONLY`）→ 零变更校验 → 解析测试场景并落盘 `03_test_prompts.md`。
  * **Stage 4A (`QA_WRITE`)**：逐场景调用 `qa_executor`（`WORKSPACE_WRITE`）→ **业务文件防篡改检测**（违规立即判失败、`restore_paths` 还原清理并重试，最多 2 次）→ **空壳测试防线**（命中违规还原并打回重写，最多 2 次）→ 编译检查（失败自修最多 2 次）→ `commit_wip(f"wip(test): scenario {s.id}")` 更新 `last_safe_commit`。
  * **Stage 4B (`QA_VERIFY` ↔ `DEV_FIX` ↔ `ARBITRATE`)**：
    * 编排器直接运行 `unit_test_cmd`（用 `format_test_targets` 格式化本任务所有测试文件）。
    * 若失败且 `dev_fix_rounds < max_dev_fix_rounds`：调用 `developer` 修复 → **测试文件防篡改检测**（违规判失败并 `restore_paths` 还原重试）→ 检查是否提出 `DISPUTE_TEST`（且该场景尚未仲裁过）：若提出则调用 `analyst` 仲裁，裁定 `FIX_TEST` 则回 4A 重写该测试，裁定 `FIX_CODE` 则记入 `disputed_scenarios` 禁止再争辩并继续修复 → 过编译门禁后 `commit_wip` 并回到 4B 重跑全部新单测。
  * **Stage 5 (`REGRESSION_GATE`)**：若配置了 `regression_test_cmd`，由编排器直接运行；失败则进入 `DEV_FIX`（独立计数 `regression_fix_rounds <= max_regression_fix_rounds`），修完过编译和 4B 后再回阶段 5。
  * **Stage 6 (`FINAL_REVIEW`)**：调用 `analyst`（`READ_ONLY`）→ 零变更校验 → 若含 `FINAL_APPROVED` 则置 `APPROVED`；否则若 `final_review_rounds < max_final_review_rounds`，递增轮次 `current_round += 1`、解析补充切片落盘至 `rounds/r(N+1)/02_dev_prompts.md` 回流阶段 2，超限 `PAUSED`。
* **崩溃与人工介入恢复 `resume()`**：
  * 若存在未提交改动且当前处于 `PAUSED`，自动提交为 `wip(human): manual intervention` 并更新 `last_safe_commit`。
  * 若处于非 `PAUSED` 的意外崩溃中断状态，先 `reset_hard_and_clean(state.last_safe_commit)` 清理脏工作区，再从 `state.stage` 幂等续跑。

## 验收标准
编写 `tests/test_stage4_engine.py`，使用 **FakeAdapter + 真实临时 Git 仓库 + 简单 Python 目标脚本/pytest 命令**，完整覆盖：
1. **端到端 Happy Path**：Stage 0 → 1 → 2 → 3 → 4A → 4B → 5 → 6 → `APPROVED`；
2. **双向防篡改测试**：`qa_executor` 偷偷改业务文件被拦截还原并判失败；`developer` 修复期偷偷改测试文件被拦截还原；
3. **三级遇阻重规划**：Step 2 输出 `<!-- ANVIL:REPLAN_NEEDED -->`，验证 Step 1 成果保留、仅重排剩余步骤并成功跑完；输出 `<!-- ANVIL:SPEC_CONFLICT -->` 正确 `PAUSED`；
4. **费用/次数熔断**与**人工修改后 `resume()` 提交 `wip(human)` 续跑**。

完成后运行：
```powershell
uv run pytest tests/test_stage4_engine.py -v
```
确保 100% 通过。

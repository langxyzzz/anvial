# Stage 5 Codex 开发提示词：Typer CLI 入口、`anvil chat` 与 `/anvil-handoff` 交接模板

## 背景与目标
本阶段（Stage 5）完成 Anvil Phase 1 的用户交互层与完整收尾：基于 Typer + Rich 的命令行工具（`anvil doctor`、`anvil init`、`anvil chat`、`anvil run`、`anvil resume`、`anvil status`、`anvil abort`、`anvil finish --squash`），以及供外部原生 Codex / AGY 会话使用的 `/anvil-handoff` Skill 交接模板。

## 涉及文件（全部新建）
1. `src/anvil/cli.py`
2. `templates/anvil-handoff.md`
3. `tests/test_stage5_cli.py`

## 具体实现要求

### 1. `src/anvil/cli.py`（Typer + Rich CLI）
注册 `app = typer.Typer(name="anvil", help="Anvil — 多 Agent 闭环研发编排工作台")` 并实现以下命令：
* `anvil doctor [--live]`：运行 `run_doctor(check_live_cli=live)`，用 Rich Table 展示每项检查状态（`PASS` / `WARN` / `FAIL`），核心项失败时以非零码退出。
* `anvil init-project [--path .]`：初始化 `.pipeline/project_config.yaml` 默认配置并将 `.pipeline/` 写入 `.git/info/exclude`。
* `anvil new <task_id> [--spec-file PATH | --from-clipboard | --spec TEXT]`：
  * 创建工单目录 `.pipeline/tasks/<task_id>/`，写入冻结的 `01_req_spec.md`（若输入文本包含 `<!-- ANVIL:SPEC -->` 围栏则自动提取正文，否则直接写入），初始化 `state.json` 为 `INIT` 状态。
  * `--from-clipboard` 支持 Windows/macOS/Linux（Windows 可用 `tkinter` 或 `powershell Get-Clipboard` 读取，不强制额外重依赖）。
* `anvil chat [--project .] [--engine codex|agy] [--task-id ID]`：
  * 启动只读多轮交互终端循环，引导用户与选定引擎（`AgentMode.READ_ONLY`）自由对话确认需求（在内存中维护对话历史摘要传给无状态短进程，或交互透传）。
  * 用户输入 `/start` 时，让 Agent 将全部已确认需求整理为 `<!-- ANVIL:SPEC --> ... <!-- ANVIL:END_SPEC -->`，**由 `anvil chat` 外壳解析并原子写入 `01_req_spec.md`**，询问用户是否立即启动 `anvil run <task_id>`。
  * 用户输入 `/quit` 或 `/exit` 安全退出，不改动任何业务文件。
* `anvil run <task_id> [--project .] [--auto-approve]`：
  * 挂载 Rich 终端日志订阅 `EventBus`，驱动 `TaskEngine.run()`。
  * 在阶段 1 人工卡点：若未传 `--auto-approve`，打印 `02_dev_prompts.md` 路径提示用户在 IDE 中微调，输入 `y` 放行（重新校验格式，校验失败提示错误并允许修改后重试）或 `n` 挂起退出。
* `anvil resume <task_id> [--project .] [--auto-approve]`：调用 `TaskEngine.resume()` 从挂起或崩溃点恢复（自动把用户手动改动提交为 `wip(human)`）。
* `anvil status [task_id] [--project .]`：以 Rich Table 展示当前项目所有工单（或指定工单）的 `stage`、当前轮次/步数、累计调用次数、累计费用、以及 `pause_reason`。
* `anvil abort <task_id> [--project .] [--yes]`：二次确认后调用 `GitOps.abort_task` 恢复原分支并标记状态为 `ABORTED`（保留 `.pipeline/tasks/<task_id>` 审计日志）。
* `anvil finish <task_id> [--project .] [--squash/--no-squash] [--message TEXT]`：
  * 校验任务已处于 `APPROVED` 状态；默认 `--squash` 调用 `GitOps.finish_squash` 压缩所有 `wip(...)` 为单条整洁 Commit，并打印后续提 PR / 合并提示。

### 2. `templates/anvil-handoff.md`（外部原生 Codex / AGY 会话交接 Skill 模板）
编写一份开箱即用的 Skill / Prompt 模板文件，说明：
* 当用户在原生 Codex / AGY 会话里聊完需求并输入 `/anvil-handoff` 时：
  1. 总结并冻结本次对话最终拍板的业务目标、边界条件、非目标与验收标准（剔除已被推翻的讨论废案）；
  2. 若当前会话有写权限：自动生成 `task_YYYYMMDD_HHMM` 并写入 `.pipeline/tasks/<task_id>/01_req_spec.md`，提示用户运行 `anvil run <task_id>`；
  3. 若当前会话为纯只读模式：直接输出 `<!-- ANVIL:SPEC --> ... <!-- ANVIL:END_SPEC -->` 块，提示用户复制后运行 `anvil new <task_id> --from-clipboard && anvil run <task_id>`。

## 验收标准
编写 `tests/test_stage5_cli.py`，使用 `typer.testing.CliRunner` 覆盖：
1. `anvil init-project`、`anvil new --spec-file`、`anvil status`、`anvil doctor`；
2. 结合 Mock `TaskEngine` 测试 `anvil run --auto-approve`、`anvil resume`、`anvil abort --yes`、`anvil finish --squash`；
3. 验证 `templates/anvil-handoff.md` 包含核心围栏标记与交接指令。

完成后运行全量测试：
```powershell
uv run pytest -v
```
确保 Stage 1 ~ Stage 5 全部测试 100% 通过。

# Anvil

**Anvil** 是面向中大型存量代码库的本地多项目、多 Agent 确定性研发流水线与任务编排引擎（一期主力支持 **Codex CLI** 与 **Antigravity CLI (`agy`)**）。

## 文档索引

* 架构设计文档：[docs/architecture.md](docs/architecture.md)
* Phase 1 分阶段 Codex 开发提示词：[docs/codex_prompts/](docs/codex_prompts/)
  * [Stage 1：核心数据模型、配置、围栏协议与持久化](docs/codex_prompts/stage_01_core_models_protocol.md)
  * [Stage 2：Git 隔离底座、双向防篡改与进程树执行器](docs/codex_prompts/stage_02_git_guards_process.md)
  * [Stage 3：Codex & AGY 双适配器、EventBus 与 anvil doctor](docs/codex_prompts/stage_03_adapters_doctor.md)
  * [Stage 4：六阶段双闭环状态机、三级遇阻重规划与崩溃恢复](docs/codex_prompts/stage_04_state_machine_engine.md)
  * [Stage 5：CLI 命令入口、anvil chat 与 /anvil-handoff 交接模板](docs/codex_prompts/stage_05_cli_chat_handoff.md)

## 本地开发环境初始化（uv）

```powershell
uv sync --extra dev
uv run pytest
```

## 引擎专用参数

`extra_args` 配置主引擎的 CLI 参数。`escalate_extra_args` 配置第二轮及后续调用的参数：
缺省或为 `null` 时沿用 `extra_args`；设置为 `[]` 时不传额外参数，适合切换到不同 CLI 的备用引擎。

例如，已通过 [MXC 兼容验证](https://learn.chatgpt.com/docs/windows/windows-sandbox)的 Windows 项目，
可以在 `.pipeline/project_config.yaml` 中分别配置 Codex 沙箱参数与 AGY 备用参数：

```yaml
roles:
  developer:
    engine: codex
    extra_args: ["-c", "windows.sandbox=mxc"]
    escalate_engine: agy
    escalate_extra_args: []
```

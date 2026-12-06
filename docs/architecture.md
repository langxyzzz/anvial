# Anvil — 多 Agent 闭环研发编排工作台架构设计文档

**文档版本**：v2.5（最终定稿：补齐开发中遇阻的三级分级响应与增量重规划机制）  
**目标定位**：面向中大型存量代码库的本地多项目、多 Agent 确定性研发流水线与任务编排引擎。

---

## 1. 设计背景与核心哲学

传统单 Agent 编程工具在处理复杂需求时，普遍面临**长上下文注意力稀释（Context Rot）**、**错误记忆污染**以及**测试作弊（为通过测试篡改业务代码或删改断言）**三大痛点。本系统采用以下四项核心工程原则：

* **大脑与手脚分离**：本工具仅作为确定性控制面（Orchestrator）负责状态流转、权限护栏、Git 隔离与并发调度，不重复造轮子，所有代码读写与终端执行全部路由至现成 CLI Agent（一期主力支持 **Codex CLI** 与 **Antigravity CLI (`agy`)**，二期可扩展 Claude Code、Aider）。
* **短生命周期无状态执行（One-shot Stateless Execution）**：放弃高复杂度的常驻 CLI 进程池与脆弱的 PTY 屏幕刮削，每个任务切片均以非交互模式拉起一次独立短生命周期 CLI 进程，执行完即退出。天然保证 100% 洁净上下文、零状态污染与精准退出判定；如需消除 MCP 冷启动耗时，通过独立常驻的本地 HTTP/SSE MCP Server 复用。
* **结构化围栏 Prompt 接力 + 轻量变更摘要**：Agent 之间不传递易出错的复杂嵌套 JSON，统一通过 `.pipeline/` 目录下的 Markdown 交接单，配合防冲突围栏标记传递自包含指令；同时在相邻开发切片间自动注入前序实际变更摘要（`git diff --stat` 与变更文件清单），缓解接口漂移。
* **双向物理防篡改 + 测试编写与执行分离 + 有界归因仲裁**：
  * 测试角色严禁修改业务文件，开发修复角色严禁修改测试文件，统一基于 **Glob 路径规则**（而非纯目录切分，兼容 Go/React 等测试与源码同目录项目）执行**篡改即判负（Fail-on-Tamper）**。
  * 测试用例一旦编写落盘，后续修复验证由编排器直接执行测试命令，不再重复唤起测试 Agent，杜绝“改弱断言凑通过”。
  * 测试失败时区分「测试自身错误 / 业务 Bug / 争议仲裁」，防止单向归因死循环。

---

## 2. 系统总体架构与存储拓扑

### 2.1 四层系统架构

1. **控制与配置层（Control Plane）**：负责全局配置与项目级配置的深合并（Deep Merge）及 Pydantic 强校验、项目注册表管理、CLI / Web 入口参数解析及角色-模型动态路由覆盖。
2. **多项目异步编排层（Orchestration Engine）**：由 `ProjectScheduler` 驱动，为每个活跃项目分配独立的 `asyncio.Task` 状态机与非阻塞人工审批锁（`asyncio.Event`），并通过内存 `EventBus` 对外广播实时流式日志、状态变更与审计事件。
3. **无状态 CLI 执行调度层（Execution Engine）**：由 `ExecutionManager` 统一管理全局并发配额（`global_max_workers`、`max_workers_per_project`）与全局构建/测试并发信号量（`max_concurrent_builds`），封装非交互 CLI 适配器、双超时看门狗、跨平台进程树强杀及单任务费用熔断。
4. **物理隔离与持久化底座（Storage & Isolation Base）**：基于本地文件系统（`.pipeline/`）承载分轮次交接单、断点状态、项目文件锁与审计日志；基于原生 Git 提供独立任务分支（`anvil/<task_id>`）、单步 WIP 存档点、并行 Worktree 隔离及双向防篡改校验。

### 2.2 全局与项目级目录结构

系统采用“全局控制中心 + 项目级数据面”分离设计，支持同时托管与并行开发多个独立 Git 仓库：

```text
~/.anvil/                              # 全局控制中心
├── global_config.yaml                 # 全局默认模型路由、并发配额、预算熔断、超时策略
├── projects_registry.json             # 已注册项目列表（project_id -> 绝对路径）
└── runtime_logs/                      # 全局调度审计日志

/path/to/project-A/                    # 独立项目数据面（自动写入 .git/info/exclude）
├── .pipeline/
│   ├── .lock                          # 项目级 OS 文件锁（含 PID，防止多实例并发破坏仓库）
│   ├── project_config.yaml            # 项目专属配置（Glob 边界、编译/回归命令、依赖复用）
│   └── tasks/
│       └── task_20261205_01/          # 单次需求工单目录
│           ├── state.json             # 断点状态（阶段、步数、基线分支/Commit、轮次/费用累计）
│           ├── audit.jsonl            # 每次调用与门禁的审计日志（耗时、退出码、可选 Token/费用）
│           ├── 01_req_spec.md         # 多轮对话确认后冻结的权威需求规格书（含边界条件与验收标准）
│           └── rounds/                # 按大闭环轮次归档（防回流覆盖历史）
│               └── r1/
│                   ├── 02_dev_prompts.md
│                   ├── 03_test_prompts.md
│                   ├── 04_fix_prompts.md
│                   └── 05_final_review.md
└── .pipeline_worktrees/               # 项目专属并行槽位（按需创建，任务结束或 abort 时清理）
    ├── slot_1/
    └── slot_2/
```

---

## 3. 核心业务流转：前端自由对齐 + 六阶段双闭环状态机

系统将研发过程清晰切分为**「前半段：交互式自由对话对齐」**与**「后半段：确定性六阶段双闭环流水线」**，两者通过冻结的需求规格书 **`01_req_spec.md`** 解耦：

* **入口 A（原生会话无缝交接，推荐）**：直接在平时习惯的 Codex / AGY 会话中像正常开发一样自由多轮聊需求、查代码、抠边界；全部确认后，输入轻量 Skill 命令 `/anvil-handoff`：
  * 普通会话模式：直接写入 `.pipeline/tasks/<task_id>/01_req_spec.md`（因 `.pipeline/` 已在 `.git/info/exclude` 中忽略，不会污染 `git status`）并触发 `anvil run <task_id>`；阶段 0 照常校验业务代码零改动。
  * 纯只读会话模式：输出 `<!-- ANVIL:SPEC --> ... <!-- ANVIL:END_SPEC -->` 文本块，通过 `anvil init --from-clipboard` 一键导入并启动。
* **入口 B（一体化交互终端）**：运行 `anvil chat <project>` 启动只读交互会话（底层基于 `codex --sandbox read-only` 或 `agy` 只读模式），聊透后输入 `/start` 输出 `<!-- ANVIL:SPEC -->` 块，**由 `anvil chat` 编排器外壳捕获并原子落盘**为 `01_req_spec.md` 后移交流水线。
* **防长对话污染原则**：多轮头脑风暴会话只负责沉淀干净的 `01_req_spec.md`（去除被推翻的废案）；随后由编排器在 **100% 洁净会话** 中执行阶段 1 切片（极简需求也支持在交接时同时生成 `02_dev_prompts.md` 跳过阶段 1）。
* **只读角色零落盘铁律**：流水线中所有只读角色（`analyst`、`qa_planner`、仲裁、终审）均禁用文件写权限，**绝不自行写磁盘**，统一将带围栏标记的产物输出至 `stdout`（或 Codex `-o` 临时输出路径），**由编排器解析校验后原子落盘**至 `.pipeline/`。

```mermaid
flowchart TD
    CHAT["前半段: 自由多轮需求对齐\n(原生 Codex/AGY 会话 或 anvil chat)\n不触发任何写代码与流水线"] -->|确认完成 /anvil-handoff\n冻结 01_req_spec.md| S0
    S0["阶段 0: 前置检查与基线门禁\n(文件锁/工作区洁净/切出 anvil 分支/基线编译)"] --> S1["阶段 1: 架构分析与切片\n(analyst 洁净只读 + 格式校验)"]
    S1 --> HITL{"人工卡点\n(微调 02_dev_prompts.md\n放行时重新校验格式)"}
    HITL -->|校验失败| HITL
    HITL -->|校验通过放行| S2["阶段 2: 切片开发与编译门禁\n(串行/Worktree并行 + 冲突降级)"]
    S2 -->|技术受阻 REPLAN_NEEDED <=2次| REPLAN["analyst 增量重规划\n(保留前序成果, 仅重排剩余切片)"]
    REPLAN -->|重排完成| S2
    REPLAN -->|需求矛盾 SPEC_CONFLICT| PAUSE
    S2 -->|重规划超限 或 SPEC_CONFLICT| PAUSE
    S2 -->|编译失败 <=3轮| S2
    S2 -->|编译超限| PAUSE["挂起等待人工介入\n(支持人工修完后 resume)"]
    S2 -->|编译通过| S3["阶段 3: 测试场景规划\n(qa_planner 只读 + 过滤 Diff)"]
    S3 --> S4A["阶段 4A: 只读测试编写\n(qa_executor 逐场景写单测 + 业务文件防篡改)"]
    S4A -->|篡改业务文件| TAMPER_QA["判作弊失败 + 还原清理\n(<=2次重试, 超限挂起)"]
    TAMPER_QA --> S4A
    S4A -->|测试自身编译失败 <=2次| S4A
    S4A -->|落盘 wip test commit| S4B["阶段 4B: 确定性测试执行\n(编排器直接运行 unit_test_cmd)"]
    S4B -->|全部通过| S5["阶段 5: 纯净全量验收与存量回归\n(编排器直接执行全量新单测 + 存量回归)"]
    S4B -->|断言失败 <=3轮| TRIAGE{"归因分流"}
    S4B -->|修复超限| PAUSE
    TRIAGE -->|业务 Bug| FIX["developer 修复业务代码\n(测试文件防篡改 + 编译门禁)"]
    FIX -->|篡改测试文件| TAMPER_DEV["判作弊失败 + 还原清理\n(<=2次重试, 超限挂起)"]
    TAMPER_DEV --> FIX
    FIX -->|编译通过| S4B
    TRIAGE -->|developer 提出 DISPUTE_TEST\n每场景限 1 次| ARB["analyst 只读仲裁\n(判定修业务或修测试)"]
    ARB -->|判定修测试| S4A
    ARB -->|判定修业务| FIX
    S5 -->|存量回归失败 <=2轮| FIX
    S5 -->|回归超限| PAUSE
    S5 -->|全部通过| S6["阶段 6: 需求对齐终审\n(analyst 终审模式 + 零变更校验)"]
    S6 -->|FINAL_APPROVED| DONE["交付就绪\n(提示用户 Squash 合并)"]
    S6 -->|有遗漏且大闭环 <=2轮| S2
    S6 -->|大闭环超限| PAUSE
```

### 各阶段职责与核心护栏

| 阶段 | 执行角色 | 核心动作与输入输出 | 关键护栏机制 |
| :--- | :--- | :--- | :--- |
| **0. 前置检查与基线门禁** | 编排器（无 Agent） | 获取 `.pipeline/.lock`；检查 `git status` 洁净；记录原分支与基线 Commit；切出 `anvil/<task_id>`；执行基线编译健康检查。 | 禁止污染用户当前分支；避免在原本就坏的基线上空耗 Token；支持 `anvil abort <task_id>` 一键回滚并恢复原分支。 |
| **1. 架构分析与切片** | `analyst`（洁净只读） | 读取冻结的 `01_req_spec.md`，在无历史聊天噪声的洁净上下文中检索代码库，按**粗粒度功能纵切（优先 1~3 步，严禁按 DTO/Enum/Service 等文件类型机械横切）**输出切片方案至 stdout，由编排器解析并原子落盘至 `rounds/rN/02_dev_prompts.md`；中小型需求支持**单切片快车道**。 | **零变更校验**：禁用写工具，结束时校验 `git status` 零改动。<br>**格式校验与重试**：解析失败自动打回重写（最多 2 次）。<br>**人工卡点**：人工微调后放行时再次校验格式，语法有误直接提示并保持挂起。 |
| **2. 切片开发与编译门禁** | `developer`（读写） | 遍历切片，每步注入「前序变更文件清单、`diff --stat` 与 `deviation_note`」防接口漂移；若有变更则打 `wip(dev): step N` 提交（允许合法空变更并记录告警）。 | **三级遇阻响应**：<br>① 局部实现偏差：`developer` 就地吸收并输出 `deviation_note` 传给下一步；<br>② 技术方案受阻：输出 `<!-- ANVIL:REPLAN_NEEDED -->`，回滚当前半成品至 `last_safe_commit`（保留前序成果；若并行批次中任一切片触发，则统一回滚至该批次启动前的 `last_safe_commit`），唤起只读 `analyst` 仅增量重排剩余切片（上限 2 次）；<br>③ 业务需求矛盾：输出 `<!-- ANVIL:SPEC_CONFLICT -->` 立即挂起交由人工拍板，追加决议至 `01_req_spec.md` 后 `anvil resume`。<br>**冲突降级与编译门禁**：Worktree 合并冲突自动降级串行；编译门禁释放 Worker 配额后再申请 `global_build_semaphore`（失败打回最多 3 轮，第 2 轮起升档）。 |
| **3. 测试场景规划** | `qa_planner`（只读） | 读取 `01_req_spec.md` + 过滤后 `git diff --stat`（排除 lockfile/生成代码）+ 变更文件清单，按需读取源码，输出 2~4 个隔离场景至 stdout，由编排器原子落盘至 `03_test_prompts.md`。 | **零变更校验**（禁用写工具）+ **防上下文爆炸**（不注入全量 Diff）+ 强制优先设计 Mock 隔离单测。 |
| **4A. 测试编写** | `qa_executor`（仅写测试） | 逐场景独立会话编写测试代码（自动注入 `reference_test_files` 黄金单测范例以对齐项目 Mock/Fixture 规范），仅校验测试可编译并落盘 `wip(test): scenario N`。 | **业务文件防篡改**：基于 Glob 校验任何非 `test_file_patterns` 的改动（含新建 Untracked 文件），一旦命中即判作弊失败并还原清理（限 2 次重试）。<br>**空壳测试防线**：落盘前对新增测试 Diff 做轻量静态检查，拦截 `@Disabled`/`@pytest.mark.skip`/`.skip(` 或零断言空壳用例，命中即打回重写。 |
| **4B. 确定性测试与修复闭环** | 编排器 + `developer`（仅写业务） + `analyst`（仲裁） | 编排器直接运行 `unit_test_cmd` 验证本任务全部已生成单测。失败时交由 `developer` 修复业务代码并过编译门禁后再次由编排器重跑测试。 | **测试文件防篡改**：`developer` 修复期间若改动匹配 `test_file_patterns` 的文件，同样判作弊失败并还原。<br>**有界仲裁**：`developer` 可提出 `DISPUTE_TEST`（每场景限 1 次），由 `analyst` 仲裁修业务还是修测试。<br>**小闭环上限**：最多 3 轮，第 2 轮起开发模型升档。 |
| **5. 纯净验收与存量回归** | 编排器（无 Agent） | 直接运行本任务全部新单测 + `regression_test_cmd`（受影响模块存量回归测试）。 | 独立计数（回归修复上限 2 轮），确保新需求不破坏存量功能，杜绝 Agent 谎报结果。 |
| **6. 需求对齐终审** | `analyst`（终审只读） | 读取 `01_req_spec.md`、过滤后 Diff 摘要与阶段 5 报告，核对需求覆盖度、架构一致性及新增测试有效性（抽检是否真实调用变更业务符号而非伪 Mock）。 | 通过输出 `FINAL_APPROVED`，提示执行 `anvil finish <task_id> --squash` 交付；有遗漏则归档至 `rounds/r(N+1)/` 回流阶段 2。<br>**大闭环上限**：最多 2 轮，超限挂起人工决策。 |

---

## 4. 通信协议与动态配置体系

### 4.1 防冲突围栏切片协议

采用 HTML 注释围栏标记替代普通文本分隔符，并由编排器内置解析器强制校验：

```markdown
<!-- ANVIL:STEP id=1 parallel=false -->
【目标】实现订单导出同步核心链路（请求参数校验 + 权限过滤 + 导出服务主流程与 Controller 入口）
【涉及文件】新建 OrderExportReq.java、OrderExportService.java，修改 OrderController.java
【具体指令】复用现有 DataScope 权限注解与分页查询逻辑，确保单次导出超过 10 万行时按约定抛出业务上限异常，保证本步代码结构完整可编译。
<!-- ANVIL:END_STEP -->

<!-- ANVIL:STEP id=2 parallel=true -->
【目标】实现流式 CSV 写入器与导出字段脱敏格式化模块
【涉及文件】新建 CsvStreamWriter.java、OrderFieldMasker.java
【具体指令】支持 UTF-8 BOM 头与手机号/身份证号脱敏规则，提供独立无状态方法供导出服务调用。
<!-- ANVIL:END_STEP -->
```

* **解析容错**：解析器自动忽略 Markdown 围栏代码块（`` ``` ``）内部的标记；若解析结果为空、ID 重复或缺少结束标记，自动携带具体报错重新调用上游 Agent 修复格式（最多 2 次，失败则挂起人工）。
* **跨步轻量上下文接力**：执行 Step N 时，编排器自动在 Prompt 头部拼接前序已完成步骤的 `git diff --stat`、实际新建/修改的文件清单以及前一步的偏离说明（`deviation_note`）。
* **异常逃生信号**：开发切片若遇技术方案不可行，输出 `<!-- ANVIL:REPLAN_NEEDED -->`（附阻塞事实）触发 `analyst` 增量重规划；若遇业务规格冲突，输出 `<!-- ANVIL:SPEC_CONFLICT -->`（附备选方案）立即挂起交回人工拍板。

### 4.2 两级配置继承与预算/边界策略

支持 `global_config.yaml` → `project_config.yaml` → CLI 参数三级覆盖（Pydantic v2 强校验）：

```yaml
# global_config.yaml 示例
execution:
  global_max_workers: 6            # 本机同时运行的 CLI 子进程上限
  max_workers_per_project: 3       # 单项目并发上限
  max_concurrent_builds: 2         # 全局编译/测试门禁并发上限（防止本机 CPU/内存打满）
  first_token_timeout_sec: 45      # 首字/首事件响应超时熔断
  task_timeout_sec: 600            # 单切片总耗时超时熔断
  max_dev_fix_rounds: 3            # 阶段 2/4 局部小闭环上限
  max_replan_rounds: 2             # 阶段 2 技术受阻增量重规划上限
  max_regression_fix_rounds: 2     # 阶段 5 存量回归修复上限
  max_final_review_rounds: 2       # 阶段 6 全局大闭环上限
  max_cost_usd_per_task: 10.0      # 单任务费用熔断阈值（超限自动挂起告警）
  max_invocations_per_task: 40     # 单任务最大 Agent 调用次数熔断（兜底无费用字段的引擎）

default_roles:
  analyst:     { engine: "agy",   model: "default" }
  developer:   { engine: "codex", model: "default", escalate_engine: "agy", escalate_model: "default" }
  qa_planner:  { engine: "agy",   model: "default" }
  qa_executor: { engine: "codex", model: "default" }
```

```yaml
# project_config.yaml 示例
project:
  # 基于 Glob 划分测试与业务边界，原生兼容 Go (*_test.go) / React (*.test.tsx) 同目录结构
  test_file_patterns:
    - "src/test/**"
    - "**/*.test.ts"
    - "**/*.test.tsx"
    - "**/*_test.go"
  # 黄金单测范例（1~2 个项目内最标准的现成单测），供 qa_executor 模仿测试基类、注解与 Mock 写法
  reference_test_files:
    - "src/test/java/com/demo/service/OrderServiceSampleTest.java"
  build_cmd: "mvn test-compile"
  unit_test_cmd: "mvn test -Dtest={test_targets}"
  # 跨语言测试目标映射：paths (pytest/vitest) | java_class_names (mvn -Dtest=) | go_packages (go test) | all
  test_target_format: "java_class_names"
  regression_test_cmd: "mvn test -Dgroups=fast"
  baseline_check_enabled: true
  worktree_shared_dirs: []         # 如 ["node_modules"] 或 [".venv"]（Win 下用 Junction，Unix 用软链）
  worktree_copy_files: []          # 未入库但运行依赖的本地配置（如 [".env", "application-local.yml"]），槽位初始化时拷贝
  diff_ignore_patterns:
    - "*.lock"
    - "package-lock.json"
    - "*.min.js"
    - "**/generated/**"
```

---

## 5. 无状态 CLI 执行引擎（`ExecutionManager`）设计

### 5.1 统一非交互适配器（`BaseCliAdapter`）

所有引擎均以非交互子进程调用，**严禁通过命令行参数传递长 Prompt**（规避 Windows `CreateProcess` 32KB 命令行长度截断），统一通过 **`stdin`** 或临时 **`--message-file`** 传入：

| 适配器 | 优先级 | 调用方式与输入通道 | 结束与统计解析 | 权限与安全落地方式 |
| :--- | :--- | :--- | :--- | :--- |
| **CodexAdapter** | **一期主力** | `codex exec --json --ephemeral --sandbox <read-only\|workspace-write> -C <dir> [-m <m>] [-o <last_msg_file>] -`，Prompt 经 `stdin` 传入 | 解析 stdout JSONL 事件流与退出码；只读角色可直接读取 `-o` 输出的最终消息文件。 | 原生 `--sandbox read-only`（只读角色）与 `--sandbox workspace-write`（读写角色）；`--ephemeral` 保证零会话残留。 |
| **AgyAdapter** | **一期主力** | `agy -p --output-format stream-json --sandbox --print-timeout <sec>`，Prompt 经 `stdin` 传入（诊断日志自动分离至 `stderr`） | 解析 stdout NDJSON 事件流与退出码，提取实时进度与 Token 消耗写入 `audit.jsonl`；可选 `--json-schema` 强约束结构化输出。 | 开启 `--sandbox` 隔离终端沙箱；只读角色禁止写操作并配合编排器零变更校验；后台全自动写角色可按需配置 `--dangerously-skip-permissions`。 |
| **ClaudeStreamAdapter** | 二期扩展 | `claude -p --verbose --output-format stream-json --no-session-persistence --model <m>`，Prompt 经 `stdin` 传入 | 解析 stdout JSONL 事件流，监听 `type: "result"` 与 `total_cost_usd`。 | 只读角色通过 `--allowedTools` 禁用写工具，配合 `PreToolUse` Hook 拦截高危命令。 |
| **AiderBatchAdapter** | 二期扩展 | `aider --message-file <tmp_prompt.md> --yes-always --no-auto-commits --model <m>` | 监听退出码与 stdout 日志（Token/费用为可选字段）；由编排器统一接管 Git Commit。 | 仅用于 `developer` 角色，受阶段 4B Glob 测试防篡改兜底。 |

### 5.2 超时熔断、进程树强杀与 MCP 加速

* **双超时看门狗**：监控 stdout/stderr 活动，触发 `first_token_timeout_sec` 或 `task_timeout_sec` 立即熔断。
* **进程树强杀（防孤儿孙进程）**：CLI Agent 常拉起 `mvn`/`pytest`/`node` 孙进程，熔断或任务中止时必须按进程树销毁：
  * Windows：`taskkill /PID <pid> /T /F`（优先结合 Windows Job Object 绑定生命周期）。
  * Unix：`start_new_session=True` + `os.killpg(pgid, SIGTERM)`，宽限 5 秒后 `SIGKILL`。
* **MCP 常驻加速（可选）**：对大型仓库索引或数据库 MCP，在全局配置指向本地常驻 HTTP/SSE MCP 端点，消除短进程拉起时的 MCP 握手延迟。
* **环境与适配自检（`anvil doctor`）**：首次安装或升级外部 CLI 后运行 `anvil doctor`，自动校验目标 CLI 版本、非交互 `stdin` 传参、`stream-json` 关键事件字段（`type: "result"` / `total_cost_usd`）以及跨平台进程树强杀（如 Windows `.cmd` 包装脚本下的孙进程清理）是否正常工作，提前拦截外部 CLI 非契约式破坏性变更。

---

## 6. 并发安全、崩溃恢复与人工介入机制

1. **防死锁的三层并发锁**：
   * **项目文件锁（`.pipeline/.lock`）**：OS 级排他锁，防止同一项目被多个编排器实例同时操作。
   * **主工作区锁（`project.main_dir_lock`）与槽位锁（`slot_lock`）**：Worktree 槽位使用独立临时分支 `anvil-slots/<task_id>/slot_N`（避免 Git 禁止同一分支多 Worktree 检出）；合并时 `git merge --no-ff <slot_branch>`，冲突则 `git merge --abort` 并降级主工作区串行重跑。
   * **资源释放顺序铁律**：执行门禁（编译/回归测试）前，必须**先释放 Worker 并发配额，再申请 `global_build_semaphore`**，彻底消除跨信号量死锁。
2. **Worktree 依赖复用与本地配置注入规范**：
   * **依赖目录复用（`worktree_shared_dirs`）**：Unix 使用 `symlink`，Windows 统一使用 **Directory Junction (`mklink /J`)**（无需管理员权限或开发者模式）；销毁 Worktree 前必须先调用 `os.unlink` / `rmdir` 解除挂载点，**严禁直接递归删除（`shutil.rmtree`）**，防止误删主仓库依赖。
   * **本地未追踪配置拷贝（`worktree_copy_files`）**：初始化槽位时，将配置中声明的 `.gitignore` 文件（如 `.env`、`application-local.yml`）按相对路径拷贝至槽位目录，避免并行编译/单测因缺失环境变量失败。
3. **原子落盘、崩溃恢复、人工介入与一键交付**：
   * 所有 `.pipeline/` 状态与交接单均通过 `write_tmp + fsync + os.replace` 原子写入。
   * **崩溃自动恢复**：重启后读取 `state.json`，清理残留 Worktree，将工作区重置回 `last_safe_commit`（`git reset --hard` + `git clean -fd` 排除 `.pipeline/`），幂等续跑。
   * **人工介入恢复（`anvil resume <task_id>`）**：任务挂起后，若用户在 IDE 手动修改了代码，执行 `resume` 时编排器检测到未提交改动，自动提交为 `wip(human): manual intervention`、更新 `last_safe_commit`，并从挂起点的对应门禁恢复验证。
   * **一键交付收尾（`anvil finish <task_id> --squash`）**：任务达到 `FINAL_APPROVED` 后，自动将 `anvil/<task_id>` 上自 `base_commit` 以来的所有 `wip(...)` 提交压缩（`git reset --soft <base_commit>` + 生成规范提交信息）为单条整洁 Commit，清理全部临时 Worktree 与槽位分支，保留干净的 Feature 分支供提 PR 或合并。
4. **跨平台编码兜底**：
   * 子进程统一强制注入 `PYTHONUTF8=1`，管道按 UTF-8 解码并设 `errors="replace"`，防止 Windows GBK 环境下 JSON 流解析崩溃。

---

## 7. 技术栈选型与渐进式落地路线

### 7.1 推荐技术栈

| 模块 | 选型方案 | 选型理由 |
| :--- | :--- | :--- |
| **核心语言与并发** | Python 3.12 + `asyncio` | 原生异步子进程管理成熟，与 AI CLI / SDK 生态契合。 |
| **配置与数据校验** | `PyYAML` + `Pydantic v2` + `filelock` | 强类型校验配置与 `state.json`，跨平台文件锁零痛点。 |
| **存储与隔离** | Markdown + 原生 Git CLI | 零数据库、零 Docker 依赖，中间产物人类可读可改。 |
| **本地看板（三期）** | FastAPI + SSE + 单文件 HTML (Tailwind + Alpine.js) | 零前端构建工程，订阅 `EventBus` 实时展示多项目进度与流式日志。 |

### 7.2 渐进式落地里程碑

* **Phase 1（单项目 MVP 闭环）**：优先实现 **`anvil doctor` 环境与进程树自检**，提供 `/anvil-handoff` 交接 Skill 模板与 `anvil chat` 只读对话入口（冻结 `01_req_spec.md`），打磨双主力适配器 **`CodexAdapter`（`codex exec --json --ephemeral`）** 与 **`AgyAdapter`（`agy -p --output-format stream-json`）**，跑通阶段 0~6 串行状态机（独立分支、基线检查、只读零落盘、粗粒度/单切片快车道、黄金测试范例注入、测试编写与确定性执行分离、Glob 双向防篡改、预算与轮次熔断）及 `.lock` + `state.json` 崩溃/人工恢复与 `anvil finish --squash`。
* **Phase 2（多项目与鲁棒性增强）**：引入 `~/.anvil/` 全局注册表、全局 Worker 与构建双信号量、扩展 `ClaudeStreamAdapter` / `AiderBatchAdapter`、模型自动升档、`DISPUTE_TEST` 仲裁机制与存量回归门禁。
* **Phase 3（并行提速与可视化）**：上线 `git worktree` 并行槽位（含冲突降级串行与 Windows Junction 依赖复用）、FastAPI + SSE 单文件本地看板（支持人工卡点在线编辑校验与 Diff 审查）。

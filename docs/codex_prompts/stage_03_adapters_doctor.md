# Stage 3 Codex 开发提示词：Codex & AGY 双适配器、EventBus 与 `anvil doctor`

## 背景与目标
本阶段（Stage 3）构建 Anvil 的执行引擎适配层：轻量 `EventBus`（为后续桌面客户端 SSE/WebSocket 预留事件流）、统一非交互适配器接口 `BaseCliAdapter`、一期双主力适配器 **`CodexAdapter`** 与 **`AgyAdapter`**，以及用于本机环境与 CLI 兼容性实测的 **`anvil doctor`** 自检模块。

## 涉及文件（全部新建）
1. `src/anvil/events.py`
2. `src/anvil/adapters/__init__.py`
3. `src/anvil/adapters/base.py`
4. `src/anvil/adapters/codex.py`
5. `src/anvil/adapters/agy.py`
6. `src/anvil/doctor.py`
7. `tests/test_stage3_adapters.py`

## 具体实现要求

### 1. `src/anvil/events.py`（结构化事件总线）
* 定义 `AnvilEvent(BaseModel)`: `timestamp: str`, `task_id: str`, `event_type: str`（如 `stage_changed`, `agent_started`, `agent_output`, `agent_finished`, `gate_result`, `paused`, `error`）, `payload: dict[str, Any]`。
* 实现 `EventBus`：支持 `subscribe(callback)`、`unsubscribe(callback)`、`emit(event)`（同时兼容同步与异步订阅者，单个订阅者异常不阻断主流程）。

### 2. `src/anvil/adapters/base.py`
* 定义 `AgentMode(str, Enum)`: `READ_ONLY = "read_only"`, `WORKSPACE_WRITE = "workspace_write"`。
* 定义 `AdapterResult(BaseModel)`: `success: bool`, `final_text: str`, `raw_stdout: str`, `raw_stderr: str`, `exit_code: int`, `duration_sec: float`, `cost_usd: float | None = None`, `tokens: int | None = None`, `timed_out: bool = False`, `timeout_kind: str | None = None`。
* 定义抽象基类 `BaseCliAdapter(ABC)`：
  * `engine_name: str`
  * `async def run(self, prompt: str, cwd: Path, mode: AgentMode, model: str = "default", first_token_timeout_sec: float = 45.0, total_timeout_sec: float = 600.0, extra_args: list[str] | None = None, on_stream_line: Callable[[str], None] | None = None) -> AdapterResult`
  * `def is_available(self) -> tuple[bool, str]`（用 `shutil.which` 检测可执行文件及路径）。

### 3. `src/anvil/adapters/codex.py`（`CodexAdapter`）
* 严格通过 **`stdin`** 传参（规避 Windows 32KB 命令行限制）：
  * 命令构造：`["codex", "exec", "--json", "--ephemeral", "--sandbox", sandbox_val, "-C", str(cwd), "-o", str(tmp_last_msg_path)]` + （若 `model != "default"` 追加 `["-m", model]`）+ `extra_args` + `["-"]`。
  * 其中 `mode == READ_ONLY` 时 `sandbox_val = "read-only"`，`mode == WORKSPACE_WRITE` 时 `sandbox_val = "workspace-write"`。
  * 注意 Windows 下 `shutil.which("codex")` 可能返回 `.cmd`/`.ps1` 或 `.exe`，调用 `run_subprocess_streaming` 时应使用解析后的完整可执行路径。
* 输出解析：
  * 优先读取 `-o <tmp_last_msg_path>` 的内容作为 `final_text`（并在 `finally` 中安全清理临时文件）；若 `-o` 文件不存在，则回退从 stdout JSONL 事件中提取最后一条 assistant 文本。
  * 从 JSONL 事件中尽量提取 `usage` / `tokens` / `cost_usd`（解析失败宽容跳过，不因单行非 JSON 崩溃）。

### 4. `src/anvil/adapters/agy.py`（`AgyAdapter`）
* 严格通过 **`stdin`** 传参：
  * 命令构造：`["agy", "-p", "--output-format", "stream-json", "--sandbox", "--print-timeout", f"{int(total_timeout_sec)}s"]` + （若 `model != "default"` 追加 `["--model", model]`）+ `extra_args`。
  * 透传 `prompt` 至 `stdin`；stdout 为 NDJSON 事件流，stderr 为诊断日志。
* 输出解析：
  * 逐行解析 stdout NDJSON：收集 assistant 文本块或最终 `result` 字段作为 `final_text`，提取可选的 `tokens` / `cost_usd`；若某行非 JSON，宽容记录并继续。
  * 若 NDJSON 中无结构化 `result`，回退使用原始 stdout 文本。

### 5. `src/anvil/adapters/__init__.py`
* 提供工厂函数 `get_adapter(engine: str) -> BaseCliAdapter`（一期支持 `"codex"` 和 `"agy"`，未知引擎抛出清晰异常）。

### 6. `src/anvil/doctor.py`（`anvil doctor` 本机体检）
* 定义 `DoctorCheckItem(BaseModel)`: `name: str`, `ok: bool`, `detail: str`, `warning: bool = False`。
* 实现 `async def run_doctor(check_live_cli: bool = False) -> list[DoctorCheckItem]`：
  1. 检查 `git --version` 是否可用；
  2. 检查 Python 版本 `>= 3.12` 与 UTF-8 编码环境；
  3. 检查 `codex` 与 `agy` 是否在 PATH 中及版本号（`--version`）；
  4. **实测进程树强杀**：拉起一个会派生孙进程的临时 Python 脚本，触发超时并用 `kill_process_tree` 清理，验证本机进程树清理正常工作；
  5. 当 `check_live_cli=True` 时，对已安装的 CLI（`codex` / `agy`）在临时目录以只读模式执行一次极简 `stdin` 冒烟调用，验证 JSONL 解析与退出码。

## 验收标准
编写 `tests/test_stage3_adapters.py`，覆盖：
1. `EventBus` 同步/异步订阅派发与异常隔离；
2. 用本地 Mock Python 脚本替换 `codex` / `agy` 命令，验证 `CodexAdapter`（`-o` 最终消息提取、JSONL 解析、read-only/workspace-write 参数）与 `AgyAdapter`（NDJSON 解析、stdin 传参、宽容非 JSON 行）；
3. 运行 `run_doctor(check_live_cli=False)` 验证 git、Python、进程树强杀自检全部通过。

完成后运行：
```powershell
uv run pytest tests/test_stage3_adapters.py -v
```
确保 100% 通过。

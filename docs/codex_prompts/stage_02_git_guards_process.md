# Stage 2 Codex 开发提示词：Git 物理隔离底座、双向防篡改护栏与进程树执行器

## 背景与目标
本阶段（Stage 2）在 Stage 1 基础上实现 Anvil 的底层物理隔离与安全执行底座：原生 Git 操作封装、基于 Glob 的双向防篡改与空壳测试静态防线、跨语言测试目标映射，以及带双超时看门狗和跨平台进程树强杀的异步子进程执行器。

## 涉及文件（全部新建）
1. `src/anvil/git_ops.py`
2. `src/anvil/guards.py`
3. `src/anvil/process.py`
4. `tests/test_stage2_git_guards.py`

## 具体实现要求

### 1. `src/anvil/git_ops.py`（原生 Git CLI 封装）
提供 `GitOps(repo_root: Path)` 类（所有命令通过 `subprocess` / `asyncio` 异步执行，强制 `PYTHONUTF8=1` 与 UTF-8 解码 `errors="replace"`，路径统一转为 POSIX 相对路径 `/`）：
* `ensure_git_exclude()`：确保 `.pipeline/` 和 `.pipeline_worktrees/` 已写入 `.git/info/exclude`（幂等不重复追加）。
* `status_porcelain() -> list[tuple[str, str]]`：执行 `git status --porcelain -uall`，返回 `(status_code, posix_rel_path)` 列表。
* `is_clean() -> bool`：工作区是否无任何变更。
* `current_branch() -> str`、`head_commit() -> str`。
* `create_task_branch(task_id: str) -> str`：切出并切换至 `anvil/<task_id>`。
* `commit_wip(message: str) -> str | None`：若工作区有改动则 `git add -A`（自动受 `.git/info/exclude` 保护）并 `git commit -m <message>` 返回新 Commit SHA；**若无改动则返回 `None` 而不报错**。
* `reset_hard_and_clean(commit_sha: str) -> None`：`git reset --hard <commit_sha>` + `git clean -fd`（注意不要加 `-x`，避免误删 `.gitignore` 中的 `.venv`/`node_modules`/`.pipeline/`）。
* `restore_paths(paths: list[str]) -> None`：针对指定路径列表，已追踪文件执行 `git checkout -- <path>`，未追踪文件直接 `Path.unlink()`（兼容新建 Untracked 篡改文件清理）。
* `diff_stat_filtered(base_commit: str, ignore_patterns: list[str]) -> str` 与 `changed_files_since(base_commit: str, ignore_patterns: list[str]) -> list[str]`：基于 `fnmatch` / `PurePosixPath` 过滤 `diff_ignore_patterns`（如 `*.lock`、`**/generated/**`）。
* `diff_content_for_paths(base_commit: str, paths: list[str]) -> str`：获取指定文件的 diff（供空壳测试检查）。
* `abort_task(original_branch: str, base_commit: str, task_branch: str) -> None`：切回原分支、重置干净并删除 `task_branch`。
* `finish_squash(base_commit: str, commit_message: str) -> str`：在当前任务分支执行 `git reset --soft <base_commit>` + `git commit -m <commit_message>`，返回最终 Commit SHA。

### 2. `src/anvil/guards.py`（双向防篡改、空壳测试防线与测试目标映射）
* `is_test_file(rel_path: str, test_file_patterns: list[str]) -> bool`：使用 `PurePosixPath` / glob 匹配（必须正确支持 `src/test/**`、`**/*.test.ts`、`**/*_test.go` 等递归通配符）。
* `check_tamper(changed_paths: list[str], test_file_patterns: list[str], role: Literal["readonly", "qa_executor", "dev_fix"]) -> list[str]`：
  * `readonly`：任何文件改动都算违规，返回全部路径。
  * `qa_executor`：任何**不匹配** `test_file_patterns` 的改动（业务源码）算违规，返回违规业务文件路径列表。
  * `dev_fix`：任何**匹配** `test_file_patterns` 的改动（测试文件）算违规，返回违规测试文件路径列表。
* `check_vacuous_tests(added_test_diff: str) -> list[str]`：对新增测试代码（`+` 行）做轻量静态扫描，拦截以下明显空壳/跳过特征并返回命中原因列表：
  * 跳过标记：`@Disabled`, `@Ignore`, `@pytest.mark.skip`, `pytest.skip(`, `.skip(`, `xit(`, `xdescribe(`
  * 明显假断言或零断言：新增测试中完全不包含任何常见断言关键字（`assert`, `expect(`, `verify(`, `should`, `t.Error`, `t.Fatal`, `fail(`），或出现 `assert True` / `assertTrue(true)`。
* `format_test_targets(test_files: list[str], fmt: TestTargetFormat) -> str`：
  * `PATHS`：空格拼接 POSIX 路径；
  * `JAVA_CLASS_NAMES`：提取文件名去 `.java` 后用逗号拼接（如 `OrderTest,CsvWriterTest`）；
  * `GO_PACKAGES`：提取父目录去重并加 `./` 前缀空格拼接（如 `./pkg/order ./pkg/csv`）；
  * `ALL`：返回空字符串。

### 3. `src/anvil/process.py`（双超时看门狗 + 跨平台进程树强杀）
* 定义 `ProcessResult(BaseModel)`: `exit_code: int`, `stdout: str`, `stderr: str`, `duration_sec: float`, `timed_out: bool = False`, `timeout_kind: Literal["first_token", "total"] | None = None`。
* 实现 `kill_process_tree(pid: int) -> None`：
  * Windows（`sys.platform == "win32"`）：调用 `taskkill /PID <pid> /T /F`（静默忽略已退出进程）。
  * Unix：`os.killpg(os.getpgid(pid), SIGTERM)`，短暂等待后 `SIGKILL`。
* 实现 `async def run_subprocess_streaming(cmd: list[str], cwd: Path, stdin_text: str | None = None, env_extra: dict[str, str] | None = None, first_token_timeout_sec: float = 45.0, total_timeout_sec: float = 600.0, on_stdout_line: Callable[[str], None] | None = None, on_stderr_line: Callable[[str], None] | None = None) -> ProcessResult`：
  * 强制注入 `PYTHONUTF8=1`，UTF-8 解码 `errors="replace"`。
  * 若提供 `stdin_text`，写入 `proc.stdin` 后立即 `write_eof()` / `close()`。
  * 并发读取 stdout 与 stderr 行流；在收到第一行输出前计时 `first_token_timeout_sec`，全程计时 `total_timeout_sec`；任一超时触发 `kill_process_tree(proc.pid)` 并返回带超时标记的 `ProcessResult`。

## 验收标准
编写 `tests/test_stage2_git_guards.py`，使用 `tmp_path` 创建**真实临时 Git 仓库**，覆盖：
1. `GitOps` 全流程：`ensure_git_exclude`、`create_task_branch`、`commit_wip`（含空提交不报错）、`restore_paths`（同时清理修改的 tracked 文件和新建的 untracked 文件）、`diff_stat_filtered` 过滤 `*.lock`、`finish_squash` 压缩多条 WIP 为 1 条 Commit、`abort_task` 恢复原分支；
2. `guards`：同目录 Go/React 测试文件的双向防篡改检测（`qa_executor` 改业务文件判违规、`dev_fix` 改测试文件判违规、`readonly` 改任何文件判违规）；空壳测试静态检查拦截 `@pytest.mark.skip` 和零断言；`format_test_targets` 四种格式；
3. `process`：正常 `stdin` 传参读取 stdout、`first_token_timeout_sec` 超时强杀（包含拉起孙进程的脚本，验证超时返回且不挂起）。

完成后运行：
```powershell
uv run pytest tests/test_stage2_git_guards.py -v
```
确保 100% 通过。

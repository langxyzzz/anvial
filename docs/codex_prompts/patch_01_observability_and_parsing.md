# Patch 01 Codex 修复提示词：Agent 原始日志留档、顶层代码块包裹容错与 AGY 只读输出加固

## 背景与目标
在首次真实自举运行 `anvil run task_p2_01_registry_queue` 时，暴露出两个高优先级实战问题：
1. **可观测性不足**：`audit.jsonl` 中 `summary` 为空，且未落盘每次 Agent 调用的原始 `final_text` / `raw_stderr`，导致 `parse_steps` 报 `No STEP blocks found` 时无法直接复盘模型实际输出了什么。
2. **LLM 顶层代码块包裹导致解析失败**：模型常习惯将整段回复包在单个顶层 ```` ```markdown ... ``` ```` 围栏中，而 `protocol.py` 的 `strip_fenced_code_blocks` 会将其整体屏蔽导致 `No STEP blocks found`。

请针对上述问题做最小、精准的加固，确保现有全部单测继续 100% 通过。

## 涉及文件
1. `src/anvil/storage.py`
2. `src/anvil/engine.py`
3. `src/anvil/protocol.py`
4. `src/anvil/prompts.py`
5. 对应单测补充至 `tests/test_stage1_core.py` 和 `tests/test_stage4_engine.py`

## 具体实现要求

### 1. 每次 Agent 调用原始输出留档（`storage.py` + `engine.py`）
* 在 `TaskStore` 中新增方法：
  * `write_invocation_log(self, invocation_index: int, stage: str, role: str, engine: str, final_text: str, raw_stderr: str = "") -> Path`
  * 原子写入 `.pipeline/tasks/<task_id>/logs/{invocation_index:03d}_{stage}_{role}_{engine}.log`（包含 `=== FINAL_TEXT ===` 与非空时的 `=== STDERR ===`）。
* 在 `TaskEngine._invoke_role`（`src/anvil/engine.py`）中：
  * 每次调用适配器结束后，自动调用 `store.write_invocation_log(...)` 留档；
  * 将 `AuditRecord.summary` 填充为简洁单行摘要（例如 `final_text` 压缩空白后的前 160 字符；若失败/超时则附带 `exit_code`/`timeout_kind` 及日志相对路径）。

### 2. `protocol.py` 顶层整段代码块自动剥离兜底
* 保留 `strip_fenced_code_blocks` 原有行为（正文内嵌的代码示例中的伪标记仍必须严格忽略，不能破坏已有单测）。
* 在 `parse_steps(markdown: str)` 中：
  * 若正常扫描后 `steps` 为空，检查 `markdown.strip()` 是否整体被**单个顶层围栏代码块**包裹（首行匹配 ```` ```[a-zA-Z0-9_-]* ```` 或 `~~~...`，末行匹配对应关闭围栏，且中间没有提前闭合）。
  * 若命中，则剥离最外层这一对围栏后重新解析；若仍无有效 `STEP`，照常抛出 `ProtocolParseError`。

### 3. `prompts.py` 强化只读输出指令
* 在 `src/anvil/prompts.py` 的 `_READ_ONLY` / `_STEPS` 中明确补充：“请直接输出最终结果文本，不要向用户发起交互式确认，不要用最外层 Markdown 代码块包裹整个输出。”

## 验收标准
1. 在 `tests/test_stage1_core.py` 新增单测：
   * 整段被 ```` ```markdown ... ``` ```` 包裹的 `ANVIL:STEP` 能被 `parse_steps` 正确解析；
   * 正文中夹杂的示例代码块内的 `ANVIL:STEP` 依然被忽略（不破坏既有行为）；
   * `TaskStore.write_invocation_log` 正确原子落盘。
2. 在 `tests/test_stage4_engine.py` 验证运行后 `.pipeline/tasks/<task_id>/logs/` 下生成了调用日志，且 `audit.jsonl` 的 `summary` 非空。
3. 运行全量测试：
```powershell
uv run pytest -v
```
确保全部测试 100% 通过。

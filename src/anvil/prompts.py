"""Self-contained, stateless role prompts. Only the orchestrator writes handoffs."""

from anvil.models import StepSpec

_READ_ONLY = (
    "只读角色：严禁修改、新建、删除任何文件，严禁 Git 提交。全部产物仅输出到 stdout。"
    "请直接输出最终结果文本，不要向用户发起交互式确认，不要用最外层 Markdown 代码块包裹整个输出。"
)
_WRITE = "仅执行本次指令，禁止 Git 提交、切换分支或修改 .pipeline/。严禁在沙箱内运行全量测试套件（如全量 pytest，易触发沙箱阻塞），仅做语法编译或最小局部校验，完整测试与门禁由编排器在沙箱外执行。"
_STEPS = """请直接输出最终结果文本，不要向用户发起交互式确认，不要用最外层 Markdown 代码块包裹整个输出。
严格输出以下 HTML 注释围栏，id 为唯一正整数：
<!-- ANVIL:STEP id=1 parallel=false -->
【目标】可验收的功能目标
【涉及文件】相关文件
【具体指令】自包含实现指令与验收条件
<!-- ANVIL:END_STEP -->"""


def _spec(spec_md: str) -> str:
    return f"\n## 权威需求规格\n{spec_md}\n"


def _files(paths: list[str]) -> str:
    return "\n".join(f"- {path}" for path in paths) or "（无）"


def _step(step: StepSpec) -> str:
    return f"当前切片 id={step.id}\n{step.body}"


def build_analyst_slice_prompt(spec_md: str, parse_error: str | None = None) -> str:
    return (
        f"# analyst：功能纵切\n{_READ_ONLY}\n"
        "检索现有代码后按粗粒度功能纵切，优先 1~3 步；简单需求可用一步。"
        "严禁按 DTO/Enum/Service 等文件类型机械横切。每步包含完整可编译的功能链路，"
        "并在【涉及文件】中给出精确的类名与方法名锚点（不要写易漂移的绝对行号）。"
        "开发切片严禁安排编写或修改单元测试（全部单测由下游 QA 阶段统一编写），"
        "且严禁在切片验收条件中要求运行 pytest 或异步测试（仅以语法/编译通过为验收条件）。\n"
        f"{_STEPS}\n"
        + (f"\n上次格式错误，请完整重写：{parse_error}\n" if parse_error else "")
        + _spec(spec_md)
    )


def build_analyst_replan_prompt(
    spec_md: str, completed_diff_stat: str, blocker_detail: str, remaining_steps_md: str
) -> str:
    return (
        f"# analyst：增量重规划\n{_READ_ONLY}\n"
        "保留已完成成果，只重排剩余未完成步骤；不得重做已完成切片，禁止复用其 id。"
        "按功能纵切输出新的剩余步骤（严禁安排编写单元测试或要求在开发阶段运行 pytest/异步测试）。若是业务需求矛盾，改为输出 "
        "<!-- ANVIL:SPEC_CONFLICT -->，说明矛盾并给出 2 个备选方案，等待人工决策。\n"
        f"{_STEPS}\n## 已完成变更\n{completed_diff_stat}\n"
        f"## 阻塞事实\n{blocker_detail}\n## 剩余步骤\n{remaining_steps_md}\n" + _spec(spec_md)
    )


def build_dev_step_prompt(
    spec_md: str,
    step: StepSpec,
    prev_diff_stat: str,
    prev_files: list[str],
    prev_deviations: list[str],
) -> str:
    return (
        f"# developer：切片开发\n{_WRITE}\n{_step(step)}\n"
        "仅实现业务源码，严禁新建或修改任何单元测试文件（全部单测由下游测试角色统一编写）；"
        "严禁在沙箱内运行 pytest 或异步测试，仅做语法编译检查即可。\n"
        "允许吸收局部实现偏差，但必须在 stdout 输出 "
        "<!-- ANVIL:DEVIATION -->偏差及后续影响<!-- ANVIL:END_DEVIATION -->。\n"
        "技术方案受阻时输出 <!-- ANVIL:REPLAN_NEEDED --> 并附阻塞事实；"
        "业务规格冲突时输出 <!-- ANVIL:SPEC_CONFLICT --> 并附矛盾与备选方案。"
        "禁止擅自扩展需求或用空壳实现掩盖受阻。\n"
        f"## 前序变更摘要\n{prev_diff_stat}\n## 前序文件\n{_files(prev_files)}\n"
        f"## 前序偏离说明\n{_files(prev_deviations)}\n" + _spec(spec_md)
    )


def build_build_fix_prompt(spec_md: str, build_error_tail: str) -> str:
    tail = "\n".join(build_error_tail.splitlines()[-150:])
    return (
        f"# developer：修复编译\n{_WRITE}\n"
        "修复下列确定性编译错误，严禁修改测试文件、测试断言和构建门禁。\n"
        f"## 编译报错（最后 150 行）\n{tail}\n" + _spec(spec_md)
    )


def build_qa_plan_prompt(spec_md: str, diff_stat: str, changed_files: list[str]) -> str:
    return (
        f"# qa_planner：测试场景规划\n{_READ_ONLY}\n"
        "按变更规模规划 Mock 隔离单测场景：改动 <=2 个源码文件时合并为 1 个高密度场景，"
        "跨 3+ 模块的中大型变更拆为 2 个场景（避免单次编写超时），覆盖真实业务行为和边界；"
        "每个场景写明测试文件、输入、预期和断言。不要执行测试或修改文件。\n"
        f"{_STEPS}\n## 过滤后变更摘要\n{diff_stat}\n"
        f"## 变更文件\n{_files(changed_files)}\n" + _spec(spec_md)
    )


def build_qa_write_prompt(
    spec_md: str,
    scenario: StepSpec,
    reference_tests_content: str,
    prev_error: str | None = None,
) -> str:
    return (
        f"# qa_executor：编写测试\n{_WRITE}\n{_step(scenario)}\n"
        "仅可修改匹配项目 test_file_patterns 的测试文件，严禁修改业务代码或构建配置。"
        "模仿黄金范例的 Fixture/Mock 风格，真实调用目标业务符号并断言行为。"
        "严禁 skip、Disabled、空用例、assert True 等空壳断言；禁止降低已有断言。"
        "测试执行由编排器完成，不得声称自行执行即可通过。\n"
        f"## 黄金单测范例\n{reference_tests_content or '（未配置，请沿用项目规范）'}\n"
        + (f"## 上次失败，重写本场景\n{prev_error}\n" if prev_error else "")
        + _spec(spec_md)
    )


def build_dev_bugfix_prompt(spec_md: str, test_failure_output: str, allow_dispute: bool) -> str:
    dispute = (
        "若确有测试自身错误，可输出 <!-- ANVIL:DISPUTE_TEST --> 并附具体理由和测试路径。"
        "每场景仅允许一次仲裁，禁止以争辩代替修复。"
        if allow_dispute
        else "本场景已仲裁，禁止再次提出 DISPUTE_TEST；按裁决修复业务代码。"
    )
    return (
        f"# developer：修复业务缺陷\n{_WRITE}\n"
        "严禁修改、新建、删除任何测试文件，禁止削弱测试或修改门禁命令。\n"
        f"{dispute}\n## 确定性测试失败\n{test_failure_output}\n" + _spec(spec_md)
    )


def build_arbitrate_prompt(spec_md: str, test_failure_output: str, dispute_reason: str) -> str:
    return (
        f"# analyst：测试争议仲裁\n{_READ_ONLY}\n"
        "对照需求、实际业务代码和测试断言裁决。必须单独一行明确输出且只输出一个裁决："
        "VERDICT: FIX_CODE 或 VERDICT: FIX_TEST，随后解释理由；不得自行修复。\n"
        f"## 测试失败\n{test_failure_output}\n## 开发争议理由\n{dispute_reason}\n" + _spec(spec_md)
    )


def build_final_review_prompt(
    spec_md: str, diff_stat: str, changed_files: list[str], test_summary: str
) -> str:
    return (
        f"# analyst：需求终审\n{_READ_ONLY}\n"
        "核对需求覆盖度、边界与架构一致性，抽检新增测试是否真实调用业务符号并有效断言，"
        "排查伪 Mock、跳过和空壳。通过时单独一行输出 FINAL_APPROVED；"
        "存在遗漏时仅输出补充功能纵切步骤，不得重复已完成功能。\n"
        f"{_STEPS}\n## 过滤后变更摘要\n{diff_stat}\n"
        f"## 变更文件\n{_files(changed_files)}\n## 确定性门禁结果\n{test_summary}\n"
        + _spec(spec_md)
    )

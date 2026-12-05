"""Stage 1 contracts, configuration precedence, protocol safety, and persistence."""

import json
import subprocess
import sys
from copy import deepcopy
from pathlib import Path

import pytest
import yaml
from filelock import Timeout
from pydantic import ValidationError

from anvil import storage
from anvil.config import ConfigError, deep_merge, init_default_project_config, load_merged_config
from anvil.models import (
    AuditRecord,
    ExecutionConfig,
    GlobalConfig,
    ProjectConfig,
    RoleConfig,
    TaskStage,
    TaskState,
)
from anvil.models import TestTargetFormat as TargetFormat
from anvil.protocol import (
    ProtocolParseError,
    extract_deviation_note,
    extract_escape_signal,
    extract_spec_block,
    parse_steps,
    strip_fenced_code_blocks,
)
from anvil.storage import ProjectLock, ProjectLockError, TaskStore, atomic_write_text, sha256_text


@pytest.fixture
def project_settings() -> dict:
    return {
        "test_file_patterns": ["tests/**"],
        "reference_test_files": ["tests/test_example.py"],
        "build_cmd": "python -m compileall -q src",
        "unit_test_cmd": "python -m pytest {test_targets}",
    }


@pytest.fixture
def config_project(tmp_path: Path, monkeypatch, project_settings: dict) -> Path:
    # Never read the developer's real ~/.anvil configuration in tests.
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "home")
    path = tmp_path / "project" / ".pipeline" / "project_config.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(yaml.safe_dump({"project": project_settings}), encoding="utf-8")
    return path.parent.parent


def test_model_defaults_and_independent_mutable_fields(project_settings: dict) -> None:
    first = GlobalConfig()
    second = GlobalConfig()
    assert {name: role.engine for name, role in first.default_roles.items()} == {
        "analyst": "agy",
        "developer": "codex",
        "qa_planner": "agy",
        "qa_executor": "codex",
    }
    first.default_roles["developer"].extra_args.append("--verbose")
    assert second.default_roles["developer"].extra_args == []
    project = ProjectConfig(**project_settings)
    other = ProjectConfig(**project_settings)
    project.worktree_shared_dirs.append(".venv")
    project.diff_ignore_patterns.clear()
    project.roles["developer"] = RoleConfig(engine="aider")
    assert other.worktree_shared_dirs == []
    assert other.diff_ignore_patterns == [
        "*.lock",
        "package-lock.json",
        "*.min.js",
        "**/generated/**",
    ]
    assert other.roles == {}
    assert other.test_target_format is TargetFormat.PATHS
    state = TaskState(task_id="one", stage=TaskStage.INIT)
    state.deviation_notes.append("接口变化")
    state.disputed_scenarios.append(1)
    assert TaskState(task_id="two", stage=TaskStage.INIT).deviation_notes == []
    assert TaskState(task_id="two", stage=TaskStage.INIT).disputed_scenarios == []
    assert len(TaskStage) == 17
    assert {item.value for item in TargetFormat} == {
        "paths",
        "java_class_names",
        "go_packages",
        "all",
    }


@pytest.mark.parametrize(
    "kwargs",
    [
        {"global_max_workers": 0},
        {"max_replan_rounds": -1},
        {"first_token_timeout_sec": -1},
        {"max_cost_usd_per_task": float("nan")},
        {"max_cost_usd_per_task": float("inf")},
        {"max_invocations_per_task": 0},
        {"unknown_limit": 10},
    ],
)
def test_execution_model_rejects_invalid_limits(kwargs: dict) -> None:
    with pytest.raises(ValidationError):
        ExecutionConfig(**kwargs)


def test_deep_merge_replaces_lists_scalars_and_does_not_alias_inputs() -> None:
    base = {"nested": {"keep": 1, "replace": [1, 2]}, "list": ["old"], "scalar": 2}
    override = {"nested": {"replace": [3]}, "list": [], "scalar": {"new": [4]}}
    base_copy, override_copy = deepcopy(base), deepcopy(override)
    merged = deep_merge(base, override)
    assert merged == {"nested": {"keep": 1, "replace": [3]}, "list": [], "scalar": {"new": [4]}}
    merged["nested"]["replace"].append(9)
    merged["scalar"]["new"].clear()
    assert base == base_copy
    assert override == override_copy
    assert deep_merge({"value": {"a": 1}}, {"value": None}) == {"value": None}


def test_three_level_config_deep_merge(config_project: Path, project_settings: dict) -> None:
    global_path = Path.home() / ".anvil" / "global_config.yaml"
    global_path.parent.mkdir(parents=True)
    global_path.write_text(
        yaml.safe_dump(
            {
                "execution": {"global_max_workers": 9, "task_timeout_sec": 900},
                "default_roles": {
                    "developer": {"engine": "claude", "model": "global", "extra_args": ["--old"]},
                    "analyst": {"model": "global-analyst"},
                },
            }
        ),
        encoding="utf-8",
    )
    project_path = config_project / ".pipeline" / "project_config.yaml"
    project_path.write_text(
        yaml.safe_dump(
            {
                "execution": {"global_max_workers": 5, "max_workers_per_project": 2},
                "project": {
                    **project_settings,
                    "roles": {"developer": {"model": "project"}},
                    "worktree_shared_dirs": ["node_modules"],
                },
            }
        ),
        encoding="utf-8",
    )
    cli = {
        "execution": {"global_max_workers": 2},
        "roles": {"developer": {"extra_args": ["--new"]}},
        "project": {
            "roles": {"analyst": {"model": "cli-analyst"}},
            "worktree_shared_dirs": [],
            "test_target_format": "all",
        },
    }
    original_cli = deepcopy(cli)
    result = load_merged_config(config_project, cli_overrides=cli)
    assert result.execution.global_max_workers == 2
    assert result.execution.max_workers_per_project == 2
    assert result.execution.task_timeout_sec == 900
    assert result.execution.max_concurrent_builds == 2
    assert result.roles["developer"].engine == "claude"
    assert result.roles["developer"].model == "project"
    assert result.roles["developer"].extra_args == ["--new"]
    assert result.roles["developer"].escalate_engine == "agy"
    assert result.roles["analyst"].model == "cli-analyst"
    assert result.roles["qa_executor"].engine == "codex"
    assert result.project.roles == {
        "analyst": result.roles["analyst"],
        "developer": result.roles["developer"],
    }
    assert result.project.worktree_shared_dirs == []
    assert result.project.test_target_format is TargetFormat.ALL
    assert cli == original_cli


def test_missing_global_config_uses_defaults(config_project: Path) -> None:
    result = load_merged_config(config_project)
    assert result.execution == ExecutionConfig()
    assert result.roles == GlobalConfig().default_roles
    assert result.project.roles == {}
    assert load_merged_config(config_project, config_project / "absent.yaml") == result


def test_direct_project_mapping_and_top_level_role_override(
    config_project: Path, project_settings: dict
) -> None:
    path = config_project / ".pipeline" / "project_config.yaml"
    path.write_text(
        yaml.safe_dump({**project_settings, "roles": {"developer": {"model": "local"}}}),
        encoding="utf-8",
    )
    result = load_merged_config(config_project)
    assert result.roles["developer"].model == "local"
    assert result.roles["developer"].engine == "codex"


def test_explicit_global_path_and_empty_global_file(config_project: Path) -> None:
    global_path = config_project / "global.yaml"
    global_path.write_text("# no custom defaults yet\n", encoding="utf-8")
    assert load_merged_config(config_project, global_path).execution == ExecutionConfig()
    global_path.write_text("execution:\n  task_timeout_sec: 123\n", encoding="utf-8-sig")
    assert load_merged_config(config_project, global_path).execution.task_timeout_sec == 123


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ("project: [\n", "Invalid YAML"),
        ("- not-a-mapping\n", "mapping"),
        ("project: null\n", "mapping"),
        ("project: {}\nexecution: []\n", "execution"),
        ("project: {}\nroles: null\n", "roles"),
        ("project: {}\nextra: true\n", "extra"),
        ("project:\n  roles: []\n", "project.roles"),
        ("project: {}\n", "build_cmd"),
    ],
)
def test_invalid_project_config_has_clear_error(
    config_project: Path, text: str, reason: str
) -> None:
    path = config_project / ".pipeline" / "project_config.yaml"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ConfigError, match=reason) as caught:
        load_merged_config(config_project)
    assert str(path) in str(caught.value)


@pytest.mark.parametrize(
    "overrides",
    [
        {"execution": {"max_concurrent_builds": 0}},
        {"roles": {"developer": {"engine": "unknown"}}},
        {"roles": {"new_role": {"model": "missing-engine"}}},
        {"roles": {"developer": {"escalate_extra_args": "not-a-list"}}},
        {"project": {"test_file_patterns": "tests/**"}},
        {"project": {"test_target_format": "invalid"}},
        {"project": {"build_cmd": "   "}},
        {"project": {"unknown_option": True}},
    ],
)
def test_invalid_cli_config(config_project: Path, overrides: dict) -> None:
    with pytest.raises(ConfigError, match="CLI"):
        load_merged_config(config_project, cli_overrides=overrides)


def test_invalid_global_and_missing_project(config_project: Path) -> None:
    global_path = config_project / "global.yaml"
    global_path.write_text("execution:\n  global_max_workers: invalid\n", encoding="utf-8")
    with pytest.raises(ConfigError, match="global_max_workers") as caught:
        load_merged_config(config_project, global_path)
    assert str(global_path) in str(caught.value)
    with pytest.raises(ConfigError, match="missing"):
        load_merged_config(config_project / "missing")


def test_init_template_is_commented_loadable_and_preserves_existing_file(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "home")
    path = init_default_project_config(tmp_path)
    assert path == tmp_path / ".pipeline" / "project_config.yaml"
    assert "#" in path.read_text(encoding="utf-8")
    result = load_merged_config(tmp_path)
    assert result.project.test_file_patterns
    assert "{test_targets}" in result.project.unit_test_cmd
    path.write_text("# keep user edits\n", encoding="utf-8")
    assert init_default_project_config(tmp_path) == path
    assert path.read_text(encoding="utf-8") == "# keep user edits\n"


def test_parse_steps_preserves_order_bodies_and_parallel_default() -> None:
    markdown = """Preface
<!-- ANVIL:STEP id=3 parallel=true -->
实现核心链路。
<!-- ANVIL:END_STEP -->
<!-- ANVIL:STEP id=1 -->Second step<!-- ANVIL:END_STEP -->
"""
    steps = parse_steps(markdown)
    assert [(step.id, step.parallel, step.body) for step in steps] == [
        (3, True, "实现核心链路。"),
        (1, False, "Second step"),
    ]


@pytest.mark.parametrize(
    ("opening", "closing"),
    [("```markdown", "```"), ("~~~md", "~~~"), ("```", "````"), ("~~~~text", "~~~~")],
)
@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_parse_steps_unwraps_single_whole_response_fence(opening, closing, newline) -> None:
    plan = (
        "<!-- ANVIL:STEP id=3 parallel=true -->\n实现核心链路。\n<!-- ANVIL:END_STEP -->\n"
        "<!-- ANVIL:STEP id=1 -->Second step<!-- ANVIL:END_STEP -->"
    ).replace("\n", newline)
    assert parse_steps(f" \n{opening}{newline}{plan}{newline}{closing}\n ") == parse_steps(plan)


def test_wrapped_plan_still_ignores_embedded_code_examples() -> None:
    example = "```html\n<!-- ANVIL:STEP id=999 -->示例<!-- ANVIL:END_STEP -->\n```"
    plan = f"<!-- ANVIL:STEP id=1 -->\n实现：\n{example}\n<!-- ANVIL:END_STEP -->"
    steps = parse_steps(f"````markdown\n{plan}\n````")
    assert [(step.id, step.body) for step in steps] == [(1, f"实现：\n{example}")]


@pytest.mark.parametrize(
    "template",
    [
        "示例：\n```markdown\n{plan}\n```",
        "```markdown\n{plan}\n```\n说明文字",
        "```markdown\n{plan}\n```\n```markdown\n{plan}\n```",
        "```markdown\n{plan}\n~~~",
        "````markdown\n{plan}\n```",
        "```markdown\n{plan}\n```end",
        "```markdown extra\n{plan}\n```",
        "````markdown\n```markdown\n{plan}\n```\n````",
        "```markdown\n没有步骤\n```",
    ],
)
def test_plan_fence_fallback_rejects_examples_and_incomplete_wrappers(template) -> None:
    plan = "<!-- ANVIL:STEP id=1 -->实现<!-- ANVIL:END_STEP -->"
    with pytest.raises(ProtocolParseError, match="No STEP"):
        parse_steps(template.format(plan=plan))


@pytest.mark.parametrize(
    ("plan", "reason"),
    [
        ("<!-- ANVIL:STEP id=1 -->未闭合", "missing END_STEP"),
        ("<!-- ANVIL:STEP id=1 --><!-- ANVIL:END_STEP -->", "empty body"),
    ],
)
def test_wrapped_plan_reports_original_validation_errors(plan, reason) -> None:
    with pytest.raises(ProtocolParseError, match=reason):
        parse_steps(f"```markdown\n{plan}\n```")


@pytest.mark.parametrize("fence", ["```", "~~~", "````", "~~~~"])
@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_fenced_fake_markers_ignored_and_original_step_code_retained(
    fence: str, newline: str
) -> None:
    fake = """<!-- ANVIL:STEP id=999 parallel=true -->
<!-- ANVIL:END_STEP -->
<!-- ANVIL:SPEC -->fake spec<!-- ANVIL:END_SPEC -->
<!-- ANVIL:DEVIATION -->fake note<!-- ANVIL:END_DEVIATION -->
<!-- ANVIL:REPLAN_NEEDED -->fake blocker
<!-- ANVIL:SPEC_CONFLICT -->fake conflict
<!-- ANVIL:DISPUTE_TEST -->fake dispute
<!-- ANVIL:FINAL_APPROVED -->fake approval
DISPUTE_TEST
FINAL_APPROVED"""
    example = f"  {fence}markdown\n{fake}\n  {fence}"
    text = f"{example}\n<!-- ANVIL:STEP id=1 -->\nImplement:\n{example}\n<!-- ANVIL:END_STEP -->"
    text = text.replace("\n", newline)
    steps = parse_steps(text)
    assert len(steps) == 1
    assert steps[0].id == 1
    assert example.replace("\n", newline) in steps[0].body
    assert extract_spec_block(text) is None
    assert extract_deviation_note(text) is None
    assert extract_escape_signal(text) is None
    visible = strip_fenced_code_blocks(text)
    assert len(visible) == len(text)
    assert visible.count("\n") == text.count("\n")
    assert "999" not in visible


def test_fence_closing_requires_matching_type_length_and_no_info() -> None:
    text = """````markdown
```
~~~
````not a closing fence
<!-- ANVIL:STEP id=999 -->fake<!-- ANVIL:END_STEP -->
`````
<!-- ANVIL:STEP id=1 -->real<!-- ANVIL:END_STEP -->
"""
    assert [step.id for step in parse_steps(text)] == [1]


def test_unclosed_code_fence_hides_all_following_markers() -> None:
    text = "~~~\n<!-- ANVIL:STEP id=1 -->fake<!-- ANVIL:END_STEP -->"
    with pytest.raises(ProtocolParseError, match="No STEP"):
        parse_steps(text)
    assert extract_escape_signal("```\nFINAL_APPROVED") is None


@pytest.mark.parametrize(
    ("opening", "body_prefix", "closing"),
    [
        ("> ```html", "> ", "> ```"),
        ("> > ~~~html", "> > ", "> > ~~~"),
        ("- ```html", "  ", "  ```"),
        ("1. ~~~html", "   ", "   ~~~"),
        ("> - ```html", ">   ", ">   ```"),
    ],
)
def test_code_fences_in_markdown_containers(opening: str, body_prefix: str, closing: str) -> None:
    text = (
        f"{opening}\n{body_prefix}<!-- ANVIL:FINAL_APPROVED -->\n"
        f"{body_prefix}<!-- ANVIL:STEP id=99 -->fake<!-- ANVIL:END_STEP -->\n{closing}\n"
        "<!-- ANVIL:STEP id=1 -->real<!-- ANVIL:END_STEP -->"
    )
    assert [step.id for step in parse_steps(text)] == [1]
    assert extract_escape_signal(text) is None


def test_leaving_blockquote_ends_its_unclosed_code_fence() -> None:
    text = (
        "> ```html\n> <!-- ANVIL:FINAL_APPROVED -->\n"
        "<!-- ANVIL:STEP id=1 -->real<!-- ANVIL:END_STEP -->"
    )
    assert [step.id for step in parse_steps(text)] == [1]
    assert extract_escape_signal(text) is None


@pytest.mark.parametrize(
    ("markdown", "reason"),
    [
        ("No steps", "No STEP"),
        ("<!-- ANVIL:STEP id=1 -->unfinished", "missing END_STEP"),
        ("<!-- ANVIL:STEP id=1 --> \n <!-- ANVIL:END_STEP -->", "empty body"),
        ("<!-- ANVIL:END_STEP -->", "no matching STEP"),
        (
            (
                "<!-- ANVIL:STEP id=1 -->a<!-- ANVIL:END_STEP -->"
                "<!-- ANVIL:STEP id=1 -->b<!-- ANVIL:END_STEP -->"
            ),
            "Duplicate STEP id=1",
        ),
        (
            "<!-- ANVIL:STEP id=1 -->a<!-- ANVIL:STEP id=2 -->b<!-- ANVIL:END_STEP -->",
            "missing END_STEP",
        ),
        ("<!-- ANVIL:STEP id=x -->a<!-- ANVIL:END_STEP -->", "positive integer"),
        ("<!-- ANVIL:STEP id=0 -->a<!-- ANVIL:END_STEP -->", "positive integer"),
        ("<!-- ANVIL:STEP parallel=true -->a<!-- ANVIL:END_STEP -->", "positive integer"),
        ("<!-- ANVIL:STEP id=1 parallel=yes -->a<!-- ANVIL:END_STEP -->", "true or false"),
        ("<!-- ANVIL:STEP id=1 id=2 -->a<!-- ANVIL:END_STEP -->", "duplicate STEP attribute"),
        ("<!-- ANVIL:STEP id=1 typo=x -->a<!-- ANVIL:END_STEP -->", "STEP attribute"),
        ("<!-- ANVIL:STEP id=1 -->a<!-- ANVIL:END_STEP bad -->", "does not accept attributes"),
    ],
)
def test_invalid_steps_report_repairable_reason(markdown: str, reason: str) -> None:
    with pytest.raises(ProtocolParseError, match=reason):
        parse_steps(markdown)


def test_fake_end_step_does_not_close_real_step() -> None:
    text = "<!-- ANVIL:STEP id=1 -->\n```html\n<!-- ANVIL:END_STEP -->\n```\n"
    with pytest.raises(ProtocolParseError, match="missing END_STEP"):
        parse_steps(text)


@pytest.mark.parametrize(
    ("name", "extractor"), [("SPEC", extract_spec_block), ("DEVIATION", extract_deviation_note)]
)
def test_paired_blocks_preserve_code_examples(name: str, extractor) -> None:
    body = f"需求与边界\n~~~html\n<!-- ANVIL:END_{name} -->\n~~~\n验收标准"
    text = (
        f"```\n<!-- ANVIL:{name} -->fake<!-- ANVIL:END_{name} -->\n```\n"
        f"<!-- ANVIL:{name} -->\n{body}\n<!-- ANVIL:END_{name} -->"
    )
    assert extractor(text) == body
    assert extractor("ordinary output") is None
    with pytest.raises(ProtocolParseError, match=f"missing END_{name}"):
        extractor(f"<!-- ANVIL:{name} -->incomplete")
    with pytest.raises(ProtocolParseError, match="no matching"):
        extractor(f"<!-- ANVIL:END_{name} -->")


@pytest.mark.parametrize(
    "kind", ["REPLAN_NEEDED", "SPEC_CONFLICT", "DISPUTE_TEST", "FINAL_APPROVED"]
)
def test_escape_signals_ignore_fakes_and_stop_at_next_marker(kind: str) -> None:
    body = "阻塞事实\n```\n<!-- ANVIL:FINAL_APPROVED -->\n```\n下一步建议"
    text = (
        "~~~\n<!-- ANVIL:SPEC_CONFLICT -->fake\n~~~\n"
        f"<!-- ANVIL:{kind} -->\n{body}\n"
        "<!-- ANVIL:DEVIATION -->other content<!-- ANVIL:END_DEVIATION -->"
    )
    signal = extract_escape_signal(text)
    assert signal is not None
    assert signal.kind == kind
    assert signal.content == body


@pytest.mark.parametrize("kind", ["DISPUTE_TEST", "FINAL_APPROVED"])
def test_bare_signals_must_be_on_their_own_line(kind: str) -> None:
    signal = extract_escape_signal(f"Preamble\n{kind}\n理由")
    assert signal is not None
    assert signal.kind == kind
    assert signal.content == "理由"
    assert extract_escape_signal(f"Please emit {kind} when ready.") is None


def test_atomic_write_flushes_before_replace_and_handles_utf8(tmp_path: Path, monkeypatch) -> None:
    path = tmp_path / "nested" / "state.txt"
    atomic_write_text(path, "old")
    events = []
    original_fsync, original_replace = storage.os.fsync, storage.os.replace

    def fsync(descriptor):
        events.append("fsync")
        original_fsync(descriptor)

    def replace(source, destination):
        assert Path(source).parent == path.parent
        assert Path(source).read_bytes() == "新状态 🚀\n".encode()
        assert Path(destination).read_text(encoding="utf-8") == "old"
        events.append("replace")
        original_replace(source, destination)

    monkeypatch.setattr(storage.os, "fsync", fsync)
    monkeypatch.setattr(storage.os, "replace", replace)
    atomic_write_text(path, "新状态 🚀\n")
    assert events == ["fsync", "replace"]
    assert path.read_bytes() == "新状态 🚀\n".encode()
    assert list(path.parent.iterdir()) == [path]


@pytest.mark.parametrize("failure_point", ["fsync", "replace"])
def test_failed_atomic_write_preserves_old_file_and_removes_temp(
    tmp_path: Path, monkeypatch, failure_point: str
) -> None:
    path = tmp_path / "state.json"
    atomic_write_text(path, "old valid state")

    def fail(*args):
        raise OSError("simulated disk failure")

    monkeypatch.setattr(storage.os, failure_point, fail)
    with pytest.raises(OSError, match="disk failure"):
        atomic_write_text(path, "new state")
    assert path.read_text(encoding="utf-8") == "old valid state"
    assert list(tmp_path.iterdir()) == [path]


def test_sha256_known_values() -> None:
    assert sha256_text("abc") == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    assert sha256_text("") == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    assert sha256_text("需求") != sha256_text("需求\n")


def test_task_store_state_spec_rounds_and_append_only_audit(tmp_path: Path) -> None:
    store = TaskStore(tmp_path, "task_01")
    spec = "# 冻结需求\n支持中文与 UTF-8。\n"
    state = TaskState(
        task_id="task_01",
        stage=TaskStage.DEVELOP,
        original_branch="main",
        task_branch="anvil/task_01",
        base_commit="1234",
        last_safe_commit="5678",
        current_step_index=1,
        deviation_notes=["接口微调"],
        spec_sha256=sha256_text(spec),
    )
    store.save_state(state)
    assert store.load_state() == state
    assert json.loads(store.state_path.read_text(encoding="utf-8"))["stage"] == "DEVELOP"
    state.stage = TaskStage.PAUSED
    state.pause_reason = "等待人工"
    store.save_state(state)
    assert TaskStore(tmp_path, "task_01").load_state() == state
    store.write_spec(spec)
    assert store.spec_path == store.task_dir / "01_req_spec.md"
    assert store.spec_path.read_text(encoding="utf-8") == spec
    store.write_round_artifact(1, "02_dev_prompts.md", "round one")
    store.write_round_artifact(2, "02_dev_prompts.md", "第二轮\n")
    assert store.read_round_artifact(1, "02_dev_prompts.md") == "round one"
    assert store.read_round_artifact(2, "02_dev_prompts.md") == "第二轮\n"
    assert (store.task_dir / "rounds" / "r2" / "02_dev_prompts.md").is_file()
    record = AuditRecord(
        timestamp="2026-12-05T12:00:00+08:00",
        task_id="task_01",
        stage="DEVELOP",
        role="developer",
        engine="codex",
        model="default",
        exit_code=0,
        duration_sec=1.5,
        summary="完成\n下一行",
        cost_usd=0.02,
        tokens=100,
    )
    store.append_audit(record)
    first_bytes = store.audit_path.read_bytes()
    second = record.model_copy(update={"exit_code": 1, "summary": "失败"})
    store.append_audit(second)
    assert store.audit_path.read_bytes().startswith(first_bytes)
    lines = store.audit_path.read_text(encoding="utf-8").splitlines()
    assert [AuditRecord.model_validate_json(line) for line in lines] == [record, second]
    assert not list(store.task_dir.rglob("*.tmp"))


@pytest.mark.parametrize("stderr", ["", "诊断信息\n第二行\n"])
def test_task_store_writes_invocation_log_atomically(tmp_path: Path, monkeypatch, stderr) -> None:
    store = TaskStore(tmp_path, "task")
    path = store.task_dir / "logs/003_ANALYZE_analyst_agy.log"
    final_text = "<!-- ANVIL:STEP id=1 -->\n结果 🚀\n<!-- ANVIL:END_STEP -->\n"
    stdout = '{"event":"result"}\n'
    events = []
    original_fsync, original_replace = storage.os.fsync, storage.os.replace

    def fsync(fd):
        events.append("fsync")
        original_fsync(fd)

    def replace(source, destination):
        assert Path(source).parent == path.parent
        assert Path(destination) == path
        events.append("replace")
        original_replace(source, destination)

    monkeypatch.setattr(storage.os, "fsync", fsync)
    monkeypatch.setattr(storage.os, "replace", replace)
    assert (
        store.write_invocation_log(3, "ANALYZE", "analyst", "agy", final_text, stderr, stdout)
        == path
    )
    expected = "=== FINAL_TEXT ===\n" + final_text + "\n=== RAW_STDOUT ===\n" + stdout
    if stderr:
        expected += "\n=== STDERR ===\n" + stderr
    assert path.read_bytes() == expected.encode("utf-8")
    assert events == ["fsync", "replace"]
    assert list(path.parent.iterdir()) == [path]


@pytest.mark.parametrize("index", [0, -1, True, 1.5])
def test_invocation_log_rejects_invalid_index(tmp_path: Path, index) -> None:
    with pytest.raises(ValueError, match="invocation_index"):
        TaskStore(tmp_path, "task").write_invocation_log(index, "ANALYZE", "analyst", "agy", "")


@pytest.mark.parametrize("label", ["stage", "role", "engine"])
def test_invocation_log_rejects_path_traversal(tmp_path: Path, label) -> None:
    arguments = {"stage": "ANALYZE", "role": "analyst", "engine": "agy", "final_text": ""}
    arguments[label] = "../outside"
    with pytest.raises(ValueError, match=label):
        TaskStore(tmp_path, "task").write_invocation_log(1, **arguments)


@pytest.mark.parametrize(
    "component",
    ["", ".", "..", "../outside", "..\\outside", "C:\\outside", ".. ", "name.", "NUL", "con.txt"],
)
def test_task_store_rejects_path_traversal(tmp_path: Path, component: str) -> None:
    with pytest.raises(ValueError, match="task_id"):
        TaskStore(tmp_path, component)
    store = TaskStore(tmp_path, "task")
    with pytest.raises(ValueError, match="filename"):
        store.write_round_artifact(1, component, "bad")
    with pytest.raises(ValueError, match="filename"):
        store.read_round_artifact(1, component)


@pytest.mark.parametrize("round_num", [0, -1, 1.5, True])
def test_task_store_rejects_invalid_round(tmp_path: Path, round_num) -> None:
    store = TaskStore(tmp_path, "task")
    with pytest.raises(ValueError, match="positive integer"):
        store.write_round_artifact(round_num, "artifact.md", "bad")


def test_task_store_rejects_wrong_task_and_damaged_state(tmp_path: Path) -> None:
    store = TaskStore(tmp_path, "task")
    with pytest.raises(FileNotFoundError):
        store.load_state()
    with pytest.raises(ValueError, match="does not match"):
        store.save_state(TaskState(task_id="wrong", stage=TaskStage.INIT))
    atomic_write_text(store.state_path, '{"task_id":"task","stage":"UNKNOWN"}')
    with pytest.raises(ValidationError):
        store.load_state()
    atomic_write_text(
        store.state_path, TaskState(task_id="wrong", stage=TaskStage.INIT).model_dump_json()
    )
    with pytest.raises(ValueError, match="does not match"):
        store.load_state()
    with pytest.raises(FileNotFoundError):
        store.read_round_artifact(3, "missing.md")
    assert not (store.rounds_dir / "r3").exists()


def test_project_lock_mutual_exclusion_and_release(tmp_path: Path) -> None:
    first, second = ProjectLock(tmp_path), ProjectLock(tmp_path, timeout=0)
    with first as acquired:
        assert acquired is first
        assert first.is_locked
        with pytest.raises(Timeout, match="already held") as caught:
            second.acquire()
        assert isinstance(caught.value, ProjectLockError)
        assert str(tmp_path / ".pipeline" / ".lock") in str(caught.value)
    assert not first.is_locked
    with second:
        assert second.is_locked
    with pytest.raises(RuntimeError, match="interrupted"), first:
        raise RuntimeError("interrupted")
    with second.acquire(timeout=0):
        assert second.is_locked
    assert not second.is_locked
    with first:
        with first:
            assert first.is_locked
        assert first.is_locked
    assert not first.is_locked


def test_project_lock_excludes_other_processes(tmp_path: Path) -> None:
    script = """
import sys
from pathlib import Path
from anvil.storage import ProjectLock, ProjectLockError
try:
    with ProjectLock(Path(sys.argv[1]), timeout=0):
        pass
except ProjectLockError:
    sys.exit(17)
"""
    with ProjectLock(tmp_path):
        result = subprocess.run(
            [sys.executable, "-c", script, str(tmp_path)],
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=10,
            check=False,
        )
    assert result.returncode == 17, result.stderr
    with ProjectLock(tmp_path, timeout=0):
        pass

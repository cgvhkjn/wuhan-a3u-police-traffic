"""C14 只在临时交付包中构造反例，不修改真实配置或审核材料。"""

from __future__ import annotations

import json
import shutil
from datetime import date, timedelta
from pathlib import Path

import pytest
import yaml

from .contract_gate import checks_perception_config as gate

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE, RAMP, HALL = gate._SITES


@pytest.fixture
def package(tmp_path):
    root = tmp_path / "package"
    (root / "configs/sites").mkdir(parents=True)
    for name in (*gate._SITES, gate._ACTIONS, gate._PLANS):
        shutil.copyfile(ROOT / name, root / name)
    return root


def _document(**fields):
    return {
        "doc_id": "fixture",
        "title": "测试",
        "question": "测试问题",
        "answer": "仅用于自动化测试",
        "status": "approved",
        "approved_by": "fixture-reviewer",
        "approved_at": "2020-01-01",
        "site_ids": [gate._SITES[RAMP]],
        **fields,
    }


def _save(path, data):
    path.write_text(yaml.safe_dump(data, allow_unicode=True), encoding="utf-8")


def test_missing_kb_does_not_hide_action_failure(package, monkeypatch, tmp_path):
    # 工作目录同名库不可用于弥补交付包缺件。
    foreign = tmp_path / "foreign"
    (foreign / "configs").mkdir(parents=True)
    _save(foreign / gate._KB, {"documents": [_document(site_ids=["*"])]})
    monkeypatch.chdir(foreign)
    actions = gate._load(package / gate._ACTIONS)
    actions["actions"][0]["approved_by"] = "TBD"
    _save(package / gate._ACTIONS, actions)
    report = gate._check_c14_site_yaml_kb_paths_and_cli(package)
    assert report.status == "FAIL" and report.severity == "P0"
    assert "全部三份配置 缺少文件" in report.detail
    assert "approved_by" in report.detail
    assert all(site in report.detail for site in gate._SITES.values())


@pytest.mark.parametrize(
    ("section", "field", "wrong"),
    [
        ("site", "site_id", gate._SITES[HALL]),
        ("hall_service", "knowledge_base_path", "../configs/hall_kb_approved.yaml"),
        ("hall_service", "knowledge_base_path", "src/hall_service/data/approved_kb.yaml"),
        ("hall_service", "knowledge_base_path", "C:/outside/kb.yaml"),
        ("hall_service", "knowledge_base_path", None),
        ("traffic_publicity", "action_script_path", "configs/stale.yaml"),
        ("traffic_timing", "offline_plans_path", "configs/stale.yaml"),
    ],
)
def test_mismatched_site_or_declared_path_cannot_be_masked_by_cli_flags(
    package, section, field, wrong
):
    site = package / RAMP
    data = gate._load(site)
    data[section][field] = wrong
    _save(site, data)
    report = gate._check_c14_site_yaml_kb_paths_and_cli(package)
    assert not report.passed and field in report.detail and site.name in report.detail
    assert gate._SITES[HALL] in report.detail


def test_closer_kb_cannot_shadow_declared_file(package):
    site = package / RAMP
    shadow = site.parent / gate._KB
    shadow.parent.mkdir()
    for path in (package / gate._KB, shadow):
        _save(path, {"documents": [_document()]})
    with pytest.raises(ValueError, match="同名"):
        gate._check_paths(package, site, gate._load(site))


def test_missing_file_must_not_fall_back_to_ancestor(package):
    outside = package.parent / gate._KB
    outside.parent.mkdir()
    _save(outside, {"documents": [_document()]})
    result = gate._check_c14_site_yaml_kb_paths_and_cli(package)
    assert not result.passed and "全部三份配置" in result.detail and "同名" in result.detail


@pytest.mark.parametrize(
    "raw",
    [
        {"demo_only": True, "documents": [_document()]},
        {"demo_only": "false", "documents": [_document()]},
        {"entries": [_document()]},
        {"documents": []},
        {"documents": [_document(), _document()]},
        {"documents": [_document(site_ids=[])]},
        {"documents": [_document(site_ids=[gate._SITES[HALL]])]},
        {"documents": [_document(status="draft")]},
        {"documents": [_document(approved_by="待确认")]},
        {"documents": [_document(approved_by="示例")]},
        {"documents": [_document(approved_at="")]},
        {"documents": [_document(approved_at=(date.today() + timedelta(days=1)).isoformat())]},
    ],
)
def test_reject_demo_unscoped_wrong_site_and_invalid_reviews(tmp_path, raw):
    kb = tmp_path / "kb.yaml"
    _save(kb, raw)
    with pytest.raises(ValueError):
        gate._formal_count(kb, gate._SITES[RAMP])


def test_duplicate_yaml_keys_are_not_last_value_wins(package):
    ramp = package / RAMP
    with ramp.open("a", encoding="utf-8") as file:
        file.write("\nsite: {}\n")
    result = gate._check_c14_site_yaml_kb_paths_and_cli(package)
    assert not result.passed and "重复键" in result.detail and gate._SITES[HALL] in result.detail
    kb = package / gate._KB
    kb.write_text("demo_only: true\ndemo_only: false\n", encoding="utf-8")
    with pytest.raises(ValueError, match="重复键"):
        gate._formal_count(kb, gate._SITES[RAMP])


def test_site_bound_runtime_only_counts_authorized_docs(package):
    kb = package / gate._KB
    _save(
        kb,
        {
            "documents": [
                _document(),
                _document(doc_id="shared", site_ids=["*"]),
                _document(doc_id="draft", status="draft"),
            ]
        },
    )
    assert gate._formal_count(kb, gate._SITES[RAMP]) == 2
    assert gate._formal_count(kb, gate._SITES[HALL]) == 1


def test_all_three_reports_must_match_independent_runtime_counts(package, monkeypatch):
    """模拟具有完整回执的 CLI，正式加载器及动作、配时文件仍独立读取。"""
    from orchestrator import cli

    _save(package / gate._KB, {"documents": [_document(site_ids=list(gate._SITES.values()))]})
    actions = gate._load(package / gate._ACTIONS)
    for action in actions["actions"]:
        action["approved_by"] = "fixture-reviewer"
    _save(package / gate._ACTIONS, actions)
    calls = []

    def main(argv):
        assert "--strict-production" in argv
        assert Path(argv[argv.index("--actions") + 1]) == package / gate._ACTIONS
        assert Path(argv[argv.index("--timing-plans") + 1]) == package / gate._PLANS
        rel = Path(argv[1]).relative_to(package).as_posix()
        calls.append(rel)
        print(
            json.dumps(
                {
                    "status": "PASS",
                    "site_id": gate._SITES[rel],
                    "strict_production": True,
                    "compliance_verified": True,
                    "resolved_kb_path": str(package / gate._KB),
                    "approved_kb_docs_count": 1,
                    "approved_actions_count": len(actions["actions"]),
                    "offline_timing_plans_count": len(gate._load(package / gate._PLANS)["plans"]),
                }
            )
        )
        return 0

    monkeypatch.setattr(cli, "main", main)
    assert gate._check_c14_site_yaml_kb_paths_and_cli(package).passed
    assert calls == list(gate._SITES)
    _save(package / gate._KB, {"documents": [_document()]})
    report = gate._check_c14_site_yaml_kb_paths_and_cli(package)
    assert (
        not report.passed
        and Path(HALL).name in report.detail
        and Path(TEMPLATE).name in report.detail
    )


@pytest.mark.parametrize("artifact", [gate._ACTIONS, gate._PLANS, TEMPLATE])
def test_missing_release_input_is_identified(package, artifact):
    (package / artifact).rename(package / "omitted.yaml")
    report = gate._check_c14_site_yaml_kb_paths_and_cli(package)
    assert not report.passed and Path(artifact).name in report.detail
    assert gate._SITES[HALL] in report.detail


def test_invalid_site_does_not_skip_remaining_sites(package):
    (package / TEMPLATE).write_text("site: [", encoding="utf-8")
    result = gate._check_c14_site_yaml_kb_paths_and_cli(package)
    assert not result.passed and Path(TEMPLATE).name in result.detail
    assert gate._SITES[RAMP] in result.detail and gate._SITES[HALL] in result.detail

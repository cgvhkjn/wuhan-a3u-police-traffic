"""核对专项收集、历史映射及同批 pytest JUnit。仅输出 JSON，不改写台账。"""

from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import xml.etree.ElementTree as ET
from collections import Counter
from contextlib import redirect_stdout
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
LEDGER = ROOT / "docs/acceptance/a3u_review_32"
TARGETS = (
    "tests/scenarios/test_stop_interleavings.py",
    "tests/scenarios/test_audit_identity.py",
    "tests/scenarios/test_offline_admission.py",
    "tests/scenarios/test_flow_site_binding.py",
    "tests/soak/test_alarm_clock.py",
    "tests/soak/test_publicity_handover.py",
    "tests/scenarios/check_audit_recovery.py",
    "tests/scenarios/check_dual_site_queue.py",
    "tests/soak/check_compensation_shutdown.py",
    "tests/soak/test_soak_8h.py::test_critical2_per_channel_shutdown_on_hal_error_and_false_receipt",
)
# 原 CSV 是历史证据。30b5dba 增量单列，后续变化需人工核对，禁止动态扩充基线。
ALARM_ADDITIONS = (
    "tests/soak/test_alarm_clock.py::test_supervisor_handles_new_h1_without_recovery_request",
    "tests/soak/test_alarm_clock.py::test_hardware_lock_requires_confirmed_recovery_after_clear",
)
KB_ADDITIONS = (
    "tests/scenarios/test_offline_admission.py::test_kb_without_local_review_blocks_hardware[missing-date]",
    "tests/scenarios/test_offline_admission.py::test_kb_without_local_review_blocks_hardware[missing-reviewer]",
    "tests/scenarios/test_offline_admission.py::test_kb_without_local_review_blocks_hardware[other-site]",
)
ADDITIONS = ALARM_ADDITIONS + KB_ADDITIONS


def _rows(file: str, count: int, key: str) -> list[dict[str, str]]:
    with (LEDGER / file).open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream, strict=True))
    keys = [row[key] for row in rows]
    if len(keys) != count or len(set(keys)) != count or any(not k or not k.strip() for k in keys):
        raise ValueError(f"{file} 要求 {count} 条非空唯一的 {key}")
    return rows


def inventory() -> dict[str, str]:
    cases = {
        row["pytest节点"]: row["历史短号或矩阵号"]
        for row in _rows("cases_510.csv", 510, "pytest节点")
    }
    stops = _rows("stop_225.csv", 225, "组合")
    for row in stops:
        key = row["组合"]
        node = f"{TARGETS[0]}::test_stop_matrix[{key}]"
        if row["当前节点"] != node or cases.get(node) != key:
            raise ValueError(f"{key} 停机矩阵与历史节点不一致")
    if {row["组合"] for row in stops} != {f"M{i:03d}" for i in range(1, 226)}:
        raise ValueError("停机矩阵必须完整覆盖 M001 至 M225")
    matrix = _rows("matrix_32.csv", 32, "复审编号")
    if {r["复审编号"] for r in matrix} != {
        f"P{level}-{i:02d}" for level, count in enumerate((7, 17, 8)) for i in range(1, count + 1)
    }:
        raise ValueError("复审编号或分级变化")
    tickets = _rows("queue_80.csv", 80, "测试票")
    groups = Counter((r["站点"], r["来源"]) for r in tickets)
    if groups != {(s, k): 20 for s in ("1F", "8F") for k in ("api", "manual")}:
        raise ValueError("叫号必须两站两源各 20 笔")
    _rows("assets_84.csv", 84, "索引")
    if len(set(ADDITIONS)) != len(ADDITIONS):
        raise ValueError("固定增量重复")
    if set(ADDITIONS) & cases.keys():
        raise ValueError("增量与历史台账重复")
    return {
        **cases,
        **dict.fromkeys(ALARM_ADDITIONS, "30b5dba增量"),
        **dict.fromkeys(KB_ADDITIONS, "cd688b4增量"),
    }


class Collection:
    def __init__(self):
        self.nodes: list[str] = []

    def pytest_collection_finish(self, session):
        self.nodes = [item.nodeid for item in session.items]


def difference(expected: dict[str, str], actual: list[str]) -> dict[str, list[str]]:
    counts = Counter(actual)
    return {
        "missing": sorted(expected.keys() - counts.keys()),
        "unexpected": sorted(counts.keys() - expected.keys()),
        "duplicates": sorted(k for k, v in counts.items() if v > 1),
    }


def junit_results(path: Path) -> tuple[list[str], dict[str, str]]:
    # 使用 pytest 的 classname + name 精确匹配，保留方括号内完整参数。
    root = ET.parse(path).getroot()
    if root.tag not in ("testsuite", "testsuites"):
        raise ValueError("不支持的 JUnit 根节点")
    nodes = []
    results = {}
    for case in root.iter("testcase"):
        module = case.attrib["classname"].replace(".", "/")
        node = f"{module}.py::{case.attrib['name']}"
        nodes.append(node)
        results[node] = next(
            (
                state
                for tag, state in (("error", "ERROR"), ("failure", "FAIL"), ("skipped", "SKIPPED"))
                if case.find(tag) is not None
            ),
            "PASS",
        )
    return nodes, results


def audit(junit: Path | None, exit_code: int | None) -> dict:
    if Path.cwd().resolve() != ROOT:
        raise ValueError("请在仓库根目录执行")
    expected = inventory()
    collected = Collection()
    with redirect_stdout(io.StringIO()) as log:
        code = pytest.main(
            ["--collect-only", "-q", "-p", "no:cacheprovider", *TARGETS], plugins=[collected]
        )
    if code:
        print(log.getvalue(), file=sys.stderr)
        raise ValueError(f"pytest 收集失败，退出码 {int(code)}")
    drift = difference(expected, collected.nodes)
    report = {
        "history": 510,
        "additions": ADDITIONS,
        "collected": len(collected.nodes),
        "collection_diff": drift,
        "inventory_ok": not any(drift.values()),
        "execution": "NOT_RUN",
        "targets": TARGETS,
    }
    if junit is not None:
        nodes, results = junit_results(junit)
        mismatch = difference(expected, nodes)
        counts = Counter(results.values())
        ok = (
            report["inventory_ok"]
            and not any(mismatch.values())
            and exit_code == 0
            and counts["PASS"] == len(expected)
        )
        report.update(
            execution="PASS" if ok else "BLOCKED",
            pytest_exit=exit_code,
            junit_diff=mismatch,
            counts=dict(counts),
            results=[
                {"node": node, "id": key, "status": results.get(node, "NOT_RUN")}
                for node, key in expected.items()
            ],
        )
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--junit", type=Path, help="仅限本次完整专项 JUnit，禁止混入默认全仓")
    parser.add_argument("--pytest-exit", type=int, help="生成该 JUnit 的 pytest 原始退出码")
    args = parser.parse_args(argv)
    if (args.junit is None) != (args.pytest_exit is None):
        parser.error("--junit 与 --pytest-exit 必须同时提供")
    try:
        report = audit(args.junit, args.pytest_exit)
    except (OSError, KeyError, ValueError, csv.Error, ET.ParseError) as exc:
        print(json.dumps({"execution": "BLOCKED", "error": str(exc)}, ensure_ascii=False))
        return 2
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["inventory_ok"] and report["execution"] != "BLOCKED" else 1


if __name__ == "__main__":
    raise SystemExit(main())

r"""武汉赛题3 跨组接口与协议秒级准入门禁（薄 CLI 入口，按职责调用 contract_gate 各子模块）。

用法示例：
  1) 检验当前已检出工作树（适合 CI 或本地分支自检）：
     python tests/scenarios/check_cross_team_contracts.py

  2) 在临时沙箱中只读合并 origin/main 与四方待合入 PR (#40/#42/#43/#44) 后全量核验（不污染工作区）：
     python tests/scenarios/check_cross_team_contracts.py --joint-prs

  3) 检验指定 Git 分支/提交：
     python tests/scenarios/check_cross_team_contracts.py --git-ref origin/main

  4) 输出可直接粘贴到 GitHub PR / Issue 的 Markdown 报告：
     python tests/scenarios/check_cross_team_contracts.py --joint-prs --markdown
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from pathlib import Path

_SCRIPT_DIR = str(Path(__file__).resolve().parent)
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

from contract_gate import (
    CheckResult,
    GateReport,
    format_markdown_report,
    format_terminal_report,
    prepare_snapshot,
)
from contract_gate.models import EXPECTED_IDS
from contract_gate.snapshot import parse_overlay_spec


def _default_repo_dir() -> Path:
    here = Path(__file__).resolve().parent
    for parent in (here, *here.parents):
        if (parent / "src" / "contracts").is_dir():
            return parent
    candidate = here / "wuhan-a3u-police-traffic"
    return candidate if candidate.exists() else here


def _purge_project_modules() -> None:
    prefixes = ("contracts", "orchestrator", "adapters", "hall_service", "dashboard", "perception")
    for name in list(sys.modules.keys()):
        if name == "src" or any(name == p or name.startswith(p + ".") for p in prefixes):
            sys.modules.pop(name, None)


def run_all_checks(snapshot_root: Path, label: str) -> GateReport:
    t0 = time.perf_counter()
    src_path = str(snapshot_root / "src")
    root_path = str(snapshot_root)
    _purge_project_modules()
    sys.path.insert(0, root_path)
    sys.path.insert(0, src_path)
    prev_disable = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        from contract_gate.checks_adapters import run_adapter_checks
        from contract_gate.checks_hall_dashboard import run_hall_dashboard_checks
        from contract_gate.checks_perception_config import run_perception_and_config_checks

        results: list[CheckResult] = []
        for group_name, runner in (
            ("Hall/Dashboard", run_hall_dashboard_checks),
            ("Adapters", run_adapter_checks),
            ("Perception/Config", run_perception_and_config_checks),
        ):
            try:
                results.extend(runner(snapshot_root))
            except (
                ImportError,
                AttributeError,
                OSError,
                TypeError,
                ValueError,
                RuntimeError,
                LookupError,
            ) as exc:
                results.append(
                    CheckResult(
                        check_id=f"ERR_{group_name.upper()}",
                        severity="P0",
                        boundary=group_name,
                        owners=("全组核对",),
                        title=f"{group_name} 契约检查组运行期未捕获异常",
                        passed=False,
                        detail=f"{type(exc).__name__}: {exc}",
                    )
                )
    finally:
        logging.disable(prev_disable)
        for p in (src_path, root_path):
            if p in sys.path:
                sys.path.remove(p)
        _purge_project_modules()

    ids = [r.check_id for r in results]
    missing = [key for key in EXPECTED_IDS if key not in ids]
    invalid = sorted({key for key in ids if key not in EXPECTED_IDS or ids.count(key) != 1})
    if missing or invalid:
        results.append(
            CheckResult(
                check_id="ERR_COVERAGE",
                severity="P0",
                boundary="QA",
                owners=("简浩",),
                title="门禁检查项不完整或重复",
                passed=False,
                detail=f"缺失 {missing}，重复或异常 {invalid}",
            )
        )
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return GateReport(target_label=label, elapsed_ms=elapsed_ms, results=results)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="武汉赛题3 跨组接口与协议秒级准入门禁（零 Token 自动核验四方模块对齐情况）"
    )
    parser.add_argument(
        "--repo",
        type=Path,
        default=_default_repo_dir(),
        help="Git 仓库或工作树路径（默认自动向上定位含 src/contracts 的仓库根目录）",
    )
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--joint-prs",
        action="store_true",
        help="在临时沙箱中只读合并 origin/main 与四方待合入 PR 分支 (#40/#42/#43/#44) 后执行全量跨组契约核验",
    )
    mode_group.add_argument(
        "--git-ref",
        default="",
        help="只读提取单个 Git 引用（如 origin/main）到临时目录执行契约核验",
    )
    mode_group.add_argument(
        "--worktree",
        type=Path,
        default=None,
        help="直接针对某个已检出的本地工作树目录执行契约核验",
    )
    parser.add_argument(
        "--base-ref",
        default="origin/main",
        help="--joint-prs 模式下的基线分支（默认 origin/main）",
    )
    parser.add_argument(
        "--overlay",
        action="append",
        default=[],
        help="自定义分支目录覆盖规则（可多次传入，格式 <git_ref>:<dir1>,<dir2>），不传则使用四方默认 PR 分支",
    )
    parser.add_argument(
        "--markdown",
        action="store_true",
        help="输出可直接粘贴至 GitHub PR / Issue 的 Markdown 报告表格",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.joint_prs:
        mode = "joint-prs"
        repo_dir = args.repo
        base_ref = args.base_ref
    elif args.git_ref:
        mode = "git-ref"
        repo_dir = args.repo
        base_ref = args.git_ref
    else:
        mode = "worktree"
        repo_dir = args.worktree or args.repo
        base_ref = args.base_ref

    overlays = tuple(parse_overlay_spec(s) for s in args.overlay)
    with prepare_snapshot(repo_dir, mode=mode, base_ref=base_ref, overlays=overlays) as snap:
        report = run_all_checks(snap.root, snap.label)

    output = format_markdown_report(report) if args.markdown else format_terminal_report(report)
    # Windows 管道可能采用 GBK，保留完整的中文及门禁符号。
    try:
        print(output)
    except UnicodeEncodeError:
        sys.stdout.reconfigure(encoding="utf-8")
        print(output)
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())

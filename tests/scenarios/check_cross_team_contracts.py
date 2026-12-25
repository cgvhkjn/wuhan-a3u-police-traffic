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
import hashlib
import logging
import platform
import subprocess
import sys
import tarfile
import time
from dataclasses import replace
from importlib import import_module
from pathlib import Path

if __package__:
    from . import contract_gate as gate
else:
    import contract_gate as gate

EXPECTED_IDS = gate.models.EXPECTED_IDS

# 调用原有断言，逐项记录异常。顺序与 C01 至 C14 的固定编号一致。
CHECKS = {
    "C01": (
        "hall_dashboard",
        "_check_c01_multisite_kb_hardware_admission",
        "本站正式库可用，异站拒绝",
    ),
    "C02": (
        "hall_dashboard",
        "_check_c02_dashboard_recovery_protocol",
        "认证身份与当前事件透传，旧凭据不可重放",
    ),
    "C03": ("hall_dashboard", "_check_c03_queue_finish_attempt_signature", "结算签名与默认值一致"),
    "C04": ("hall_dashboard", "_check_c04_queue_audit_metadata_ticket_no", "审计包含结构化票号"),
    "C05": (
        "hall_dashboard",
        "_check_c05_demo_dashboard_motion_audio_chain",
        "演示动作和语音均受理",
    ),
    "C06": ("hall_dashboard", "_check_c06_hall_query_result_site_id", "结果站点与请求一致"),
    "C07": (
        "adapters",
        "_check_c07_real_safety_software_estop_recovery",
        "软件急停受理后须复检，新风险撤销旧授权，旧事件不得重复解除或恢复",
    ),
    "C08": (
        "adapters",
        "_check_c08_real_nav_unknown_submission_recovery",
        "核销须绑定原始提交，停止或审计失败时阻断派发，可重试且仅一次有效核销，预热后只采信过窗同号实查",
    ),
    "C09": ("adapters", "_check_c09_custom_approved_action_dispatch", "自定义审核动作可派发"),
    "C10": ("adapters", "_check_c10_offline_speech_config_contract", "审核素材、版本及校验值匹配"),
    "C11": (
        "adapters",
        "_check_c11_sync_executor_signal_poll_and_audio_attr",
        "单步读灯一次，动作和音频之间不再读灯，变灯或过期须拦截或复位",
    ),
    "C12": (
        "perception_config",
        "_check_c12_blank_intersection_id_wildcard",
        "方案路口为空或匹配时均可推荐，异路口方案拒绝",
    ),
    "C13": (
        "perception_config",
        "_check_c13_virtual_clock_timing_snapshot",
        "显式虚拟时钟与配时一致",
    ),
    "C14": (
        "perception_config",
        "_check_c14_site_yaml_kb_paths_and_cli",
        "三配置严格校验、本站正式库及路径均通过",
    ),
}


def _nonpass(key: str, status: str, reason: str) -> gate.CheckResult:
    severity = (
        "P2"
        if key == "C06"
        else "P1"
        if key in {"C03", "C04", "C05", "C10", "C11", "C13"}
        else "P0"
    )
    return gate.CheckResult(
        key,
        severity,
        "QA",
        ("简浩",),
        CHECKS[key][2],
        False,
        reason,
        exception_status=status,
        expected=CHECKS[key][2],
    )


def _run_one(key: str, root: Path) -> gate.CheckResult:
    module, name, expected = CHECKS[key]
    try:
        checks = import_module(f"{gate.__name__}.checks_{module}")
        check = getattr(checks, name)
        result = check() if key in {"C03", "C06", "C12", "C13"} else check(root)
        if not isinstance(result, gate.CheckResult) or result.check_id != key:
            raise ValueError(f"{name} 返回无效结果或编号不匹配")
        return replace(result, expected=expected)
    except (Exception, SystemExit) as exc:  # noqa: BLE001 - 单项异常必须记 ERROR 并继续其余项
        return _nonpass(key, "ERROR", f"{name}: {type(exc).__name__}: {exc}")


def _default_repo_dir() -> Path:
    here = Path(__file__).resolve().parent
    for parent in (here, *here.parents):
        if (parent / "src" / "contracts").is_dir():
            return parent
    candidate = here / "wuhan-a3u-police-traffic"
    return candidate if candidate.exists() else here


def _project_modules():
    prefixes = {
        "src",
        "contracts",
        "orchestrator",
        "adapters",
        "hall_service",
        "dashboard",
        "perception",
    }
    return {k: v for k, v in sys.modules.copy().items() if k.partition(".")[0] in prefixes}


def run_all_checks(snapshot_root: Path, label: str, selected=EXPECTED_IDS) -> gate.GateReport:
    t0 = time.perf_counter()
    previous = _project_modules()
    old_path = sys.path.copy()
    prev_disable = logging.root.manager.disable
    try:
        for name in previous:
            sys.modules.pop(name)
        # 避免缺失模块从调用方工作树回退加载。
        sys.path[:] = [str(snapshot_root / "src"), str(snapshot_root)] + [
            path
            for path in old_path
            if not (Path(path) / "contracts").is_dir()
            and not (Path(path) / "src" / "contracts").is_dir()
        ]
        logging.disable(logging.CRITICAL)
        results = [
            _run_one(key, snapshot_root)
            if key in selected
            else _nonpass(key, "NOT_RUN", "本次未选")
            for key in EXPECTED_IDS
        ]
    finally:
        logging.disable(prev_disable)
        sys.path[:] = old_path
        for name in _project_modules():
            sys.modules.pop(name)
        sys.modules.update(previous)
    return gate.GateReport(label, (time.perf_counter() - t0) * 1000, results)


def _environment() -> dict[str, str]:
    script = Path(__file__).resolve()
    repo = script.parents[2]
    digest = hashlib.sha256()
    for file in [script, *sorted((script.parent / "contract_gate").glob("*.py"))]:
        digest.update(file.name.encode())
        digest.update(file.read_bytes())
    version = "unknown"
    if (repo / ".git").exists():
        version = gate.snapshot.git_info(repo, "rev-parse", "HEAD")
        if gate.snapshot.git_info(
            repo, "status", "--porcelain", "--", str(script), str(script.parent / "contract_gate")
        ):
            version += "+dirty"
    return {
        "python": platform.python_version(),
        "os": platform.system(),
        "checker": version,
        "checker_sha256": digest.hexdigest(),
        "mode": "offline",
    }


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
        default=None,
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
        default=None,
        help="--joint-prs 模式下的基线分支（默认 origin/main）",
    )
    parser.add_argument(
        "--overlay",
        action="append",
        default=[],
        help="自定义分支目录覆盖规则（可多次传入，格式 <git_ref>:<dir1>,<dir2>），传入后替换全部四方默认规则，追加验收目录请用 --qa-ref",
    )
    parser.add_argument(
        "--markdown",
        action="store_true",
        help="输出可直接粘贴至 GitHub PR / Issue 的 Markdown 报告表格",
    )
    parser.add_argument(
        "--qa-ref", help="在联合快照中追加 #29 的四个验收目录，检查器仍取自本地 #46"
    )
    parser.add_argument(
        "--check", choices=EXPECTED_IDS, action="append", help="可重复选择，部分运行不得放行"
    )
    parser.add_argument("--require-complete", action="store_true", help="拒绝部分选择")
    parser.add_argument("--json", action="store_true", help="输出机器可读的 JSON")
    parser.add_argument(
        "--report-dir", type=Path, help="另存 JSON 和 Markdown 至全新目录，禁止覆盖"
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.base_ref is not None and not args.joint_prs:
        parser.error("--base-ref 仅用于 --joint-prs")
    if args.git_ref == "" or args.base_ref == "":
        parser.error("Git 引用不能为空")
    selected = args.check or EXPECTED_IDS
    if len(set(selected)) != len(selected):
        parser.error("--check 编号重复")
    if args.require_complete and set(selected) != set(EXPECTED_IDS):
        parser.error("--require-complete 要求 C01 至 C14 全部执行")
    if args.markdown and args.json:
        parser.error("--markdown 与 --json 不能同时指定")
    mode = "joint-prs" if args.joint_prs else "git-ref" if args.git_ref else "worktree"
    try:
        overlays = tuple(gate.snapshot.parse_overlay_spec(s) for s in args.overlay)
        with gate.prepare_snapshot(
            args.worktree or args.repo,
            mode=mode,
            base_ref=args.git_ref or args.base_ref or "origin/main",
            overlays=overlays,
            qa_ref=args.qa_ref,
        ) as snap:
            report = run_all_checks(snap.root, snap.label, selected)
            report.source_commits = snap.sources
    except (ValueError, OSError, tarfile.TarError, subprocess.CalledProcessError) as exc:
        report = gate.GateReport(
            mode, 0, [_nonpass(key, "BLOCKED", f"快照不可用 {exc}") for key in EXPECTED_IDS]
        )
    report.environment = _environment()
    if args.report_dir:
        try:
            args.report_dir.mkdir(parents=True, exist_ok=False)
            (args.report_dir / "gate.json").write_text(report.to_json(), encoding="utf-8")
            (args.report_dir / "gate.md").write_text(
                gate.format_markdown_report(report), encoding="utf-8"
            )
        except OSError as exc:
            parser.error(f"无法保存报告 {exc}")

    output = (
        report.to_json()
        if args.json
        else (
            gate.format_markdown_report(report)
            if args.markdown
            else gate.format_terminal_report(report)
        )
    )
    # Windows 管道可能采用 GBK，保留完整的中文及门禁符号。
    try:
        print(output)
    except UnicodeEncodeError:
        sys.stdout.reconfigure(encoding="utf-8")
        print(output)
    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())

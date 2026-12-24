"""队长集成治理 CLI：跨点位配置合规校验工具。

示例：
    python -m orchestrator.cli validate-config configs/scene_template.yaml \
        --actions configs/approved_actions.yaml \
        --timing-plans configs/traffic_timing_plans_template.yaml
"""

from __future__ import annotations

from datetime import date
import argparse
import json
import re
import sys
from pathlib import Path

import yaml

from .compliance import PLACEHOLDER_APPROVAL_MARKERS, find_placeholder_action_approvals
from .config_loader import (
    load_approved_actions,
    load_offline_timing_plans,
    load_site_config,
)


class _StrictKbLoader(yaml.SafeLoader):
    """与 hall_service.knowledge_base._KnowledgeLoader 保持一致，保留日期原始文本。"""


_StrictKbLoader.add_constructor("tag:yaml.org,2002:timestamp", _StrictKbLoader.construct_scalar)
_DEMO_REVIEWER_RE = re.compile(r"示例|(?:待|未).{0,12}审")


def _resolve_kb_path_anchored(site_config_path: Path, kb_rel: str) -> Path | None:
    """P1-R18：以站点配置文件所在路径为锚点解析相对知识库路径，杜绝不同 cwd 下校验 A 却加载 B。"""
    kb_path = Path(kb_rel)
    if kb_path.is_absolute():
        return kb_path if kb_path.exists() else None
    site_resolved = site_config_path.resolve()
    candidates = [site_resolved.parent / kb_path]
    for parent in site_resolved.parents:
        candidates.append(parent / kb_path)
    return next((p for p in candidates if p.exists()), None)


def _is_truthy_demo_flag(raw_flag: object) -> bool:
    """严格拦截布尔 True、字符串 'true'/'yes'/'1' 或任何非 False/None 的非法 demo_only 声明。"""
    if raw_flag is None or raw_flag is False:
        return False
    if raw_flag is True:
        return True
    if isinstance(raw_flag, str):
        return raw_flag.strip().lower() not in ("", "false", "0", "no", "off")
    return True


def _has_formal_review_record(item: dict) -> bool:
    approver = str(item.get("approved_by", "") or "").strip()
    if not approver or _DEMO_REVIEWER_RE.search(approver):
        return False
    approver_upper = approver.upper()
    if any(m.upper() in approver_upper or m in approver for m in PLACEHOLDER_APPROVAL_MARKERS):
        return False
    approved_at_raw = item.get("approved_at")
    if not isinstance(approved_at_raw, str) or not approved_at_raw.strip():
        return False
    approved_at = approved_at_raw.strip()
    try:
        reviewed_on = date.fromisoformat(approved_at)
    except ValueError:
        return False
    return reviewed_on.isoformat() == approved_at and reviewed_on <= date.today()


def _validate_formal_kb_file(site_config_path: Path, expected_site_id: str) -> tuple[int, str]:
    """P1-R18：对齐 ApprovedKnowledgeBase 正式加载策略核验同站有效已审核条目数，与运行时保持一致。"""
    raw_site = yaml.safe_load(site_config_path.read_text(encoding="utf-8")) or {}
    hall_cfg = raw_site.get("hall_service") or {}
    kb_rel = str(hall_cfg.get("knowledge_base_path", "") or "").strip()
    if not kb_rel:
        raise ValueError("硬件/进场严格校验失败：站点配置缺少 hall_service.knowledge_base_path")
    resolved = _resolve_kb_path_anchored(site_config_path, kb_rel)
    if resolved is None:
        raise ValueError(f"硬件/进场严格校验失败：正式审核知识库文件不存在（{kb_rel}）")
    kb_raw = yaml.load(resolved.read_text(encoding="utf-8"), Loader=_StrictKbLoader)
    if isinstance(kb_raw, dict):
        if _is_truthy_demo_flag(kb_raw.get("demo_only")):
            raise ValueError(f"硬件/进场严格校验失败：知识库 {kb_rel} 标记为 demo_only 或含非法 demo_only 值")
        if "documents" not in kb_raw or not isinstance(kb_raw.get("documents"), list):
            raise ValueError(
                f"硬件/进场严格校验失败：知识库 {kb_rel} 缺少合法 documents 列表结构（不接受 entries/items）"
            )
        items = kb_raw["documents"]
    elif isinstance(kb_raw, list):
        items = kb_raw
    else:
        raise ValueError(f"硬件/进场严格校验失败：知识库 {kb_rel} 顶层结构无效")

    seen_ids: set[str] = set()
    approved_count = 0
    for item in items:
        if not isinstance(item, dict):
            raise ValueError(f"硬件/进场严格校验失败：知识库 {kb_rel} 包含非对象条目")
        doc_id = str(item.get("doc_id", "") or "").strip()
        title = str(item.get("title", "") or "").strip()
        answer = str(item.get("answer", "") or "").strip()
        question = str(item.get("question", "") or "").strip()
        if not (doc_id and title and answer and question):
            raise ValueError(f"硬件/进场严格校验失败：知识库 {kb_rel} 条目缺少 doc_id/title/question/answer")
        if doc_id in seen_ids:
            raise ValueError(f"硬件/进场严格校验失败：知识库 {kb_rel} 存在重复 doc_id={doc_id}")
        seen_ids.add(doc_id)
        if item.get("status") != "approved":
            continue
        if not _has_formal_review_record(item):
            continue
        raw_sites = item.get("site_ids")
        if not isinstance(raw_sites, list) or not raw_sites:
            # 非 demo 正式模式禁止无 site_ids 约束的条目充当本站正式库
            continue
        clean_sites = {str(s).strip() for s in raw_sites if isinstance(s, str) and s.strip()}
        if "*" not in clean_sites and expected_site_id not in clean_sites:
            continue
        approved_count += 1
    if approved_count <= 0:
        raise ValueError(
            f"硬件/进场严格校验失败：知识库 {kb_rel} 中无适用于站点 {expected_site_id} 且带有效审批人与审批日期的 approved 条目"
        )
    return approved_count, str(resolved)


def cmd_validate_config(args: argparse.Namespace) -> int:
    site_path = Path(args.site_config)
    site = load_site_config(site_path)
    enforce_production = bool(args.strict_production) or site.mode == "hardware"
    summary: dict[str, object] = {
        "status": "PASS",
        "site_id": site.site_id,
        "site_name": site.site_name,
        "mode": site.mode,
        "robot_model": site.robot_model,
        "network_mode": site.network_mode,
        "prefer_offline_audio": site.prefer_offline_audio,
        "alert_poll_interval_sec": site.polling_guard.alert_poll_interval_sec,
        "audio_poll_interval_sec": site.polling_guard.audio_poll_interval_sec,
        "compliance_verified": True,
        "strict_production": enforce_production,
    }
    if args.actions:
        actions = load_approved_actions(Path(args.actions))
        if enforce_production:
            bad_ids = find_placeholder_action_approvals(actions)
            if bad_ids:
                raise ValueError(
                    f"进场严格校验失败：动作 {', '.join(bad_ids)} 的 approved_by 仍为待确认占位值"
                )
        summary["approved_actions_count"] = len(actions)
    elif enforce_production:
        raise ValueError("进场严格校验或 hardware 模式必须提供 --actions 审核动作表")
    if enforce_production:
        kb_count, kb_resolved_path = _validate_formal_kb_file(site_path, site.site_id)
        summary["approved_kb_docs_count"] = kb_count
        summary["resolved_kb_path"] = kb_resolved_path
    if args.timing_plans:
        plans = load_offline_timing_plans(Path(args.timing_plans))
        summary["offline_timing_plans_count"] = len(plans)

    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="orchestrator.cli",
        description="武汉赛题3（A3U开发版）队长集成与配置合规校验工具",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_val = sub.add_parser("validate-config", help="校验声明式点位配置、动作表与离线红绿灯方案合规性")
    p_val.add_argument("site_config", help="站点配置文件路径（如 configs/scene_template.yaml）")
    p_val.add_argument("--actions", default="", help="审核动作话术表路径（如 configs/approved_actions.yaml）")
    p_val.add_argument("--timing-plans", default="", help="交警离线红绿灯方案路径")
    p_val.add_argument(
        "--strict-production",
        action="store_true",
        help="进场严格校验模式：拒绝含“待确认/TBD/TODO”占位审批词的动作物料",
    )
    p_val.set_defaults(func=cmd_validate_config)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except Exception as exc:
        print(json.dumps({"status": "FAIL", "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

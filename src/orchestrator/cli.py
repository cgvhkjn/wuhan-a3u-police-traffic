"""队长集成治理 CLI：跨点位配置合规校验工具。

示例：
    python -m orchestrator.cli validate-config configs/scene_template.yaml \
        --actions configs/approved_actions.yaml \
        --timing-plans configs/traffic_timing_plans_template.yaml
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import yaml

from .compliance import PLACEHOLDER_APPROVAL_MARKERS, find_placeholder_action_approvals
from .config_loader import (
    load_approved_actions,
    load_offline_timing_plans,
    load_site_config,
)


def _validate_formal_kb_file(site_config_path: Path) -> int:
    """hardware / strict-production 模式下核验站点引用的正式审核知识库文件存在且非 demo_only。"""
    raw_site = yaml.safe_load(site_config_path.read_text(encoding="utf-8")) or {}
    hall_cfg = raw_site.get("hall_service") or {}
    kb_rel = str(hall_cfg.get("knowledge_base_path", "") or "").strip()
    if not kb_rel:
        raise ValueError("硬件/进场严格校验失败：站点配置缺少 hall_service.knowledge_base_path")
    kb_path = Path(kb_rel)
    if not kb_path.is_absolute():
        candidates = [Path.cwd() / kb_path, site_config_path.parent / kb_path]
        # 兼容从任意工作目录传入仓库内 configs/sites/*.yaml
        for parent in site_config_path.resolve().parents:
            candidates.append(parent / kb_path)
        resolved = next((p for p in candidates if p.exists()), None)
    else:
        resolved = kb_path if kb_path.exists() else None
    if resolved is None:
        raise ValueError(f"硬件/进场严格校验失败：正式审核知识库文件不存在（{kb_rel}）")
    kb_raw = yaml.safe_load(resolved.read_text(encoding="utf-8"))
    if isinstance(kb_raw, dict) and kb_raw.get("demo_only") is True:
        raise ValueError(f"硬件/进场严格校验失败：知识库 {kb_rel} 标记为 demo_only 演示数据")
    items = (
        kb_raw.get("documents", kb_raw.get("entries", kb_raw.get("items", [])))
        if isinstance(kb_raw, dict)
        else (kb_raw if isinstance(kb_raw, list) else [])
    )
    approved_count = 0
    for item in items:
        if not isinstance(item, dict) or item.get("status") != "approved":
            continue
        approver = str(item.get("approved_by", "") or "").strip()
        if not approver:
            continue
        approver_lower = approver.lower()
        if any(m.lower() in approver_lower for m in PLACEHOLDER_APPROVAL_MARKERS):
            continue
        approved_count += 1
    if approved_count <= 0:
        raise ValueError(
            f"硬件/进场严格校验失败：知识库 {kb_rel} 中无带正式审批人且 status=approved 的审核条目"
        )
    return approved_count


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
        summary["approved_kb_docs_count"] = _validate_formal_kb_file(site_path)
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

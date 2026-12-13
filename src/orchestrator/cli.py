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

from .config_loader import (
    load_approved_actions,
    load_offline_timing_plans,
    load_site_config,
)


_PLACEHOLDER_APPROVAL_MARKERS = ("待确认", "TBD", "TODO", "PLACEHOLDER")


def cmd_validate_config(args: argparse.Namespace) -> int:
    site = load_site_config(Path(args.site_config))
    summary: dict[str, object] = {
        "status": "PASS",
        "site_id": site.site_id,
        "site_name": site.site_name,
        "robot_model": site.robot_model,
        "network_mode": site.network_mode,
        "prefer_offline_audio": site.prefer_offline_audio,
        "alert_poll_interval_sec": site.polling_guard.alert_poll_interval_sec,
        "audio_poll_interval_sec": site.polling_guard.audio_poll_interval_sec,
        "compliance_verified": True,
        "strict_production": bool(args.strict_production),
    }
    if args.actions:
        actions = load_approved_actions(Path(args.actions))
        if args.strict_production:
            for unit in actions.values():
                approver = unit.approved_by.strip()
                upper = approver.upper()
                if not approver or any(m in upper or m in approver for m in _PLACEHOLDER_APPROVAL_MARKERS):
                    raise ValueError(
                        f"进场严格校验失败：动作 {unit.action_id} 的 approved_by={unit.approved_by!r} 仍为待确认占位值"
                    )
        summary["approved_actions_count"] = len(actions)
    elif args.strict_production:
        raise ValueError("进场严格校验模式必须提供 --actions 审核动作表")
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

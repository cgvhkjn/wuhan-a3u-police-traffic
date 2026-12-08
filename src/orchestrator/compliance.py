"""运行时合规红线守卫（武汉赛区赛题 3 强约束）。"""

from __future__ import annotations

import re

from contracts.models import (
    AuthorizedCommand,
    ComplianceConfig,
    TimingRecommendation,
    VisionEvent,
)

# 防御性拦截：禁止匿名 track_id 被误填入疑似中国大陆车牌号或身份证号
_PLATE_PATTERN = re.compile(r"[京津沪渝冀豫云辽黑湘皖鲁新苏浙赣鄂桂甘晋蒙陕吉闽贵粤青藏川宁琼][A-Z][A-Z0-9]{4,6}")
_ID_CARD_PATTERN = re.compile(r"\b\d{17}[\dXx]\b")


class ComplianceViolationError(RuntimeError):
    """触发赛题合规红线时抛出的受控异常。"""


def verify_compliance_config(cfg: ComplianceConfig) -> None:
    if (
        cfg.allow_real_traffic_command
        or cfg.allow_identity_recognition
        or cfg.allow_auto_enforcement
        or cfg.allow_real_signal_control
        or not cfg.require_human_review
    ):
        raise ComplianceViolationError("站点配置违反武汉赛区合规红线")


def verify_vision_event_anonymous(event: VisionEvent) -> None:
    if _PLATE_PATTERN.search(event.track_id) or _ID_CARD_PATTERN.search(event.track_id):
        raise ComplianceViolationError(f"禁止身份识别：track_id 疑似包含身份/车牌信息 ({event.track_id})")


def verify_authorized_command(cmd: AuthorizedCommand) -> None:
    if not cmd.authorized or not cmd.operator_id.strip():
        raise ComplianceViolationError(f"未授权人工指令被拦截：command_id={cmd.command_id}")


def verify_timing_recommendation(rec: TimingRecommendation) -> None:
    if not rec.simulation_only:
        raise ComplianceViolationError("信号配时建议必须仅用于模拟信号灯验证，严禁接入真实信控")

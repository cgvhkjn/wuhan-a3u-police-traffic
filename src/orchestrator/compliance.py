"""运行时合规红线守卫（武汉赛区赛题 3 强约束）。"""

from __future__ import annotations

import re

from contracts.models import (
    ApprovedActionUnit,
    AuthorizedCommand,
    ComplianceConfig,
    TimingRecommendation,
    VisionEvent,
)

# 防御性拦截：禁止匿名字段被误填入疑似中国大陆车牌号、身份证号或手机号
_PLATE_PATTERN = re.compile(
    r"[京津沪渝冀豫云辽黑湘皖鲁新苏浙赣鄂桂甘晋蒙陕吉闽贵粤青藏川宁琼][A-Z][A-Z0-9]{4,6}",
    re.IGNORECASE,
)
_ID_CARD_PATTERN = re.compile(r"(?<!\d)\d{17}[\dXx](?!\d)")
_PHONE_PATTERN = re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)")
PLACEHOLDER_APPROVAL_MARKERS = ("待确认", "TBD", "TODO", "PLACEHOLDER")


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


def _contains_identity_pattern(text: str) -> bool:
    return bool(
        _PLATE_PATTERN.search(text)
        or _ID_CARD_PATTERN.search(text)
        or _PHONE_PATTERN.search(text)
    )


def verify_vision_event_anonymous(event: VisionEvent) -> None:
    for field_name, value in (
        ("track_id", event.track_id),
        ("snapshot_ref", event.snapshot_ref),
        ("description", event.description),
    ):
        if value and _contains_identity_pattern(value):
            raise ComplianceViolationError(
                f"禁止身份识别：{field_name} 疑似包含身份/车牌信息 ({redact_audit_text(value)})"
            )


def verify_authorized_command(cmd: AuthorizedCommand) -> None:
    if not cmd.authorized or not cmd.operator_id.strip():
        raise ComplianceViolationError(
            f"未授权人工指令被拦截：command_id={redact_audit_text(cmd.command_id)}"
        )


def verify_timing_recommendation(rec: TimingRecommendation) -> None:
    if not rec.simulation_only:
        raise ComplianceViolationError("信号配时建议必须仅用于模拟信号灯验证，严禁接入真实信控")


def find_placeholder_action_approvals(
    actions: dict[str, ApprovedActionUnit],
) -> list[str]:
    """返回所有审批人为空或仍含待确认占位词的动作 ID（P0-07 生产/硬件门禁共享）。"""
    invalid: list[str] = []
    for action_id, unit in actions.items():
        approver = (unit.approved_by or "").strip()
        upper = approver.upper()
        if not approver or any(
            marker in upper or marker in approver for marker in PLACEHOLDER_APPROVAL_MARKERS
        ):
            invalid.append(action_id)
    return invalid


def redact_audit_text(text: str) -> str:
    """对编排层写入审计的自由/来源字符串做脱敏保护（P2-04 / P2-R04）。"""
    if not text:
        return ""
    masked = _ID_CARD_PATTERN.sub("[已脱敏]", text)
    masked = _PHONE_PATTERN.sub("[已脱敏]", masked)
    masked = _PLATE_PATTERN.sub("[已脱敏]", masked)
    return masked


def redact_audit_value(value: object) -> object:
    """P2-R04：递归对审计摘要、嵌套字典、列表与异常文本统一脱敏，保留合法业务标识。"""
    if isinstance(value, str):
        return redact_audit_text(value)
    if isinstance(value, BaseException):
        return redact_audit_text(str(value))
    if isinstance(value, dict):
        return {
            (redact_audit_text(k) if isinstance(k, str) else k): redact_audit_value(v)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [redact_audit_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(redact_audit_value(item) for item in value)
    if isinstance(value, set):
        return [redact_audit_value(item) for item in sorted(value, key=str)]
    return value

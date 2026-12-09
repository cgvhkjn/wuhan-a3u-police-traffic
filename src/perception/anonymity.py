"""匿名化硬约束（第二道防线）。

第一道在 detection.py 的类别白名单；本模块保证任何进入 VisionEvent 的
track_id / snapshot_ref / description 都不可能携带人脸 ID、姓名、车牌或身份证信息。
正则与 src/orchestrator/compliance.py 的加固版保持一致（队长 964e3f0）。
"""

from __future__ import annotations

import hashlib
import re
from pathlib import PurePosixPath, PureWindowsPath

# 车牌：省份简称 + 字母 + 4~6 位字母数字；IGNORECASE 拦截 "鄂a12345.jpg"。
_PLATE_PATTERN = re.compile(
    r"[京津沪渝冀豫云辽黑湘皖鲁新苏浙赣鄂桂甘晋蒙陕吉闽贵粤青藏川宁琼]"
    r"[A-Z][A-Z0-9]{4,6}",
    re.IGNORECASE,
)
# 身份证：18 位，前后不得紧贴数字。原 \b 在下划线边界不成立，会放行
# snap_110101199001011234.jpg 与 id_110101199001011234。
_ID_CARD_PATTERN = re.compile(r"(?<!\d)\d{17}[\dXx](?!\d)")
_TRACK_PATTERN = re.compile(r"^T[0-9A-F]{4,16}$")
_FORBIDDEN_FIELDS = frozenset(
    {"face", "face_id", "plate", "plate_no", "license_plate", "name", "person_name", "id_card"}
)


class AnonymityViolation(ValueError):
    """试图输出身份信息时抛出，调用方必须终止该事件输出。"""


def contains_identity_pattern(text: str) -> bool:
    """对完整字符串（含路径与下划线边界）检测疑似车牌/身份证。"""

    return bool(text) and bool(
        _PLATE_PATTERN.search(text) or _ID_CARD_PATTERN.search(text)
    )


def make_anonymous_track_id(raw: str) -> str:
    """将任意上游标识转换为匿名 track_id；疑似身份信息直接拒绝。"""

    if not isinstance(raw, str):
        raise TypeError("track_id 必须是字符串，禁止传入数字/对象形式的身份标识")
    value = raw.strip().upper()
    if not value:
        raise AnonymityViolation("track_id 不得为空")
    if contains_identity_pattern(value):
        raise AnonymityViolation("track_id 疑似车牌/身份证，已拒绝")
    if _TRACK_PATTERN.fullmatch(value):
        return value
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:8].upper()
    return "T" + digest


def mask_snapshot_ref(ref: str) -> str:
    """证据帧引用只保留文件名，且禁止身份样式字段。"""

    if not isinstance(ref, str):
        raise TypeError("snapshot_ref 必须是字符串")
    # 先查完整串（含路径），再取文件名，避免路径中的身份模式被切掉。
    if contains_identity_pattern(ref):
        raise AnonymityViolation("snapshot_ref 疑似包含身份信息，已拒绝")
    name = PurePosixPath(ref.replace("\\", "/")).name or PureWindowsPath(ref).name
    candidate = name.strip()[:120]
    if contains_identity_pattern(candidate):
        raise AnonymityViolation("snapshot_ref 文件名疑似包含身份信息，已拒绝")
    return candidate


def assert_anonymous_event(event) -> None:
    """事件进入输出队列前的最终红线检查（不可绕过）。"""

    track_id = getattr(event, "track_id", None)
    if not isinstance(track_id, str):
        raise AnonymityViolation("VisionEvent.track_id 必须是匿名字符串")
    if not _TRACK_PATTERN.fullmatch(track_id):
        raise AnonymityViolation(f"非法匿名 track_id：{track_id}")
    if contains_identity_pattern(track_id):
        raise AnonymityViolation("VisionEvent.track_id 疑似身份信息")

    model_fields = getattr(type(event), "model_fields", None)
    if model_fields:
        leaked = _FORBIDDEN_FIELDS.intersection(model_fields.keys())
        if leaked:
            raise AnonymityViolation(f"VisionEvent 含禁止的身份字段：{sorted(leaked)}")

    # 严格校验完整 snapshot_ref（含路径），并要求字段值与遮盖结果一致，
    # 避免调用方绕过 mask_snapshot_ref 直接写入原始路径。
    snapshot_ref = getattr(event, "snapshot_ref", "")
    if snapshot_ref:
        if contains_identity_pattern(snapshot_ref):
            raise AnonymityViolation("snapshot_ref 完整路径含身份信息")
        if snapshot_ref != mask_snapshot_ref(snapshot_ref):
            raise AnonymityViolation("snapshot_ref 必须是已遮盖的文件名，不得含路径")

    description = getattr(event, "description", "")
    if description and contains_identity_pattern(description):
        raise AnonymityViolation("description 含身份信息")

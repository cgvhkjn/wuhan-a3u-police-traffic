"""匿名化硬约束（第二道防线）。

第一道在 detection.py 的类别白名单；本模块保证任何进入 VisionEvent 的
track_id / snapshot_ref 都不可能携带人脸 ID、姓名、车牌或身份证信息。
"""

from __future__ import annotations

import hashlib
import re
from pathlib import PurePosixPath, PureWindowsPath

_TRACK_PATTERN = re.compile(r"^T[0-9A-F]{4,16}$")
_PLATE_PATTERN = re.compile(
    r"[京津沪渝冀豫云辽黑湘皖鲁新苏浙赣鄂桂甘晋蒙陕吉闽贵粤青藏川宁琼][A-Z][A-Z0-9]{4,6}"
)
_ID_CARD_PATTERN = re.compile(r"\b\d{17}[\dXx]\b")
_FORBIDDEN_FIELDS = frozenset(
    {"face", "face_id", "plate", "plate_no", "license_plate", "name", "person_name", "id_card"}
)


class AnonymityViolation(ValueError):
    """试图输出身份信息时抛出，调用方必须终止该事件输出。"""


def make_anonymous_track_id(raw: str) -> str:
    """将任意上游标识转换为匿名 track_id；疑似身份信息直接拒绝。"""

    if not isinstance(raw, str):
        raise TypeError("track_id 必须是字符串，禁止传入数字/对象形式的身份标识")
    value = raw.strip().upper()
    if not value:
        raise AnonymityViolation("track_id 不得为空")
    if _PLATE_PATTERN.search(value) or _ID_CARD_PATTERN.search(value):
        raise AnonymityViolation("track_id 疑似车牌/身份证，已拒绝")
    if _TRACK_PATTERN.fullmatch(value):
        return value
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:8].upper()
    return "T" + digest


def mask_snapshot_ref(ref: str) -> str:
    """证据帧引用只保留文件名，且禁止身份样式字段。"""

    if not isinstance(ref, str):
        raise TypeError("snapshot_ref 必须是字符串")
    name = PurePosixPath(ref.replace("\\", "/")).name or PureWindowsPath(ref).name
    candidate = name.strip()[:120]
    if _PLATE_PATTERN.search(candidate) or _ID_CARD_PATTERN.search(candidate):
        raise AnonymityViolation("snapshot_ref 疑似包含身份信息，已拒绝")
    return candidate


def assert_anonymous_event(event) -> None:
    """在事件进入输出队列前做最终红线检查。"""

    track_id = getattr(event, "track_id", None)
    if not isinstance(track_id, str):
        raise AnonymityViolation("VisionEvent.track_id 必须是匿名字符串")
    if not _TRACK_PATTERN.fullmatch(track_id):
        raise AnonymityViolation(f"非法匿名 track_id：{track_id}")
    if _PLATE_PATTERN.search(track_id) or _ID_CARD_PATTERN.search(track_id):
        raise AnonymityViolation("VisionEvent.track_id 疑似身份信息")

    model_fields = getattr(type(event), "model_fields", None)
    if model_fields:
        leaked = _FORBIDDEN_FIELDS.intersection(model_fields.keys())
        if leaked:
            raise AnonymityViolation(f"VisionEvent 含禁止的身份字段：{sorted(leaked)}")

    snapshot_ref = getattr(event, "snapshot_ref", "")
    if snapshot_ref:
        mask_snapshot_ref(snapshot_ref)

"""检测底座抽象与匿名化类别白名单。

身份识别红线在源头执行：任何 face/plate/name 类检测在进入跟踪前即被丢弃，
而不是等到输出事件时再过滤。
"""

from __future__ import annotations

from typing import Iterable, Protocol

from .types import Detection, Frame

# 允许进入后续跟踪/判定的类别。新增类别必须显式修改本白名单并补测试。
ALLOWED_LABELS = frozenset(
    {
        "helmet",
        "no_helmet",
        "rider",
        "person",
        "motorcycle",
        "electric_bicycle",
        "bicycle",
        "car",
        "bus",
        "truck",
        "traffic_light_red",
        "traffic_light_green",
        "traffic_light_yellow",
        "cone",
        "obstacle",
    }
)

# 明确禁止的身份类标签（即使上游模型误输出也必须丢弃）。
IDENTITY_LABELS = frozenset(
    {
        "face",
        "human_face",
        "plate",
        "license_plate",
        "car_plate",
        "person_id",
        "name",
        "id_card",
    }
)

VEHICLE_LABELS = frozenset(
    {"motorcycle", "electric_bicycle", "bicycle", "car", "bus", "truck"}
)
# 二轮车：违规载人与骑手关联仅对这些类别，排除 car/bus/truck。
TWO_WHEELER_LABELS = frozenset({"motorcycle", "electric_bicycle", "bicycle"})
RIDER_LABELS = frozenset({"rider", "person"})
OBSTACLE_LABELS = frozenset({"cone", "obstacle"})


class DetectorPort(Protocol):
    def detect(self, frame: Frame) -> list[Detection]:
        """返回一帧的匿名检测结果。"""


def filter_anonymous_detections(detections: Iterable[Detection]) -> list[Detection]:
    """仅保留白名单类别；身份类与非白名单类统一丢弃。"""

    out: list[Detection] = []
    for det in detections:
        label = det.label.strip().lower()
        if label in IDENTITY_LABELS:
            continue
        if label not in ALLOWED_LABELS:
            continue
        out.append(
            Detection(
                label=label,
                bbox=det.bbox,
                confidence=det.confidence,
                track_id=det.track_id,
            )
        )
    return out


class MockDetector:
    """本地/无真机调试用的确定性检测器。

    可传入固定检测列表，或传入 ``callable(frame) -> list[Detection]``。
    """

    def __init__(
        self,
        detections: Iterable[Detection] | None = None,
        fn=None,
        healthy: bool = True,
    ) -> None:
        self._detections = list(detections or [])
        self._fn = fn
        self.healthy = healthy

    def detect(self, frame: Frame) -> list[Detection]:
        if not self.healthy:
            return []
        raw = self._fn(frame) if self._fn else list(self._detections)
        return filter_anonymous_detections(raw)

    def health_check(self) -> bool:
        return self.healthy

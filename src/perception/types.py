"""视觉模块内部纯数据类型（不携带任何身份信息）。

该文件只依赖标准库；与全局契约模型的转换集中在 pipeline/events 中完成。
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class Frame:
    """一帧相机输入。image 为可选载荷，本地模拟帧允许为 None。"""

    timestamp_ms: int
    image: object | None = None
    source: str = "mock"


@dataclass(frozen=True)
class Detection:
    """匿名检测结果：label 只能是检测白名单内的类别，track_id 可后置绑定。"""

    label: str
    bbox: tuple[float, float, float, float]  # (x1, y1, x2, y2)
    confidence: float
    track_id: str | None = None


@dataclass
class TrackState:
    """匿名轨迹状态。track_id 由本模块生成，格式固定为 T + 4~12 位十六进制。"""

    track_id: str
    label: str
    trajectory: list[tuple[float, float]] = field(default_factory=list)
    last_bbox: tuple[float, float, float, float] | None = None
    helmet_seen: bool = False
    rider_count: int = 0
    last_seen_ms: int = 0

    def push(self, bbox: tuple[float, float, float, float], now_ms: int) -> None:
        self.trajectory.append(bbox_center(bbox))
        self.last_bbox = bbox
        self.last_seen_ms = now_ms

    @property
    def travel_distance(self) -> float:
        if len(self.trajectory) < 2:
            return 0.0
        total = 0.0
        for (x1, y1), (x2, y2) in zip(self.trajectory, self.trajectory[1:]):
            total += ((x2 - x1) ** 2 + (y2 - y1) ** 2) ** 0.5
        return total


def bbox_center(bbox: tuple[float, float, float, float]) -> tuple[float, float]:
    x1, y1, x2, y2 = bbox
    return ((x1 + x2) / 2.0, (y1 + y2) / 2.0)


def bbox_iou(
    a: tuple[float, float, float, float], b: tuple[float, float, float, float]
) -> float:
    ax1, ay1, ax2, ay2 = a
    bx1, by1, bx2, by2 = b
    ix1, iy1 = max(ax1, bx1), max(ay1, by1)
    ix2, iy2 = min(ax2, bx2), min(ay2, by2)
    if ix2 <= ix1 or iy2 <= iy1:
        return 0.0
    inter = (ix2 - ix1) * (iy2 - iy1)
    union = max(0.0, (ax2 - ax1) * (ay2 - ay1)) + max(0.0, (bx2 - bx1) * (by2 - by1)) - inter
    return inter / union if union > 0 else 0.0


def bbox_contains_point(
    bbox: tuple[float, float, float, float], point: tuple[float, float]
) -> bool:
    x1, y1, x2, y2 = bbox
    px, py = point
    return x1 <= px <= x2 and y1 <= py <= y2

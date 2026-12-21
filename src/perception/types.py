"""视觉模块内部纯数据类型（不携带任何身份信息）。

该文件只依赖标准库；与全局契约模型的转换集中在 pipeline/events 中完成。
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Iterable

# 8 小时压测内存有界化：单条轨迹最多保留的轨迹点。
MAX_TRAJECTORY_POINTS = 64


@dataclass
class LineCrossingMemory:
    """每条停止线最近的有效侧与有限线段触碰状态。"""

    processed_observations: int = 0
    last_nonzero_point: tuple[float, float] | None = None
    last_side: int = 0
    touched_finite_segment: bool = False


@dataclass(frozen=True)
class Frame:
    """一帧相机输入。image 为可选载荷，本地模拟帧允许为 None。"""

    timestamp_ms: int
    image: object | None = None
    source: str = "mock"
    # 支持检测断流的采集端可随帧标记恢复前后的会话。
    stream_generation: int | None = None


@dataclass(frozen=True)
class Detection:
    """匿名检测结果：label 只能是检测白名单内的类别，track_id 可后置绑定。"""

    label: str
    bbox: tuple[float, float, float, float]  # (x1, y1, x2, y2)
    confidence: float
    track_id: str | None = None


@dataclass
class TrackState:
    """匿名轨迹状态。track_id 由本模块生成，格式固定为 T + 4~12 位十六进制。

    trajectory 使用有界 deque，8 小时连续运行时轨迹点不会无界增长。
    """

    track_id: str
    label: str
    trajectory: deque[tuple[float, float]] = field(
        default_factory=lambda: deque(maxlen=MAX_TRAJECTORY_POINTS)
    )
    last_bbox: tuple[float, float, float, float] | None = None
    helmet_seen: bool = False
    rider_count: int = 0
    last_seen_ms: int = 0
    # 通道障碍判定时长辅助：首次观察到"疑似静止占道"的时间戳。
    obstruction_since_ms: int | None = None
    observation_count: int = 0
    line_crossing_memory: dict[str, LineCrossingMemory] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.trajectory, deque):
            self.trajectory = deque(
                list(self.trajectory), maxlen=MAX_TRAJECTORY_POINTS
            )
        if self.observation_count == 0:
            self.observation_count = len(self.trajectory)

    def push(self, bbox: tuple[float, float, float, float], now_ms: int) -> None:
        self.trajectory.append(bbox_center(bbox))
        self.observation_count += 1
        self.last_bbox = bbox
        self.last_seen_ms = now_ms

    @property
    def travel_distance(self) -> float:
        return path_length(self.trajectory)


def bbox_center(bbox: tuple[float, float, float, float]) -> tuple[float, float]:
    x1, y1, x2, y2 = bbox
    return ((x1 + x2) / 2.0, (y1 + y2) / 2.0)


def bbox_area(bbox: tuple[float, float, float, float] | None) -> float:
    if not bbox:
        return 0.0
    x1, y1, x2, y2 = bbox
    return max(0.0, x2 - x1) * max(0.0, y2 - y1)


def bbox_intersection_area(
    a: tuple[float, float, float, float], b: tuple[float, float, float, float]
) -> float:
    ix1, iy1 = max(a[0], b[0]), max(a[1], b[1])
    ix2, iy2 = min(a[2], b[2]), min(a[3], b[3])
    if ix2 <= ix1 or iy2 <= iy1:
        return 0.0
    return (ix2 - ix1) * (iy2 - iy1)


def bbox_iou(
    a: tuple[float, float, float, float], b: tuple[float, float, float, float]
) -> float:
    union = bbox_area(a) + bbox_area(b) - bbox_intersection_area(a, b)
    return bbox_intersection_area(a, b) / union if union > 0 else 0.0


def bbox_contains_point(
    bbox: tuple[float, float, float, float], point: tuple[float, float]
) -> bool:
    x1, y1, x2, y2 = bbox
    px, py = point
    return x1 <= px <= x2 and y1 <= py <= y2


def path_length(points: Iterable[tuple[float, float]]) -> float:
    pts = list(points)
    return sum(
        ((b[0] - a[0]) ** 2 + (b[1] - a[1]) ** 2) ** 0.5
        for a, b in zip(pts, pts[1:])
    )

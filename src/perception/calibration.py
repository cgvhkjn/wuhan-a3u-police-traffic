"""ROI 标定与几何判定（无第三方依赖，可在真机与本地模拟间共用）。

坐标统一使用图像像素坐标 (x, y)，原点左上角。车道许可方向使用图像坐标向量，
例如 (0, -1) 表示画面中由下向上行驶；不得使用"画面上方即正向"这类机位相关假设。
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Sequence

from .types import bbox_center

Point = tuple[float, float]
Segment = tuple[Point, Point]

# 线类型：signal_stop = 信号停止线（仅红灯期越线违规）；
# no_cross = 禁越实线/警戒线（任意灯态越线均违规）。
LINE_KIND_SIGNAL_STOP = "signal_stop"
LINE_KIND_NO_CROSS = "no_cross"


def _is_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def _is_finite_point(point: Any) -> bool:
    return (
        isinstance(point, (tuple, list))
        and len(point) == 2
        and all(_is_finite_number(coordinate) for coordinate in point)
    )


@dataclass(frozen=True)
class LaneConfig:
    roi_id: str
    polygon: tuple[Point, ...]
    allowed_direction: Point = (0.0, -1.0)
    stop_line: Segment | None = None
    stop_line_kind: str = LINE_KIND_SIGNAL_STOP
    light_group: str = ""
    max_vehicles: int = 8
    is_main: bool = True

    def __post_init__(self) -> None:
        if not _is_finite_point(self.allowed_direction):
            raise ValueError("allowed_direction 必须是有限二维向量")
        if math.hypot(*self.allowed_direction) == 0:
            raise ValueError("allowed_direction 不能是零向量")
        if self.stop_line_kind not in (LINE_KIND_SIGNAL_STOP, LINE_KIND_NO_CROSS):
            raise ValueError("stop_line_kind 必须是 signal_stop 或 no_cross")
        if self.stop_line is not None and (
            len(self.stop_line) != 2
            or any(not _is_finite_point(point) for point in self.stop_line)
            or self.stop_line[0] == self.stop_line[1]
        ):
            raise ValueError("stop_line 必须由两个不同的有限二维端点组成")


@dataclass(frozen=True)
class ZoneConfig:
    zone_id: str
    polygon: tuple[Point, ...]
    kind: str  # helmet_zone / no_parking_zone / crowd_zone / obstruction_zone


@dataclass(frozen=True)
class SceneConfig:
    """单路口配置，04-12 跨点位迁移只替换本对象，不改判定代码。"""

    scene_id: str
    lanes: tuple[LaneConfig, ...] = ()
    zones: tuple[ZoneConfig, ...] = ()
    min_confidence: float = 0.5
    wrong_way_min_points: int = 3
    wrong_way_min_distance_px: float = 15.0
    wrong_way_min_cos: float = 0.7  # 逆行需 cos_theta <= -0.7
    line_press_tolerance_px: float = 12.0
    stationary_frames_for_obstruction: int = 12
    obstruction_min_ms: int = 1500  # 占道需持续 ≥1.5s，避免 30FPS 下 12 帧仅 0.4s
    congestion_person_threshold: int = 8
    dedup_window_sec: float = 10.0
    camera_topic: str = ""
    source_site_id: str = ""

    def __post_init__(self) -> None:
        """拒绝无效阈值字段（V05）；保留 obstruction_min_ms=0 等合法边界。"""

        def invalid(value: Any, low: float, high: float | None = None) -> bool:
            return value < low or (high is not None and value > high)

        if invalid(self.min_confidence, 0.0, 1.0):
            raise ValueError("min_confidence 必须在 [0, 1]")
        if (
            not isinstance(self.wrong_way_min_points, int)
            or isinstance(self.wrong_way_min_points, bool)
            or self.wrong_way_min_points < 2
        ):
            raise ValueError("wrong_way_min_points 必须是 >= 2 的整数")
        if (
            not _is_finite_number(self.wrong_way_min_distance_px)
            or self.wrong_way_min_distance_px <= 0
        ):
            raise ValueError("wrong_way_min_distance_px 必须是有限正数（> 0）")
        if (
            not _is_finite_number(self.wrong_way_min_cos)
            or not 0 <= self.wrong_way_min_cos <= 1
        ):
            raise ValueError("wrong_way_min_cos 必须是 [0, 1] 内的有限数")
        if invalid(self.line_press_tolerance_px, 0.0):
            raise ValueError("line_press_tolerance_px 必须 >= 0")
        if invalid(self.obstruction_min_ms, 0):
            raise ValueError("obstruction_min_ms 必须 >= 0")
        if invalid(self.stationary_frames_for_obstruction, 2):
            raise ValueError("stationary_frames_for_obstruction 必须 >= 2")
        if invalid(self.congestion_person_threshold, 1):
            raise ValueError("congestion_person_threshold 必须 >= 1")
        if invalid(self.dedup_window_sec, 0.0):
            raise ValueError("dedup_window_sec 必须 >= 0")

    def lane(self, roi_id: str) -> LaneConfig | None:
        return next((lane for lane in self.lanes if lane.roi_id == roi_id), None)

    def zone_for(self, point: Point) -> ZoneConfig | None:
        return next(
            (zone for zone in self.zones if point_in_polygon(point, zone.polygon)), None
        )

    def zones_of_kind(self, kind: str) -> tuple[ZoneConfig, ...]:
        return tuple(zone for zone in self.zones if zone.kind == kind)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "SceneConfig":
        """兼容 configs/scene_template.yaml 的 site + perception 嵌套格式与扁平格式。"""

        perception = raw.get("perception") or {}
        site = raw.get("site") or {}

        # 唯一配置入口 (V05)：所有感知阈值统一按 "顶层 -> perception 嵌套 ->
        # 默认值" 解析，避免部分字段只读顶层导致 perception 下的非默认值被丢弃。
        def cfg(key: str, default: Any, cast: Any) -> Any:
            if key in raw:
                value = raw[key]
            elif key in perception:
                value = perception[key]
            else:
                value = default
            return cast(value)

        def positive_finite_distance(value: Any) -> float:
            # 先检查 YAML 原始类型，避免 bool 经 float(True) 变成 1.0。
            if isinstance(value, bool):
                raise ValueError(
                    "wrong_way_min_distance_px 必须是有限正数（> 0）"
                )
            try:
                converted = float(value)
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError(
                    "wrong_way_min_distance_px 必须是有限正数（> 0）"
                ) from exc
            if not math.isfinite(converted) or converted <= 0:
                raise ValueError(
                    "wrong_way_min_distance_px 必须是有限正数（> 0）"
                )
            return converted

        lanes_raw = raw.get("lanes", perception.get("lanes", []))
        zones_raw = raw.get("zones", perception.get("zones", []))

        lanes = tuple(
            LaneConfig(
                roi_id=item["roi_id"],
                polygon=tuple(tuple(p) for p in item["polygon"]),
                allowed_direction=tuple(item.get("allowed_direction", (0, -1))),
                stop_line=(
                    tuple(tuple(p) for p in item["stop_line"])
                    if item.get("stop_line")
                    else None
                ),
                stop_line_kind=item.get("stop_line_kind", LINE_KIND_SIGNAL_STOP),
                light_group=item.get("light_group", ""),
                max_vehicles=int(item.get("max_vehicles", 8)),
                is_main=bool(item.get("is_main", True)),
            )
            for item in lanes_raw
        )
        zones = tuple(
            ZoneConfig(
                zone_id=item["zone_id"],
                polygon=tuple(tuple(p) for p in item["polygon"]),
                kind=item["kind"],
            )
            for item in zones_raw
        )
        # roi_polygons 简写：stop_line/helmet_zone/no_parking_zone 等列表。
        roi = perception.get("roi_polygons") or {}
        if roi.get("stop_line") and not lanes:
            lanes = (
                LaneConfig(
                    roi_id="lane-main",
                    polygon=((0, 0), (1, 0), (1, 1), (0, 1)),
                    stop_line=tuple(tuple(p) for p in roi["stop_line"]),
                ),
            )
        for kind, zone_id in (
            ("helmet_zone", "z-helmet"),
            ("no_parking_zone", "z-no-parking"),
            ("obstruction_zone", "z-obstruction"),
            ("crowd_zone", "z-crowd"),
        ):
            polygons = roi.get(kind)
            if polygons:
                zones = zones + tuple(
                    ZoneConfig(
                        zone_id=f"{zone_id}-{i}",
                        polygon=tuple(tuple(p) for p in poly),
                        kind=kind,
                    )
                    for i, poly in enumerate(polygons)
                )

        dedup = cfg("dedup_window_sec", 10.0, float)
        wrong_way_min_points_raw = cfg("wrong_way_min_points", 3, lambda value: value)
        if isinstance(wrong_way_min_points_raw, bool) or (
            isinstance(wrong_way_min_points_raw, float)
            and not wrong_way_min_points_raw.is_integer()
        ):
            raise ValueError("wrong_way_min_points 必须是整数")
        wrong_way_min_points = int(wrong_way_min_points_raw)
        return cls(
            scene_id=raw.get("scene_id", site.get("site_id", "unnamed_scene")),
            source_site_id=str(site.get("site_id", raw.get("site_id", "")) or "").strip(),
            lanes=lanes,
            zones=zones,
            min_confidence=cfg("min_confidence", 0.5, float),
            wrong_way_min_points=wrong_way_min_points,
            wrong_way_min_distance_px=cfg(
                "wrong_way_min_distance_px", 15.0, positive_finite_distance
            ),
            wrong_way_min_cos=cfg("wrong_way_min_cos", 0.7, float),
            line_press_tolerance_px=cfg("line_press_tolerance_px", 12.0, float),
            stationary_frames_for_obstruction=cfg(
                "stationary_frames_for_obstruction", 12, int
            ),
            obstruction_min_ms=cfg("obstruction_min_ms", 1500, int),
            congestion_person_threshold=cfg("congestion_person_threshold", 8, int),
            dedup_window_sec=dedup,
            camera_topic=cfg("camera_topic", "", str),
        )


def load_scene_config(path: str | Path) -> SceneConfig:
    """从 YAML/JSON 字典加载点位配置；yaml 仅在调用时导入，保持核心逻辑零依赖。"""

    import json

    text = Path(path).read_text(encoding="utf-8")
    if str(path).endswith(".json"):
        raw = json.loads(text)
    else:
        try:
            import yaml
        except ImportError as exc:  # pragma: no cover - CI 环境已安装 pyyaml
            raise RuntimeError("加载 YAML 配置需要 pyyaml") from exc
        raw = yaml.safe_load(text) or {}
    return SceneConfig.from_dict(raw)


def point_in_polygon(point: Point, polygon: Sequence[Point]) -> bool:
    """射线法判断点是否在多边形内（边界按内处理）。"""

    px, py = point
    inside = False
    n = len(polygon)
    if n < 3:
        return False
    for i in range(n):
        x1, y1 = polygon[i]
        x2, y2 = polygon[(i + 1) % n]
        cross = (px - x1) * (y2 - y1) - (py - y1) * (x2 - x1)
        on_edge = (
            abs(cross) < 1e-9
            and min(x1, x2) <= px <= max(x1, x2)
            and min(y1, y2) <= py <= max(y1, y2)
        )
        if on_edge:
            return True
        if (y1 > py) != (y2 > py):
            x_hit = x1 + (py - y1) * (x2 - x1) / (y2 - y1)
            if px < x_hit:
                inside = not inside
    return inside


def _orient(a: Point, b: Point, c: Point) -> float:
    return (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0])


def segments_intersect(s1: Segment, s2: Segment) -> bool:
    """线段相交判定（含端点接触），用于越线与停止线判定。"""

    a, b = s1
    c, d = s2
    o1, o2 = _orient(a, b, c), _orient(a, b, d)
    o3, o4 = _orient(c, d, a), _orient(c, d, b)
    if ((o1 > 0) != (o2 > 0)) and ((o3 > 0) != (o4 > 0)):
        return True
    for o, p, q, r in (
        (o1, a, b, c),
        (o2, a, b, d),
        (o3, c, d, a),
        (o4, c, d, b),
    ):
        on_segment = (
            abs(o) < 1e-9
            and min(p[0], q[0]) <= r[0] <= max(p[0], q[0])
            and min(p[1], q[1]) <= r[1] <= max(p[1], q[1])
        )
        if on_segment:
            return True
    return False


def segment_intersects_polygon(segment: Segment, polygon: Sequence[Point]) -> bool:
    """轨迹段与车道区域相交，包含两个端点都在区域外的穿越。"""

    if len(polygon) < 3:
        return False
    if point_in_polygon(segment[0], polygon) or point_in_polygon(segment[1], polygon):
        return True
    return any(
        segments_intersect(segment, (polygon[index], polygon[(index + 1) % len(polygon)]))
        for index in range(len(polygon))
    )


def _line_side(point: Point, line: Segment) -> float:
    return _orient(line[0], line[1], point)


def _point_on_segment(point: Point, segment: Segment) -> bool:
    a, b = segment
    return (
        abs(_orient(a, b, point)) < 1e-9
        and min(a[0], b[0]) - 1e-9 <= point[0] <= max(a[0], b[0]) + 1e-9
        and min(a[1], b[1]) - 1e-9 <= point[1] <= max(a[1], b[1]) + 1e-9
    )


def strictly_crosses_line(segment: Segment, line: Segment) -> bool:
    """判定跨越有限停止线，不把其延长线上的运动视为越线。"""

    p1, p2 = segment
    o1, o2 = _line_side(p1, line), _line_side(p2, line)
    if not ((o1 > 0 and o2 < 0) or (o1 < 0 and o2 > 0)):
        return False

    ratio = o1 / (o1 - o2)
    intersection = (
        p1[0] + ratio * (p2[0] - p1[0]),
        p1[1] + ratio * (p2[1] - p1[1]),
    )
    return _point_on_segment(intersection, line)


def crossed_line(
    trajectory: Iterable[Point],
    line: Segment | None,
    latest_step_only: bool = True,
    *,
    crossing_memory: Any | None = None,
    observation_count: int | None = None,
) -> bool:
    """判定轨迹是否跨过有限停止线。

    最新步起点恰在线上时向前寻找最近的非零侧点。只有轨迹从另一侧穿过
    有限线段才算越线，触线折返和停止线延长线上的运动均不成立。
    """

    if not line:
        return False
    points = list(trajectory)
    if len(points) < 2:
        return False
    if crossing_memory is None and observation_count is None:
        first_step = len(points) - 2 if latest_step_only else 0
        prior_side = 0
        touched = False
        last_nonzero = None
        for point in points[max(0, first_step - 1) :]:
            side_value = _line_side(point, line)
            side = 0 if abs(side_value) < 1e-9 else (1 if side_value > 0 else -1)
            if side == 0:
                touched = _point_on_segment(point, line)
                if not touched:
                    prior_side = 0
                    last_nonzero = None
                continue
            if prior_side and side != prior_side:
                if strictly_crosses_line((last_nonzero, point), line) or touched:
                    return True
            prior_side = side
            last_nonzero = point
            touched = False
        return False
    first_step = len(points) - 2 if latest_step_only else 0
    if crossing_memory is not None and observation_count is not None:
        dropped_points = max(0, observation_count - len(points))
        first_step = min(
            len(points),
            max(0, crossing_memory.processed_observations - dropped_points),
        )
        previous_side = crossing_memory.last_side
        touched = crossing_memory.touched_finite_segment
        last_nonzero = crossing_memory.last_nonzero_point
        for index in range(first_step, len(points)):
            point = points[index]
            side_value = _line_side(point, line)
            side = 0 if abs(side_value) < 1e-9 else (1 if side_value > 0 else -1)
            if side == 0:
                touched = _point_on_segment(point, line)
                crossing_memory.processed_observations = dropped_points + index + 1
                if not touched:
                    previous_side = 0
                    last_nonzero = None
                continue
            if previous_side and side != previous_side:
                if strictly_crosses_line((last_nonzero, point), line) or touched:
                    crossing_memory.processed_observations = observation_count
                    crossing_memory.last_nonzero_point = point
                    crossing_memory.last_side = side
                    crossing_memory.touched_finite_segment = False
                    return True
            previous_side = side
            last_nonzero = point
            touched = False
            crossing_memory.processed_observations = dropped_points + index + 1
        crossing_memory.processed_observations = observation_count
        crossing_memory.last_nonzero_point = last_nonzero
        crossing_memory.last_side = previous_side
        crossing_memory.touched_finite_segment = touched
        return False
    for index in range(first_step, len(points) - 1):
        start, end = points[index], points[index + 1]
        if strictly_crosses_line((start, end), line):
            return True

        end_side = _line_side(end, line)
        if abs(end_side) < 1e-9:
            continue
        previous = index
        while previous >= 0 and abs(_line_side(points[previous], line)) < 1e-9:
            previous -= 1
        if previous < 0:
            continue

        previous_side = _line_side(points[previous], line)
        if previous_side * end_side >= 0:
            continue
        crossed_at_finite_touch = any(
            _point_on_segment(points[point_index], line)
            for point_index in range(previous + 1, index + 1)
        )
        if crossed_at_finite_touch:
            return True
    return False


def distance_point_to_segment(point: Point, line: Segment) -> float:
    px, py = point
    (x1, y1), (x2, y2) = line
    dx, dy = x2 - x1, y2 - y1
    length_sq = dx * dx + dy * dy
    if length_sq == 0:
        return ((px - x1) ** 2 + (py - y1) ** 2) ** 0.5
    t = max(0.0, min(1.0, ((px - x1) * dx + (py - y1) * dy) / length_sq))
    return ((px - (x1 + t * dx)) ** 2 + (py - (y1 + t * dy)) ** 2) ** 0.5


# 稳定轨迹判据：净位移 / 累计路程 的下限。来回抖动时该比值远小于 1，
# 用于排除"累计路程达标但净位移仅 1px 反向"的误报；单向直行时比值接近 1。
_WRONG_WAY_MIN_STABILITY = 0.6


def is_wrong_way(
    trajectory: Sequence[Point],
    allowed_direction: Point,
    min_distance_px: float = 15.0,
    min_cos: float = 0.7,
    min_stability: float = _WRONG_WAY_MIN_STABILITY,
) -> bool:
    """逆行 = 净位移与许可方向近似反向，且位移足够大、轨迹稳定。

    约束：
    1. 净位移（首尾直线距离）≥ min_distance_px —— 不用累计路程，避免抖动
       靠来回累计越过阈值（净反向 1px 也被误报）；
    2. cos_theta <= -min_cos（默认约 45° 内反向），排除 94.6° 横向移动；
    3. 净位移 / 累计路程 >= min_stability —— 轨迹须稳定单向，排除折返抖动。
    """

    points = list(trajectory)
    if len(points) < 2:
        return False
    dx, dy = allowed_direction
    norm = (dx * dx + dy * dy) ** 0.5
    if norm == 0:
        return False
    start, end = points[0], points[-1]
    vx, vy = end[0] - start[0], end[1] - start[1]
    travel = sum(
        math.hypot(b[0] - a[0], b[1] - a[1]) for a, b in zip(points, points[1:])
    )
    net = (vx * dx + vy * dy) / norm
    displacement = math.hypot(vx, vy)
    if displacement < min_distance_px or displacement == 0 or travel == 0:
        return False
    if displacement / travel < min_stability:
        return False
    cos_theta = net / displacement
    return cos_theta <= -min_cos


def lane_of_point(scene: SceneConfig, point: Point) -> LaneConfig | None:
    return next((lane for lane in scene.lanes if point_in_polygon(point, lane.polygon)), None)


def zone_of_bbox(
    scene: SceneConfig, bbox: tuple[float, float, float, float]
) -> ZoneConfig | None:
    return scene.zone_for(bbox_center(bbox))

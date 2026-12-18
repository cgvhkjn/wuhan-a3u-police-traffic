"""违规与巡逻异常判定（Issue #4 八类事件）。

事件只表示"疑似线索"，违规认定、放行与处置一律由民警人工复核；
本模块不发出真实车流指挥指令，也不输出任何身份识别结果。
"""

from __future__ import annotations

from typing import Iterable

from contracts.models import EventType, LampPhase, VisionEvent

from .anonymity import assert_anonymous_event, make_anonymous_track_id, mask_snapshot_ref
from .calibration import (
    LINE_KIND_NO_CROSS,
    LINE_KIND_SIGNAL_STOP,
    SceneConfig,
    crossed_line,
    distance_point_to_segment,
    is_wrong_way,
    point_in_polygon,
    segment_intersects_polygon,
)
from .detection import OBSTACLE_LABELS, RIDER_LABELS, TWO_WHEELER_LABELS, VEHICLE_LABELS
from .types import (
    Detection,
    LineCrossingMemory,
    TrackState,
    bbox_area,
    bbox_center,
    bbox_intersection_area,
    bbox_iou,
)

# 逆行判定取末尾滑动窗口：轨迹再长也只看最近若干点的净位移，
# 避免固定上限导致长轨迹永久停止判定，也避免全程位移稀释掉当前逆行方向。
_WRONG_WAY_WINDOW = 15

_DESCRIPTIONS = {
    EventType.NO_HELMET: "疑似未戴头盔，请人工复核",
    EventType.RED_LIGHT_RUN: "疑似红灯期越停止线，请人工复核",
    EventType.WRONG_WAY: "疑似逆行，请人工复核",
    EventType.LINE_CROSSING: "疑似越线，请人工复核",
    EventType.ILLEGAL_PASSENGER: "疑似违规载人，请人工复核",
    EventType.LANE_OBSTRUCTION: "疑似通道障碍/占用，请人工复核",
    EventType.CROWD_CONGESTION: "疑似区域拥堵，请人工复核",
    EventType.LINE_PRESSING: "疑似压线，请人工复核",
}

# 8 小时压测内存有界化：去重键超过该数量时清理过期项。
_DEDUP_MAX_KEYS = 4096


def lamp_phase_from_detections(
    detections: list[Detection], min_confidence: float = 0.5
) -> LampPhase | None:
    """从画面灯色检测推导灯态；无灯色检测时返回 None，不臆测。"""

    best: tuple[float, LampPhase | None] = (0.0, None)
    mapping = {
        "traffic_light_red": LampPhase.RED,
        "traffic_light_green": LampPhase.GREEN,
        "traffic_light_yellow": LampPhase.YELLOW,
    }
    for det in detections:
        phase = mapping.get(det.label)
        if phase is not None and det.confidence >= min_confidence and det.confidence > best[0]:
            best = (det.confidence, phase)
    return best[1]


def helmet_covers_rider(
    helmet_bbox: tuple[float, float, float, float],
    rider_bbox: tuple[float, float, float, float],
) -> bool:
    """头盔归属于骑手：头盔自身面积重叠率 ≥0.5 且位于骑手框上半部。

    用 inter / helmet_area 而非全框 IoU：真实小头盔框相对骑手框很小，
    全框 IoU 常只有 ~0.06，会误判为"未戴头盔"。
    """

    helmet_area = bbox_area(helmet_bbox)
    if helmet_area <= 0:
        return False
    inter = bbox_intersection_area(helmet_bbox, rider_bbox)
    if inter / helmet_area < 0.5:
        return False
    helmet_cy = (helmet_bbox[1] + helmet_bbox[3]) / 2.0
    rider_cy = (rider_bbox[1] + rider_bbox[3]) / 2.0
    return helmet_cy <= rider_cy


def is_no_helmet_subject(det: Detection, dets: Iterable[Detection]) -> bool:
    """未戴头盔判定对象：rider、no_helmet 标签，或与二轮车框重叠的 person。

    普通步行 person 不得报警。
    """

    if det.label in ("rider", "no_helmet"):
        return True
    if det.label != "person":
        return False
    return any(
        other.label in TWO_WHEELER_LABELS
        and bbox_iou(other.bbox, det.bbox) >= 0.3
        for other in dets
    )


class EventJudger:
    """基于匿名轨迹、匿名检测与灯态输出疑似线索事件。"""

    def __init__(self, scene: SceneConfig, dedup_window_ms: int | None = None) -> None:
        self.scene = scene
        # 显式传入的 dedup_window_ms 已是毫秒，不得再乘 1000；
        # 只有 scene.dedup_window_sec 是秒，需要换算为毫秒。
        self._dedup_window_ms = (
            int(dedup_window_ms)
            if dedup_window_ms is not None
            else int(scene.dedup_window_sec * 1000)
        )
        self._last_emitted: dict[tuple[str, str, str], int] = {}

    def judge(
        self,
        now_ms: int,
        pairs: list[tuple[TrackState, Detection]],
        detections: list[Detection],
        lamp_phase: LampPhase | None = None,
    ) -> list[VisionEvent]:
        events: list[VisionEvent] = []
        reported_passenger: set[str] = set()

        for state, det in pairs:
            if det.confidence < self.scene.min_confidence:
                continue
            center = bbox_center(det.bbox) if det.bbox else (
                state.trajectory[-1] if state.trajectory else (0.0, 0.0)
            )
            track_points = list(state.trajectory)
            track_head = track_points[-1] if track_points else center
            lane = next(
                (lane for lane in self.scene.lanes if point_in_polygon(track_head, lane.polygon)),
                None,
            )
            previous_lane = None
            if len(track_points) >= 2:
                previous_lane = next(
                    (
                        candidate
                        for candidate in self.scene.lanes
                        if point_in_polygon(track_points[-2], candidate.polygon)
                        or segment_intersects_polygon(
                            (track_points[-2], track_points[-1]), candidate.polygon
                        )
                    ),
                    None,
                )
            trajectory_lane = next(
                (
                    candidate
                    for candidate in self.scene.lanes
                    if len(track_points) >= 2
                    and any(
                        segment_intersects_polygon((start, end), candidate.polygon)
                        for start, end in zip(track_points, track_points[1:])
                    )
                ),
                None,
            )
            line_lane_candidate = previous_lane or lane or trajectory_lane
            line_key = (
                f"{line_lane_candidate.roi_id}:"
                f"{line_lane_candidate.stop_line!r}"
                if line_lane_candidate is not None
                else ""
            )
            crossing_memory = (
                state.line_crossing_memory.setdefault(
                    line_key,
                    LineCrossingMemory(
                        processed_observations=max(0, state.observation_count - 2)
                    ),
                )
                if line_key
                else None
            )
            crossing_lane = next(
                (
                    line_lane_candidate
                    for _ in (0,)
                    if line_lane_candidate is not None
                    and crossed_line(
                        track_points,
                        line_lane_candidate.stop_line,
                        crossing_memory=crossing_memory,
                        observation_count=state.observation_count,
                    )
                ),
                None,
            )
            zone = self.scene.zone_for(center)
            event_lane = crossing_lane or lane or previous_lane
            zone_id = event_lane.roi_id if event_lane else (zone.zone_id if zone else "unzoned")

            # 头盔关联：基于头盔自身面积重叠率，回写 state.helmet_seen，
            # 让后续帧即使头盔漏检也不再误报。
            helmet_now = any(
                other.label == "helmet"
                and other.confidence >= self.scene.min_confidence
                and helmet_covers_rider(other.bbox, det.bbox)
                for other in detections
            )
            if helmet_now:
                state.helmet_seen = True

            helmet_zones = self.scene.zones_of_kind("helmet_zone")
            in_helmet_zone = not helmet_zones or any(
                point_in_polygon(center, z.polygon) for z in helmet_zones
            )

            # 用运动起点所在车道关联停止线，车辆刚越线离开 ROI 时仍可判定。
            crossing = crossing_lane is not None
            red_light = lamp_phase == LampPhase.RED
            line_lane = crossing_lane or lane
            line_kind = line_lane.stop_line_kind if line_lane else LINE_KIND_SIGNAL_STOP

            # 1. 未戴头盔：仅针对骑手/二轮车上乘员/no_helmet 标签。
            if (
                is_no_helmet_subject(det, detections)
                and not state.helmet_seen
                and not helmet_now
                and in_helmet_zone
                and len(state.trajectory) >= 2
            ):
                events.append(
                    self._emit(EventType.NO_HELMET, zone_id, state, now_ms, det.confidence)
                )

            # 2/4. 闯红灯与越线互斥，且区分线类型：
            # - signal_stop：仅红灯期越线报 RED_LIGHT_RUN；绿灯正常通过不报违规。
            # - no_cross：禁越实线/警戒线，任意灯态越线均报 LINE_CROSSING。
            if crossing and det.label in VEHICLE_LABELS | RIDER_LABELS:
                if line_kind == LINE_KIND_SIGNAL_STOP:
                    if red_light:
                        events.append(
                            self._emit(
                                EventType.RED_LIGHT_RUN, zone_id, state, now_ms, det.confidence
                            )
                        )
                else:
                    events.append(
                        self._emit(
                            EventType.LINE_CROSSING, zone_id, state, now_ms, det.confidence
                        )
                    )

            # 3. 逆行：车道许可方向 + 方向余弦约束，限定车辆/骑手类别。
            # 下限遵循 wrong_way_min_points，不设固定上限；取末尾滑动窗口判定，
            # 防止长轨迹越过旧上限后永久停止判定、或全程位移稀释当前逆行方向。
            if (
                det.label in VEHICLE_LABELS | RIDER_LABELS
                and lane
                and len(state.trajectory) >= self.scene.wrong_way_min_points
                and is_wrong_way(
                    list(state.trajectory)[
                        -max(_WRONG_WAY_WINDOW, self.scene.wrong_way_min_points) :
                    ],
                    lane.allowed_direction,
                    self.scene.wrong_way_min_distance_px,
                    self.scene.wrong_way_min_cos,
                )
            ):
                events.append(
                    self._emit(EventType.WRONG_WAY, zone_id, state, now_ms, det.confidence)
                )

            # 8. 压线：仅车辆类别；贴近禁越线，或红灯期贴近信号停止线。
            # 绿灯正常通过停止线不算压线。
            if (
                det.label in VEHICLE_LABELS
                and lane
                and lane.stop_line
                and not crossing
                and distance_point_to_segment(center, lane.stop_line)
                <= self.scene.line_press_tolerance_px
                and (line_kind == LINE_KIND_NO_CROSS or red_light)
            ):
                events.append(
                    self._emit(EventType.LINE_PRESSING, zone_id, state, now_ms, det.confidence)
                )

            # 5. 违规载人：仅二轮车，框内 ≥2 个满足置信度的乘员/骑手。
            if (
                det.label in TWO_WHEELER_LABELS
                and state.track_id not in reported_passenger
            ):
                riders = [
                    other
                    for other in detections
                    if other.label in RIDER_LABELS
                    and other.confidence >= self.scene.min_confidence
                    and point_in_polygon(bbox_center(other.bbox), _bbox_polygon(det.bbox))
                ]
                unique_riders = []
                for rider in riders:
                    duplicate = any(
                        rider.label != existing.label
                        and min(bbox_area(rider.bbox), bbox_area(existing.bbox)) > 0
                        and bbox_intersection_area(rider.bbox, existing.bbox)
                        / min(bbox_area(rider.bbox), bbox_area(existing.bbox))
                        >= 0.5
                        for existing in unique_riders
                    )
                    if not duplicate:
                        unique_riders.append(rider)
                if len(unique_riders) >= 2:
                    reported_passenger.add(state.track_id)
                    events.append(
                        self._emit(
                            EventType.ILLEGAL_PASSENGER,
                            zone_id,
                            state,
                            now_ms,
                            min(d.confidence for d in unique_riders),
                        )
                    )

            # 6. 通道障碍：障碍进入禁停区/障碍区/车道，或车辆持续静止占道
            # （按 ms 时长 + 最近窗口位移包络，不是固定帧数）。
            obstacle_zones = self.scene.zones_of_kind("no_parking_zone") + self.scene.zones_of_kind(
                "obstruction_zone"
            )
            obstacle_in_zone = det.label in OBSTACLE_LABELS and (
                bool(lane)
                or any(point_in_polygon(center, z.polygon) for z in obstacle_zones)
            )
            recent = list(state.trajectory)[-self.scene.stationary_frames_for_obstruction :]
            recent_envelope = _bbox_envelope(recent)
            stationary_vehicle = (
                det.label in VEHICLE_LABELS
                and bool(lane)
                and len(recent) >= 2
                and recent_envelope <= self.scene.line_press_tolerance_px
            )
            if obstacle_in_zone or stationary_vehicle:
                since = state.obstruction_since_ms
                if since is None:
                    state.obstruction_since_ms = now_ms
                    since = now_ms
                if now_ms - since >= self.scene.obstruction_min_ms:
                    events.append(
                        self._emit(
                            EventType.LANE_OBSTRUCTION,
                            zone_id,
                            state,
                            now_ms,
                            det.confidence,
                        )
                    )
            else:
                state.obstruction_since_ms = None

        # 7. 区域拥堵：拥堵区内行人检测数量超阈值，按区域去重输出一条。
        for zone in self.scene.zones_of_kind("crowd_zone"):
            crowd = [
                det
                for det in detections
                if det.label == "person"
                and det.confidence >= self.scene.min_confidence
                and point_in_polygon(bbox_center(det.bbox), zone.polygon)
            ]
            if len(crowd) >= self.scene.congestion_person_threshold:
                events.append(
                    self._emit(
                        EventType.CROWD_CONGESTION,
                        zone.zone_id,
                        None,
                        now_ms,
                        min(d.confidence for d in crowd),
                        synthetic_track_id=f"Z{zone.zone_id}",
                    )
                )

        self._prune_dedup(now_ms)
        return [event for event in events if event is not None]

    def _prune_dedup(self, now_ms: int) -> None:
        """定期清理过期去重键，防止 8 小时运行内存无界增长。"""

        if len(self._last_emitted) <= _DEDUP_MAX_KEYS:
            return
        expired = [
            key
            for key, ts in self._last_emitted.items()
            if now_ms - ts >= self._dedup_window_ms
        ]
        for key in expired:
            self._last_emitted.pop(key, None)
        if len(self._last_emitted) > _DEDUP_MAX_KEYS:
            self._last_emitted.clear()

    def _emit(
        self,
        event_type: EventType,
        zone_id: str,
        state: TrackState | None,
        now_ms: int,
        confidence: float,
        synthetic_track_id: str | None = None,
    ) -> VisionEvent | None:
        raw_id = synthetic_track_id or (state.track_id if state else "TUNKNOWN")
        track_id = make_anonymous_track_id(raw_id)
        key = (event_type.value, zone_id, track_id)
        prev = self._last_emitted.get(key)
        if prev is not None and 0 <= now_ms - prev < self._dedup_window_ms:
            return None
        event = VisionEvent(
            event_type=event_type,
            zone_id=zone_id,
            track_id=track_id,
            confidence=float(max(0.0, min(1.0, confidence))),
            timestamp_ms=int(now_ms),
            snapshot_ref=mask_snapshot_ref(f"snap_{zone_id}_{track_id}_{now_ms}.jpg"),
            description=_DESCRIPTIONS[event_type],
        )
        assert_anonymous_event(event)
        self._last_emitted[key] = now_ms
        return event


def _bbox_polygon(bbox: tuple[float, float, float, float]) -> tuple[tuple[float, float], ...]:
    x1, y1, x2, y2 = bbox
    return ((x1, y1), (x2, y1), (x2, y2), (x1, y2))


def _bbox_envelope(points: list[tuple[float, float]]) -> float:
    """最近窗口轨迹点的位移包络（最大跨度），用于静止占道判定。"""

    if len(points) < 2:
        return float("inf")
    xs = [p[0] for p in points]
    ys = [p[1] for p in points]
    return max(max(xs) - min(xs), max(ys) - min(ys))

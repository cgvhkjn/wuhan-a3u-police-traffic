"""违规与巡逻异常判定（Issue #4 八类事件）。

事件只表示"疑似线索"，违规认定、放行与处置一律由民警人工复核；
本模块不发出真实车流指挥指令，也不输出任何身份识别结果。
"""

from __future__ import annotations

from contracts.models import EventType, LampPhase, VisionEvent

from .anonymity import assert_anonymous_event, make_anonymous_track_id, mask_snapshot_ref
from .calibration import (
    SceneConfig,
    crossed_line,
    distance_point_to_segment,
    is_wrong_way,
    point_in_polygon,
)
from .detection import OBSTACLE_LABELS, RIDER_LABELS, VEHICLE_LABELS
from .types import Detection, TrackState, bbox_center, bbox_iou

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


class EventJudger:
    """基于匿名轨迹、匿名检测与灯态输出疑似线索事件。"""

    def __init__(self, scene: SceneConfig, dedup_window_ms: int = 10_000) -> None:
        self.scene = scene
        self._dedup_window_ms = dedup_window_ms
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
            track_head = state.trajectory[-1] if state.trajectory else center
            lane = next(
                (
                    lane
                    for lane in self.scene.lanes
                    if point_in_polygon(track_head, lane.polygon)
                ),
                None,
            )
            zone = self.scene.zone_for(center)
            zone_id = lane.roi_id if lane else (zone.zone_id if zone else "unzoned")

            helmet_zones = self.scene.zones_of_kind("helmet_zone")
            in_helmet_zone = not helmet_zones or any(
                point_in_polygon(center, z.polygon) for z in helmet_zones
            )
            # 头盔与骑手是不同检测类别，跟踪器不会把它们合成一条轨迹，
            # 因此必须在同帧按框重叠直接关联，避免"戴了头盔仍报警"。
            helmet_now = any(
                other.label == "helmet"
                and other.confidence >= self.scene.min_confidence
                and bbox_iou(other.bbox, det.bbox) >= 0.3
                for other in detections
            )

            crossing = bool(lane and crossed_line(state.trajectory, lane.stop_line))
            red_light = lamp_phase == LampPhase.RED

            # 1. 未戴头盔：骑手轨迹稳定出现，但从未见头盔检测。
            if (
                state.label in RIDER_LABELS
                and not state.helmet_seen
                and not helmet_now
                and in_helmet_zone
                and len(state.trajectory) >= 2
            ):
                events.append(
                    self._emit(
                        EventType.NO_HELMET, zone_id, state, now_ms, det.confidence
                    )
                )

            # 2. 闯红灯（红灯期越停止线）与 4. 普通越线互斥，避免重复线索。
            if crossing and det.label in VEHICLE_LABELS | RIDER_LABELS:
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

            # 3. 逆行：车道许可方向 + 轨迹净位移，不与机位绑定。
            if (
                lane
                and len(state.trajectory) >= self.scene.wrong_way_min_points
                and is_wrong_way(
                    state.trajectory,
                    lane.allowed_direction,
                    self.scene.wrong_way_min_distance_px,
                )
            ):
                events.append(
                    self._emit(EventType.WRONG_WAY, zone_id, state, now_ms, det.confidence)
                )

            # 8. 压线：中心贴近停止线但未跨越。
            if (
                lane
                and lane.stop_line
                and not crossing
                and distance_point_to_segment(center, lane.stop_line)
                <= self.scene.line_press_tolerance_px
            ):
                events.append(
                    self._emit(EventType.LINE_PRESSING, zone_id, state, now_ms, det.confidence)
                )

            # 5. 违规载人：车辆框内同时出现 ≥2 个骑行/乘员检测。
            if (
                det.label in VEHICLE_LABELS
                and state.track_id not in reported_passenger
            ):
                riders = [
                    other
                    for other in detections
                    if other.label in RIDER_LABELS
                    and point_in_polygon(bbox_center(other.bbox), _bbox_polygon(det.bbox))
                ]
                if len(riders) >= 2:
                    reported_passenger.add(state.track_id)
                    events.append(
                        self._emit(
                            EventType.ILLEGAL_PASSENGER,
                            zone_id,
                            state,
                            now_ms,
                            min(d.confidence for d in riders),
                        )
                    )

            # 6. 通道障碍：锥桶/障碍进入禁停区或车道；或车辆长时间静止占道。
            obstacle_in_zone = det.label in OBSTACLE_LABELS and (
                bool(lane)
                or any(
                    point_in_polygon(center, z.polygon)
                    for z in self.scene.zones_of_kind("no_parking_zone")
                )
            )
            stationary_vehicle = (
                det.label in VEHICLE_LABELS
                and bool(lane)
                and len(state.trajectory) >= self.scene.stationary_frames_for_obstruction
                and state.travel_distance <= self.scene.line_press_tolerance_px
            )
            if obstacle_in_zone or stationary_vehicle:
                events.append(
                    self._emit(
                        EventType.LANE_OBSTRUCTION, zone_id, state, now_ms, det.confidence
                    )
                )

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

        return [event for event in events if event is not None]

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

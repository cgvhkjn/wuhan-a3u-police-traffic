"""匿名车流态势聚合（WH-P1 输入）。

只输出汇总计数，不输出轨迹明细、身份字段或可关联到自然人的描述。
"""

from __future__ import annotations

import threading
from copy import copy

from contracts.models import LampPhase, TrafficFlowSnapshot, VisionEvent

from .calibration import (
    LINE_KIND_NO_CROSS,
    SceneConfig,
    distance_point_to_segment,
    point_in_polygon,
)
from .detection import OBSTACLE_LABELS, VEHICLE_LABELS
from .types import Detection, TrackState, bbox_center

# 占道持续状态的解除确认帧数：连续该数量的帧无占道证据才清除状态，
# 避免单帧漏检或事件去重导致"持续占道"快照短暂回落 false。
_OBSTRUCTION_RELEASE_FRAMES = 3


class FlowAggregator:
    """维护最近一帧的匿名车流统计，供 get_flow_snapshot 读取。"""

    def __init__(self, scene: SceneConfig) -> None:
        self._scene = scene
        self._lock = threading.Lock()
        self._owner: object | None = None
        self.main_queue_len = 0
        self.branch_queue_len = 0
        self.pedestrian_count = 0
        self.obstruction_detected = False
        self.line_pressing_count = 0
        self.last_update_ms = 0
        # 持续状态与一次性通知分离：占道是持续态势，不随事件去重而清零。
        self._obstruction_active = False
        self._obstruction_clear_frames = 0

    @property
    def scene(self) -> SceneConfig:
        """计数与占道记忆只属于创建聚合器时的标定。"""
        return self._scene

    def _for_service(self, owner: object) -> FlowAggregator:
        """同标定交接保留当前计数和占道解除进度，后续写入互相独立。"""
        with self._lock:
            if self._owner is None or self._owner is owner:
                self._owner = owner
                return self
            # 除锁与归属外仅有不可变标定和标量，在同一临界区取一致副本。
            local = copy(self)
            local._lock = threading.Lock()
            local._owner = owner
            return local

    def update(
        self,
        detections: list[Detection],
        events: list[VisionEvent],
        now_ms: int,
        pairs: list[tuple[TrackState, Detection]] | None = None,
        lamp_phase: LampPhase | None = None,
    ) -> None:
        """基于当前帧检测统计瞬时压线与占道，脱离去重告警流。

        pipeline 调用前已按 min_confidence 过滤，这里不重复过滤也不放大低置信度。
        """

        main, branch, pedestrians = 0, 0, 0
        obstruction = False
        line_pressing = 0

        obstacle_zones = self.scene.zones_of_kind("no_parking_zone") + self.scene.zones_of_kind(
            "obstruction_zone"
        )

        for det in detections:
            center = bbox_center(det.bbox)
            if det.label == "person":
                pedestrians += 1
            if det.label in VEHICLE_LABELS:
                lane = next(
                    (lane for lane in self.scene.lanes if point_in_polygon(center, lane.polygon)),
                    None,
                )
                if lane is not None:
                    if lane.is_main:
                        main += 1
                    else:
                        branch += 1
                # 信号停止线只在红灯期计为风险，禁越实线始终计入。
                if any(
                    lane.stop_line
                    and distance_point_to_segment(center, lane.stop_line)
                    <= self.scene.line_press_tolerance_px
                    and (
                        lane.stop_line_kind == LINE_KIND_NO_CROSS
                        or lamp_phase == LampPhase.RED
                    )
                    for lane in self.scene.lanes
                ):
                    line_pressing += 1
            if det.label in OBSTACLE_LABELS:
                if any(
                    point_in_polygon(center, zone.polygon) for zone in obstacle_zones
                ) or any(point_in_polygon(center, lane.polygon) for lane in self.scene.lanes):
                    obstruction = True

        # 直接读取跟踪器保存的静止占道起始时间，避免告警去重影响持续态势。
        stationary_vehicle_obstruction = any(
            det.label in VEHICLE_LABELS
            and state.obstruction_since_ms is not None
            and now_ms - state.obstruction_since_ms >= self.scene.obstruction_min_ms
            for state, det in (pairs or [])
        )
        obstruction_now = (
            obstruction
            or stationary_vehicle_obstruction
            or any(e.event_type.value == "LANE_OBSTRUCTION" for e in events)
        )
        # 计算可并行，比较与发布必须原子完成，旧帧也不能推进占道解除计数。
        with self._lock:
            if now_ms < self.last_update_ms:
                return
            if obstruction_now:
                self._obstruction_active = True
                self._obstruction_clear_frames = 0
            elif self._obstruction_active:
                self._obstruction_clear_frames += 1
                if self._obstruction_clear_frames >= _OBSTRUCTION_RELEASE_FRAMES:
                    self._obstruction_active = False
                    self._obstruction_clear_frames = 0

            self.main_queue_len = main
            self.branch_queue_len = branch
            self.pedestrian_count = pedestrians
            self.obstruction_detected = self._obstruction_active
            self.line_pressing_count = line_pressing
            self.last_update_ms = now_ms

    def snapshot(self, intersection_id: str, period_label: str) -> TrafficFlowSnapshot:
        with self._lock:
            return TrafficFlowSnapshot(
                intersection_id=intersection_id,
                period_label=period_label,
                main_queue_len=int(self.main_queue_len),
                branch_queue_len=int(self.branch_queue_len),
                pedestrian_count=int(self.pedestrian_count),
                obstruction_detected=bool(self.obstruction_detected),
                line_pressing_count=int(self.line_pressing_count),
                timestamp_ms=int(self.last_update_ms),
                source_site_id=self.scene.source_site_id,
            )

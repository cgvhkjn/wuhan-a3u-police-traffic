"""视觉模块对外唯一装配入口：同时实现两个契约 Port。

注入方式见 src/perception/README.md。本文件不依赖具体相机/模型实现，
也不修改 src/contracts/ 中的任何内容。
"""

from __future__ import annotations

import threading
import time
from collections import deque
from typing import Callable

from contracts.models import (
    LampPhase,
    TimingPlanOption,
    TimingRecommendation,
    TrafficFlowSnapshot,
    VisionEvent,
)
from .calibration import SceneConfig
from .camera import FrameSource, MockFrameSource
from .detection import DetectorPort, MockDetector, filter_anonymous_detections
from .events import EventJudger, lamp_phase_from_detections
from .flow import FlowAggregator
from .timing import MAX_FLOW_SNAPSHOT_AGE_MS, OfflineTimingAdvisor
from .tracking import SimpleTracker, TrackerPort, bind_external_tracker
from .types import Detection, Frame

# 8 小时压测内存有界化：待取事件队列上限（满时丢弃最旧）。
MAX_EVENT_QUEUE = 2048


def _filter_by_confidence(
    detections: list[Detection], min_confidence: float
) -> list[Detection]:
    return [d for d in detections if d.confidence >= min_confidence]


class PerceptionService(OfflineTimingAdvisor):
    """相机帧 -> 匿名检测 -> 匿名跟踪 -> 事件判定 -> 匿名输出。"""

    def __init__(
        self,
        scene: SceneConfig,
        source: FrameSource | None = None,
        detector: DetectorPort | None = None,
        tracker: TrackerPort | None = None,
        judger: EventJudger | None = None,
        flow: FlowAggregator | None = None,
        lamp_provider: Callable[[], LampPhase | None] | None = None,
        auto_step_on_poll: bool = True,
        *,
        clock_ms_fn: Callable[[], int] | None = None,
    ) -> None:
        super().__init__(clock_ms_fn=clock_ms_fn)
        self._scene = scene
        self._lock = threading.RLock()
        self._component_owner = object()
        self._capture_generation = 0
        self.source = source or MockFrameSource()
        self.detector = detector or MockDetector()

        judger = judger if judger is not None else EventJudger(scene)
        flow = flow if flow is not None else FlowAggregator(scene)
        # 先核对装配条件，再认领有状态组件。
        self._validate_judger(judger)
        self._validate_flow(flow)
        self.tracker = tracker if tracker is not None else SimpleTracker()
        self._judger = judger._for_service(self._component_owner)
        self._flow = flow._for_service(self._component_owner)
        self._last_frame_ms = self._flow.last_update_ms
        self.lamp_provider = lamp_provider
        # 驱动模型：默认 poll_events() 时自动推进一帧，编排器无需另起定时器；
        # 若外部已有采集循环，置 False 并显式调用 process_frame()。
        self.auto_step_on_poll = auto_step_on_poll
        self._queue: deque[VisionEvent] = deque(maxlen=MAX_EVENT_QUEUE)
        self._processing_failed = False

    @property
    def scene(self) -> SceneConfig:
        """换标定须新建服务，避免沿用旧轨迹和待取事件。"""
        return self._scene

    @property
    def bound_site_id(self) -> str:
        return self.scene.source_site_id

    @property
    def flow(self) -> FlowAggregator:
        return self._flow

    @flow.setter
    def flow(self, value: FlowAggregator) -> None:
        with self._lock:
            self._validate_flow(value)
            self._flow = value._for_service(self._component_owner)
            self._last_frame_ms = max(self._last_frame_ms, self._flow.last_update_ms)

    def _validate_flow(self, value: FlowAggregator) -> None:
        if not isinstance(value, FlowAggregator):
            raise TypeError("flow 必须是 FlowAggregator 实例")
        if value.scene != self.scene:
            raise ValueError("车流聚合器的标定来源与感知服务不一致")

    @property
    def judger(self) -> EventJudger:
        return self._judger

    @judger.setter
    def judger(self, value: EventJudger) -> None:
        with self._lock:
            self._validate_judger(value)
            self._judger = value._for_service(self._component_owner)

    def _validate_judger(self, value: EventJudger) -> None:
        if not isinstance(value, EventJudger):
            raise TypeError("judger 必须是 EventJudger 实例")
        if value.scene != self.scene:
            raise ValueError("事件判定器的标定与感知服务不一致")

    @property
    def tracker(self) -> TrackerPort:
        return self._tracker

    @tracker.setter
    def tracker(self, value: TrackerPort) -> None:
        with self._lock:
            if not callable(getattr(value, "update", None)):
                raise TypeError("tracker 必须提供可调用的 update 方法")
            if not isinstance(value, SimpleTracker):
                bind_external_tracker(value, self.scene)
            self._tracker = value

    def _record_unstamped_failure(self) -> None:
        """持服务锁调用。没有有效帧时间戳时，让此前在途的检测结果失效。"""
        self._capture_generation += 1
        self._processing_failed = True

    def _accept_frame(self, generation: int, timestamp_ms: int) -> bool:
        """持服务锁调用。先核对采集代次，再比较帧时间戳。"""
        if generation != self._capture_generation:
            return False
        watermark = max(self._last_frame_ms, self.flow.last_update_ms)
        # 降级后必须看到更新的帧；同一毫秒的重投无法证明采集已恢复。
        if timestamp_ms < watermark or (self._processing_failed and timestamp_ms == watermark):
            return False
        self._last_frame_ms = timestamp_ms
        return True

    def process_frame(self, frame: Frame | None = None) -> list[VisionEvent]:
        """允许检测并行执行，在更新轨迹、去重、队列及健康状态前统一核对帧时序。"""
        with self._lock:
            if frame is None:
                try:
                    frame = self.source.next_frame()
                except Exception:
                    self._record_unstamped_failure()
                    raise
                if frame is None:
                    self._record_unstamped_failure()
                    return []
            timestamp_ms = frame.timestamp_ms
            if isinstance(timestamp_ms, bool) or not isinstance(timestamp_ms, int):
                self._record_unstamped_failure()
                raise TypeError("frame.timestamp_ms 必须是整数")
            generation = self._capture_generation

        try:
            detected = _filter_by_confidence(
                filter_anonymous_detections(self.detector.detect(frame)),
                self.scene.min_confidence,
            )
        except Exception:
            with self._lock:
                if self._accept_frame(generation, timestamp_ms):
                    self._processing_failed = True
            raise

        with self._lock:
            if not self._accept_frame(generation, timestamp_ms):
                return []
            # 整帧提交成功才解除降级，跟踪、判定或聚合抛错时保留失败标志。
            self._processing_failed = True
            tracker = self.tracker
            if isinstance(tracker, SimpleTracker):
                pairs = tracker.update_for_scene(self.scene, detected, timestamp_ms)
            else:
                pairs = tracker.update(detected, timestamp_ms)

            lamp: LampPhase | None = None
            if self.lamp_provider is not None:
                lamp = self.lamp_provider()
            if lamp in (None, LampPhase.UNKNOWN, LampPhase.ANY):
                lamp = lamp_phase_from_detections(detected, self.scene.min_confidence)

            events = self.judger.judge(timestamp_ms, pairs, detected, lamp)
            self.flow.update(
                detected,
                events,
                timestamp_ms,
                pairs=pairs,
                lamp_phase=lamp,
            )
            self._queue.extend(events)
            self._processing_failed = False
            return events

    def poll_events(self) -> list[VisionEvent]:
        """编排器按轮询取走事件；取走后队列清空。默认同时推进一帧。"""

        if self.auto_step_on_poll:
            self.process_frame()
        with self._lock:
            out = list(self._queue)
            self._queue.clear()
            return out

    def get_flow_snapshot(
        self, intersection_id: str, period_label: str
    ) -> TrafficFlowSnapshot:
        with self._lock:
            source_site_id = self.flow.scene.source_site_id
            try:
                snapshot = self.flow.snapshot(intersection_id, period_label)
            except Exception:
                return self._invalid_flow_snapshot(
                    intersection_id, period_label, source_site_id
                )
            # 源降级或无帧时返回"无效快照"（timestamp_ms=0），供下游
            # recommend_plan 识别并拒绝输出正常建议与效果估计。
            now_ms = (
                self._clock_ms_fn()
                if self._clock_ms_fn is not None
                else int(time.time() * 1000)
            )
            frame_age_ms = now_ms - snapshot.timestamp_ms
            if (
                snapshot.timestamp_ms <= 0
                or snapshot.timestamp_ms < self._last_frame_ms
                or frame_age_ms < 0
                or frame_age_ms > MAX_FLOW_SNAPSHOT_AGE_MS
                or self._processing_failed
                or not self._safe_health_check()
            ):
                return self._invalid_flow_snapshot(
                    intersection_id, period_label, source_site_id
                )
            return snapshot

    @staticmethod
    def _invalid_flow_snapshot(
        intersection_id: str, period_label: str, source_site_id: str
    ) -> TrafficFlowSnapshot:
        return TrafficFlowSnapshot(
            intersection_id=intersection_id,
            period_label=period_label,
            main_queue_len=0,
            branch_queue_len=0,
            pedestrian_count=0,
            obstruction_detected=False,
            line_pressing_count=0,
            timestamp_ms=0,
            source_site_id=source_site_id,
        )

    def health_check(self) -> bool:
        source_ok = getattr(self.source, "health_check", lambda: True)()
        detector_ok = getattr(self.detector, "health_check", lambda: True)()
        return bool(source_ok and detector_ok)

    def _safe_health_check(self) -> bool:
        try:
            return self.health_check()
        except Exception:
            return False

    def close(self) -> None:
        """释放帧源（如 ROS 2 节点）；编排器停机时调用。"""

        close = getattr(self.source, "close", None)
        if callable(close):
            close()

    def recommend_plan(
        self, snapshot: TrafficFlowSnapshot, plans: list[TimingPlanOption]
    ) -> TimingRecommendation:
        """继承自 OfflineTimingAdvisor，显式声明便于契约核对。"""

        if not self.bound_site_id or snapshot.source_site_id.strip() != self.bound_site_id:
            return TimingRecommendation(
                intersection_id=snapshot.intersection_id,
                recommended_plan_id="NO_VALID_DATA",
                recommended_plan_name="车流来源无法确认，暂不推荐",
                rationale=(
                    "车流来源与当前标定站点不一致，未生成配时建议与效果估计，"
                    "请人工复核；仅用于本地模拟验证，禁止接入真实信号控制系统。"
                ),
                simulation_only=True,
                estimated_queue_reduction_pct=0.0,
            )
        return super().recommend_plan(snapshot, plans)

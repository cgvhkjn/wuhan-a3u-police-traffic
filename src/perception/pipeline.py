"""视觉模块对外唯一装配入口：同时实现两个契约 Port。

注入方式见 src/perception/README.md。本文件不依赖具体相机/模型实现，
也不修改 src/contracts/ 中的任何内容。
"""

from __future__ import annotations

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
from .timing import OfflineTimingAdvisor
from .tracking import SimpleTracker, TrackerPort
from .types import Frame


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
    ) -> None:
        self.scene = scene
        self.source = source or MockFrameSource()
        self.detector = detector or MockDetector()
        self.tracker = tracker or SimpleTracker()
        self.judger = judger or EventJudger(scene)
        self.flow = flow or FlowAggregator(scene)
        self.lamp_provider = lamp_provider
        self._queue: list[VisionEvent] = []

    def process_frame(self, frame: Frame | None = None) -> list[VisionEvent]:
        """驱动一帧；真机由定时器/回调调用，本地测试可直接传模拟帧。"""

        current = frame if frame is not None else self.source.next_frame()
        if current is None:
            return []

        detections = filter_anonymous_detections(self.detector.detect(current))
        pairs = self.tracker.update(detections, current.timestamp_ms)

        lamp: LampPhase | None = None
        if self.lamp_provider is not None:
            lamp = self.lamp_provider()
        if lamp in (None, LampPhase.UNKNOWN, LampPhase.ANY):
            lamp = lamp_phase_from_detections(detections, self.scene.min_confidence)

        events = self.judger.judge(
            current.timestamp_ms, pairs, detections, lamp
        )
        self.flow.update(detections, events, current.timestamp_ms)
        self._queue.extend(events)
        return events

    def poll_events(self) -> list[VisionEvent]:
        """编排器按轮询取走事件；取走后队列清空。"""

        out = list(self._queue)
        self._queue.clear()
        return out

    def get_flow_snapshot(
        self, intersection_id: str, period_label: str
    ) -> TrafficFlowSnapshot:
        return self.flow.snapshot(intersection_id, period_label)

    def health_check(self) -> bool:
        source_ok = getattr(self.source, "health_check", lambda: True)()
        detector_ok = getattr(self.detector, "health_check", lambda: True)()
        return bool(source_ok and detector_ok)

    def recommend_plan(
        self, snapshot: TrafficFlowSnapshot, plans: list[TimingPlanOption]
    ) -> TimingRecommendation:
        """继承自 OfflineTimingAdvisor，显式声明便于契约核对。"""

        return super().recommend_plan(snapshot, plans)

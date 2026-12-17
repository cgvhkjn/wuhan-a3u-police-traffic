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
from .timing import OfflineTimingAdvisor
from .tracking import SimpleTracker, TrackerPort
from .types import Detection, Frame

# 8 小时压测内存有界化：待取事件队列上限（满时丢弃最旧）。
MAX_EVENT_QUEUE = 2048
MAX_FLOW_SNAPSHOT_AGE_MS = 60_000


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
    ) -> None:
        self.scene = scene
        self.source = source or MockFrameSource()
        self.detector = detector or MockDetector()
        self.tracker = tracker or SimpleTracker()
        self.judger = judger or EventJudger(scene)
        self.flow = flow or FlowAggregator(scene)
        self.lamp_provider = lamp_provider
        # 驱动模型：默认 poll_events() 时自动推进一帧，编排器无需另起定时器；
        # 若外部已有采集循环，置 False 并显式调用 process_frame()。
        self.auto_step_on_poll = auto_step_on_poll
        self._queue: deque[VisionEvent] = deque(maxlen=MAX_EVENT_QUEUE)
        self._lock = threading.RLock()

    def process_frame(self, frame: Frame | None = None) -> list[VisionEvent]:
        """驱动一帧；真机由定时器/回调调用，本地测试可直接传模拟帧。"""

        current = frame if frame is not None else self.source.next_frame()
        if current is None:
            return []

        # 一致性过滤：先按 min_confidence 过滤，再送入跟踪与车流统计，
        # 避免低置信度检测污染轨迹与计数。
        detected = _filter_by_confidence(
            filter_anonymous_detections(self.detector.detect(current)),
            self.scene.min_confidence,
        )
        with self._lock:
            pairs = self.tracker.update(detected, current.timestamp_ms)

            lamp: LampPhase | None = None
            if self.lamp_provider is not None:
                lamp = self.lamp_provider()
            if lamp in (None, LampPhase.UNKNOWN, LampPhase.ANY):
                lamp = lamp_phase_from_detections(detected, self.scene.min_confidence)

            events = self.judger.judge(current.timestamp_ms, pairs, detected, lamp)
            self.flow.update(
                detected,
                events,
                current.timestamp_ms,
                pairs=pairs,
                lamp_phase=lamp,
            )
            self._queue.extend(events)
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
            snapshot = self.flow.snapshot(intersection_id, period_label)
            # 源降级或无帧时返回"无效快照"（timestamp_ms=0），供下游
            # recommend_plan 识别并拒绝输出正常建议与效果估计。
            now_ms = int(time.time() * 1000)
            frame_age_ms = now_ms - self.flow.last_update_ms
            if (
                not self.flow.last_update_ms
                or frame_age_ms < 0
                or frame_age_ms > MAX_FLOW_SNAPSHOT_AGE_MS
                or not self.health_check()
            ):
                return TrafficFlowSnapshot(
                    intersection_id=intersection_id,
                    period_label=period_label,
                    main_queue_len=0,
                    branch_queue_len=0,
                    pedestrian_count=0,
                    obstruction_detected=False,
                    line_pressing_count=0,
                    timestamp_ms=0,
                    source_site_id=self.scene.source_site_id,
                )
            return snapshot

    def health_check(self) -> bool:
        source_ok = getattr(self.source, "health_check", lambda: True)()
        detector_ok = getattr(self.detector, "health_check", lambda: True)()
        return bool(source_ok and detector_ok)

    def close(self) -> None:
        """释放帧源（如 ROS 2 节点）；编排器停机时调用。"""

        close = getattr(self.source, "close", None)
        if callable(close):
            close()

    def recommend_plan(
        self, snapshot: TrafficFlowSnapshot, plans: list[TimingPlanOption]
    ) -> TimingRecommendation:
        """继承自 OfflineTimingAdvisor，显式声明便于契约核对。"""

        return super().recommend_plan(snapshot, plans)

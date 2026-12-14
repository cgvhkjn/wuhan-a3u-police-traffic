"""违规与巡逻识别模拟正例/正常片段评估脚本框架（Issue #2｜对应 04-05、04-07、WH-P1）。

设计目标：
- 提供与底层检测器解耦的标准化片段评估流水线，支持通过 `feed_segment_fn` 回调对接
  尹文卓（src/perception/）真实 PerceptionPort 或本地模拟帧事件序列；
- 严格校验 `positive / normal / dedup / redline` 四类片段的输入合法性（防空正例虚报满分、
  防正常段混入正例标签、防负时间戳与事件未来时间矛盾）；
- 被动观测编排器对 `health_check()` 与 `poll_events()` 的实际读取，精确分离感知降级、
  无产出漏检、10s 去重抑制与混合片段抛错前已产生的正常段误报。
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Literal
from unittest.mock import patch

from contracts.models import EventType, VisionEvent
from contracts.ports import PerceptionPort
from orchestrator import ComplianceViolationError, MissionOrchestrator
from orchestrator.compliance import verify_vision_event_anonymous

SegmentKind = Literal["positive", "normal", "dedup", "redline"]
VALID_SEGMENT_KINDS: tuple[str, ...] = ("positive", "normal", "dedup", "redline")
FeedSegmentFn = Callable[["SimulatedClipSegment"], None]


@dataclass(frozen=True)
class SimulatedClipSegment:
    """单段模拟测试片段（显式区分正例、正常、去重与红线拦截四类片段并校验必要输入）。"""

    segment_id: str
    segment_kind: SegmentKind
    now_ms: int
    events: tuple[VisionEvent, ...]
    expected_types: tuple[EventType, ...] = ()
    expect_dedup_suppressed: int | None = None

    def __post_init__(self) -> None:
        if self.segment_kind not in VALID_SEGMENT_KINDS:
            raise ValueError(
                f"不支持的片段类型 {self.segment_kind!r}，仅允许 {VALID_SEGMENT_KINDS}"
            )
        if self.now_ms < 0:
            raise ValueError(
                f"片段 {self.segment_id} 的 now_ms={self.now_ms} 不得为负数"
            )
        self.validate_timestamps(self.events)
        if self.segment_kind == "positive" and not self.expected_types:
            raise ValueError(
                f"正例片段 {self.segment_id} 必须声明至少 1 个 expected_types，禁止空正例"
            )
        if self.segment_kind in ("normal", "redline") and self.expected_types:
            raise ValueError(
                f"{self.segment_kind} 片段 {self.segment_id} 不得携带正例 expected_types"
            )
        if (
            self.expect_dedup_suppressed is not None
            and self.expect_dedup_suppressed < 0
        ):
            raise ValueError("expect_dedup_suppressed 不得为负数")

    def validate_timestamps(self, events: Sequence[VisionEvent]) -> None:
        for ev in events:
            if not 0 <= ev.timestamp_ms <= self.now_ms:
                raise ValueError(
                    f"片段 {self.segment_id} 内事件时间戳越界或超前: "
                    f"event.timestamp_ms={ev.timestamp_ms}, segment.now_ms={self.now_ms}"
                )


@dataclass
class EventTypeStats:
    tp: int = 0
    fp: int = 0
    fn: int = 0

    @property
    def precision(self) -> float:
        denom = self.tp + self.fp
        if denom == 0:
            return 0.0 if self.fn > 0 else 1.0
        return round(self.tp / denom, 4)

    @property
    def recall(self) -> float:
        denom = self.tp + self.fn
        if denom == 0:
            return 0.0 if self.fp > 0 else 1.0
        return round(self.tp / denom, 4)


@dataclass
class PerceptionEvalReport:
    total_segments: int = 0
    positive_segments: int = 0
    normal_segments: int = 0
    dedup_segments: int = 0
    redline_segments: int = 0
    normal_fp_segments: int = 0
    total_tp: int = 0
    total_fp: int = 0
    total_fn: int = 0
    dedup_suppressed_count: int = 0
    dedup_expectation_mismatches: list[str] = field(default_factory=list)
    perception_degraded_segments: int = 0
    identity_violations_blocked: int = 0
    redline_escape_count: int = 0
    redline_untested_count: int = 0
    per_event_type: dict[str, EventTypeStats] = field(default_factory=dict)

    @property
    def overall_precision(self) -> float:
        denom = self.total_tp + self.total_fp
        if denom == 0:
            return 0.0 if self.total_fn > 0 or self.positive_segments == 0 else 1.0
        return round(self.total_tp / denom, 4)

    @property
    def overall_recall(self) -> float:
        denom = self.total_tp + self.total_fn
        if denom == 0:
            return 0.0 if self.positive_segments == 0 else 1.0
        return round(self.total_tp / denom, 4)

    @property
    def normal_false_alarm_rate(self) -> float:
        """正常通行片段误报率（按存在误报的正常片段数除以总正常片段数，恒落于 [0, 1]）。"""
        if self.normal_segments == 0:
            return 0.0
        return round(self.normal_fp_segments / self.normal_segments, 4)

    def to_summary_dict(self) -> dict[str, object]:
        return {
            "total_segments": self.total_segments,
            "positive_segments": self.positive_segments,
            "normal_segments": self.normal_segments,
            "dedup_segments": self.dedup_segments,
            "redline_segments": self.redline_segments,
            "normal_fp_segments": self.normal_fp_segments,
            "total_tp": self.total_tp,
            "total_fp": self.total_fp,
            "total_fn": self.total_fn,
            "overall_precision": self.overall_precision,
            "overall_recall": self.overall_recall,
            "normal_false_alarm_rate": self.normal_false_alarm_rate,
            "dedup_suppressed_count": self.dedup_suppressed_count,
            "dedup_expectation_mismatches": list(self.dedup_expectation_mismatches),
            "perception_degraded_segments": self.perception_degraded_segments,
            "identity_violations_blocked": self.identity_violations_blocked,
            "redline_escape_count": self.redline_escape_count,
            "redline_untested_count": self.redline_untested_count,
            "per_event_type": {
                k: {
                    "tp": v.tp,
                    "fp": v.fp,
                    "fn": v.fn,
                    "precision": v.precision,
                    "recall": v.recall,
                }
                for k, v in self.per_event_type.items()
            },
        }


def _default_feed_segment(
    perception_port: PerceptionPort, seg: SimulatedClipSegment
) -> None:
    if not hasattr(perception_port, "events"):
        raise TypeError(
            "当前 PerceptionPort 未提供 `.events` 注入属性，请传入自定义 `feed_segment_fn` 回调"
        )
    perception_port.events = list(seg.events)  # type: ignore[attr-defined]


def _accumulate_segment_detections(
    report: PerceptionEvalReport,
    seg: SimulatedClipSegment,
    accepted: list[EventType],
) -> None:
    if seg.segment_kind == "positive":
        expected_counts = Counter(seg.expected_types)
        accepted_counts = Counter(accepted)
        for et in set(expected_counts) | set(accepted_counts):
            exp_n = expected_counts[et]
            acc_n = accepted_counts[et]
            tp = min(exp_n, acc_n)
            fn = max(0, exp_n - acc_n)
            fp = max(0, acc_n - exp_n)
            stats = report.per_event_type.setdefault(et.value, EventTypeStats())
            stats.tp += tp
            stats.fn += fn
            stats.fp += fp
            report.total_tp += tp
            report.total_fn += fn
            report.total_fp += fp
    elif seg.segment_kind in ("normal", "dedup"):
        if seg.segment_kind == "normal" and accepted:
            report.normal_fp_segments += 1
        for event_type in accepted:
            report.per_event_type.setdefault(event_type.value, EventTypeStats()).fp += 1
            report.total_fp += 1


def _observe_segment(
    orch: MissionOrchestrator, port: PerceptionPort, seg: SimulatedClipSegment,
    report: PerceptionEvalReport,
) -> tuple[list[EventType], int]:
    """只观测本次调用，沿用编排器已有的去重历史，不重放事件。"""
    health = port.health_check
    poll = port.poll_events
    degraded = False
    events: list[VisionEvent] = []

    def watched_health() -> bool:
        nonlocal degraded
        degraded = not health()
        return not degraded

    def watched_poll() -> list[VisionEvent]:
        batch = list(poll())
        # 回调可能注入与片段声明不同的事件。整批校验通过前不能产生提醒或写入去重表。
        seg.validate_timestamps(batch)
        events.extend(batch)
        return batch

    with (
        patch.object(port, "health_check", side_effect=watched_health),
        patch.object(port, "poll_events", side_effect=watched_poll),
        patch.object(orch, "_log", wraps=orch._log) as logged,
    ):
        try:
            accepted = orch.handle_vision_events(now_ms=seg.now_ms)
        except ComplianceViolationError:
            # 异常路径没有返回列表。只计已放行并记入本次日志的事件，
            # 被拦截的事件及其后尚未处理的事件均不计入去重。
            for index, event in enumerate(events):
                try:
                    verify_vision_event_anonymous(event)
                except ComplianceViolationError:
                    report.identity_violations_blocked += 1
                    emitted = [
                        EventType(call.kwargs["metadata"]["event_type"])
                        for call in logged.call_args_list
                        if call.kwargs.get("category") == "vision_event"
                    ]
                    return emitted, index - len(emitted)
            raise

    if seg.segment_kind == "redline":
        for event in events:
            try:
                verify_vision_event_anonymous(event)
            except ComplianceViolationError:
                report.redline_escape_count += 1
                break
        else:
            report.redline_untested_count += 1

    if degraded:
        report.perception_degraded_segments += 1
    suppressed = 0 if degraded else max(0, len(events) - len(accepted))
    return [event.event_type for event in accepted], suppressed


def evaluate_perception_segments(
    orch: MissionOrchestrator,
    perception_port: PerceptionPort,
    segments: list[SimulatedClipSegment],
    *,
    feed_segment_fn: FeedSegmentFn | None = None,
) -> PerceptionEvalReport:
    """逐段回放视觉片段并统计检出、误报、去重抑制、感知降级与合规拦截指标。"""
    report = PerceptionEvalReport()
    prev_now_ms: int | None = None

    for seg in segments:
        if prev_now_ms is not None and seg.now_ms < prev_now_ms:
            raise ValueError(
                f"评估片段时间戳必须单调非递减: {seg.segment_id} "
                f"now_ms={seg.now_ms} < prev_now_ms={prev_now_ms}"
            )
        prev_now_ms = seg.now_ms

        report.total_segments += 1
        if seg.segment_kind == "positive":
            report.positive_segments += 1
        elif seg.segment_kind == "normal":
            report.normal_segments += 1
        elif seg.segment_kind == "dedup":
            report.dedup_segments += 1
        else:
            report.redline_segments += 1

        if feed_segment_fn is not None:
            feed_segment_fn(seg)
        else:
            _default_feed_segment(perception_port, seg)

        accepted, suppressed = _observe_segment(orch, perception_port, seg, report)
        report.dedup_suppressed_count += suppressed

        if (
            seg.expect_dedup_suppressed is not None
            and suppressed != seg.expect_dedup_suppressed
        ):
            report.dedup_expectation_mismatches.append(
                f"{seg.segment_id}: expected={seg.expect_dedup_suppressed}, actual={suppressed}"
            )

        _accumulate_segment_detections(report, seg, accepted)

    return report

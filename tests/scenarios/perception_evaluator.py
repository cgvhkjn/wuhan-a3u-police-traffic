"""违规与巡逻识别模拟正例/正常片段评估脚本框架（Issue #2｜对应 04-05、04-07、WH-P1）。

设计目标：
- 提供与底层检测器解耦的标准化片段评估流水线，支持通过 `feed_segment_fn` 回调对接
  尹文卓（src/perception/）真实 PerceptionPort 或本地模拟帧事件序列；
- 严格区分 `positive / normal / dedup / redline` 四类测试片段，确保正常片段误报率口径
  `normal_false_alarm_rate = normal_fp_segments / normal_segments` 恒处于 `[0, 1]`；
- 使用 `collections.Counter` 按事件数量统计多目标 TP/FP/FN，并区分感知降级与去重抑制。
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from contracts.models import EventType, VisionEvent
from contracts.ports import PerceptionPort
from orchestrator import ComplianceViolationError, MissionOrchestrator

SegmentKind = Literal["positive", "normal", "dedup", "redline"]
VALID_SEGMENT_KINDS: tuple[str, ...] = ("positive", "normal", "dedup", "redline")
FeedSegmentFn = Callable[["SimulatedClipSegment"], None]


@dataclass(frozen=True)
class SimulatedClipSegment:
    """单段模拟测试片段（显式区分正例、正常、去重与红线拦截四类片段）。"""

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


@dataclass
class EventTypeStats:
    tp: int = 0
    fp: int = 0
    fn: int = 0

    @property
    def precision(self) -> float:
        denom = self.tp + self.fp
        return round(self.tp / denom, 4) if denom else 1.0

    @property
    def recall(self) -> float:
        denom = self.tp + self.fn
        return round(self.tp / denom, 4) if denom else 1.0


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
    per_event_type: dict[str, EventTypeStats] = field(default_factory=dict)

    @property
    def overall_precision(self) -> float:
        denom = self.total_tp + self.total_fp
        return round(self.total_tp / denom, 4) if denom else 1.0

    @property
    def overall_recall(self) -> float:
        denom = self.total_tp + self.total_fn
        return round(self.total_tp / denom, 4) if denom else 1.0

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


def _default_feed_segment(perception_port: PerceptionPort, seg: SimulatedClipSegment) -> None:
    if not hasattr(perception_port, "events"):
        raise TypeError(
            "当前 PerceptionPort 未提供 `.events` 注入属性，请传入自定义 `feed_segment_fn` 回调"
        )
    perception_port.events = list(seg.events)  # type: ignore[attr-defined]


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

        # 显式区分感知降级（health_check=False）与 10s 去重窗抑制
        is_degraded = not perception_port.health_check()
        try:
            accepted = orch.handle_vision_events(now_ms=seg.now_ms)
        except ComplianceViolationError:
            report.identity_violations_blocked += 1
            continue

        if seg.segment_kind == "redline":
            report.redline_escape_count += 1

        if is_degraded:
            report.perception_degraded_segments += 1
            suppressed = 0
        else:
            suppressed = max(0, len(seg.events) - len(accepted))
            report.dedup_suppressed_count += suppressed

        if seg.expect_dedup_suppressed is not None and suppressed != seg.expect_dedup_suppressed:
            report.dedup_expectation_mismatches.append(
                f"{seg.segment_id}: expected={seg.expect_dedup_suppressed}, actual={suppressed}"
            )

        if seg.segment_kind == "positive":
            expected_counts = Counter(seg.expected_types)
            accepted_counts = Counter(ev.event_type for ev in accepted)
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
        elif seg.segment_kind == "normal":
            if accepted:
                report.normal_fp_segments += 1
            for ev in accepted:
                stats = report.per_event_type.setdefault(
                    ev.event_type.value, EventTypeStats()
                )
                stats.fp += 1
                report.total_fp += 1
        elif seg.segment_kind == "dedup":
            for ev in accepted:
                stats = report.per_event_type.setdefault(
                    ev.event_type.value, EventTypeStats()
                )
                stats.fp += 1
                report.total_fp += 1

    return report

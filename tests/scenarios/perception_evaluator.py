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
from collections.abc import Callable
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
        for ev in self.events:
            if ev.timestamp_ms < 0 or ev.timestamp_ms > self.now_ms:
                raise ValueError(
                    f"片段 {self.segment_id} 内事件时间戳越界或超前: "
                    f"event.timestamp_ms={ev.timestamp_ms}, segment.now_ms={self.now_ms}"
                )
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
    accepted: list[VisionEvent],
) -> None:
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
    dedup_ms = int(orch.config.dedup_window_sec * 1000)
    mirror_recent_keys: dict[tuple[str, str, str], int] = {}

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

        # 被动挂钩观测编排器单次调用中实际看到的 health_check 与 poll_events 返回值
        orig_health = perception_port.health_check
        orig_poll = perception_port.poll_events
        observed_health: list[bool] = []
        observed_raw_events: list[VisionEvent] = []

        def _watched_health() -> bool:
            ok = bool(orig_health())
            observed_health.append(ok)
            return ok

        def _watched_poll() -> list[VisionEvent]:
            items = list(orig_poll())
            observed_raw_events.extend(items)
            return items

        blocked_by_redline = False
        accepted: list[VisionEvent] = []
        with (
            patch.object(perception_port, "health_check", side_effect=_watched_health),
            patch.object(perception_port, "poll_events", side_effect=_watched_poll),
        ):
            try:
                accepted = orch.handle_vision_events(now_ms=seg.now_ms)
            except ComplianceViolationError:
                blocked_by_redline = True
                report.identity_violations_blocked += 1

        is_degraded = bool(observed_health) and not observed_health[-1]

        if blocked_by_redline:
            # 还原抛错前已被编排器顺序放行的合法事件（防止混合片段漏计已发生的正常段误报）
            partial_accepted: list[VisionEvent] = []
            partial_suppressed = 0
            for raw_ev in observed_raw_events:
                try:
                    verify_vision_event_anonymous(raw_ev)
                except ComplianceViolationError:
                    break
                d_key = (raw_ev.event_type.value, raw_ev.zone_id, raw_ev.track_id)
                prev_k_ts = mirror_recent_keys.get(d_key)
                if prev_k_ts is not None and (seg.now_ms - prev_k_ts) < dedup_ms:
                    partial_suppressed += 1
                    continue
                mirror_recent_keys[d_key] = seg.now_ms
                partial_accepted.append(raw_ev)
            report.dedup_suppressed_count += partial_suppressed
            _accumulate_segment_detections(report, seg, partial_accepted)
            continue

        # 同步更新镜像去重表
        for acc_ev in accepted:
            d_key = (acc_ev.event_type.value, acc_ev.zone_id, acc_ev.track_id)
            mirror_recent_keys[d_key] = seg.now_ms

        if seg.segment_kind == "redline":
            # No observed identity-bearing input means enforcement was not tested.
            for raw_ev in observed_raw_events:
                try:
                    verify_vision_event_anonymous(raw_ev)
                except ComplianceViolationError:
                    report.redline_escape_count += 1
                    break
            else:
                report.redline_untested_count += 1

        if is_degraded:
            report.perception_degraded_segments += 1
            suppressed = 0
        else:
            # 仅基于端口实际吐出的 observed_raw_events 计算真实去重抑制数
            suppressed = max(0, len(observed_raw_events) - len(accepted))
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

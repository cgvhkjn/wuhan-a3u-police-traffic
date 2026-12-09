"""违规与巡逻识别模拟正例/正常片段评估脚本框架（Issue #2｜对应 04-05、04-07、WH-P1）。

设计目标：
- 提供与底层检测器解耦的标准化片段评估流水线，当前可使用模拟帧事件序列跑通评估，
  后续接入尹文卓（src/perception/）真实 PerceptionPort 时可直接复用同一套评估指标输出。
"""

from __future__ import annotations

from dataclasses import dataclass, field

from contracts.models import EventType, VisionEvent
from orchestrator import ComplianceViolationError, MissionOrchestrator


@dataclass(frozen=True)
class SimulatedClipSegment:
    """单段模拟测试片段（正例告警片段或正常通行负例片段）。"""

    segment_id: str
    is_positive: bool
    now_ms: int
    events: tuple[VisionEvent, ...]
    expected_types: tuple[EventType, ...] = ()
    expect_dedup_suppressed: int = 0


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
    total_tp: int = 0
    total_fp: int = 0
    total_fn: int = 0
    dedup_suppressed_count: int = 0
    identity_violations_blocked: int = 0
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
        if self.normal_segments == 0:
            return 0.0
        return round(self.total_fp / self.normal_segments, 4)

    def to_summary_dict(self) -> dict[str, object]:
        return {
            "total_segments": self.total_segments,
            "positive_segments": self.positive_segments,
            "normal_segments": self.normal_segments,
            "total_tp": self.total_tp,
            "total_fp": self.total_fp,
            "total_fn": self.total_fn,
            "overall_precision": self.overall_precision,
            "overall_recall": self.overall_recall,
            "normal_false_alarm_rate": self.normal_false_alarm_rate,
            "dedup_suppressed_count": self.dedup_suppressed_count,
            "identity_violations_blocked": self.identity_violations_blocked,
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


def evaluate_perception_segments(
    orch: MissionOrchestrator,
    perception_port: object,
    segments: list[SimulatedClipSegment],
) -> PerceptionEvalReport:
    """逐段回放模拟视觉正例/正常片段并统计检出、误报、去重抑制与合规拦截指标。"""
    report = PerceptionEvalReport()

    for seg in segments:
        report.total_segments += 1
        if seg.is_positive:
            report.positive_segments += 1
        else:
            report.normal_segments += 1

        # 注入片段事件序列（兼容 FakePerceptionPort.events 属性）
        perception_port.events = list(seg.events)  # type: ignore[attr-defined]
        try:
            accepted = orch.handle_vision_events(now_ms=seg.now_ms)
        except ComplianceViolationError:
            report.identity_violations_blocked += 1
            continue

        suppressed = max(0, len(seg.events) - len(accepted))
        report.dedup_suppressed_count += suppressed

        accepted_types = [ev.event_type for ev in accepted]
        expected_set = set(seg.expected_types)
        accepted_set = set(accepted_types)

        if seg.is_positive:
            for et in expected_set:
                stats = report.per_event_type.setdefault(et.value, EventTypeStats())
                if et in accepted_set:
                    stats.tp += 1
                    report.total_tp += 1
                else:
                    stats.fn += 1
                    report.total_fn += 1
            for et in accepted_set - expected_set:
                stats = report.per_event_type.setdefault(et.value, EventTypeStats())
                stats.fp += 1
                report.total_fp += 1
        else:
            for et in accepted_types:
                stats = report.per_event_type.setdefault(et.value, EventTypeStats())
                stats.fp += 1
                report.total_fp += 1

    return report

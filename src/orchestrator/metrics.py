"""运行态可靠性与 worken 有效作业指标统计器。

对齐赛道 A 评分维度：
- worken 达成与运行可靠性（25分）：累计有效作业时长、故障与人工介入次数
- 标准动作与语音同步质量：动作/语音起始差 P95 <= 500ms
"""

from __future__ import annotations

import math
import threading
from dataclasses import dataclass, field


@dataclass
class WorkenMetricsSnapshot:
    total_executions: int
    successful_executions: int
    sync_skew_samples: int
    sync_skew_p95_ms: float
    worken_active_ms: int
    fault_count: int
    estop_count: int
    manual_takeover_count: int
    human_review_pending_count: int
    unknown_duration_ms: int = 0


@dataclass
class WorkenMetricsTracker:
    """轻量内存指标累计器，线程安全，可由看板（src/dashboard/）或 8 小时压测定期快照导出。"""

    total_executions: int = 0
    successful_executions: int = 0
    worken_active_ms: int = 0
    unknown_duration_ms: int = 0
    fault_count: int = 0
    estop_count: int = 0
    manual_takeover_count: int = 0
    human_review_pending_count: int = 0
    _skew_samples_ms: list[float] = field(default_factory=list)
    _lock: threading.RLock = field(
        default_factory=threading.RLock, init=False, repr=False, compare=False
    )

    def record_execution(self, success: bool, duration_ms: int = 0, skew_ms: float | None = None) -> None:
        with self._lock:
            self.total_executions += 1
            if success:
                self.successful_executions += 1
                self.worken_active_ms += max(0, duration_ms)
            if skew_ms is not None:
                self._skew_samples_ms.append(float(skew_ms))

    def adjust_worken_duration(self, deduct_ms: int = 0, unknown_ms: int = 0) -> None:
        """S02：按实际执行区间扣回未执行计划时长，无法确认区间时转入 unknown_duration_ms 单列。"""
        with self._lock:
            if deduct_ms > 0:
                self.worken_active_ms = max(0, self.worken_active_ms - int(deduct_ms))
            if unknown_ms > 0:
                self.unknown_duration_ms += int(unknown_ms)

    def record_fault(self) -> None:
        with self._lock:
            self.fault_count += 1

    def record_estop(self) -> None:
        with self._lock:
            self.estop_count += 1

    def record_manual_takeover(self) -> None:
        with self._lock:
            self.manual_takeover_count += 1

    def record_human_review_item(self) -> None:
        with self._lock:
            self.human_review_pending_count += 1

    def sync_skew_p95_ms(self) -> float:
        with self._lock:
            if not self._skew_samples_ms:
                return 0.0
            ordered = sorted(self._skew_samples_ms)
            idx = max(0, math.ceil(0.95 * len(ordered)) - 1)
            return round(ordered[idx], 2)

    def snapshot(self) -> WorkenMetricsSnapshot:
        with self._lock:
            return WorkenMetricsSnapshot(
                total_executions=self.total_executions,
                successful_executions=self.successful_executions,
                sync_skew_samples=len(self._skew_samples_ms),
                sync_skew_p95_ms=self.sync_skew_p95_ms(),
                worken_active_ms=self.worken_active_ms,
                unknown_duration_ms=self.unknown_duration_ms,
                fault_count=self.fault_count,
                estop_count=self.estop_count,
                manual_takeover_count=self.manual_takeover_count,
                human_review_pending_count=self.human_review_pending_count,
            )

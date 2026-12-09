"""交警离线红绿灯方案研判（WH-P1）。

输入只有匿名车流快照与交警队提供的离线方案；输出仅为模拟推荐，
``simulation_only`` 永远为 True，绝不接入真实信号控制系统。
"""

from __future__ import annotations

from contracts.models import (
    TimingPlanOption,
    TimingRecommendation,
    TrafficFlowSnapshot,
)


def _parse_period(period: str) -> tuple[int, int] | None:
    try:
        start, end = period.split("-", 1)
        sh, sm = (int(x) for x in start.strip().split(":"))
        eh, em = (int(x) for x in end.strip().split(":"))
        return sh * 60 + sm, eh * 60 + em
    except (ValueError, AttributeError):
        return None


def _period_matches(now: str, applicable: str) -> bool:
    if now == applicable:
        return True
    a, b = _parse_period(now), _parse_period(applicable)
    if a is None or b is None:
        return False
    return a[0] < b[1] and b[0] < a[1]


class OfflineTimingAdvisor:
    """基于规则的可解释方案匹配器，规则来源为交警队离线配时文档。"""

    def recommend_plan(
        self, snapshot: TrafficFlowSnapshot, plans: list[TimingPlanOption]
    ) -> TimingRecommendation:
        if not plans:
            raise ValueError("离线红绿灯方案库为空，拒绝输出配时建议")

        scored: list[tuple[float, int, TimingPlanOption]] = []
        for index, plan in enumerate(plans):
            score = self._score(snapshot, plan)
            scored.append((score, index, plan))
        scored.sort(key=lambda item: (-item[0], item[1]))
        chosen = scored[0][2]
        text = f"{chosen.plan_id} {chosen.name} {chosen.rationale}".upper()

        rationale = (
            f"依据匿名路面统计（时段 {snapshot.period_label}，主路排队 {snapshot.main_queue_len}、"
            f"支路排队 {snapshot.branch_queue_len}、行人 {snapshot.pedestrian_count}、"
            f"占道 {'是' if snapshot.obstruction_detected else '否'}、压线 {snapshot.line_pressing_count}）"
            f"匹配交警离线方案「{chosen.name}」：{chosen.rationale or '按时段与流量特征匹配'}。"
            "仅用于本地模拟信号灯验证，须人工确认，禁止接入真实信号控制系统。"
        )
        reduction = min(
            35.0,
            5.0
            + min(20.0, snapshot.main_queue_len * 1.5)
            + (3.0 if "PEDESTRIAN" in text or "行人" in text else 0.0),
        )
        return TimingRecommendation(
            intersection_id=snapshot.intersection_id,
            recommended_plan_id=chosen.plan_id,
            recommended_plan_name=chosen.name,
            rationale=rationale,
            simulation_only=True,
            estimated_queue_reduction_pct=round(reduction, 1),
        )

    @staticmethod
    def _score(snapshot: TrafficFlowSnapshot, plan: TimingPlanOption) -> float:
        score = 0.0
        if any(
            _period_matches(snapshot.period_label, period)
            for period in plan.applicable_periods
        ):
            score += 4.0

        text = f"{plan.plan_id} {plan.name} {plan.rationale}".upper()
        if snapshot.main_queue_len >= 9 and any(
            key in text for key in ("MAIN_PEAK", "主干道高峰", "主路")
        ):
            score += 6.0
        if snapshot.branch_queue_len >= 6 and any(
            key in text for key in ("BRANCH", "支路")
        ):
            score += 5.0
        if (
            snapshot.pedestrian_count >= 8
            or snapshot.obstruction_detected
            or snapshot.line_pressing_count > 0
        ) and any(
            key in text for key in ("PEDESTRIAN", "行人", "SAFE", "安全", "压线", "占道")
        ):
            score += 6.0
        if (
            snapshot.main_queue_len < 8
            and snapshot.branch_queue_len < 6
            and snapshot.pedestrian_count < 8
            and not snapshot.obstruction_detected
            and "OFF_PEAK" in text
        ):
            score += 4.0

        # 连续量只做微调，避免压过规则命中。
        score += min(snapshot.main_queue_len, 20) / 20.0
        score += min(snapshot.branch_queue_len, 20) / 30.0
        return score

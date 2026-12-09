"""违规与巡逻识别模拟正例/正常片段评估及离线红绿灯方案研判测试（Issue #2）。

覆盖验收项：
1. 8 类 EventType（未戴头盔/闯红灯/逆行/越线/违规载人 + 通道障碍/区域拥堵/压线）模拟正例片段评估；
2. 正常通行负例片段零误报验证 + 10s 去重窗重复告警抑制验证；
3. 零身份识别红线拦截（车牌/身份证伪装 track_id 必须被 ComplianceViolationError 阻断）；
4. 离线红绿灯方案研判（WH-P1）：平峰、主干道高峰、行人密集/占道三工况推荐准确且 simulation_only=True。
"""

from __future__ import annotations

from contracts import EventType, TrafficFlowSnapshot, VisionEvent
from tests.scenarios.conftest import SITE_1F_RAMP, build_scenario_orchestrator
from tests.scenarios.datasets import ALL_EIGHT_PERCEPTION_EVENT_TYPES
from tests.scenarios.perception_evaluator import SimulatedClipSegment, evaluate_perception_segments


def test_perception_positive_normal_and_dedup_evaluation_framework():
    orch, ports = build_scenario_orchestrator(SITE_1F_RAMP, online_audit=False)
    assert orch.run_self_check(now_ms=1_000, operator_id="op_jh").passed is True

    segments: list[SimulatedClipSegment] = []

    # 1) 8 类违规与巡逻异常正例片段（每类间隔 > 10s，且均为匿名 track_id）
    for idx, ev_type in enumerate(ALL_EIGHT_PERCEPTION_EVENT_TYPES):
        ts = 20_000 + idx * 15_000
        ev = VisionEvent(
            event_type=ev_type,
            zone_id="jiangan_1f_ramp_zone",
            track_id=f"anon_trk_{idx + 1:03d}",
            confidence=0.91,
            timestamp_ms=ts,
            snapshot_ref=f"sim_snap_{ev_type.value.lower()}.jpg",
            description=f"模拟正例片段 {ev_type.value}",
        )
        segments.append(
            SimulatedClipSegment(
                segment_id=f"POS-{idx + 1:02d}-{ev_type.value}",
                is_positive=True,
                now_ms=ts,
                events=(ev,),
                expected_types=(ev_type,),
            )
        )

    # 2) 10 秒去重窗内重复告警片段（同类型 + 同区域 + 同匿名 track_id 在 3s 后重复出现）
    dup_ts = 20_000 + 3_000
    dup_ev = VisionEvent(
        event_type=EventType.NO_HELMET,
        zone_id="jiangan_1f_ramp_zone",
        track_id="anon_trk_001",
        confidence=0.90,
        timestamp_ms=dup_ts,
        snapshot_ref="sim_snap_no_helmet_dup.jpg",
    )
    segments.append(
        SimulatedClipSegment(
            segment_id="DEDUP-01",
            is_positive=False,
            now_ms=dup_ts,
            events=(dup_ev,),
            expect_dedup_suppressed=1,
        )
    )

    # 3) 4 段正常通行片段（无违规/障碍，验证正常片段零误报）
    for n_idx in range(4):
        segments.append(
            SimulatedClipSegment(
                segment_id=f"NORM-{n_idx + 1:02d}",
                is_positive=False,
                now_ms=200_000 + n_idx * 15_000,
                events=(),
            )
        )

    # 4) 1 段携带车牌号的身份识别越界片段（必须被合规守卫直接阻断）
    bad_ev = VisionEvent(
        event_type=EventType.RED_LIGHT_RUN,
        zone_id="jiangan_1f_ramp_zone",
        track_id="鄂A66889",
        confidence=0.95,
        timestamp_ms=300_000,
    )
    segments.append(
        SimulatedClipSegment(
            segment_id="REDLINE-PLATE-01",
            is_positive=False,
            now_ms=300_000,
            events=(bad_ev,),
        )
    )

    report = evaluate_perception_segments(orch, ports["perception"], segments)
    summary = report.to_summary_dict()

    assert summary["positive_segments"] == 8
    assert summary["total_tp"] == 8
    assert summary["total_fp"] == 0
    assert summary["total_fn"] == 0
    assert summary["overall_precision"] == 1.0
    assert summary["overall_recall"] == 1.0
    assert summary["normal_false_alarm_rate"] == 0.0
    assert summary["dedup_suppressed_count"] == 1
    assert summary["identity_violations_blocked"] == 1
    assert set(report.per_event_type.keys()) == {et.value for et in ALL_EIGHT_PERCEPTION_EVENT_TYPES}

    vision_logs = [e for e in ports["audit"].order if e.category == "vision_event"]
    assert len(vision_logs) == 8
    assert all(log.human_review_required is True for log in vision_logs)


def test_offline_traffic_timing_advisor_three_operating_regimes():
    orch, ports = build_scenario_orchestrator(SITE_1F_RAMP, online_audit=False)
    assert orch.run_self_check(now_ms=1_000, operator_id="op_jh").passed is True

    scenarios = [
        ("10:00-11:00", 4, 3, 5, False, "PLAN_OFF_PEAK"),
        ("08:00-09:00", 12, 5, 6, False, "PLAN_MAIN_PEAK"),
        ("17:30-18:30", 6, 4, 15, True, "PLAN_PEDESTRIAN_SAFE"),
    ]
    for idx, (period, main_q, branch_q, peds, obst, expected_plan_id) in enumerate(scenarios):
        ts = 50_000 + idx * 10_000
        ports["perception"].snapshot = TrafficFlowSnapshot(
            intersection_id="jiangan_sim_t_junction_01",
            period_label=period,
            main_queue_len=main_q,
            branch_queue_len=branch_q,
            pedestrian_count=peds,
            obstruction_detected=obst,
            timestamp_ms=ts,
        )
        rec = orch.handle_traffic_timing_step(
            intersection_id="jiangan_sim_t_junction_01",
            period_label=period,
            now_ms=ts + 100,
        )
        assert rec.recommended_plan_id == expected_plan_id
        assert rec.simulation_only is True
        assert rec.rationale.strip() != ""
        assert ports["audit"].order[-1].result == "SIMULATION_ONLY"

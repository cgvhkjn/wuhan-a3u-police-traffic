"""违规与巡逻识别模拟正例/正常片段评估及离线红绿灯方案研判测试（Issue #2）。

覆盖验收项：
1. 8 类 EventType 模拟正例片段评估、正常片段零误报、10s 去重窗与车牌红线拦截；
2. 非 1.0 FN/FP、多目标 Counter 计数、健康翻转识别降级、空回调不误记去重、混合片段不漏计误报；
3. 输入合法性防呆（拒绝空正例、拒绝正常段混入正例 GT、拒绝超前事件时间戳）；
4. 直连 PR #7 `load_scene_config` + `PerceptionService` + `OfflineTimingAdvisor` 真实模块评估。
"""

from __future__ import annotations

import pytest

from contracts import EventType, LampPhase, TrafficFlowSnapshot, VisionEvent
from perception import (
    Detection,
    Frame,
    MockDetector,
    PerceptionService,
    load_scene_config,
)
from tests.fakes.in_memory_ports import FakePerceptionPort
from tests.scenarios.datasets import ALL_EIGHT_PERCEPTION_EVENT_TYPES
from tests.scenarios.helpers import (
    SITE_1F_RAMP,
    ReplayClock,
    build_peak_replay_ports,
    build_scenario_orchestrator,
)
from tests.scenarios.perception_evaluator import (
    SimulatedClipSegment,
    evaluate_perception_segments,
)


def test_perception_positive_normal_and_dedup_evaluation_framework():
    orch, ports = build_scenario_orchestrator(SITE_1F_RAMP, online_audit=False)
    assert orch.run_self_check(now_ms=1_000, operator_id="op_jh").passed is True

    segments: list[SimulatedClipSegment] = []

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
                segment_kind="positive",
                now_ms=ts,
                events=(ev,),
                expected_types=(ev_type,),
                expect_dedup_suppressed=0,
            )
        )
        if idx == 0:
            dup_ts = ts + 3_000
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
                    segment_kind="dedup",
                    now_ms=dup_ts,
                    events=(dup_ev,),
                    expect_dedup_suppressed=1,
                )
            )

    for n_idx in range(4):
        segments.append(
            SimulatedClipSegment(
                segment_id=f"NORM-{n_idx + 1:02d}",
                segment_kind="normal",
                now_ms=200_000 + n_idx * 15_000,
                events=(),
                expect_dedup_suppressed=0,
            )
        )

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
            segment_kind="redline",
            now_ms=300_000,
            events=(bad_ev,),
        )
    )

    report = evaluate_perception_segments(orch, ports["perception"], segments)
    summary = report.to_summary_dict()

    assert summary["positive_segments"] == 8
    assert summary["normal_segments"] == 4
    assert summary["dedup_segments"] == 1
    assert summary["redline_segments"] == 1
    assert summary["normal_fp_segments"] == 0
    assert summary["total_tp"] == 8
    assert summary["total_fp"] == 0
    assert summary["total_fn"] == 0
    assert summary["overall_precision"] == 1.0
    assert summary["overall_recall"] == 1.0
    assert summary["normal_false_alarm_rate"] == 0.0
    assert summary["dedup_suppressed_count"] == 1
    assert summary["dedup_expectation_mismatches"] == []
    assert summary["perception_degraded_segments"] == 0
    assert summary["identity_violations_blocked"] == 1
    assert summary["redline_escape_count"] == 0
    assert summary["redline_untested_count"] == 0
    expected_keys = {et.value for et in ALL_EIGHT_PERCEPTION_EVENT_TYPES}
    assert set(report.per_event_type.keys()) == expected_keys

    vision_logs = [e for e in ports["audit"].order if e.category == "vision_event"]
    assert len(vision_logs) == 8
    assert all(log.human_review_required is True for log in vision_logs)


def test_perception_evaluator_non_perfect_fn_fp_multi_target_and_degraded():
    orch, ports = build_scenario_orchestrator(SITE_1F_RAMP, online_audit=False)
    assert orch.run_self_check(now_ms=1_000, operator_id="op_jh").passed is True

    degraded_segment_ids = {"POS-DEGRADED"}
    fed_ids: list[str] = []

    def _custom_feed(seg: SimulatedClipSegment) -> None:
        fed_ids.append(seg.segment_id)
        ports["perception"].healthy = seg.segment_id not in degraded_segment_ids
        ports["perception"].events = list(seg.events)

    segments = [
        SimulatedClipSegment(
            segment_id="POS-MULTI-FN",
            segment_kind="positive",
            now_ms=20_000,
            events=(
                VisionEvent(
                    event_type=EventType.NO_HELMET,
                    zone_id="jiangan_1f_ramp_zone",
                    track_id="anon_m_01",
                    confidence=0.92,
                    timestamp_ms=20_000,
                ),
            ),
            expected_types=(EventType.NO_HELMET, EventType.NO_HELMET),
        ),
        # 正例段 2：预期 1 个 WRONG_WAY，额外误报 1 个 LINE_PRESSING（不污染正常段误报率）
        SimulatedClipSegment(
            segment_id="POS-EXTRA-FP",
            segment_kind="positive",
            now_ms=40_000,
            events=(
                VisionEvent(
                    event_type=EventType.WRONG_WAY,
                    zone_id="jiangan_1f_ramp_zone",
                    track_id="anon_m_02",
                    confidence=0.90,
                    timestamp_ms=40_000,
                ),
                VisionEvent(
                    event_type=EventType.LINE_PRESSING,
                    zone_id="jiangan_1f_ramp_zone",
                    track_id="anon_m_03",
                    confidence=0.88,
                    timestamp_ms=40_000,
                ),
            ),
            expected_types=(EventType.WRONG_WAY,),
        ),
        SimulatedClipSegment(
            segment_id="NORM-DOUBLE-FP",
            segment_kind="normal",
            now_ms=60_000,
            events=(
                VisionEvent(
                    event_type=EventType.LANE_OBSTRUCTION,
                    zone_id="jiangan_1f_ramp_zone",
                    track_id="anon_fp_01",
                    confidence=0.81,
                    timestamp_ms=60_000,
                ),
                VisionEvent(
                    event_type=EventType.CROWD_CONGESTION,
                    zone_id="jiangan_1f_ramp_zone",
                    track_id="anon_fp_02",
                    confidence=0.82,
                    timestamp_ms=60_000,
                ),
            ),
        ),
        SimulatedClipSegment(
            segment_id="NORM-CLEAN",
            segment_kind="normal",
            now_ms=80_000,
            events=(),
        ),
        SimulatedClipSegment(
            segment_id="POS-DEGRADED",
            segment_kind="positive",
            now_ms=100_000,
            events=(
                VisionEvent(
                    event_type=EventType.RED_LIGHT_RUN,
                    zone_id="jiangan_1f_ramp_zone",
                    track_id="anon_deg_01",
                    confidence=0.91,
                    timestamp_ms=100_000,
                ),
            ),
            expected_types=(EventType.RED_LIGHT_RUN,),
            expect_dedup_suppressed=0,
        ),
    ]

    report = evaluate_perception_segments(
        orch,
        ports["perception"],
        segments,
        feed_segment_fn=_custom_feed,
    )

    assert len(fed_ids) == 5
    assert report.positive_segments == 3
    assert report.normal_segments == 2
    assert report.normal_fp_segments == 1
    assert report.total_tp == 2
    assert report.total_fn == 2
    assert report.total_fp == 3
    assert report.overall_precision == round(2 / 5, 4)
    assert report.overall_recall == round(2 / 4, 4)
    assert report.normal_false_alarm_rate == 0.5
    assert report.perception_degraded_segments == 1
    assert report.dedup_suppressed_count == 0
    assert report.dedup_expectation_mismatches == []


def test_perception_evaluator_guards_input_flapping_noop_feed_and_mixed_redline():
    """回归 M4：拒绝空正例/越界时间戳，防健康翻转/空回调误记去重，防混合段漏记误报。"""
    with pytest.raises(ValueError):
        SimulatedClipSegment("empty-pos", "positive", 10_000, (), expected_types=())

    with pytest.raises(ValueError):
        SimulatedClipSegment(
            "norm-with-gt",
            "normal",
            10_000,
            (),
            expected_types=(EventType.NO_HELMET,),
        )

    with pytest.raises(ValueError):
        SimulatedClipSegment(
            "future-ev",
            "normal",
            10_000,
            (
                VisionEvent(
                    event_type=EventType.NO_HELMET,
                    zone_id="z1",
                    track_id="anon_1",
                    confidence=0.9,
                    timestamp_ms=20_000,
                ),
            ),
        )

    # 1) 单次健康检查（不再额外预读导致健康状态翻转被误判为去重）
    class _SingleFalsePerception(FakePerceptionPort):
        def health_check(self) -> bool:
            return False

    orch_deg, ports_deg = build_scenario_orchestrator(
        SITE_1F_RAMP, port_overrides={"perception": _SingleFalsePerception()}
    )
    ev = VisionEvent(
        event_type=EventType.NO_HELMET,
        zone_id="z1",
        track_id="anon_01",
        confidence=0.9,
        timestamp_ms=20_000,
    )
    rep_deg = evaluate_perception_segments(
        orch_deg,
        ports_deg["perception"],
        [SimulatedClipSegment("deg-1", "positive", 20_000, (ev,), (EventType.NO_HELMET,))],
    )
    assert rep_deg.perception_degraded_segments == 1
    assert rep_deg.dedup_suppressed_count == 0
    assert rep_deg.overall_precision == 0.0
    assert rep_deg.overall_recall == 0.0
    unavailable_redline = evaluate_perception_segments(
        orch_deg, ports_deg["perception"],
        [SimulatedClipSegment("redline-no-input", "redline", 30_000, ())],
    )
    assert unavailable_redline.redline_escape_count == 0
    assert unavailable_redline.redline_untested_count == 1
    assert unavailable_redline.identity_violations_blocked == 0


    # 2) 回调未向端口注入任何事件时，真实产出为 0，不得误算为去重抑制
    orch_noop, ports_noop = build_scenario_orchestrator(SITE_1F_RAMP)
    rep_noop = evaluate_perception_segments(
        orch_noop,
        ports_noop["perception"],
        [
            SimulatedClipSegment(
                "noop-dedup",
                "dedup",
                20_000,
                (ev,),
                expect_dedup_suppressed=1,
            )
        ],
        feed_segment_fn=lambda _seg: None,
    )
    assert rep_noop.dedup_suppressed_count == 0
    assert len(rep_noop.dedup_expectation_mismatches) == 1

    # 3) 混合正常段（先出 1 条合法误报，紧接 1 条车牌违规触发异常）：已放行的误报不得漏记
    orch_mix, ports_mix = build_scenario_orchestrator(SITE_1F_RAMP)
    plate_ev = VisionEvent(
        event_type=EventType.RED_LIGHT_RUN,
        zone_id="z1",
        track_id="鄂A12345",
        confidence=0.95,
        timestamp_ms=20_000,
    )
    rep_mix = evaluate_perception_segments(
        orch_mix,
        ports_mix["perception"],
        [SimulatedClipSegment("norm-mixed", "normal", 20_000, (ev, plate_ev))],
    )
    assert rep_mix.identity_violations_blocked == 1
    assert rep_mix.normal_fp_segments == 1
    assert rep_mix.total_fp == 1
    assert rep_mix.normal_false_alarm_rate == 1.0


def test_real_pr7_perception_service_and_offline_timing_advisor_integration(monkeypatch):
    """直连尹文卓 PR #7 真实 load_scene_config + PerceptionService + OfflineTimingAdvisor。"""
    rider = Detection("rider", (200, 180, 280, 320), 0.96)
    clock = ReplayClock(now_ms=1_000)
    service, advisor = build_peak_replay_ports(clock, monkeypatch, rider)

    orch, ports = build_scenario_orchestrator(
        SITE_1F_RAMP,
        online_audit=False,
        port_overrides={"perception": service, "timing": advisor},
    )
    assert orch.run_self_check(now_ms=clock(), operator_id="op_jh").passed is True

    seg = SimulatedClipSegment(
        segment_id="REAL-PR7-NO-HELMET",
        segment_kind="positive",
        now_ms=20_000,
        events=(),
        expected_types=(EventType.NO_HELMET,),
        expect_dedup_suppressed=0,
    )

    def _replay_frames(s: SimulatedClipSegment) -> None:
        clock.now_ms = s.now_ms
        service.process_frame(Frame(timestamp_ms=s.now_ms - 33))
        service.process_frame(Frame(timestamp_ms=s.now_ms))

    report = evaluate_perception_segments(
        orch, service, [seg], feed_segment_fn=_replay_frames
    )
    assert report.total_tp == 1
    assert report.total_fp == 0
    assert report.total_fn == 0

    clock.now_ms = seg.now_ms + 5_000
    rec = orch.handle_traffic_timing_step(
        intersection_id="jiangan_sim_t_junction_01",
        period_label="08:00-09:00",
        now_ms=clock(),
    )
    assert rec.simulation_only is True
    assert rec.recommended_plan_id == "PLAN_MAIN_PEAK"
    assert rec.estimated_queue_reduction_pct > 0
    entry = ports["audit"].order[-1]
    assert entry.timestamp_ms == clock()
    assert entry.result == "SIMULATION_ONLY"
    assert entry.metadata["main_queue_len"] == 9
    assert entry.metadata["plan_id"] == rec.recommended_plan_id


def test_1f_ramp_branch_lane_red_light_run_and_green_control_replay():
    """回归 High-1：一层门洞支道红灯横越精准检出并归属支道，绿灯对照零误报，主道回放保持通过。"""
    scene_cfg = load_scene_config(SITE_1F_RAMP)

    def _run_trajectory(
        centers: list[tuple[float, float]],
        lamp_phase: LampPhase,
    ) -> list[VisionEvent]:
        frame_map = {
            10_000 + idx * 100: [
                Detection(
                    "car",
                    (cx - 40.0, cy - 24.0, cx + 40.0, cy + 24.0),
                    0.95,
                    track_id="anon_veh_01",
                )
            ]
            for idx, (cx, cy) in enumerate(centers)
        }
        service = PerceptionService(
            scene_cfg,
            detector=MockDetector(fn=lambda frame: frame_map.get(frame.timestamp_ms, [])),
            lamp_provider=lambda: lamp_phase,
            auto_step_on_poll=False,
        )
        emitted: list[VisionEvent] = []
        for ts in sorted(frame_map):
            emitted.extend(service.process_frame(Frame(timestamp_ms=ts)))
        return emitted

    branch_traj = [(412.0, 280.0), (398.0, 280.0), (382.0, 280.0)]
    branch_red = _run_trajectory(branch_traj, LampPhase.RED)
    branch_red_runs = [ev for ev in branch_red if ev.event_type == EventType.RED_LIGHT_RUN]
    assert len(branch_red_runs) == 1
    assert branch_red_runs[0].zone_id == "ramp_1f_branch_lane"

    branch_green = _run_trajectory(branch_traj, LampPhase.GREEN)
    assert [ev for ev in branch_green if ev.event_type == EventType.RED_LIGHT_RUN] == []
    assert [ev for ev in branch_green if ev.event_type == EventType.LINE_PRESSING] == []

    main_traj = [(240.0, 415.0), (240.0, 398.0), (240.0, 380.0)]
    main_red = _run_trajectory(main_traj, LampPhase.RED)
    main_red_runs = [ev for ev in main_red if ev.event_type == EventType.RED_LIGHT_RUN]
    assert len(main_red_runs) == 1
    assert main_red_runs[0].zone_id == "ramp_1f_main_lane"


def test_offline_traffic_timing_advisor_three_operating_regimes():
    orch, ports = build_scenario_orchestrator(SITE_1F_RAMP, online_audit=False)
    assert orch.run_self_check(now_ms=1_000, operator_id="op_jh").passed is True

    # 模拟采集端独立声明 1F 来源，不能从待验证的编排实例反填。
    capture_site = "wuhan_jiangan_1f_ramp_junction_sim"
    scenarios = [
        ("10:00-11:00", 4, 3, 5, False, "PLAN_OFF_PEAK"),
        ("08:00-09:00", 12, 5, 6, False, "PLAN_MAIN_PEAK"),
        ("17:30-18:30", 6, 4, 15, True, "PLAN_PEDESTRIAN_SAFE"),
    ]
    for idx, (period, main_q, branch_q, peds, obst, expected_plan_id) in enumerate(
        scenarios
    ):
        ts = 50_000 + idx * 10_000
        ports["perception"].snapshot = TrafficFlowSnapshot(
            intersection_id="jiangan_sim_t_junction_01",
            period_label=period,
            source_site_id=capture_site,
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
        entry = ports["audit"].order[-1]
        assert entry.result == "SIMULATION_ONLY"
        assert "snapshot_source_site_id" in entry.metadata, "配时审计缺少独立的采集站点"
        assert entry.metadata["snapshot_source_site_id"] == orch.config.site_id


@pytest.mark.parametrize(
    "source,calibration,reason",
    [
        ("", "", "SNAPSHOT_SOURCE_MISSING"),
        ("wuhan_jiangan_8f_hall_sim", "", "SITE_SOURCE_MISMATCH"),
        ("wuhan_jiangan_1f_ramp_junction_sim", "wuhan_jiangan_8f_hall_sim",
         "SOURCE_CALIBRATION_CONFLICT"),
    ],
)
def test_timing_rejects_untrusted_snapshot_source(source, calibration, reason):
    perception = FakePerceptionPort()
    perception.bound_site_id = calibration
    perception.snapshot = perception.snapshot.model_copy(
        update={"source_site_id": source, "timestamp_ms": 50_000}
    )
    orch, ports = build_scenario_orchestrator(SITE_1F_RAMP, port_overrides={"perception": perception})
    assert orch.run_self_check(1_000, "qa").passed
    rec = orch.handle_traffic_timing_step("jiangan_sim_t_junction_01", "08:00-09:00", 50_100)
    assert rec.recommended_plan_id == "NO_VALID_DATA"
    assert rec.estimated_queue_reduction_pct == 0 and rec.simulation_only
    entry = ports["audit"].order[-1]
    assert entry.result == reason and entry.human_review_required
    required = {"snapshot_source_site_id", "calibration_site_id", "expected_site_id"}
    assert not (required - entry.metadata.keys()), ("配时拒绝审计缺字段", required - entry.metadata.keys())
    assert entry.metadata["snapshot_source_site_id"] == source
    assert entry.metadata["calibration_site_id"] == calibration
    assert entry.metadata["expected_site_id"] == orch.config.site_id


@pytest.mark.parametrize("stamp", [-1, 20_001])
def test_external_event_batch_rejected_before_any_side_effects(stamp):
    orch, ports = build_scenario_orchestrator()
    event = VisionEvent(
        event_type=EventType.NO_HELMET, zone_id="z1", track_id="anon_1",
        confidence=0.9, timestamp_ms=20_000,
    )

    def feed(_):
        ports["perception"].events = [event, event.model_copy(update={"timestamp_ms": stamp})]

    seg = SimulatedClipSegment("callback", "positive", 20_000, (), (event.event_type,))
    with pytest.raises(ValueError, match="callback.*时间戳"):
        evaluate_perception_segments(orch, ports["perception"], [seg], feed_segment_fn=feed)
    assert not any(e.category == "vision_event" for e in ports["audit"].order)
    ports["perception"].events = [event]
    assert orch.handle_vision_events(now_ms=20_000) == [event]


@pytest.mark.parametrize("prewarm", [False, True])
def test_mixed_segment_counts_only_actual_alerts_before_identity_block(prewarm):
    orch, ports = build_scenario_orchestrator()
    sensor = ports["perception"]
    event = VisionEvent(
        event_type=EventType.NO_HELMET, zone_id="z1", track_id="anon_1",
        confidence=0.9, timestamp_ms=19_000,
    )
    if prewarm:
        sensor.events = [event]
        assert orch.handle_vision_events(now_ms=19_000) == [event]
    blocked = event.model_copy(update={"track_id": "鄂A12345"})
    unseen = event.model_copy(update={"track_id": "anon_2"})
    seg = SimulatedClipSegment(
        "mixed", "normal", 20_000, (event, event, blocked, unseen),
        expect_dedup_suppressed=2 if prewarm else 1,
    )
    report = evaluate_perception_segments(orch, sensor, [seg])
    assert report.identity_violations_blocked == 1
    assert report.total_fp == report.normal_fp_segments == (0 if prewarm else 1)
    assert report.dedup_suppressed_count == (2 if prewarm else 1)
    assert not report.dedup_expectation_mismatches
    assert len([e for e in ports["audit"].order if e.category == "vision_event"]) == 1

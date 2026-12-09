"""视觉模块契约、七类违规判定与匿名红线的单元测试。

只用标准库 assert 编写，pytest 可直接收集；无 pytest 时也能手工执行。
"""

from __future__ import annotations

from contracts.models import (
    EventType,
    LampPhase,
    TimingPlanOption,
    TimingRecommendation,
    TrafficFlowSnapshot,
    VisionEvent,
)
from contracts.ports import PerceptionPort, TrafficTimingAdvisorPort

from perception import (
    AnonymityViolation,
    Detection,
    EventJudger,
    Frame,
    MockDetector,
    MockFrameSource,
    PerceptionService,
    SceneConfig,
    SimpleTracker,
    make_anonymous_track_id,
)
from perception.calibration import LaneConfig, ZoneConfig
from perception.detection import filter_anonymous_detections
from perception.types import TrackState


def _lane(stop_line=None, allowed=(0.0, -1.0), roi_id="lane-main") -> LaneConfig:
    return LaneConfig(
        roi_id=roi_id,
        polygon=((0.0, 0.0), (200.0, 0.0), (200.0, 200.0), (0.0, 200.0)),
        allowed_direction=allowed,
        stop_line=stop_line,
    )


def _scene(**kwargs) -> SceneConfig:
    defaults = {"scene_id": "jiangan_sim", "min_confidence": 0.5}
    defaults.update(kwargs)
    return SceneConfig(**defaults)


def _state(track_id: str, label: str, traj, helmet_seen: bool = False) -> TrackState:
    state = TrackState(
        track_id=track_id,
        label=label,
        trajectory=list(traj),
        last_bbox=(traj[-1][0] - 5, traj[-1][1] - 5, traj[-1][0] + 5, traj[-1][1] + 5)
        if traj
        else None,
        helmet_seen=helmet_seen,
        last_seen_ms=1000,
    )
    return state


def _plans() -> list[TimingPlanOption]:
    return [
        TimingPlanOption(
            plan_id="PLAN_OFF_PEAK",
            name="平峰均衡配时方案",
            applicable_periods=["09:30-16:30"],
            cycle_sec=80,
            main_green_sec=42,
            branch_green_sec=26,
            pedestrian_green_sec=12,
            rationale="平峰期短周期降低等待。",
        ),
        TimingPlanOption(
            plan_id="PLAN_MAIN_PEAK",
            name="主干道高峰优先方案",
            applicable_periods=["07:00-09:30"],
            cycle_sec=110,
            main_green_sec=68,
            branch_green_sec=28,
            pedestrian_green_sec=14,
            rationale="主干道排队较长时延长主路绿信比。",
        ),
        TimingPlanOption(
            plan_id="PLAN_PEDESTRIAN_SAFE",
            name="行人密集与压线占道安全疏导方案",
            applicable_periods=["07:00-22:00"],
            cycle_sec=95,
            main_green_sec=44,
            branch_green_sec=27,
            pedestrian_green_sec=24,
            rationale="行人流量高或检测到压线/占道时延长过街相位。",
        ),
    ]


def test_service_satisfies_both_contracts():
    service = PerceptionService(scene=_scene())
    assert isinstance(service, PerceptionPort)
    assert isinstance(service, TrafficTimingAdvisorPort)
    assert service.health_check() is True


def test_identity_detections_dropped_at_source():
    dets = [
        Detection("face", (0, 0, 10, 10), 0.99),
        Detection("plate", (0, 0, 10, 10), 0.99),
        Detection("helmet", (0, 0, 10, 10), 0.9),
    ]
    kept = filter_anonymous_detections(dets)
    assert [d.label for d in kept] == ["helmet"]
    assert MockDetector(dets).detect(Frame(1000)) == kept


def test_track_id_never_carries_identity():
    assert make_anonymous_track_id("T0001") == "T0001"
    assert make_anonymous_track_id("camera-3") == make_anonymous_track_id("camera-3")
    assert make_anonymous_track_id("camera-3").startswith("T")
    for bad in ("鄂A12345", "110101199001011234"):
        raised = False
        try:
            make_anonymous_track_id(bad)
        except AnonymityViolation:
            raised = True
        assert raised, f"身份样式 track_id 必须被拒绝: {bad}"
    raised = False
    try:
        make_anonymous_track_id(123)
    except TypeError:
        raised = True
    assert raised


def test_vision_event_forbids_identity_field():
    raised = False
    try:
        VisionEvent(
            event_type=EventType.NO_HELMET,
            zone_id="lane-main",
            track_id="T0001",
            confidence=0.9,
            timestamp_ms=1000,
            face_id="F001",
        )
    except Exception:
        raised = True
    assert raised, "VisionEvent 必须拒绝身份字段"


def test_no_helmet_event():
    zone = ZoneConfig("z-helmet", ((0, 0), (200, 0), (200, 200), (0, 200)), "helmet_zone")
    judger = EventJudger(_scene(zones=(zone,)))
    state = _state("T0001", "rider", [(100, 150), (100, 140)])
    events = judger.judge(
        1000,
        [(state, Detection("rider", (95, 135, 105, 145), 0.9, "T0001"))],
        [],
    )
    assert any(e.event_type == EventType.NO_HELMET for e in events)


def test_helmet_detection_suppresses_no_helmet_event():
    zone = ZoneConfig("z-helmet", ((0, 0), (200, 0), (200, 200), (0, 200)), "helmet_zone")
    judger = EventJudger(_scene(zones=(zone,)))
    state = _state("T0101", "rider", [(100, 150), (100, 140)])
    events = judger.judge(
        1000,
        [(state, Detection("rider", (95, 135, 105, 145), 0.9, "T0101"))],
        [Detection("helmet", (95, 135, 105, 145), 0.9)],
    )
    assert not any(e.event_type == EventType.NO_HELMET for e in events)


def test_red_light_run_and_regular_crossing_are_mutually_exclusive():
    scene = _scene(lanes=(_lane(stop_line=((0, 100), (200, 100))),))
    state = _state("T0002", "car", [(100, 150), (100, 50)])
    pair = [(state, Detection("car", (95, 45, 105, 55), 0.9, "T0002"))]

    red_events = EventJudger(scene).judge(1000, pair, [], LampPhase.RED)
    green_events = EventJudger(scene).judge(1000, pair, [], LampPhase.GREEN)

    assert [e.event_type for e in red_events] == [EventType.RED_LIGHT_RUN]
    assert [e.event_type for e in green_events] == [EventType.LINE_CROSSING]


def test_wrong_way_uses_lane_allowed_direction():
    scene = _scene(lanes=(_lane(allowed=(0.0, -1.0)),))
    state = _state("T0003", "car", [(100, 20), (100, 60), (100, 100), (100, 140)])
    events = EventJudger(scene).judge(
        1000,
        [(state, Detection("car", (95, 135, 105, 145), 0.9, "T0003"))],
        [],
    )
    assert any(e.event_type == EventType.WRONG_WAY for e in events)


def test_illegal_passenger_event():
    scene = _scene(lanes=(_lane(),))
    vehicle = Detection("electric_bicycle", (10, 10, 100, 100), 0.9, "T0004")
    riders = [
        Detection("person", (20, 20, 40, 40), 0.9),
        Detection("person", (50, 50, 70, 70), 0.9),
    ]
    state = _state("T0004", "electric_bicycle", [(50, 50), (55, 55)])
    events = EventJudger(scene).judge(
        1000, [(state, vehicle)], riders + [vehicle]
    )
    assert any(e.event_type == EventType.ILLEGAL_PASSENGER for e in events)


def test_lane_obstruction_event():
    scene = _scene(lanes=(_lane(),))
    cone = Detection("cone", (90, 90, 110, 110), 0.9, "T0005")
    state = _state("T0005", "cone", [(100, 100), (100, 100)])
    events = EventJudger(scene).judge(1000, [(state, cone)], [cone])
    assert any(e.event_type == EventType.LANE_OBSTRUCTION for e in events)


def test_crowd_congestion_event():
    zone = ZoneConfig("z-crowd", ((0, 0), (200, 0), (200, 200), (0, 200)), "crowd_zone")
    scene = _scene(zones=(zone,), congestion_person_threshold=5)
    people = [Detection("person", (10 + i * 10, 10, 20 + i * 10, 20), 0.9) for i in range(5)]
    events = EventJudger(scene).judge(1000, [], people)
    assert any(e.event_type == EventType.CROWD_CONGESTION for e in events)
    assert all(e.track_id.startswith("T") for e in events)


def test_line_pressing_event():
    scene = _scene(lanes=(_lane(stop_line=((0, 100), (200, 100))),))
    state = _state("T0006", "car", [(100, 108), (100, 107)])
    events = EventJudger(scene).judge(
        1000,
        [(state, Detection("car", (95, 102, 105, 112), 0.9, "T0006"))],
        [],
    )
    assert any(e.event_type == EventType.LINE_PRESSING for e in events)


def test_event_dedup_window():
    scene = _scene(lanes=(_lane(),))
    cone = Detection("cone", (90, 90, 110, 110), 0.9, "T0007")
    state = _state("T0007", "cone", [(100, 100), (100, 100)])
    judger = EventJudger(scene, dedup_window_ms=10_000)
    first = judger.judge(1000, [(state, cone)], [cone])
    second = judger.judge(2000, [(state, cone)], [cone])
    assert len(first) == 1
    assert second == []


def test_timing_recommendation_is_simulation_only():
    snapshot = TrafficFlowSnapshot(
        intersection_id="jiangan_sim_t_junction_01",
        period_label="08:00-09:00",
        main_queue_len=12,
        branch_queue_len=4,
        pedestrian_count=5,
        timestamp_ms=1000,
    )
    rec = PerceptionService(_scene()).recommend_plan(snapshot, _plans())
    assert rec.recommended_plan_id == "PLAN_MAIN_PEAK"
    assert rec.simulation_only is True
    assert "匿名" in rec.rationale
    raised = False
    try:
        TimingRecommendation(
            intersection_id="x",
            recommended_plan_id="p",
            recommended_plan_name="p",
            rationale="r",
            simulation_only=False,
        )
    except Exception:
        raised = True
    assert raised


def test_flow_snapshot_is_aggregate_only():
    service = PerceptionService(_scene(lanes=(_lane(),)))
    detector = MockDetector(
        [
            Detection("car", (20, 20, 60, 60), 0.9, "T0008"),
            Detection("person", (100, 100, 110, 110), 0.9, "T0009"),
            Detection("cone", (150, 150, 160, 160), 0.9, "T0010"),
        ]
    )
    service.detector = detector
    service.process_frame(Frame(1000))
    snapshot = service.get_flow_snapshot("jiangan_sim_t_junction_01", "08:00-09:00")
    assert snapshot.main_queue_len == 1
    assert snapshot.pedestrian_count == 1
    assert snapshot.obstruction_detected is True
    assert not hasattr(snapshot, "track_id")


def test_pipeline_end_to_end_with_mock_frame_source():
    service = PerceptionService(
        _scene(lanes=(_lane(stop_line=((0, 100), (200, 100))),)),
        source=MockFrameSource([Frame(1000), Frame(1000), Frame(2000)]),
        detector=MockDetector(
            [
                Detection("car", (95, 150, 105, 160), 0.9, "T0011"),
                Detection("helmet", (95, 150, 105, 160), 0.9, "T0011"),
            ]
        ),
        tracker=SimpleTracker(),
    )
    emitted = []
    for _ in range(3):
        emitted.extend(service.process_frame())
    queued = service.poll_events()
    assert queued == emitted
    assert service.poll_events() == []
    assert all(e.track_id.startswith("T") for e in queued)

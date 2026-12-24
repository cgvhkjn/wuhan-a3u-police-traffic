"""视觉模块契约、八类违规判定与匿名红线的单元测试。

只用标准库 assert 编写，pytest 可直接收集；覆盖 review 指出的
Critical/Required 缺陷回归与真机 rclpy 桩件验证。
"""

from __future__ import annotations

import sys
import threading
import time
from pathlib import Path

import pytest
from contracts.models import (
    EventType,
    LampPhase,
    TimingPlanOption,
    TimingRecommendation,
    TrafficFlowSnapshot,
    VisionEvent,
)
from contracts.ports import PerceptionPort, TrafficTimingAdvisorPort
from tests.fakes.fake_rclpy import build_fake_rclpy, build_fake_sensor_msgs

from perception import (
    AnonymityViolation,
    Detection,
    EventJudger,
    Frame,
    MockDetector,
    MockFrameSource,
    PerceptionService,
    ROS2TopicFrameSource,
    SceneConfig,
    SimpleTracker,
    helmet_covers_rider,
    is_no_helmet_subject,
    make_anonymous_track_id,
)
from perception.anonymity import (
    assert_anonymous_event,
    contains_identity_pattern,
    mask_snapshot_ref,
)
from perception.calibration import (
    LINE_KIND_NO_CROSS,
    LaneConfig,
    ZoneConfig,
    crossed_line,
    is_wrong_way,
    load_scene_config,
    segments_intersect,
    strictly_crosses_line,
)
from perception.detection import filter_anonymous_detections
from perception.timing import OfflineTimingAdvisor
from perception.types import TrackState, bbox_iou

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _lane(stop_line=None, allowed=(0.0, -1.0), roi_id="lane-main", line_kind="signal_stop"):
    return LaneConfig(
        roi_id=roi_id,
        polygon=((0.0, 0.0), (200.0, 0.0), (200.0, 200.0), (0.0, 200.0)),
        allowed_direction=allowed,
        stop_line=stop_line,
        stop_line_kind=line_kind,
    )


def _scene(**kwargs) -> SceneConfig:
    defaults = {
        "scene_id": "jiangan_sim",
        "source_site_id": "jiangan_sim_t_junction_01",
        "min_confidence": 0.5,
        "obstruction_min_ms": 1500,
    }
    defaults.update(kwargs)
    return SceneConfig(**defaults)


def _state(track_id: str, label: str, traj, helmet_seen: bool = False) -> TrackState:
    return TrackState(
        track_id=track_id,
        label=label,
        trajectory=list(traj),
        last_bbox=(traj[-1][0] - 5, traj[-1][1] - 5, traj[-1][0] + 5, traj[-1][1] + 5)
        if traj
        else None,
        helmet_seen=helmet_seen,
        last_seen_ms=1000,
    )


def _plans() -> list[TimingPlanOption]:
    return [
        TimingPlanOption(
            plan_id="PLAN_OFF_PEAK",
            intersection_id="jiangan_sim_t_junction_01",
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
            intersection_id="jiangan_sim_t_junction_01",
            name="主干道高峰优先方案",
            applicable_periods=["07:00-09:30"],
            cycle_sec=110,
            main_green_sec=68,
            branch_green_sec=28,
            pedestrian_green_sec=14,
            trigger_conditions={"min_main_queue": 9},
            rationale="主干道排队较长时延长主路绿信比。",
        ),
        TimingPlanOption(
            plan_id="PLAN_PEDESTRIAN_SAFE",
            intersection_id="jiangan_sim_t_junction_01",
            name="行人密集与压线占道安全疏导方案",
            applicable_periods=["07:00-22:00"],
            cycle_sec=95,
            main_green_sec=44,
            branch_green_sec=27,
            pedestrian_green_sec=24,
            trigger_conditions={"min_pedestrians": 11, "or_obstruction_detected": True},
            rationale="行人流量高或检测到压线/占道时延长过街相位。",
        ),
    ]


def _snapshot(**kwargs) -> TrafficFlowSnapshot:
    defaults = dict(
        intersection_id="jiangan_sim_t_junction_01",
        period_label="07:00-08:00",
        main_queue_len=12,
        branch_queue_len=4,
        pedestrian_count=5,
        timestamp_ms=int(time.time() * 1000),
        source_site_id="jiangan_sim_t_junction_01",
    )
    defaults.update(kwargs)
    return TrafficFlowSnapshot(**defaults)


# ---------- 契约与匿名红线 ----------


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
    for bad in ("鄂A12345", "鄂a12345.jpg", "110101199001011234", "id_110101199001011234"):
        with pytest.raises(AnonymityViolation):
            make_anonymous_track_id(bad)
    with pytest.raises(TypeError):
        make_anonymous_track_id(123)


def test_underscore_id_card_and_lowercase_plate_rejected():
    """review Critical：原 \b 边界与大写车牌正则会放行这两种身份模式。"""

    for bad in (
        "snap_110101199001011234.jpg",
        "id_110101199001011234",
        "鄂a12345.jpg",
        "/data/鄂a12345/snap.jpg",
    ):
        assert contains_identity_pattern(bad), f"必须识别身份模式: {bad}"
        with pytest.raises(AnonymityViolation):
            mask_snapshot_ref(bad)


def test_vision_event_forbids_identity_field_and_path():
    with pytest.raises(Exception):
        VisionEvent(
            event_type=EventType.NO_HELMET,
            zone_id="lane-main",
            track_id="T0001",
            confidence=0.9,
            timestamp_ms=1000,
            face_id="F001",
        )
    bad = VisionEvent(
        event_type=EventType.NO_HELMET,
        zone_id="lane-main",
        track_id="T0001",
        confidence=0.9,
        timestamp_ms=1000,
        snapshot_ref="/tmp/snap.jpg",
    )
    with pytest.raises(AnonymityViolation):
        assert_anonymous_event(bad)
    bad2 = bad.model_copy(update={"snapshot_ref": "snap.jpg", "description": "鄂a12345"})
    with pytest.raises(AnonymityViolation):
        assert_anonymous_event(bad2)


# ---------- 头盔关联（Required） ----------


def test_small_helmet_box_overlap_suppresses_no_helmet():
    """真实小头盔框：全框 IoU≈0.06，但头盔面积重叠率 100%。"""

    rider = (95, 100, 105, 160)
    helmet = (96, 100, 104, 108)  # 完全在骑手框内上半部
    assert bbox_iou(rider, helmet) < 0.3  # 证明旧逻辑会误判
    assert helmet_covers_rider(helmet, rider) is True

    zone = ZoneConfig("z-helmet", ((0, 0), (200, 0), (200, 200), (0, 200)), "helmet_zone")
    judger = EventJudger(_scene(zones=(zone,)))
    state = _state("T0101", "rider", [(100, 150), (100, 140)])
    events = judger.judge(
        1000,
        [(state, Detection("rider", rider, 0.9, "T0101"))],
        [Detection("helmet", helmet, 0.9)],
    )
    assert not any(e.event_type == EventType.NO_HELMET for e in events)
    assert state.helmet_seen is True  # 回写，漏检后续帧也不再误报


def test_ordinary_walking_person_not_flagged_no_helmet():
    zone = ZoneConfig("z-helmet", ((0, 0), (200, 0), (200, 200), (0, 200)), "helmet_zone")
    judger = EventJudger(_scene(zones=(zone,)))
    person = Detection("person", (10, 10, 30, 50), 0.9, "T0102")
    assert is_no_helmet_subject(person, [person]) is False
    state = _state("T0102", "person", [(20, 30), (20, 35)])
    events = judger.judge(1000, [(state, person)], [person])
    assert not any(e.event_type == EventType.NO_HELMET for e in events)


def test_no_helmet_event_for_rider():
    zone = ZoneConfig("z-helmet", ((0, 0), (200, 0), (200, 200), (0, 200)), "helmet_zone")
    judger = EventJudger(_scene(zones=(zone,)))
    state = _state("T0001", "rider", [(100, 150), (100, 140)])
    events = judger.judge(
        1000,
        [(state, Detection("rider", (95, 135, 105, 145), 0.9, "T0001"))],
        [],
    )
    assert any(e.event_type == EventType.NO_HELMET for e in events)


# ---------- 几何叉积（二轮复审 Critical） ----------


def test_orient_asymmetric_coordinates():
    """_orient 叉积末项必须用 a[0]：a[0]!=a[1] 的非对称坐标回归。

    旧写法 (c[0]-a[1]) 在 a=(100,90) 时会把正向定向误算为 0，
    使 segments_intersect/crossed_line 漏判越线。
    """

    from perception.calibration import _orient

    a, b, c = (100.0, 90.0), (100.0, 110.0), (90.0, 100.0)
    assert a[0] != a[1]
    assert _orient(a, b, c) > 0  # 正确值 200；旧写法为 0


def test_segments_intersect_asymmetric_coordinates():
    """非对称坐标：垂直轨迹穿过水平停止线必须判相交。"""

    seg = ((100.0, 90.0), (100.0, 110.0))
    line = ((90.0, 100.0), (110.0, 100.0))
    assert segments_intersect(seg, line) is True


def test_crossed_line_asymmetric_coordinates():
    """非对称坐标：越线判定回归，避免 a[0]/a[1] 混淆导致漏报。"""

    stop = ((90, 100), (110, 100))
    traj = [(100, 90), (100, 110)]
    assert crossed_line(traj, stop, latest_step_only=True) is True


# ---------- 越线 / 闯红灯（Required） ----------


def test_crossing_uses_latest_step_only():
    """绿灯正常过线后变红灯，不得用历史轨迹误判闯红灯。"""

    stop = ((0, 100), (200, 100))
    traj = [(100, 150), (100, 120), (100, 90), (100, 88), (100, 86)]
    # 最新一步 (88,86) 离停止线很远，未跨越
    assert crossed_line(traj, stop, latest_step_only=True) is False
    assert crossed_line(traj, stop, latest_step_only=False) is True  # 历史确有跨越

    scene = _scene(lanes=(_lane(stop_line=stop),))
    state = _state("T0002", "car", traj)
    pair = [(state, Detection("car", (95, 84, 105, 94), 0.9, "T0002"))]
    # 不因历史轨迹误报闯红灯（红灯期贴近停止线报压线是合规的）。
    events = EventJudger(scene).judge(1000, pair, [], LampPhase.RED)
    assert not any(e.event_type == EventType.RED_LIGHT_RUN for e in events)


def test_red_light_run_and_legal_crossing_are_mutually_exclusive():
    # allowed=(0,-1)：画面向上为正向，向下(y增大)为逆行。
    # 用横向车道避免越线轨迹同时触发逆行，专注验证闯红灯/越线互斥。
    scene = _scene(lanes=(_lane(stop_line=((0, 100), (200, 100)), allowed=(1.0, 0.0)),))
    state = _state("T0003", "car", [(100, 90), (100, 110)])  # 最新一步跨线
    pair = [(state, Detection("car", (95, 105, 105, 115), 0.9, "T0003"))]
    red = EventJudger(scene).judge(1000, pair, [], LampPhase.RED)
    green = EventJudger(scene).judge(1000, pair, [], LampPhase.GREEN)
    assert [e.event_type for e in red] == [EventType.RED_LIGHT_RUN]
    assert green == []  # 绿灯跨越信号停止线：合法通行


def test_no_cross_line_reports_crossing_regardless_of_lamp():
    scene = _scene(
        lanes=(
            _lane(
                stop_line=((0, 100), (200, 100)),
                line_kind=LINE_KIND_NO_CROSS,
                roi_id="lane-no-cross",
            ),
        )
    )
    state = _state("T0004", "car", [(100, 90), (100, 110)])
    pair = [(state, Detection("car", (95, 105, 105, 115), 0.9, "T0004"))]
    events = EventJudger(scene).judge(1000, pair, [], LampPhase.GREEN)
    assert any(e.event_type == EventType.LINE_CROSSING for e in events)


# ---------- 逆行 / 压线 / 占道（Required） ----------


def test_lateral_movement_not_wrong_way():
    """94.6° 横向移动不应判逆行。"""

    allowed = (0.0, -1.0)  # 画面向上(y减小)为正向
    lateral = [(50, 100), (60, 99), (70, 98.5)]  # 横向移动
    assert is_wrong_way(lateral, allowed, min_distance_px=15, min_cos=0.7) is False
    true_reverse = [(50, 60), (50, 80), (50, 100)]  # 向下(y增大) = 逆行
    assert is_wrong_way(true_reverse, allowed, min_distance_px=15, min_cos=0.7) is True

    scene = _scene(lanes=(_lane(allowed=allowed),))
    state = _state("T0005", "car", lateral)
    events = EventJudger(scene).judge(
        1000,
        [(state, Detection("car", (65, 93, 75, 103), 0.9, "T0005"))],
        [],
    )
    assert not any(e.event_type == EventType.WRONG_WAY for e in events)


def test_wrong_way_uses_lane_allowed_direction():
    scene = _scene(lanes=(_lane(allowed=(0.0, -1.0)),))
    state = _state("T0006", "car", [(100, 20), (100, 60), (100, 100), (100, 140)])
    events = EventJudger(scene).judge(
        1000,
        [(state, Detection("car", (95, 135, 105, 145), 0.9, "T0006"))],
        [],
    )
    assert any(e.event_type == EventType.WRONG_WAY for e in events)


def test_line_pressing_only_for_vehicle_red_or_no_cross():
    scene = _scene(lanes=(_lane(stop_line=((0, 100), (200, 100))),))
    state = _state("T0007", "car", [(100, 108), (100, 107), (100, 108)])
    pair = [(state, Detection("car", (95, 102, 105, 112), 0.9, "T0007"))]
    green = EventJudger(scene).judge(1000, pair, [], LampPhase.GREEN)
    assert not any(e.event_type == EventType.LINE_PRESSING for e in green)
    red = EventJudger(scene).judge(1000, pair, [], LampPhase.RED)
    assert any(e.event_type == EventType.LINE_PRESSING for e in red)

    ped = _state("T0008", "person", [(100, 108), (100, 107), (100, 108)])
    events = EventJudger(scene).judge(
        1000,
        [(ped, Detection("person", (95, 102, 105, 112), 0.9, "T0008"))],
        [],
        LampPhase.RED,
    )
    assert not any(e.event_type == EventType.LINE_PRESSING for e in events)


def test_obstruction_requires_duration_not_frame_count():
    scene = _scene(lanes=(_lane(),), obstruction_min_ms=1500)
    cone = Detection("cone", (90, 90, 110, 110), 0.9, "T0009")
    state = _state("T0009", "cone", [(100, 100), (100, 100)])
    judger = EventJudger(scene)
    pair = [(state, cone)]
    assert judger.judge(1000, pair, [cone]) == []  # 未满 1.5s
    events = judger.judge(2700, pair, [cone])
    assert any(e.event_type == EventType.LANE_OBSTRUCTION for e in events)


def test_obstruction_zone_wired_into_events():
    zone = ZoneConfig(
        "z-obstruction", ((80, 80), (120, 80), (120, 120), (80, 120)), "obstruction_zone"
    )
    scene = _scene(zones=(zone,), obstruction_min_ms=0)
    cone = Detection("cone", (90, 90, 110, 110), 0.9, "T0010")
    state = _state("T0010", "cone", [(100, 100), (100, 100)])
    events = EventJudger(scene).judge(1000, [(state, cone)], [cone])
    assert any(e.event_type == EventType.LANE_OBSTRUCTION for e in events)


# ---------- 载人 / 拥堵 / 去重 ----------


def test_illegal_passenger_only_two_wheelers_with_confidence():
    scene = _scene(lanes=(_lane(),))
    riders = [
        Detection("person", (20, 20, 40, 40), 0.9),
        Detection("person", (50, 50, 70, 70), 0.9),
    ]
    car = Detection("car", (10, 10, 100, 100), 0.9, "T0011")
    state = _state("T0011", "car", [(50, 50), (55, 55)])
    assert not any(
        e.event_type == EventType.ILLEGAL_PASSENGER
        for e in EventJudger(scene).judge(1000, [(state, car)], riders + [car])
    )
    bike = Detection("electric_bicycle", (10, 10, 100, 100), 0.9, "T0012")
    state2 = _state("T0012", "electric_bicycle", [(50, 50), (55, 55)])
    assert any(
        e.event_type == EventType.ILLEGAL_PASSENGER
        for e in EventJudger(scene).judge(1000, [(state2, bike)], riders + [bike])
    )
    low = [
        Detection("person", (20, 20, 40, 40), 0.3),
        Detection("person", (50, 50, 70, 70), 0.3),
    ]
    assert not any(
        e.event_type == EventType.ILLEGAL_PASSENGER
        for e in EventJudger(scene).judge(1000, [(state2, bike)], low + [bike])
    )


def test_crowd_congestion_event():
    zone = ZoneConfig("z-crowd", ((0, 0), (200, 0), (200, 200), (0, 200)), "crowd_zone")
    scene = _scene(zones=(zone,), congestion_person_threshold=5)
    people = [Detection("person", (10 + i * 10, 10, 20 + i * 10, 20), 0.9) for i in range(5)]
    events = EventJudger(scene).judge(1000, [], people)
    assert any(e.event_type == EventType.CROWD_CONGESTION for e in events)
    assert all(e.track_id.startswith("T") for e in events)


def test_event_dedup_window():
    scene = _scene(lanes=(_lane(),), obstruction_min_ms=0)
    cone = Detection("cone", (90, 90, 110, 110), 0.9, "T0013")
    state = _state("T0013", "cone", [(100, 100), (100, 100)])
    judger = EventJudger(scene, dedup_window_ms=10_000)
    first = judger.judge(1000, [(state, cone)], [cone])
    second = judger.judge(2000, [(state, cone)], [cone])
    assert len(first) == 1
    assert second == []


def test_explicit_dedup_window_ms_not_multiplied():
    """二轮复审 Required：显式 dedup_window_ms 是毫秒，不得再乘 1000。

    旧实现把 10_000 ms 放大成 10_000_000 ms（约 2.78 小时），
    导致相隔 20 秒的事件仍被误判为重复而漏报。
    """

    scene = _scene(lanes=(_lane(),), obstruction_min_ms=0, dedup_window_sec=10.0)
    cone = Detection("cone", (90, 90, 110, 110), 0.9, "T0030")
    state = _state("T0030", "cone", [(100, 100), (100, 100)])
    judger = EventJudger(scene, dedup_window_ms=10_000)
    assert judger._dedup_window_ms == 10_000  # 不是 10_000_000

    judger.judge(1000, [(state, cone)], [cone])
    # 相隔 20 秒，远超 10 秒窗口，应重新产生事件（放大 1000 倍时会漏报）。
    later = judger.judge(21_000, [(state, cone)], [cone])
    assert len(later) == 1


def test_scene_dedup_sec_still_converted_to_ms():
    """未显式传毫秒时，scene.dedup_window_sec 仍按秒换算为毫秒。"""

    scene = _scene(dedup_window_sec=2.5)
    judger = EventJudger(scene)
    assert judger._dedup_window_ms == 2500


def test_wrong_way_long_trajectory_still_detected():
    """二轮复审 Required：轨迹超过旧上限后仍须判定逆行，并尊重 min_points 下限。"""

    scene = _scene(
        lanes=(_lane(allowed=(0.0, -1.0)),),
        wrong_way_min_points=3,
    )
    # 30+ 点持续向下(y增大)=逆行；旧上限 min_points+8=11 会永久停止判定。
    traj = [(100, 10 + i * 5) for i in range(30)]
    state = _state("T0031", "car", traj)
    events = EventJudger(scene).judge(
        1000,
        [(state, Detection("car", (95, 155, 105, 165), 0.9, "T0031"))],
        [],
    )
    assert any(e.event_type == EventType.WRONG_WAY for e in events)

    # 点数不足下限时不得判定。
    short = _state("T0032", "car", [(100, 10), (100, 15)])
    short_events = EventJudger(scene).judge(
        1000,
        [(short, Detection("car", (95, 10, 105, 20), 0.9, "T0032"))],
        [],
    )
    assert not any(e.event_type == EventType.WRONG_WAY for e in short_events)


# ---------- 配时（Required） ----------


def test_timing_recommendation_is_simulation_only():
    rec = PerceptionService(_scene()).recommend_plan(_snapshot(), _plans())
    assert rec.recommended_plan_id == "PLAN_MAIN_PEAK"
    assert rec.simulation_only is True
    assert "匿名" in rec.rationale
    with pytest.raises(Exception):
        TimingRecommendation(
            intersection_id="x",
            recommended_plan_id="p",
            recommended_plan_name="p",
            rationale="r",
            simulation_only=False,
        )


def test_congestion_priority_over_main_peak():
    """高峰叠加占道/行人密集时，安全疏导方案优先于纯主干道提速。"""

    snapshot = _snapshot(pedestrian_count=15, obstruction_detected=True)
    rec = PerceptionService(_scene()).recommend_plan(snapshot, _plans())
    assert rec.recommended_plan_id == "PLAN_PEDESTRIAN_SAFE"


def test_real_timing_template_parses_and_recommends():
    from orchestrator.config_loader import load_offline_timing_plans

    plans = load_offline_timing_plans(
        _REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml"
    )
    assert len(plans) == 3
    assert all(p.trigger_conditions is not None for p in plans)
    snapshot = _snapshot(
        period_label="20:00-21:00", main_queue_len=3, branch_queue_len=2, pedestrian_count=4
    )
    rec = PerceptionService(_scene()).recommend_plan(snapshot, plans)
    assert rec.recommended_plan_id == "PLAN_OFF_PEAK"
    assert rec.simulation_only is True


# ---------- 配置兼容 / 车流 / 内存 ----------


def test_scene_template_nested_format_compatible():
    scene = load_scene_config(_REPO_ROOT / "configs" / "scene_template.yaml")
    assert scene.scene_id == "wuhan_jiangan_template"
    assert scene.dedup_window_sec == 10.0
    assert scene.camera_topic == "/hal/head_stereo_left_fisheye_camera/rgb"


def test_trajectory_bounded_for_soak():
    state = TrackState("T0020", "car")
    for i in range(1000):
        x = i % 100
        state.push((x, 0, x + 1, 1), 1000 + i)
    assert len(state.trajectory) <= 64


def test_low_confidence_bus_not_tracked():
    scene = _scene(min_confidence=0.7)
    service = PerceptionService(
        scene, detector=MockDetector([Detection("bus", (0, 0, 50, 50), 0.3)])
    )
    service.process_frame(Frame(1000))
    assert service.tracker.tracks == {}


def test_continuous_line_pressing_flow_snapshot():
    """连续压线时 flow 基于当前帧检测统计，不因事件去重被清零。"""

    scene = _scene(lanes=(_lane(stop_line=((0, 100), (200, 100))),))
    service = PerceptionService(
        scene,
        auto_step_on_poll=False,
        detector=MockDetector([Detection("car", (95, 105, 105, 115), 0.9)]),
        lamp_provider=lambda: LampPhase.RED,
    )
    service.process_frame(Frame(int(time.time() * 1000)))
    snapshot = service.get_flow_snapshot("x", "08:00-09:00")
    assert snapshot.line_pressing_count >= 1


def test_flow_snapshot_is_aggregate_only():
    service = PerceptionService(_scene(lanes=(_lane(),)), auto_step_on_poll=False)
    service.detector = MockDetector(
        [
            Detection("car", (20, 20, 60, 60), 0.9, "T0021"),
            Detection("person", (100, 100, 110, 110), 0.9, "T0022"),
            Detection("cone", (150, 150, 160, 160), 0.9, "T0023"),
        ]
    )
    service.process_frame(Frame(int(time.time() * 1000)))
    snapshot = service.get_flow_snapshot("jiangan_sim_t_junction_01", "08:00-09:00")
    assert snapshot.main_queue_len == 1
    assert snapshot.pedestrian_count == 1
    assert snapshot.obstruction_detected is True
    assert not hasattr(snapshot, "track_id")


def test_pipeline_end_to_end_emits_real_events():
    """修复原空断言假阳性：必须真的产生事件且被 poll_events 取走。"""

    scene = _scene(lanes=(_lane(stop_line=((0, 100), (200, 100))),))
    service = PerceptionService(
        scene,
        auto_step_on_poll=False,
        source=MockFrameSource([Frame(1000), Frame(2000), Frame(3000)]),
        detector=MockDetector([Detection("car", (95, 105, 105, 115), 0.9)]),
        tracker=SimpleTracker(),
        lamp_provider=lambda: LampPhase.RED,
        clock_ms_fn=lambda: 3_000,
    )
    emitted = []
    for _ in range(3):
        emitted.extend(service.process_frame())
    assert len(emitted) > 0, "端到端必须产生真实事件（原测试 emitted == [] 为假阳性）"
    queued = service.poll_events()
    assert queued == emitted
    assert service.poll_events() == []
    assert all(e.track_id.startswith("T") for e in queued)


# ---------- rclpy 桩件与编排层集成 ----------


def test_ros2_frame_source_with_fake_rclpy(monkeypatch):
    """验证 rclpy.spin_once 模块级调用、init 判 ok、帧消费与断流降级。"""

    rclpy, ctx = build_fake_rclpy()
    sensor_msgs = build_fake_sensor_msgs()
    monkeypatch.setitem(sys.modules, "rclpy", rclpy)
    monkeypatch.setitem(sys.modules, "rclpy.qos", rclpy.qos)
    monkeypatch.setitem(sys.modules, "sensor_msgs", sensor_msgs)
    monkeypatch.setitem(sys.modules, "sensor_msgs.msg", sensor_msgs.msg)

    source = ROS2TopicFrameSource(stream_timeout_sec=0.05)
    source2 = ROS2TopicFrameSource()  # 两个源共享同一进程上下文
    # _ensure_node 延迟到首次 next_frame/health_check；先触发以验证 init 判 ok。
    source.health_check()
    assert ctx.initialized is True
    source2.health_check()  # 同进程已初始化，不应重复 init 抛错
    assert ctx.initialized is True

    ctx.pending.append(
        type(
            "Msg",
            (),
            {
                "header": type(
                    "H", (), {"stamp": type("S", (), {"sec": 1, "nanosec": 0})()}
                )()
            },
        )()
    )
    frame = source.next_frame()
    assert frame is not None
    assert source.next_frame() is None  # 消费后清空，不重复返回旧帧
    assert ctx.spin_calls >= 2
    assert source.health_check() is True

    time.sleep(0.08)
    assert source.health_check() is False  # 断流降级

    source.close()
    assert ctx.nodes[0].subscription_objects[0].destroyed is True  # 订阅被显式释放
    assert ctx.nodes[0].destroyed is True
    assert ctx.initialized is True  # source2 仍在使用共享上下文
    source2.close()
    assert ctx.nodes[1].destroyed is True
    assert ctx.initialized is False  # 最后一个帧源关闭后才释放上下文


def test_health_check_drives_spin_and_startup_grace(monkeypatch):
    """二轮复审 Critical：health_check 必须自旋收帧且有启动宽限期，避免默认步进死锁。

    auto_step_on_poll=True 时编排层先判 health_check() 再 poll_events()；若首帧前
    health_check 恒 False，就永远不会 poll、永远收不到首帧。
    """

    rclpy, ctx = build_fake_rclpy()
    sensor_msgs = build_fake_sensor_msgs()
    monkeypatch.setitem(sys.modules, "rclpy", rclpy)
    monkeypatch.setitem(sys.modules, "rclpy.qos", rclpy.qos)
    monkeypatch.setitem(sys.modules, "sensor_msgs", sensor_msgs)
    monkeypatch.setitem(sys.modules, "sensor_msgs.msg", sensor_msgs.msg)

    source = ROS2TopicFrameSource(stream_timeout_sec=0.05, startup_grace_sec=0.3)
    # 订阅刚建立、尚无帧：处于启动宽限期，必须放行，编排层才会去 poll。
    assert source.health_check() is True
    spins_before = ctx.spin_calls
    assert spins_before >= 1  # health_check 内已驱动一次非阻塞 spin

    # 消息到达后，仅靠 health_check（不显式调 next_frame）就能通过自旋收到帧。
    ctx.pending.append(object())  # 无 header 的 msg，_on_image 走时间戳回退分支
    assert source.health_check() is True
    assert ctx.spin_calls > spins_before
    # 帧被 health_check 的自旋收入但未被消费，next_frame 仍能取到。
    assert source.next_frame() is not None
    source.close()


def test_health_check_grace_expires_without_frames(monkeypatch):
    """启动宽限期耗尽仍无帧时必须判 False，避免永久空转。"""

    rclpy, ctx = build_fake_rclpy()
    sensor_msgs = build_fake_sensor_msgs()
    monkeypatch.setitem(sys.modules, "rclpy", rclpy)
    monkeypatch.setitem(sys.modules, "rclpy.qos", rclpy.qos)
    monkeypatch.setitem(sys.modules, "sensor_msgs", sensor_msgs)
    monkeypatch.setitem(sys.modules, "sensor_msgs.msg", sensor_msgs.msg)

    source = ROS2TopicFrameSource(startup_grace_sec=0.03)
    assert source.health_check() is True  # 宽限期内
    time.sleep(0.06)
    assert source.health_check() is False  # 宽限期耗尽且无帧 → 降级
    source.close()


def test_orchestrator_integration_with_real_perception_service():
    """PerceptionService 注入编排器，验证契约装配成功。"""

    from orchestrator.runtime import build_orchestrator_from_files
    from tests.fakes.in_memory_ports import (
        FakeAuditLogPort,
        FakeAudioPort,
        FakeHallKnowledgePort,
        FakeMotionPort,
        FakeNavPort,
        FakeQueueCallPort,
        FakeSafetyPort,
        FakeSignalSourcePort,
    )

    service = PerceptionService(_scene(), auto_step_on_poll=False)
    orch = build_orchestrator_from_files(
        _REPO_ROOT / "configs" / "scene_template.yaml",
        _REPO_ROOT / "configs" / "approved_actions.yaml",
        _REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml",
        motion_port=FakeMotionPort(),
        audio_port=FakeAudioPort(),
        nav_port=FakeNavPort(),
        safety_port=FakeSafetyPort(),
        signal_port=FakeSignalSourcePort(),
        audit_port=FakeAuditLogPort(),
        hall_kb_port=FakeHallKnowledgePort(),
        queue_port=FakeQueueCallPort(),
        perception_port=service,
        timing_advisor_port=service,
    )
    assert orch is not None
    report = orch.run_self_check(now_ms=1000, operator_id="tester")
    assert report.passed is True


# ---------- M1 联调 V01–V05 回归 ----------


def test_v01_stationary_on_line_not_crossing():
    """V01 P1：静止在线上的第二帧不得误报越线/闯灯（端点接触不算跨侧）。"""

    stop = ((0, 100), (200, 100))
    # 目标静止在停止线上：两帧都在 y=100，几何相交会命中端点接触分支。
    stationary = [(100, 100), (100, 100)]
    assert strictly_crosses_line((stationary[0], stationary[1]), stop) is False
    assert crossed_line(stationary, stop, latest_step_only=True) is False

    scene = _scene(lanes=(_lane(stop_line=stop),))
    state = _state("T0401", "car", stationary)
    pair = [(state, Detection("car", (95, 95, 105, 105), 0.9, "T0401"))]
    events = EventJudger(scene).judge(1000, pair, [], LampPhase.RED)
    assert not any(
        e.event_type in (EventType.RED_LIGHT_RUN, EventType.LINE_CROSSING) for e in events
    )


def test_v01_touch_and_retreat_not_crossing():
    """V01 P1：触线折返（同侧来回）不算越线。"""

    stop = ((0, 100), (200, 100))
    # 从线上方 90 触到 99 再退回 95，始终未到线另一侧 y>100。
    traj = [(100, 90), (100, 99), (100, 95)]
    assert crossed_line(traj, stop, latest_step_only=False) is False


def test_v01_forward_and_reverse_crossing_detected():
    """V01 P1：正反穿越必须判越线（严格跨侧不漏报真实跨越）。"""

    stop = ((0, 100), (200, 100))
    assert crossed_line([(100, 90), (100, 110)], stop, latest_step_only=True) is True
    assert crossed_line([(100, 110), (100, 90)], stop, latest_step_only=True) is True


def test_v01_one_pixel_jitter_not_wrong_way():
    """V01 P1：净反向 1px 的抖动不得误报逆行（累计路程达标但净位移不足/不稳定）。"""

    allowed = (0.0, -1.0)  # 向上为正向
    # 反复上下抖动，最终仅比起点向下 1px；累计路程远超 15px。
    jitter = [(100, 100), (100, 118), (100, 100), (100, 118), (100, 101)]
    assert is_wrong_way(jitter, allowed, min_distance_px=15, min_cos=0.7) is False
    # 真正稳定逆行仍须检出。
    assert is_wrong_way(
        [(100, 100), (100, 118), (100, 136)], allowed, min_distance_px=15, min_cos=0.7
    ) is True


def test_v02_obstruction_state_survives_event_dedup():
    """V02 P2：持续占道在事件去重后快照不得回落 false，解除后才清除。"""

    from perception.flow import FlowAggregator

    zone = ZoneConfig(
        "z-obstruction", ((80, 80), (120, 80), (120, 120), (80, 120)),
        "obstruction_zone",
    )
    scene = _scene(zones=(zone,))
    flow = FlowAggregator(scene)
    cone = Detection("cone", (90, 90, 110, 110), 0.9, "T0402")
    # 首帧有占道证据。
    flow.update([cone], [], 1000)
    assert flow.snapshot("x", "08:00-09:00").obstruction_detected is True
    # 后续帧无事件（被去重）、也无检测证据：持续状态仍保持。
    flow.update([], [], 1100)
    flow.update([], [], 1200)
    assert flow.snapshot("x", "08:00-09:00").obstruction_detected is True
    # 连续 3 帧无证据后清除。
    flow.update([], [], 1300)
    flow.update([], [], 1400)
    flow.update([], [], 1500)
    assert flow.snapshot("x", "08:00-09:00").obstruction_detected is False


def test_v03_no_frame_snapshot_is_invalid_and_no_normal_advice():
    """V03 P2：无帧/源降级时快照 timestamp=0，配时降级为转人工，不给效果估计。"""

    service = PerceptionService(_scene(), auto_step_on_poll=False)
    snap = service.get_flow_snapshot("jiangan_sim_t_junction_01", "08:00-09:00")
    assert snap.timestamp_ms == 0

    rec = service.recommend_plan(snap, _plans())
    assert rec.recommended_plan_id == "NO_VALID_DATA"
    assert rec.simulation_only is True
    assert rec.estimated_queue_reduction_pct == 0.0
    assert "人工复核" in rec.rationale


def test_v03_invalid_intersection_id_rejected():
    """V03 P2：路口名为空时不得输出正常建议。"""

    snap = _snapshot(intersection_id="   ")
    rec = PerceptionService(_scene()).recommend_plan(snap, _plans())
    assert rec.recommended_plan_id == "NO_VALID_DATA"


def test_v04_obstruction_prioritizes_safety_over_off_peak():
    """V04 P2：零排队但占道时，安全疏导方案须优先于平峰方案（真实模板）。"""

    from orchestrator.config_loader import load_offline_timing_plans

    plans = load_offline_timing_plans(
        _REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml"
    )
    # 零排队、零行人、仅占道；平峰方案的 max_* 条件本会全部命中。
    snapshot = _snapshot(
        period_label="10:00-11:00",
        main_queue_len=0,
        branch_queue_len=0,
        pedestrian_count=0,
        obstruction_detected=True,
    )
    rec = PerceptionService(_scene()).recommend_plan(snapshot, plans)
    assert rec.recommended_plan_id == "PLAN_PEDESTRIAN_SAFE", (
        f"占道时安全疏导应优先，实际={rec.recommended_plan_id}"
    )


def test_v04_no_obstruction_keeps_off_peak():
    """V04 对照：无占道、零排队时仍由平峰方案胜出，未被风险加权误伤。"""

    from orchestrator.config_loader import load_offline_timing_plans

    plans = load_offline_timing_plans(
        _REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml"
    )
    snapshot = _snapshot(
        period_label="10:00-11:00",
        main_queue_len=0,
        branch_queue_len=0,
        pedestrian_count=0,
        obstruction_detected=False,
    )
    rec = PerceptionService(_scene()).recommend_plan(snapshot, plans)
    assert rec.recommended_plan_id == "PLAN_OFF_PEAK"


def test_v05_nested_nondefault_config_loaded_and_rejected_invalid():
    """V05 P2：perception 嵌套下的非默认阈值须生效，非法值须拒绝。"""

    raw = {
        "site": {"site_id": "jiangan_v05"},
        "perception": {
            "obstruction_min_ms": 2500,
            "wrong_way_min_points": 6,
            "congestion_person_threshold": 12,
        },
    }
    scene = SceneConfig.from_dict(raw)
    assert scene.obstruction_min_ms == 2500  # 非默认值生效
    assert scene.wrong_way_min_points == 6
    assert scene.congestion_person_threshold == 12

    # 行为层面：阈值改变须影响判定（点数不足 6 不得判逆行）。
    scene_lane = SceneConfig.from_dict(
        {
            "site": {"site_id": "jiangan_v05"},
            "lanes": [
                {
                    "roi_id": "lane-main",
                    "polygon": [[0, 0], [200, 0], [200, 200], [0, 200]],
                    "allowed_direction": [0, -1],
                }
            ],
            "perception": {"wrong_way_min_points": 8},
        }
    )
    state = _state("T0405", "car", [(100, 100), (100, 120), (100, 140)])
    events = EventJudger(scene_lane).judge(
        1000,
        [(state, Detection("car", (95, 135, 105, 145), 0.9, "T0405"))],
        [],
    )
    assert not any(e.event_type == EventType.WRONG_WAY for e in events)

    # 无效字段（负数阈值）须拒绝。
    with pytest.raises(ValueError):
        SceneConfig.from_dict(
            {"site": {"site_id": "bad"}, "perception": {"obstruction_min_ms": -1}}
        )


def test_v05_nondefault_obstruction_and_crowd_thresholds_change_behavior():
    """V05：嵌套配置的占道时长与拥堵阈值须改变实际判定。"""

    obstruction_scene = SceneConfig.from_dict(
        {
            "site": {"site_id": "jiangan_v05"},
            "perception": {
                "obstruction_min_ms": 2500,
                "lanes": [
                    {
                        "roi_id": "lane-main",
                        "polygon": [[0, 0], [200, 0], [200, 200], [0, 200]],
                    }
                ],
            },
        }
    )
    cone = Detection("cone", (90, 90, 110, 110), 0.9, "T0501")
    cone_state = _state("T0501", "cone", [(100, 100), (100, 100)])
    obstruction_judger = EventJudger(obstruction_scene)
    obstruction_pair = [(cone_state, cone)]

    assert obstruction_judger.judge(1000, obstruction_pair, [cone]) == []
    assert obstruction_judger.judge(3499, obstruction_pair, [cone]) == []
    obstruction_events = obstruction_judger.judge(3500, obstruction_pair, [cone])
    assert any(e.event_type == EventType.LANE_OBSTRUCTION for e in obstruction_events)

    crowd_scene = SceneConfig.from_dict(
        {
            "site": {"site_id": "jiangan_v05"},
            "perception": {
                "congestion_person_threshold": 12,
                "zones": [
                    {
                        "zone_id": "z-crowd-v05",
                        "polygon": [[0, 0], [200, 0], [200, 200], [0, 200]],
                        "kind": "crowd_zone",
                    }
                ],
            },
        }
    )
    people = [
        Detection("person", (10 + i * 10, 10, 20 + i * 10, 20), 0.9)
        for i in range(12)
    ]
    crowd_judger = EventJudger(crowd_scene)

    below_threshold = crowd_judger.judge(1000, [], people[:11])
    at_threshold = crowd_judger.judge(2000, [], people)
    assert not any(e.event_type == EventType.CROWD_CONGESTION for e in below_threshold)
    assert any(e.event_type == EventType.CROWD_CONGESTION for e in at_threshold)


# ---------- Follow-up review edge cases ----------


def test_stop_line_requires_finite_segment_and_handles_on_line_vertex():
    stop = ((0, 100), (200, 100))

    assert not strictly_crosses_line(((250, 90), (250, 110)), stop)
    assert crossed_line([(100, 90), (100, 100), (100, 110)], stop)
    assert not crossed_line([(100, 90), (100, 100), (100, 90)], stop)
    assert not crossed_line([(250, 90), (250, 100), (250, 110)], stop)


def test_finite_crossing_does_not_bridge_a_touch_after_sliding_off_the_line():
    stop = ((45, 50), (55, 50))

    assert crossed_line([(50, 42), (50, 50), (50, 58)], stop)
    assert not crossed_line([(50, 42), (50, 50), (50, 42)], stop)
    assert not crossed_line([(50, 42), (50, 50), (60, 50), (60, 58)], stop)
    assert crossed_line([(40, 42), (45, 50), (40, 58)], stop)


def test_p1_08_crossing_is_attributed_to_previous_lane_after_exit():
    lane = LaneConfig(
        roi_id="branch-lane",
        polygon=((390, 0), (430, 0), (430, 100), (390, 100)),
        stop_line=((390, 0), (390, 100)),
    )
    scene = _scene(lanes=(lane,))
    state = _state("T0801", "car", [(407, 50), (367, 50)])
    detection = Detection("car", (362, 45, 372, 55), 0.9, "T0801")

    events = EventJudger(scene).judge(
        1000, [(state, detection)], [detection], LampPhase.RED
    )

    assert any(event.event_type == EventType.RED_LIGHT_RUN for event in events)


def test_event_judger_detects_crossing_inside_narrow_lane_with_outside_endpoints():
    stop = ((45, 50), (55, 50))
    lane = LaneConfig(
        roi_id="narrow-lane",
        polygon=((45, 45), (55, 45), (55, 55), (45, 55)),
        stop_line=stop,
    )
    scene = _scene(lanes=(lane,))
    state = _state("T1101", "car", [(50, 42), (50, 58)])
    detection = Detection("car", (45, 53, 55, 63), 0.99, "T1101")

    events = EventJudger(scene).judge(
        1000, [(state, detection)], [detection], LampPhase.RED
    )

    assert [event.event_type for event in events].count(EventType.RED_LIGHT_RUN) == 1


def test_long_on_line_track_retains_last_side_and_emits_once_after_crossing():
    stop = ((0, 50), (100, 50))
    lane = LaneConfig(
        roi_id="long-track-lane",
        polygon=((0, 0), (100, 0), (100, 100), (0, 100)),
        stop_line=stop,
    )
    scene = _scene(lanes=(lane,))
    state = TrackState("T1102", "car")
    judger = EventJudger(scene, dedup_window_ms=0)
    events_seen = []

    centers = [(50, 40)] + [(50, 50)] * 65 + [(50, 60), (50, 65)]
    for index, (x, y) in enumerate(centers):
        bbox = (x - 2, y - 2, x + 2, y + 2)
        state.push(bbox, 1000 + index * 100)
        detection = Detection("car", bbox, 0.99, state.track_id)
        events_seen.extend(
            judger.judge(1000 + index * 100, [(state, detection)], [detection], LampPhase.RED)
        )

    crossings = [event for event in events_seen if event.event_type == EventType.RED_LIGHT_RUN]
    assert len(state.trajectory) == 64
    assert len(crossings) == 1


def test_stationary_vehicle_obstruction_survives_deduplicated_events():
    from perception.flow import FlowAggregator

    scene = _scene(
        lanes=(_lane(),),
        obstruction_min_ms=0,
        stationary_frames_for_obstruction=2,
    )
    flow = FlowAggregator(scene)
    judger = EventJudger(scene)
    car = Detection("car", (90, 90, 110, 110), 0.9, "T0403")
    state = _state("T0403", "car", [(100, 100), (100, 100)])
    pairs = [(state, car)]

    first_events = judger.judge(1000, pairs, [car])
    assert any(event.event_type == EventType.LANE_OBSTRUCTION for event in first_events)
    flow.update([car], first_events, 1000, pairs=pairs)
    assert flow.obstruction_detected

    for timestamp in (1100, 1200, 1300):
        events = judger.judge(timestamp, pairs, [car])
        assert events == []
        flow.update([car], events, timestamp, pairs=pairs)
        assert flow.obstruction_detected

    state.obstruction_since_ms = None
    for timestamp in (1400, 1500, 1600):
        flow.update([], [], timestamp)
    assert not flow.obstruction_detected


def test_stale_flow_snapshot_is_marked_invalid(monkeypatch):
    now_ms = 1_000_000
    monkeypatch.setattr("perception.pipeline.time.time", lambda: now_ms / 1000)
    service = PerceptionService(_scene(), auto_step_on_poll=False)
    service.process_frame(Frame(now_ms - 60_001))

    snapshot = service.get_flow_snapshot("jiangan_sim_t_junction_01", "08:00-09:00")

    assert snapshot.timestamp_ms == 0
    recommendation = service.recommend_plan(snapshot, _plans())
    assert recommendation.recommended_plan_id == "NO_VALID_DATA"


def test_green_signal_line_is_not_counted_as_risk_pressing():
    from perception.flow import FlowAggregator

    scene = _scene(lanes=(_lane(stop_line=((0, 100), (200, 100))),))
    flow = FlowAggregator(scene)
    car = Detection("car", (95, 95, 105, 105), 0.9, "T0404")

    flow.update([car], [], 1000, lamp_phase=LampPhase.GREEN)
    assert flow.line_pressing_count == 0

    flow.update([car], [], 2000, lamp_phase=LampPhase.RED)
    assert flow.line_pressing_count == 1


def test_green_solid_line_remains_counted_as_risk_pressing():
    from perception.flow import FlowAggregator

    scene = _scene(
        lanes=(
            _lane(
                stop_line=((0, 100), (200, 100)),
                line_kind=LINE_KIND_NO_CROSS,
            ),
        )
    )
    flow = FlowAggregator(scene)
    car = Detection("car", (95, 95, 105, 105), 0.9, "T0405")

    flow.update([car], [], 1000, lamp_phase=LampPhase.GREEN)

    assert flow.line_pressing_count == 1


def test_stationary_obstruction_frame_count_requires_two_points():
    with pytest.raises(ValueError, match="stationary_frames_for_obstruction"):
        SceneConfig(scene_id="invalid", stationary_frames_for_obstruction=1)


def test_overlapping_rider_and_person_are_counted_once():
    scene = _scene()
    judger = EventJudger(scene)
    bike = Detection("electric_bicycle", (10, 10, 100, 100), 0.9, "T0901")
    state = _state("T0901", "electric_bicycle", [(55, 55)])
    rider = Detection("rider", (30, 20, 50, 60), 0.9)
    duplicate_person = Detection("person", (30, 20, 50, 60), 0.9)

    one_rider = judger.judge(1000, [(state, bike)], [bike, rider, duplicate_person])
    assert not any(event.event_type == EventType.ILLEGAL_PASSENGER for event in one_rider)

    second_person = Detection("person", (60, 20, 80, 60), 0.9)
    two_riders = judger.judge(
        2000, [(state, bike)], [bike, rider, duplicate_person, second_person]
    )
    assert any(event.event_type == EventType.ILLEGAL_PASSENGER for event in two_riders)


def test_ros2_shared_context_waits_for_last_frame_source_to_close(monkeypatch):
    rclpy, ctx = build_fake_rclpy()
    sensor_msgs = build_fake_sensor_msgs()
    monkeypatch.setitem(sys.modules, "rclpy", rclpy)
    monkeypatch.setitem(sys.modules, "rclpy.qos", rclpy.qos)
    monkeypatch.setitem(sys.modules, "sensor_msgs", sensor_msgs)
    monkeypatch.setitem(sys.modules, "sensor_msgs.msg", sensor_msgs.msg)

    first = ROS2TopicFrameSource(topic="/camera/first")
    second = ROS2TopicFrameSource(topic="/camera/second")
    assert first.health_check()
    assert second.health_check()
    assert len(ctx.nodes) == 2

    first.close()
    assert ctx.initialized
    assert second.health_check()

    second.close()
    assert not ctx.initialized


def test_ros2_shared_executor_serializes_health_and_frame_spins(monkeypatch):
    rclpy, _ctx = build_fake_rclpy()
    sensor_msgs = build_fake_sensor_msgs()
    monkeypatch.setitem(sys.modules, "rclpy", rclpy)
    monkeypatch.setitem(sys.modules, "rclpy.qos", rclpy.qos)
    monkeypatch.setitem(sys.modules, "sensor_msgs", sensor_msgs)
    monkeypatch.setitem(sys.modules, "sensor_msgs.msg", sensor_msgs.msg)

    first = ROS2TopicFrameSource(topic="/camera/first")
    second = ROS2TopicFrameSource(topic="/camera/second")
    assert first.health_check()
    assert second.health_check()

    class ObservedSpinLock:
        def __init__(self):
            self.lock = threading.Lock()
            self.guard = threading.Lock()
            self.attempts = 0
            self.second_attempted = threading.Event()

        def acquire(self):
            with self.guard:
                self.attempts += 1
                if self.attempts == 2:
                    self.second_attempted.set()
            self.lock.acquire()

        def release(self):
            self.lock.release()

        def __enter__(self):
            self.acquire()
            return self

        def __exit__(self, *_args):
            self.release()

    spin_lock = ObservedSpinLock()
    monkeypatch.setattr(ROS2TopicFrameSource, "_spin_lock", spin_lock)

    first_spin_entered = threading.Event()
    release_first_spin = threading.Event()
    second_call_started = threading.Event()
    second_call_completed = threading.Event()
    active_lock = threading.Lock()
    state = {"active": 0, "peak": 0, "calls": 0}

    def controlled_spin(_node, timeout_sec=0.0):
        with active_lock:
            state["calls"] += 1
            call_no = state["calls"]
            state["active"] += 1
            state["peak"] = max(state["peak"], state["active"])
        if call_no == 1:
            first_spin_entered.set()
            assert release_first_spin.wait(2)
        with active_lock:
            state["active"] -= 1

    rclpy.spin_once = controlled_spin
    start = threading.Barrier(3)

    def run_first():
        start.wait()
        first.health_check()

    def run_second():
        start.wait()
        second_call_started.set()
        second.next_frame()
        second_call_completed.set()

    first_thread = threading.Thread(target=run_first)
    second_thread = threading.Thread(target=run_second)
    first_thread.start()
    second_thread.start()
    start.wait()

    assert first_spin_entered.wait(2)
    assert second_call_started.wait(2)
    assert spin_lock.second_attempted.wait(2)
    second_completed_while_spin_blocked = second_call_completed.is_set()
    release_first_spin.set()
    first_thread.join(2)
    second_thread.join(2)
    first.close()
    second.close()

    assert not first_thread.is_alive()
    assert not second_thread.is_alive()
    assert not second_completed_while_spin_blocked
    assert state["peak"] == 1


def test_ros2_close_waits_for_active_spin_and_releases_resources_once(monkeypatch):
    rclpy, _ctx = build_fake_rclpy()
    sensor_msgs = build_fake_sensor_msgs()
    monkeypatch.setitem(sys.modules, "rclpy", rclpy)
    monkeypatch.setitem(sys.modules, "rclpy.qos", rclpy.qos)
    monkeypatch.setitem(sys.modules, "sensor_msgs", sensor_msgs)
    monkeypatch.setitem(sys.modules, "sensor_msgs.msg", sensor_msgs.msg)

    source = ROS2TopicFrameSource()
    assert source.health_check()

    class ObservedSpinLock:
        def __init__(self):
            self.lock = threading.Lock()
            self.guard = threading.Lock()
            self.attempts = 0
            self.close_attempted = threading.Event()

        def acquire(self):
            with self.guard:
                self.attempts += 1
                if self.attempts == 2:
                    self.close_attempted.set()
            self.lock.acquire()

        def release(self):
            self.lock.release()

        def __enter__(self):
            self.acquire()
            return self

        def __exit__(self, *_args):
            self.release()

    operation_lock = ObservedSpinLock()
    monkeypatch.setattr(source, "_operation_lock", operation_lock)
    node, subscription = source._node, source._subscription
    active = {"count": 0}
    released_while_active = []
    release_order = []
    spin_entered = threading.Event()
    release_spin = threading.Event()
    close_started = threading.Event()
    close_completed = threading.Event()

    def controlled_spin(_node, timeout_sec=0.0):
        active["count"] += 1
        spin_entered.set()
        assert release_spin.wait(2)
        active["count"] -= 1

    rclpy.spin_once = controlled_spin
    original_destroy_node = node.destroy_node
    original_destroy_subscription = subscription.destroy
    original_shutdown = rclpy.shutdown

    def destroy_subscription():
        released_while_active.append(active["count"])
        release_order.append("subscription")
        original_destroy_subscription()

    def destroy_node():
        released_while_active.append(active["count"])
        release_order.append("node")
        original_destroy_node()

    def shutdown():
        release_order.append("shutdown")
        original_shutdown()

    subscription.destroy = destroy_subscription
    node.destroy_node = destroy_node
    rclpy.shutdown = shutdown

    reader = threading.Thread(target=source.next_frame)
    reader.start()
    assert spin_entered.wait(2)

    def close_source():
        close_started.set()
        source.close()
        close_completed.set()

    closer = threading.Thread(target=close_source)
    closer.start()
    assert close_started.wait(2)
    assert operation_lock.close_attempted.wait(2)
    closed_while_spin_blocked = close_completed.is_set()
    release_spin.set()
    reader.join(2)
    closer.join(2)
    source.close()

    assert not reader.is_alive()
    assert not closer.is_alive()
    assert not closed_while_spin_blocked
    assert released_while_active == [0, 0]
    assert release_order == ["subscription", "node", "shutdown"]


@pytest.mark.parametrize("stage", ["init", "create_node", "create_subscription"])
def test_ros2_each_initialization_failure_cleans_owned_resources(monkeypatch, stage):
    rclpy, ctx = build_fake_rclpy()
    sensor_msgs = build_fake_sensor_msgs()
    monkeypatch.setitem(sys.modules, "rclpy", rclpy)
    monkeypatch.setitem(sys.modules, "rclpy.qos", rclpy.qos)
    monkeypatch.setitem(sys.modules, "sensor_msgs", sensor_msgs)
    monkeypatch.setitem(sys.modules, "sensor_msgs.msg", sensor_msgs.msg)
    shutdown_calls = []
    original_shutdown = rclpy.shutdown
    rclpy.shutdown = lambda: (shutdown_calls.append(True), original_shutdown())

    if stage == "init":
        rclpy.init = lambda args=None: (_ for _ in ()).throw(RuntimeError(stage))
    elif stage == "create_node":
        rclpy.create_node = lambda _name: (_ for _ in ()).throw(RuntimeError(stage))
    else:
        from tests.fakes.fake_rclpy import FakeNode

        monkeypatch.setattr(
            FakeNode,
            "create_subscription",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError(stage)),
        )

    source = ROS2TopicFrameSource()
    with pytest.raises(RuntimeError, match=stage):
        source.next_frame()
    source.close()

    assert source._node is None
    assert source._subscription is None
    assert not ctx.initialized
    assert len(shutdown_calls) == (0 if stage == "init" else 1)
    if stage == "create_subscription":
        assert ctx.nodes[0].destroyed


def test_ros2_failed_subscription_preserves_external_context(monkeypatch):
    rclpy, ctx = build_fake_rclpy()
    sensor_msgs = build_fake_sensor_msgs()
    monkeypatch.setitem(sys.modules, "rclpy", rclpy)
    monkeypatch.setitem(sys.modules, "rclpy.qos", rclpy.qos)
    monkeypatch.setitem(sys.modules, "sensor_msgs", sensor_msgs)
    monkeypatch.setitem(sys.modules, "sensor_msgs.msg", sensor_msgs.msg)
    ctx.initialized = True
    shutdown_calls = []
    rclpy.shutdown = lambda: shutdown_calls.append(True)

    from tests.fakes.fake_rclpy import FakeNode

    monkeypatch.setattr(
        FakeNode,
        "create_subscription",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            RuntimeError("external context failure")
        ),
    )
    source = ROS2TopicFrameSource()

    with pytest.raises(RuntimeError, match="external context failure"):
        source.next_frame()

    assert ctx.initialized
    assert ctx.nodes[0].destroyed
    assert shutdown_calls == []
    source.close()


def test_timing_plan_intersection_id_is_checked_when_contract_field_exists():
    plans = _plans()
    for plan in plans:
        object.__setattr__(plan, "intersection_id", "other_intersection")

    snapshot = _snapshot(period_label="10:00-11:00")
    rejected = PerceptionService(_scene()).recommend_plan(snapshot, plans)

    assert rejected.recommended_plan_id == "NO_VALID_DATA"
    assert rejected.estimated_queue_reduction_pct == 0.0

    matching = _plans()
    object.__setattr__(matching[0], "intersection_id", snapshot.intersection_id)
    for plan in matching[1:]:
        object.__setattr__(plan, "intersection_id", "other_intersection")
    accepted = PerceptionService(_scene()).recommend_plan(snapshot, matching)

    assert accepted.recommended_plan_id == matching[0].plan_id


@pytest.mark.parametrize(
    ("plan_intersection_id", "expected_plan_id"),
    [
        (None, "PLAN_OFF_PEAK"),
        ("   ", "PLAN_OFF_PEAK"),
        (" jiangan_sim_t_junction_01 ", "PLAN_OFF_PEAK"),
        ("other_intersection", "NO_VALID_DATA"),
    ],
)
def test_timing_normalizes_optional_plan_intersection(
    plan_intersection_id, expected_plan_id
):
    plan_data = _plans()[0].model_dump(exclude={"intersection_id"})
    if plan_intersection_id is not None:
        plan_data["intersection_id"] = plan_intersection_id
    plan = TimingPlanOption(**plan_data)
    snapshot = _snapshot(
        intersection_id=" jiangan_sim_t_junction_01", period_label="10:00-11:00"
    )

    result = OfflineTimingAdvisor().recommend_plan(snapshot, [plan])

    assert result.recommended_plan_id == expected_plan_id
    assert result.simulation_only


@pytest.mark.parametrize(
    "snapshot_fields", [{"intersection_id": " "}, {"source_site_id": ""}]
)
def test_unbound_timing_plan_still_requires_snapshot_attribution(snapshot_fields):
    plan = TimingPlanOption(**_plans()[0].model_dump(exclude={"intersection_id"}))
    snapshot = _snapshot(period_label="10:00-11:00", **snapshot_fields)
    result = OfflineTimingAdvisor().recommend_plan(snapshot, [plan])

    assert result.recommended_plan_id == "NO_VALID_DATA"
    assert result.estimated_queue_reduction_pct == 0.0
    assert result.simulation_only


@pytest.mark.parametrize(
    ("frame_age_ms", "valid"),
    [(0, True), (60_000, True), (60_001, False), (-1, False), (None, False)],
)
def test_timing_uses_shared_replay_clock_for_frame_age(frame_age_ms, valid):
    now_ms = 100_000

    def clock_ms():
        return now_ms

    service = PerceptionService(_scene(), clock_ms_fn=clock_ms, auto_step_on_poll=False)
    advisor = OfflineTimingAdvisor(clock_ms_fn=clock_ms)
    now_ms += 2 * 60 * 60 * 1000
    frame_ms = 0 if frame_age_ms is None else now_ms - frame_age_ms
    service.process_frame(Frame(timestamp_ms=frame_ms))

    snapshot = service.get_flow_snapshot("jiangan_sim_t_junction_01", "10:00-11:00")
    raw_snapshot = snapshot.model_copy(update={"timestamp_ms": frame_ms})

    assert snapshot.timestamp_ms == (frame_ms if valid else 0)
    assert snapshot.source_site_id == service.bound_site_id
    expected_plan_id = "PLAN_OFF_PEAK" if valid else "NO_VALID_DATA"
    for configured_advisor, candidate in (
        (advisor, raw_snapshot),
        (service, snapshot),
    ):
        result = configured_advisor.recommend_plan(candidate, _plans()[:1])
        assert result.recommended_plan_id == expected_plan_id
        assert result.estimated_queue_reduction_pct == (5.0 if valid else 0.0)
        assert result.simulation_only


def test_timing_rejects_blank_stale_and_inapplicable_source_data(monkeypatch):
    monkeypatch.setattr("perception.pipeline.time.time", lambda: 100.0)
    advisor = PerceptionService(_scene())

    blank_source = advisor.recommend_plan(
        _snapshot(timestamp_ms=100_000, source_site_id=""), _plans()
    )
    stale_source = advisor.recommend_plan(
        _snapshot(timestamp_ms=1_000), _plans()
    )
    no_period = advisor.recommend_plan(
        _snapshot(timestamp_ms=100_000, period_label="23:00-24:00"), _plans()
    )

    for result in (blank_source, stale_source, no_period):
        assert result.recommended_plan_id == "NO_VALID_DATA"
        assert result.estimated_queue_reduction_pct == 0.0
        assert result.simulation_only


def test_timing_source_and_age_boundary_is_explicit(monkeypatch):
    monkeypatch.setattr(time, "time", lambda: 100.0)
    assert OfflineTimingAdvisor._snapshot_valid(
        _snapshot(timestamp_ms=40_000, source_site_id="site-1")
    )
    assert not OfflineTimingAdvisor._snapshot_valid(
        _snapshot(timestamp_ms=39_999, source_site_id="site-1")
    )
    assert not OfflineTimingAdvisor._snapshot_valid(
        _snapshot(timestamp_ms=100_001, source_site_id="site-1")
    )
    assert not OfflineTimingAdvisor._snapshot_valid(
        _snapshot(timestamp_ms=100_000, source_site_id=" ")
    )


def test_timing_requires_a_plan_for_the_current_period():
    result = OfflineTimingAdvisor().recommend_plan(
        _snapshot(timestamp_ms=int(time.time() * 1000), period_label="22:00-23:00"),
        _plans(),
    )

    assert result.recommended_plan_id == "NO_VALID_DATA"
    assert result.estimated_queue_reduction_pct == 0.0


def test_timing_keeps_matching_same_site_period_recommendation():
    result = PerceptionService(_scene()).recommend_plan(
        _snapshot(timestamp_ms=int(time.time() * 1000)), _plans()
    )

    assert result.recommended_plan_id != "NO_VALID_DATA"
    assert result.simulation_only


def test_cross_site_snapshot_from_public_service_is_rejected():
    now_ms = int(time.time() * 1000)
    site_8f = SceneConfig.from_dict(
        {"scene_id": "scene-8f", "site": {"site_id": "8F"}}
    )
    site_1f = SceneConfig.from_dict(
        {"scene_id": "scene-1f", "site": {"site_id": "1F"}}
    )
    service_8f = PerceptionService(site_8f, auto_step_on_poll=False)
    service_1f = PerceptionService(site_1f)
    service_8f.process_frame(Frame(now_ms))

    # 包装器只暴露公开 Port 方法，不暴露 scene 属性。
    class PublicPort:
        get_flow_snapshot = service_8f.get_flow_snapshot

    snapshot = PublicPort().get_flow_snapshot("1F", "08:00-09:00")
    one_f_plans = [
        plan.model_copy(update={"intersection_id": "1F"}) for plan in _plans()
    ]
    result = service_1f.recommend_plan(snapshot, one_f_plans)

    assert snapshot.source_site_id == "8F"
    assert result.recommended_plan_id == "NO_VALID_DATA"
    assert result.estimated_queue_reduction_pct == 0.0


def test_cross_site_flow_aggregator_cannot_be_reused():
    from perception.flow import FlowAggregator

    scene_8f = SceneConfig.from_dict(
        {"scene_id": "scene-8f", "site": {"site_id": "8F"}}
    )
    scene_1f = SceneConfig.from_dict(
        {"scene_id": "scene-1f", "site": {"site_id": "1F"}}
    )

    with pytest.raises(ValueError, match="车流聚合器"):
        PerceptionService(scene_1f, flow=FlowAggregator(scene_8f))


def test_flow_snapshot_exceptions_degrade_with_original_site(monkeypatch):
    scene = _scene()
    service = PerceptionService(scene, auto_step_on_poll=False)
    monkeypatch.setattr(
        service.flow,
        "snapshot",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("snapshot failed")),
    )

    snapshot = service.get_flow_snapshot("requested-intersection", "08:00-09:00")

    assert snapshot.timestamp_ms == 0
    assert snapshot.source_site_id == scene.source_site_id
    result = service.recommend_plan(snapshot, _plans())
    assert result.recommended_plan_id == "NO_VALID_DATA"


def test_frame_processing_exception_invalidates_previous_snapshot():
    class BrokenDetector:
        def detect(self, _frame):
            raise RuntimeError("synthetic detector failure")

        def health_check(self):
            return True

    now_ms = int(time.time() * 1000)
    service = PerceptionService(
        _scene(), detector=BrokenDetector(), auto_step_on_poll=False
    )
    with pytest.raises(RuntimeError, match="synthetic detector failure"):
        service.process_frame(Frame(now_ms))

    snapshot = service.get_flow_snapshot("jiangan_sim_t_junction_01", "08:00-09:00")

    assert snapshot.timestamp_ms == 0
    assert snapshot.source_site_id == "jiangan_sim_t_junction_01"



def test_v01_three_frame_detour_around_stop_line_endpoint_is_not_crossing():
    stop = ((0, 100), (200, 100))
    trajectory = [(190, 90), (210, 90), (210, 110)]

    assert not crossed_line(trajectory, stop, latest_step_only=False)

    lane = LaneConfig(
        roi_id="endpoint-detour-lane",
        polygon=((0, 0), (300, 0), (300, 200), (0, 200)),
        stop_line=stop,
    )
    scene = _scene(lanes=(lane,))
    state = _state("T1001", "car", trajectory)
    detection = Detection("car", (205, 105, 215, 115), 0.9, "T1001")

    events = EventJudger(scene).judge(
        3000, [(state, detection)], [detection], LampPhase.RED
    )

    assert not any(event.event_type == EventType.RED_LIGHT_RUN for event in events)



def test_obstruction_duration_continues_across_short_detection_gap():
    scene = _scene(
        lanes=(_lane(),),
        obstruction_min_ms=1500,
        stationary_frames_for_obstruction=2,
    )
    tracker = SimpleTracker()
    judger = EventJudger(scene)
    car = Detection("car", (90, 90, 110, 110), 0.9)

    first_pairs = tracker.update([car], 1000)
    judger.judge(1000, first_pairs, [car])
    second_pairs = tracker.update([car], 1100)
    assert judger.judge(1100, second_pairs, [car]) == []
    track = second_pairs[0][0]
    obstruction_since = track.obstruction_since_ms
    assert obstruction_since == 1100

    for timestamp in (1200, 1300):
        assert tracker.update([], timestamp) == []
        judger.judge(timestamp, [], [])

    resumed_pairs = tracker.update([car], 2600)
    assert resumed_pairs[0][0] is track
    resumed_events = judger.judge(2600, resumed_pairs, [car])

    assert any(event.event_type == EventType.LANE_OBSTRUCTION for event in resumed_events)
    assert track.obstruction_since_ms == obstruction_since



def test_ros2_first_subscription_failure_can_be_retried(monkeypatch):
    rclpy, ctx = build_fake_rclpy()
    sensor_msgs = build_fake_sensor_msgs()
    monkeypatch.setitem(sys.modules, "rclpy", rclpy)
    monkeypatch.setitem(sys.modules, "rclpy.qos", rclpy.qos)
    monkeypatch.setitem(sys.modules, "sensor_msgs", sensor_msgs)
    monkeypatch.setitem(sys.modules, "sensor_msgs.msg", sensor_msgs.msg)

    original_create_node = rclpy.create_node
    attempts = {"count": 0}

    def create_node(name):
        node = original_create_node(name)
        if attempts["count"] == 0:
            attempts["count"] += 1

            def fail_subscription(*args, **kwargs):
                raise RuntimeError("temporary subscription failure")

            node.create_subscription = fail_subscription
        return node

    monkeypatch.setattr(rclpy, "create_node", create_node)
    source = ROS2TopicFrameSource(startup_grace_sec=0.3)

    with pytest.raises(RuntimeError, match="temporary subscription failure"):
        source.next_frame()

    assert ctx.nodes[0].destroyed
    assert not ctx.initialized
    assert source._node is None
    assert source._subscription is None

    assert source.health_check()
    assert len(ctx.nodes) == 2
    source.close()
    assert not ctx.initialized



def test_wrong_way_and_stop_line_configuration_reject_invalid_geometry():
    lane_polygon = ((0, 0), (200, 0), (200, 200), (0, 200))

    with pytest.raises(ValueError, match="allowed_direction"):
        LaneConfig("bad-direction", lane_polygon, allowed_direction=(0, 0))
    with pytest.raises(ValueError, match="allowed_direction"):
        LaneConfig("bad-direction", lane_polygon, allowed_direction=(float("nan"), 1))
    with pytest.raises(ValueError, match="stop_line"):
        LaneConfig(
            "bad-stop-line",
            lane_polygon,
            stop_line=((0, 100), (0, 100)),
        )
    with pytest.raises(ValueError, match="stop_line_kind"):
        LaneConfig(
            "bad-line-kind",
            lane_polygon,
            stop_line=((0, 100), (200, 100)),
            stop_line_kind="unknown",
        )
    with pytest.raises(ValueError, match="wrong_way_min_points"):
        SceneConfig(scene_id="bad-points", wrong_way_min_points=2.5)
    with pytest.raises(
        ValueError,
        match=r"wrong_way_min_distance_px 必须是有限正数（> 0）",
    ):
        SceneConfig(scene_id="bad-distance", wrong_way_min_distance_px=0)
    with pytest.raises(ValueError, match="wrong_way_min_cos"):
        SceneConfig(scene_id="bad-cosine", wrong_way_min_cos=float("nan"))
    with pytest.raises(ValueError, match="wrong_way_min_points"):
        SceneConfig.from_dict(
            {"perception": {"wrong_way_min_points": 2.5}}
        )


@pytest.mark.parametrize(
    "value",
    [True, False, 0, -1, float("nan"), float("inf"), float("-inf")],
)
def test_wrong_way_distance_direct_config_rejects_non_positive_or_non_finite(value):
    with pytest.raises(
        ValueError,
        match=r"wrong_way_min_distance_px 必须是有限正数（> 0）",
    ):
        SceneConfig(scene_id="invalid-distance", wrong_way_min_distance_px=value)


@pytest.mark.parametrize(
    "site_id",
    ["wuhan_jiangan_1f_ramp_junction_sim", "wuhan_jiangan_8f_hall_sim"],
)
def test_wrong_way_distance_yaml_rejects_bool_and_non_finite_values(tmp_path, site_id):
    from perception.calibration import load_scene_config

    invalid_yaml_values = ("true", "false", "0", "-1", ".nan", ".inf", "-.inf")
    for raw_value in invalid_yaml_values:
        path = tmp_path / "scene.yaml"
        path.write_text(
            "site:\n"
            f"  site_id: {site_id}\n"
            "perception:\n"
            f"  wrong_way_min_distance_px: {raw_value}\n",
            encoding="utf-8",
        )
        with pytest.raises(
            ValueError,
            match=r"wrong_way_min_distance_px 必须是有限正数（> 0）",
        ):
            load_scene_config(path)


@pytest.mark.parametrize(
    "site_id",
    ["wuhan_jiangan_1f_ramp_junction_sim", "wuhan_jiangan_8f_hall_sim"],
)
@pytest.mark.parametrize("value", [0.01, 15.0])
def test_wrong_way_distance_yaml_accepts_positive_finite_values(
    tmp_path, site_id, value
):
    from perception.calibration import load_scene_config

    path = tmp_path / "scene.yaml"
    path.write_text(
        "site:\n"
        f"  site_id: {site_id}\n"
        "perception:\n"
        f"  wrong_way_min_distance_px: {value}\n",
        encoding="utf-8",
    )
    assert load_scene_config(path).wrong_way_min_distance_px == value



def test_legacy_timing_plan_file_inherits_root_intersection_id():
    from orchestrator.config_loader import load_offline_timing_plans

    plans = load_offline_timing_plans(
        _REPO_ROOT / "configs" / "traffic_timing_plans_template.yaml"
    )
    assert all(
        plan.intersection_id == "jiangan_sim_t_junction_01" for plan in plans
    )

    snapshot = _snapshot(intersection_id="jiangan_sim_t_junction_01")
    recommendation = PerceptionService(_scene()).recommend_plan(snapshot, plans)

    assert recommendation.recommended_plan_id != "NO_VALID_DATA"
    assert recommendation.simulation_only


def test_v01_endpoint_extension_detours_and_crossing_controls():
    main_stop_line = ((80, 390), (340, 390))
    for y in (389, 390, 391):
        near_endpoint_path = [(325, 380), (345, y), (325, 400)]
        assert not crossed_line(near_endpoint_path, main_stop_line)
        assert not crossed_line(near_endpoint_path[::-1], main_stop_line)

    cases = [
        (
            main_stop_line,
            [(325, 380), (345, 390), (325, 400)],
        ),
        (
            ((390, 190), (390, 370)),
            [(380, 355), (390, 375), (400, 355)],
        ),
        (
            ((120, 420), (520, 420)),
            [(505, 410), (525, 420), (505, 430)],
        ),
    ]

    for case_index, (stop_line, detour) in enumerate(cases):
        for direction_index, trajectory in enumerate((detour, detour[::-1])):
            assert not crossed_line(trajectory, stop_line)
            assert not crossed_line(
                trajectory, stop_line, latest_step_only=False
            )

            lane = LaneConfig(
                roi_id=f"endpoint-detour-{case_index}-{direction_index}",
                polygon=((-1000, -1000), (1000, -1000), (1000, 1000), (-1000, 1000)),
                stop_line=stop_line,
            )
            scene = _scene(lanes=(lane,))
            state = _state(
                f"T{case_index + 1:04X}",
                "car",
                trajectory,
            )
            x, y = trajectory[-1]
            detection = Detection(
                "car",
                (x - 32, y - 24, x + 32, y + 24),
                0.99,
                state.track_id,
            )
            events = EventJudger(scene).judge(
                1000,
                [(state, detection)],
                [detection],
                LampPhase.RED,
            )
            assert not any(
                event.event_type == EventType.RED_LIGHT_RUN for event in events
            )

        (x1, y1), (x2, y2) = stop_line
        midpoint = ((x1 + x2) / 2, (y1 + y2) / 2)
        if x1 == x2:
            before = (x1 - 10, midpoint[1])
            after = (x1 + 10, midpoint[1])
            retreat = (x1 - 5, midpoint[1])
        else:
            before = (midpoint[0], y1 - 10)
            after = (midpoint[0], y1 + 10)
            retreat = (midpoint[0], y1 - 5)

        touch_then_cross = [before, midpoint, after]
        touch_then_retreat = [before, midpoint, retreat]
        direct_crossing = [before, after]
        assert crossed_line(touch_then_cross, stop_line)
        assert crossed_line(touch_then_cross[::-1], stop_line)
        assert not crossed_line(touch_then_retreat, stop_line)
        assert not crossed_line(touch_then_retreat[::-1], stop_line)
        assert crossed_line(direct_crossing, stop_line)
        assert crossed_line(direct_crossing[::-1], stop_line)


def test_flow_snapshot_carries_calibrated_source_site_id(monkeypatch):
    now_ms = 1_800_000_000_000
    monkeypatch.setattr("perception.pipeline.time.time", lambda: now_ms / 1000)

    sites = (
        ("jiangan_1f_ramp_junction_sim.yaml", "wuhan_jiangan_1f_ramp_junction_sim"),
        ("jiangan_8f_hall_sim.yaml", "wuhan_jiangan_8f_hall_sim"),
    )
    for filename, expected_site_id in sites:
        scene = load_scene_config(_REPO_ROOT / "configs" / "sites" / filename)
        assert scene.source_site_id == expected_site_id

        service = PerceptionService(scene, auto_step_on_poll=False)
        service.process_frame(Frame(now_ms))
        snapshot = service.get_flow_snapshot("simulated_intersection", "08:00-09:00")

        assert snapshot.source_site_id == expected_site_id

        no_frame_service = PerceptionService(scene, auto_step_on_poll=False)
        invalid_snapshot = no_frame_service.get_flow_snapshot(
            "simulated_intersection", "08:00-09:00"
        )
        assert invalid_snapshot.timestamp_ms == 0
        assert invalid_snapshot.source_site_id == expected_site_id

        independent_scene = SceneConfig.from_dict(
            {
                "scene_id": "calibration_revision_7",
                "site": {"site_id": expected_site_id},
            }
        )
        assert independent_scene.scene_id != independent_scene.source_site_id
        assert independent_scene.source_site_id == expected_site_id

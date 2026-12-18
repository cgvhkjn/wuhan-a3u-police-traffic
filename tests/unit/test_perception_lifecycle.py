"""Regression checks for camera handover and stop-line history."""

import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

import pytest
from contracts.models import EventType, LampPhase
from tests.fakes.fake_rclpy import build_fake_rclpy, build_fake_sensor_msgs

from perception import (
    Detection,
    Frame,
    MockDetector,
    PerceptionService,
    ROS2TopicFrameSource,
    SceneConfig,
    SimpleTracker,
)
from perception.calibration import LaneConfig, crossed_line, load_scene_config

_SITES = Path(__file__).resolve().parents[2] / "configs" / "sites"


def test_new_camera_registers_only_after_last_context_shutdown(monkeypatch):
    rclpy, ctx = build_fake_rclpy()
    sensor_msgs = build_fake_sensor_msgs()
    monkeypatch.setitem(sys.modules, "rclpy", rclpy)
    monkeypatch.setitem(sys.modules, "rclpy.qos", rclpy.qos)
    monkeypatch.setitem(sys.modules, "sensor_msgs", sensor_msgs)
    monkeypatch.setitem(sys.modules, "sensor_msgs.msg", sensor_msgs.msg)

    first = ROS2TopicFrameSource(node_name="first")
    second = ROS2TopicFrameSource(node_name="second")
    assert first.health_check()
    shutdown_started = threading.Event()
    release_shutdown = threading.Event()
    opening = threading.Event()
    created = threading.Event()
    spin_contexts = []
    shutdown = rclpy.shutdown
    create_node = rclpy.create_node
    spin_once = rclpy.spin_once

    def paused_shutdown():
        shutdown_started.set()
        release_shutdown.wait(5)
        shutdown()

    def record_create(name):
        created.set()
        return create_node(name)

    def checked_spin(node, timeout_sec):
        spin_contexts.append(rclpy.ok())
        if not rclpy.ok():
            raise RuntimeError("inactive ROS context")
        spin_once(node, timeout_sec=timeout_sec)

    def start_second():
        opening.set()
        return second.health_check()

    monkeypatch.setattr(rclpy, "shutdown", paused_shutdown)
    monkeypatch.setattr(rclpy, "create_node", record_create)
    monkeypatch.setattr(rclpy, "spin_once", checked_spin)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            closing = pool.submit(first.close)
            try:
                assert shutdown_started.wait(2)
                check = pool.submit(start_second)
                assert opening.wait(2)
                premature_registration = created.wait(0.15)
            finally:
                release_shutdown.set()
            closing.result(timeout=2)
            results = [check.result(timeout=2), second.health_check()]
        assert not premature_registration
        assert results == [True, True]
        assert spin_contexts == [True, True]
        assert len(ctx.nodes) == 2
    finally:
        release_shutdown.set()
        second.close()
    assert not ctx.initialized


@pytest.mark.parametrize(
    "heights, latest, ever",
    [
        ([42, 58, 60], False, True),
        ([42, 50, 50, 58], True, True),
        ([58, 50, 50, 42], True, True),
        ([42, 50, 50, 42], False, False),
        ([50, 50, 58], False, False),
        ([42, 58, 50], False, True),
    ],
)
def test_only_latest_step_triggers_after_finite_contact(heights, latest, ever):
    points = [(50, y) for y in heights]
    stop = ((45, 50), (55, 50))
    assert crossed_line(points, stop) is latest
    assert crossed_line(points, stop, latest_step_only=False) is ever


def _service(scene, tracker=None, phase=LampPhase.RED):
    def detect(frame):
        x, y = frame.image
        return [Detection("car", (x - 50, y - 50, x + 50, y + 50), 0.99)]

    return PerceptionService(
        scene, tracker=tracker, detector=MockDetector(fn=detect), lamp_provider=lambda: phase
    )


def _crossings(service, points, start=10_000):
    return [
        (event.timestamp_ms, event.zone_id)
        for index, point in enumerate(points)
        for event in service.process_frame(Frame(start + 50 * index, image=point))
        if event.event_type == EventType.RED_LIGHT_RUN
    ]


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("phase", [LampPhase.RED, LampPhase.GREEN])
def test_branch_crossing_uses_actual_stop_line_in_either_lane_order(reverse, phase):
    scene = load_scene_config(_SITES / "jiangan_1f_ramp_junction_sim.yaml")
    if reverse:
        scene = replace(scene, lanes=scene.lanes[::-1])
    hits = _crossings(_service(scene, phase=phase), [(355, 250), (395, 250)])
    assert hits == ([(10_050, "ramp_1f_branch_lane")] if phase == LampPhase.RED else [])


def _scene(site="A", line_y=50):
    lane = LaneConfig(
        roi_id="target",
        polygon=((20, 45), (80, 45), (80, 90), (20, 90)),
        stop_line=((45, line_y), (55, line_y)),
    )
    return SceneConfig(scene_id="shared", source_site_id=site, lanes=(lane,), dedup_window_sec=0)


@pytest.mark.parametrize("hold", [0, 65, 130])
def test_adjacent_lane_does_not_hide_crossing_or_replay_it(hold):
    scene = _scene()
    neighbor = LaneConfig(
        roi_id="neighbor",
        polygon=((20, 0), (80, 0), (80, 45), (20, 45)),
        stop_line=((20, 30), (80, 30)),
    )
    service = _service(replace(scene, lanes=(neighbor, *scene.lanes)))
    points = [(50, 42)] + [(50, 50)] * hold + [(50, 58), (50, 60)]
    assert _crossings(service, points) == [(10_050 + 50 * hold, "target")]


def test_reused_tracker_starts_fresh_on_floor_change():
    first = load_scene_config(_SITES / "jiangan_1f_ramp_junction_sim.yaml")
    second = load_scene_config(_SITES / "jiangan_8f_hall_sim.yaml")
    tracker = SimpleTracker()
    origin = _service(first, tracker)
    assert not _crossings(origin, [(200, 382)] + [(200, 390)] * 65)
    destination = _service(second, tracker)
    assert not _crossings(destination, [(200, 426)], start=13_300)
    assert _crossings(destination, [(200, 410)], start=13_350) == [
        (13_350, "hall_8f_sim_lane_main")
    ]


@pytest.mark.parametrize("site, line_y", [("B", 50), ("A", 52)])
def test_reused_tracker_isolates_site_and_calibration_even_if_services_alternate(site, line_y):
    tracker = SimpleTracker()
    first = _service(_scene(), tracker)
    assert not _crossings(first, [(50, 42)] + [(50, 50)] * 65)
    second = _service(_scene(site, line_y), tracker)
    assert not _crossings(second, [(50, 58)], start=13_300)
    assert not _crossings(first, [(50, 42)], start=13_350)
    assert not _crossings(second, [(50, 58)], start=13_400)
    assert _crossings(second, [(50, 42)], start=13_450) == [(13_450, "target")]


class _ForwardingTracker:
    def __init__(self):
        self.inner = SimpleTracker()

    def update(self, detections, now_ms):
        return self.inner.update(detections, now_ms)


@pytest.mark.parametrize("transition", ["1f-to-8f", "new-site", "new-line"])
def test_update_only_tracker_requires_a_new_instance_after_scene_change(transition):
    if transition == "1f-to-8f":
        origin = load_scene_config(_SITES / "jiangan_1f_ramp_junction_sim.yaml")
        destination = load_scene_config(_SITES / "jiangan_8f_hall_sim.yaml")
        before, on_line = (200, 382), (200, 390)
        first, second = (200, 426), (200, 410)
        lane_id = "hall_8f_sim_lane_main"
    else:
        origin = _scene()
        destination = _scene(site="B") if transition == "new-site" else _scene(line_y=52)
        before, on_line = (50, 42), (50, 50)
        first, second = (50, 58), (50, 42)
        lane_id = "target"

    tracker = _ForwardingTracker()
    service = _service(origin, tracker)
    assert not _crossings(service, [before] + [on_line] * 65)

    with pytest.raises(ValueError, match="新.*跟踪器"):
        _service(destination, tracker)
    service.close()
    del service
    with pytest.raises(ValueError, match="新.*跟踪器"):
        _service(destination, tracker)

    fresh_service = _service(destination, _ForwardingTracker())
    assert not _crossings(fresh_service, [first], start=13_300)
    assert _crossings(fresh_service, [second], start=13_350) == [(13_350, lane_id)]


def test_update_only_tracker_can_reuse_equal_calibration():
    tracker = _ForwardingTracker()
    scene = _scene()
    assert not _crossings(_service(scene, tracker), [(50, 42)])
    equivalent = replace(scene)
    assert _crossings(_service(equivalent, tracker), [(50, 58)], start=10_050) == [
        (10_050, "target")
    ]

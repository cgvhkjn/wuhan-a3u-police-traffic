"""覆核 V2.3 事件时效、断流及换站行为。"""

import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from perception import (
    Detection,
    Frame,
    MockDetector,
    MockFrameSource,
    PerceptionService,
    ROS2TopicFrameSource,
    SceneConfig,
)
from tests.fakes.fake_rclpy import build_fake_rclpy, build_fake_sensor_msgs


RIDER = Detection("rider", (100, 100, 160, 220), 0.96)


def _service(clock_ms, *, site_id="A", source=None, detector=None):
    return PerceptionService(
        SceneConfig(scene_id="test", source_site_id=site_id, dedup_window_sec=0),
        source=source,
        detector=detector if detector is not None else MockDetector([RIDER]),
        auto_step_on_poll=False,
        clock_ms_fn=clock_ms,
    )


@pytest.mark.parametrize(
    ("timestamp_ms", "eligible"),
    [(100_000, True), (90_000, True), (101_000, True),
     (89_999, False), (101_001, False), (0, False)],
    ids=["current", "age-limit", "future-limit", "stale", "future", "zero"],
)
def test_queue_obeys_vision_event_time_bounds(timestamp_ms, eligible):
    service = _service(lambda: 100_000)
    service.process_frame(Frame(timestamp_ms))
    produced = service.process_frame(Frame(timestamp_ms))
    assert [e.timestamp_ms for e in produced] == [timestamp_ms]
    assert service.poll_events() == (produced if eligible else [])
    assert service.poll_events() == []


def test_queued_event_expires_and_rejected_future_event_cannot_reappear():
    clock = [100_000]
    service = _service(lambda: clock[0])
    service.process_frame(Frame(100_000))
    assert len(service.process_frame(Frame(100_000))) == 1
    assert len(service.process_frame(Frame(101_001))) == 1
    clock[0] = 110_001
    assert service.poll_events() == []


@pytest.mark.parametrize("failure", ["empty-read", "read-error", "unhealthy"])
def test_capture_discontinuity_drops_recent_backlog_and_accepts_new_event(failure, monkeypatch):
    source = MockFrameSource()
    service = _service(lambda: 100_002, source=source)
    service.process_frame(Frame(99_999))
    assert len(service.process_frame(Frame(100_000))) == 1

    if failure == "empty-read":
        assert service.process_frame() == []
    elif failure == "read-error":
        with monkeypatch.context() as patch:
            def fail_read():
                raise OSError("synthetic capture failure")

            patch.setattr(source, "next_frame", fail_read)
            with pytest.raises(OSError, match="synthetic capture failure"):
                service.process_frame()
    else:
        source.healthy = False
        assert not service.health_check()
        source.healthy = True
        assert service.health_check()

    source.append(Frame(100_001))
    recovered = service.process_frame()
    assert [event.timestamp_ms for event in recovered] == [100_001]
    assert service.poll_events() == recovered


def test_switch_retires_old_queue_and_ignores_inflight_detection():
    entered, release = Event(), Event()

    def detect(frame):
        if frame.timestamp_ms == 100_001:
            entered.set()
            assert release.wait(5)
        return [RIDER]

    old = _service(lambda: 100_002, detector=MockDetector(fn=detect))
    old.process_frame(Frame(99_999))
    assert len(old.process_frame(Frame(100_000))) == 1
    with ThreadPoolExecutor(max_workers=1) as executor:
        pending = executor.submit(old.process_frame, Frame(100_001))
        try:
            assert entered.wait(3)
            old.close()
            new = _service(lambda: 100_002, site_id="B")
            assert new.bound_site_id == "B"
            assert new.poll_events() == []
            new.process_frame(Frame(100_001))
            new_event = new.process_frame(Frame(100_002))
            assert [event.timestamp_ms for event in new_event] == [100_002]
            assert new.poll_events() == new_event
        finally:
            release.set()
        assert pending.result(timeout=3) == []
    assert not old.health_check()
    assert old.poll_events() == []
    assert old.process_frame(Frame(100_002)) == []


def test_ros2_reconnect_recognizes_gap_before_health_observes_failure(monkeypatch):
    rclpy, context = build_fake_rclpy()
    sensor_msgs = build_fake_sensor_msgs()
    monkeypatch.setitem(sys.modules, "rclpy", rclpy)
    monkeypatch.setitem(sys.modules, "rclpy.qos", rclpy.qos)
    monkeypatch.setitem(sys.modules, "sensor_msgs", sensor_msgs)
    monkeypatch.setitem(sys.modules, "sensor_msgs.msg", sensor_msgs.msg)
    seconds = [100.0]
    monkeypatch.setattr("perception.camera.time.time", lambda: seconds[0])
    monkeypatch.setattr("perception.camera.time.monotonic", lambda: seconds[0])
    source = ROS2TopicFrameSource(stream_timeout_sec=2.5)
    service = _service(lambda: int(seconds[0] * 1_000), source=source)
    try:
        context.pending.extend((object(), object()))
        service.process_frame()
        seconds[0] = 101.0
        assert len(service.process_frame()) == 1

        # 健康检查先收到恢复帧，上一条事件仍在 10 秒有效窗口内。
        seconds[0] = 105.0
        context.pending.append(object())
        assert service.health_check()
        assert service.process_frame() == []
        assert service.poll_events() == []

        seconds[0] = 105.25
        context.pending.append(object())
        resumed = service.process_frame()
        assert [event.timestamp_ms for event in resumed] == [105_250]
        assert service.poll_events() == resumed
    finally:
        service.close()

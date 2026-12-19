"""感知阈值、运行期组件装配和乱序帧的离线回归。"""

import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import pytest
import yaml

from perception import (
    Detection,
    Frame,
    MockDetector,
    PerceptionService,
    SceneConfig,
    SimpleTracker,
    ZoneConfig,
    load_scene_config,
)
from perception.events import EventJudger
from perception.flow import FlowAggregator
from perception.types import bbox_center

SCENE = SceneConfig(scene_id="shared", source_site_id="A")
PERSON = Detection("person", (20, 30, 40, 80), 0.95)
RIDER = Detection("rider", (100, 100, 160, 220), 0.96)


@pytest.mark.parametrize(
    "field,value",
    [
        ("min_confidence", float("nan")),
        ("min_confidence", True),
        ("line_press_tolerance_px", float("nan")),
        ("line_press_tolerance_px", float("inf")),
        ("obstruction_min_ms", True),
        ("obstruction_min_ms", 1.5),
        ("stationary_frames_for_obstruction", True),
        ("stationary_frames_for_obstruction", 2.5),
        ("congestion_person_threshold", True),
        ("congestion_person_threshold", 1.5),
        ("dedup_window_sec", float("nan")),
        ("dedup_window_sec", float("inf")),
        ("dedup_window_sec", True),
        ("obstruction_min_ms", 2.0),
        ("stationary_frames_for_obstruction", float("inf")),
        ("congestion_person_threshold", float("nan")),
        ("wrong_way_min_cos", False),
        ("wrong_way_min_points", 3.0),
    ],
)
@pytest.mark.parametrize("entry", ["direct", "flat", "nested", "yaml"])
def test_invalid_thresholds_fail_before_conversion(entry, field, value, tmp_path):
    values = {field: value}
    if entry == "yaml":
        path = tmp_path / "scene.yaml"
        path.write_text(yaml.safe_dump({"perception": values}), encoding="utf-8")
    with pytest.raises(ValueError, match=field):
        if entry == "direct":
            replace(SCENE, **values)
        elif entry == "yaml":
            load_scene_config(path)
        else:
            SceneConfig.from_dict(values if entry == "flat" else {"perception": values})


def test_valid_threshold_boundaries_and_top_level_precedence():
    config = SceneConfig.from_dict(
        {
            "min_confidence": 1,
            "perception": {
                "min_confidence": 0.5,
                "line_press_tolerance_px": 0,
                "obstruction_min_ms": 0,
                "stationary_frames_for_obstruction": 2,
                "congestion_person_threshold": 1,
                "dedup_window_sec": 0.25,
            },
        }
    )
    assert config.min_confidence == 1
    assert config.line_press_tolerance_px == config.obstruction_min_ms == 0
    assert config.stationary_frames_for_obstruction == 2
    assert config.congestion_person_threshold == 1
    assert config.dedup_window_sec == 0.25


@pytest.mark.parametrize("source", [None, False, "  "])
def test_unusable_source_cannot_become_a_site_id(source, monkeypatch):
    monkeypatch.setattr("perception.pipeline.time.time", lambda: 100)
    scene = SceneConfig.from_dict({"scene_id": "A", "site": {"site_id": source}})
    service = PerceptionService(scene, auto_step_on_poll=False)
    assert service.bound_site_id == service.get_flow_snapshot("A", "L").source_site_id == ""
    service.process_frame(Frame(100_000))
    snapshot = service.get_flow_snapshot("A", "L")
    assert (snapshot.timestamp_ms, snapshot.source_site_id) == (100_000, "")
    recommendation = service.recommend_plan(snapshot, [])
    assert recommendation.recommended_plan_id == "NO_VALID_DATA"
    assert recommendation.estimated_queue_reduction_pct == 0 and recommendation.simulation_only


def _service(scene=SCENE, **kwargs):
    return PerceptionService(
        scene, detector=MockDetector([PERSON, RIDER]), auto_step_on_poll=False, **kwargs
    )


@pytest.mark.parametrize("change", [{"source_site_id": "B"}, {"min_confidence": 0.8}])
def test_wrong_site_or_calibration_rejected_without_touching_either_service(change):
    source = _service()
    source.process_frame(Frame(99_967))
    source.process_frame(Frame(100_000))
    destination = _service(replace(SCENE, **change))
    for name in ("flow", "judger"):
        value = getattr(source, name)
        previous = getattr(destination, name)
        with pytest.raises(ValueError):
            _service(destination.scene, **{name: value})
        with pytest.raises(ValueError):
            setattr(destination, name, value)
        assert getattr(destination, name) is previous
        with pytest.raises(AttributeError):
            value.scene = destination.scene
    with pytest.raises(AttributeError):
        source.scene = destination.scene
    with pytest.raises(AttributeError):
        source.bound_site_id = "B"
    assert source.flow.pedestrian_count == 1
    assert len(source.poll_events()) == 1
    assert source.tracker.tracks
    assert not destination.poll_events() and not destination.tracker.tracks
    assert destination.flow.last_update_ms == 0


@pytest.mark.parametrize("runtime", [False, True])
def test_equal_calibration_inherits_counts_but_writes_and_event_dedup_are_independent(
    runtime, monkeypatch
):
    monkeypatch.setattr("perception.pipeline.time.time", lambda: 100)
    first = _service()
    first.process_frame(Frame(99_967))
    first.process_frame(Frame(100_000))
    assert len(first.poll_events()) == 1
    old = first.get_flow_snapshot("I", "L")
    assert (old.timestamp_ms, old.pedestrian_count) == (100_000, 1)
    if runtime:
        second = PerceptionService(replace(SCENE), auto_step_on_poll=False)
        second.flow = first.flow
        second.judger = first.judger
    else:
        second = PerceptionService(
            replace(SCENE), flow=first.flow, judger=first.judger, auto_step_on_poll=False
        )
    assert second.flow is not first.flow and second.judger is not first.judger
    assert second.get_flow_snapshot("I", "L") == old
    assert second.poll_events() == []
    second.process_frame(Frame(100_001))
    assert second.flow.pedestrian_count == 0
    assert first.get_flow_snapshot("I", "L") == old
    second.detector = MockDetector([PERSON, RIDER])
    second.process_frame(Frame(100_002))
    second.process_frame(Frame(100_003))
    assert len(second.poll_events()) == 1
    assert not first.process_frame(Frame(100_004))
    assert second.flow.last_update_ms == 100_003


@pytest.mark.parametrize("name", ["flow", "judger", "tracker"])
def test_runtime_none_is_rejected_and_preserves_previous_component(name):
    service = _service()
    previous = getattr(service, name)
    with pytest.raises(TypeError):
        setattr(service, name, None)
    assert getattr(service, name) is previous


def test_reassigning_own_components_preserves_dedup_and_injected_window():
    flow = FlowAggregator(SCENE)
    judger = EventJudger(SCENE, dedup_window_ms=100)
    first = _service(flow=flow, judger=judger)
    first.process_frame(Frame(99_967))
    assert len(first.process_frame(Frame(100_000))) == 1
    first.flow = flow
    first.judger = judger
    assert first.flow is flow and first.judger is judger
    assert not first.process_frame(Frame(100_010))

    second = _service(flow=flow, judger=judger)
    assert not second.process_frame(Frame(100_011))
    assert len(second.process_frame(Frame(100_012))) == 1
    assert not second.process_frame(Frame(100_111))
    assert len(second.process_frame(Frame(100_112))) == 1
    assert len(first.process_frame(Frame(100_113))) == 1


def test_tracker_binding_checked_on_assignment_and_site_trimmed_even_on_degradation(monkeypatch):
    class External:
        def __init__(self):
            self.update = SimpleTracker().update

    monkeypatch.setattr("perception.pipeline.time.time", lambda: 100)
    external = External()
    original = _service(tracker=external)
    service = _service(replace(SCENE, source_site_id=" B "))
    previous = service.tracker
    assert service.bound_site_id == "B"
    assert service.get_flow_snapshot("I", "L").source_site_id == "B"
    service.process_frame(Frame(100_000))
    with pytest.raises(ValueError, match="跟踪器"):
        service.tracker = external
    assert service.tracker is previous and original.tracker is external
    snapshot = service.get_flow_snapshot("I", "L")
    assert (snapshot.source_site_id, snapshot.timestamp_ms) == ("B", 100_000)
    service.tracker = External()
    service.process_frame(Frame(100_001))


def test_aggregator_ignores_older_counts_and_obstruction_clear_frames():
    zone = ZoneConfig("lane", ((0, 0), (100, 0), (100, 100), (0, 100)), "obstruction_zone")
    flow = FlowAggregator(replace(SCENE, zones=(zone,)))
    flow.update([Detection("cone", PERSON.bbox, 0.99)], [], 99_999)
    flow.update([PERSON], [], 100_000)
    old = flow.snapshot("I", "L")
    assert old.obstruction_detected and old.pedestrian_count == 1
    flow.update([], [], 99_950)
    assert flow.snapshot("I", "L") == old
    flow.update([], [], 100_001)
    assert (flow.last_update_ms, flow.pedestrian_count) == (100_001, 0)
    assert flow.obstruction_detected
    flow.update([], [], 100_002)
    assert not flow.obstruction_detected


def test_aggregator_rechecks_time_after_concurrent_counting(monkeypatch):
    started, release = threading.Event(), threading.Event()
    flow = FlowAggregator(SCENE)

    def block_older_box(box):
        if box == RIDER.bbox:
            started.set()
            assert release.wait(5)
        return bbox_center(box)

    monkeypatch.setattr("perception.flow.bbox_center", block_older_box)
    with ThreadPoolExecutor(max_workers=2) as pool:
        old = pool.submit(flow.update, [RIDER], [], 99_950)
        try:
            assert started.wait(3)
            pool.submit(flow.update, [PERSON], [], 100_000).result(timeout=3)
        finally:
            release.set()
        old.result(timeout=3)
    assert (flow.last_update_ms, flow.pedestrian_count) == (100_000, 1)


def test_older_success_does_not_clear_newer_failure_or_publish_its_events(monkeypatch):
    monkeypatch.setattr("perception.pipeline.time.time", lambda: 101)

    def detect(frame):
        if frame.timestamp_ms == 100_000:
            raise RuntimeError("latest detector error")
        return [RIDER]

    service = PerceptionService(SCENE, detector=MockDetector(fn=detect), auto_step_on_poll=False)
    service.process_frame(Frame(99_900))
    with pytest.raises(RuntimeError, match="latest detector error"):
        service.process_frame(Frame(100_000))
    assert service.process_frame(Frame(99_950)) == []
    assert service.poll_events() == []
    assert service.flow.last_update_ms == 99_900
    bad = service.get_flow_snapshot("I", "L")
    assert (bad.timestamp_ms, bad.source_site_id) == (0, "A")
    assert len(service.process_frame(Frame(100_001))) == 1
    assert service.get_flow_snapshot("I", "L").timestamp_ms == 100_001


@pytest.mark.parametrize("fail_old", [False, True])
def test_late_detection_cannot_rewind_tracking_queue_or_health(monkeypatch, fail_old):
    started, release = threading.Event(), threading.Event()

    def detect(frame):
        if frame.timestamp_ms == 99_950:
            started.set()
            assert release.wait(5)
            if fail_old:
                raise RuntimeError("old detector error")
            return [RIDER]
        return [PERSON]

    monkeypatch.setattr("perception.pipeline.time.time", lambda: 100)
    service = PerceptionService(SCENE, detector=MockDetector(fn=detect), auto_step_on_poll=False)
    with ThreadPoolExecutor(max_workers=2) as pool:
        late = pool.submit(service.process_frame, Frame(99_950))
        try:
            assert started.wait(3)
            assert pool.submit(service.process_frame, Frame(100_000)).result(timeout=3) == []
        finally:
            release.set()
        if fail_old:
            with pytest.raises(RuntimeError, match="old detector error"):
                late.result(timeout=3)
        else:
            assert late.result(timeout=3) == []
    snapshot = service.get_flow_snapshot("I", "L")
    assert (snapshot.timestamp_ms, snapshot.pedestrian_count) == (100_000, 1)
    assert [(s.label, s.last_seen_ms) for s in service.tracker.tracks.values()] == [
        ("person", 100_000)
    ]
    assert service.poll_events() == []
    service.flow = FlowAggregator(SCENE)
    service.judger = EventJudger(SCENE)
    assert service.process_frame(Frame(99_999)) == []
    assert service.flow.last_update_ms == 0

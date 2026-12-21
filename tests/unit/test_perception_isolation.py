"""感知阈值、运行期组件装配和乱序帧的离线回归。"""

import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import pytest
import yaml

from perception import (
    Detection,
    Frame,
    LaneConfig,
    MockDetector,
    MockFrameSource,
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
    def clock():
        return 100_000

    source = _service(clock_ms_fn=clock)
    source.process_frame(Frame(99_967))
    source.process_frame(Frame(100_000))
    destination = _service(replace(SCENE, **change), clock_ms_fn=clock)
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


@pytest.mark.parametrize("failure", [None, RuntimeError("camera read failed")])
@pytest.mark.parametrize("fail_inflight", [False, True])
def test_capture_failure_discards_inflight_frame_and_allows_recovery(
    monkeypatch, failure, fail_inflight
):
    entered, release = threading.Event(), threading.Event()
    source = MockFrameSource()

    def read_frame():
        if failure is not None:
            raise failure
        return None

    def detect(frame):
        if frame.timestamp_ms == 100_000:
            entered.set()
            assert release.wait(5)
            if fail_inflight:
                raise RuntimeError("late detector error")
            return [RIDER]
        return [PERSON, RIDER]

    monkeypatch.setattr(source, "next_frame", read_frame)
    monkeypatch.setattr("perception.pipeline.time.time", lambda: 101)
    service = PerceptionService(
        SCENE, source=source, detector=MockDetector(fn=detect), auto_step_on_poll=False
    )
    service.process_frame(Frame(99_900))
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(service.process_frame, Frame(100_000))
        try:
            assert entered.wait(3)
            if failure is None:
                assert service.process_frame() == []
            else:
                with pytest.raises(RuntimeError, match="camera read failed") as error:
                    service.process_frame()
                assert error.value is failure
            assert service.get_flow_snapshot("I", "L").timestamp_ms == 0
        finally:
            release.set()
        if fail_inflight:
            with pytest.raises(RuntimeError, match="late detector error"):
                pending.result(timeout=3)
        else:
            assert pending.result(timeout=3) == []
    snapshot = service.get_flow_snapshot("I", "L")
    assert (snapshot.timestamp_ms, snapshot.source_site_id) == (0, "A")
    assert service.flow.last_update_ms == 99_900
    assert {track.last_seen_ms for track in service.tracker.tracks.values()} == {99_900}
    assert service.poll_events() == []

    with monkeypatch.context() as patch:
        patch.setattr(source, "next_frame", lambda: Frame(99_950))
        assert len(service.process_frame()) == 1
    snapshot = service.get_flow_snapshot("I", "L")
    assert (snapshot.timestamp_ms, snapshot.pedestrian_count) == (99_950, 1)


@pytest.mark.parametrize("read_error", [False, True])
def test_replayed_last_frame_after_capture_failure_cannot_restore_snapshot(monkeypatch, read_error):
    original = Frame(100_000)
    frames = iter([original, None, original, Frame(100_001)])
    source = MockFrameSource()

    def read():
        frame = next(frames)
        if frame is None and read_error:
            raise OSError("capture failed")
        return frame

    monkeypatch.setattr(source, "next_frame", read)
    monkeypatch.setattr("perception.pipeline.time.time", lambda: 101)
    service = PerceptionService(
        SCENE, source=source, detector=MockDetector([PERSON]), auto_step_on_poll=False
    )

    def snapshot():
        value = service.get_flow_snapshot("I", "L")
        return value.timestamp_ms, value.pedestrian_count, value.source_site_id

    service.process_frame()
    assert snapshot() == (100_000, 1, "A")
    if read_error:
        with pytest.raises(OSError, match="capture failed"):
            service.process_frame()
    else:
        assert service.process_frame() == []
    assert snapshot() == (0, 0, "A")
    assert service.process_frame() == []
    assert snapshot() == (0, 0, "A")
    assert next(iter(service.tracker.tracks.values())).observation_count == 1
    service.process_frame()
    assert snapshot() == (100_001, 1, "A")


@pytest.mark.parametrize("timestamp", ["bad", True, 100_001.0])
def test_invalid_timestamp_is_reported_before_detection_and_degrades(timestamp, monkeypatch):
    seen = []

    def detect(frame):
        seen.append(frame.timestamp_ms)
        if frame.timestamp_ms != 100_000:
            raise RuntimeError("detector must not see invalid timestamp")
        return [PERSON]

    monkeypatch.setattr("perception.pipeline.time.time", lambda: 100)
    service = PerceptionService(SCENE, detector=MockDetector(fn=detect), auto_step_on_poll=False)
    service.process_frame(Frame(100_000))
    assert service.get_flow_snapshot("I", "L").timestamp_ms == 100_000
    with pytest.raises(TypeError, match="timestamp_ms"):
        service.process_frame(Frame(timestamp))
    assert seen == [100_000]
    assert service.flow.last_update_ms == 100_000
    snapshot = service.get_flow_snapshot("I", "L")
    assert (snapshot.timestamp_ms, snapshot.source_site_id) == (0, "A")


@pytest.mark.parametrize("section", ["site", "perception"])
@pytest.mark.parametrize("value", ["A", [], False, None])
def test_scene_config_rejects_non_mapping_sections(section, value, tmp_path):
    raw = {section: value}
    path = tmp_path / "scene.yaml"
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    with pytest.raises(ValueError, match=section):
        SceneConfig.from_dict(raw)
    with pytest.raises(ValueError, match=section):
        load_scene_config(path)


@pytest.mark.parametrize(
    "site,display,source",
    [({"site_id": None}, "unnamed_scene", ""), ({"site_id": " A "}, "A", "A")],
)
def test_default_scene_name_uses_a_valid_site_or_falls_back(site, display, source):
    scene = SceneConfig.from_dict({"site": site})
    assert (scene.scene_id, scene.source_site_id) == (display, source)
    explicit = SceneConfig.from_dict({"site": site, "scene_id": "preview"})
    assert (explicit.scene_id, explicit.source_site_id) == ("preview", source)


@pytest.mark.parametrize("value", [True, False, 1.5, 2.0, "6", -1, float("inf")])
def test_lane_capacity_rejects_invalid_values_at_all_entry_points(value, tmp_path):
    polygon = [(0, 0), (10, 0), (10, 10), (0, 10)]
    lane = {"roi_id": "lane", "polygon": polygon, "max_vehicles": value}
    raw = {"perception": {"lanes": [lane]}}
    path = tmp_path / "scene.yaml"
    path.write_text(yaml.safe_dump(raw), encoding="utf-8")
    with pytest.raises(ValueError, match="max_vehicles"):
        LaneConfig(roi_id="lane", polygon=tuple(polygon), max_vehicles=value)
    with pytest.raises(ValueError, match="max_vehicles"):
        SceneConfig.from_dict(raw)
    with pytest.raises(ValueError, match="max_vehicles"):
        load_scene_config(path)


def test_lane_capacity_preserves_default_and_nonnegative_integers():
    lane = {"roi_id": "lane", "polygon": [(0, 0), (10, 0), (10, 10), (0, 10)]}
    assert SceneConfig.from_dict({"lanes": [lane]}).lanes[0].max_vehicles == 8
    for value in (0, 6):
        raw = {"perception": {"lanes": [{**lane, "max_vehicles": value}]}}
        assert SceneConfig.from_dict(raw).lanes[0].max_vehicles == value


@pytest.mark.parametrize("bad_component", ["tracker", "flow", "judger"])
def test_failed_constructor_does_not_claim_valid_components(bad_component):
    class ExternalTracker:
        def update(self, detections, now_ms):
            return []

    flow = FlowAggregator(SCENE)
    judger = EventJudger(SCENE)
    tracker = ExternalTracker()
    components = {"flow": flow, "judger": judger, "tracker": tracker}
    with pytest.raises(TypeError):
        _service(**{**components, bad_component: object()})

    other_scene = replace(SCENE, source_site_id="B")
    assert _service(other_scene, tracker=tracker).tracker is tracker
    service = _service(flow=flow, judger=judger)
    assert service.flow is flow
    assert service.judger is judger

"""P2-5：受控接替时刻，独立核对原宣传工时。提醒本身不计入宣传任务。"""

from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from contracts.models import EventType, LampPhase, VisionEvent
from orchestrator import MissionOrchestrator, load_approved_actions, load_site_config
from tests.fakes.in_memory_ports import (
    FakeAudioPort,
    FakeAuditLogPort,
    FakeMotionPort,
    FakeNavPort,
    FakePerceptionPort,
    FakeSafetyPort,
    FakeSignalSourcePort,
)
from tests.scenarios.helpers import APPROVED_ACTIONS_YAML, SITE_1F_RAMP, SITE_8F_HALL


class PublicityRun:
    def __init__(self, site):
        self.now = 0
        self.motion = FakeMotionPort()
        self.audio = FakeAudioPort()
        self.signal = FakeSignalSourcePort()
        self.perception = FakePerceptionPort()
        self.audit = FakeAuditLogPort(online=True)
        self.orch = MissionOrchestrator(
            config=load_site_config(site),
            approved_actions=load_approved_actions(APPROVED_ACTIONS_YAML),
            motion_port=self.motion,
            audio_port=self.audio,
            nav_port=FakeNavPort(),
            safety_port=FakeSafetyPort(),
            signal_port=self.signal,
            perception_port=self.perception,
            audit_port=self.audit,
            clock_ms_fn=lambda: self.now,
        )
        assert self.orch.run_self_check(0, "qa").passed

    def start(self, ts):
        self.now = ts
        self.signal.lamp.timestamp_ms = ts
        assert self.orch.handle_traffic_publicity_step(ts).executed
        assert self.motion.played[-1][1] == 6000

    def remind(self, ts):
        self.now = ts
        event = VisionEvent(
            event_type=EventType.NO_HELMET,
            zone_id="z1",
            track_id=f"T{ts}",
            confidence=0.95,
            timestamp_ms=ts,
        )
        self.perception.events.append(event)
        assert self.orch.handle_vision_events(ts) == [event]
        return self.audit.order[-1].metadata

    def stop(self, ts):
        self.now = ts
        self.orch.stop_current_execution("qa", ts)
        assert self.audit.order[-1].result == "STOPPED"
        metrics = self.orch.get_runtime_snapshot()["metrics"]
        return metrics["worken_active_ms"], metrics["unknown_duration_ms"]


@pytest.mark.parametrize(
    "motion,audio", [(True, True), (True, False), (False, True), (False, False)]
)
def test_reminder_replaces_only_accepted_channels(motion, audio):
    run = PublicityRun(SITE_1F_RAMP)
    run.start(10000)
    run.motion.healthy, run.audio.healthy = motion, audio
    receipt = run.remind(11000)
    assert receipt["motion_triggered"] is motion
    assert receipt["audio_triggered"] is audio
    run.motion.healthy = run.audio.healthy = True
    result = run.stop(14000)
    # 成功替换任一通道后原同步宣传不再完整。双拒绝时原宣传仍持续至停止。
    expected = (1000, 0) if motion or audio else (4000, 0)
    assert run.stop(15000) == result, "重复停止不得重复扣减"
    assert result == expected


def test_reminder_before_prior_receipt_is_unknown(monkeypatch):
    run = PublicityRun(SITE_1F_RAMP)
    play = run.motion.play_motion

    def delayed(*args, **kwargs):
        accepted = play(*args, **kwargs)
        run.now = 11000
        return accepted

    with monkeypatch.context() as patch:
        patch.setattr(run.motion, "play_motion", delayed)
        run.start(10000)
    receipt = run.remind(10500)
    assert receipt["motion_triggered"] and receipt["audio_triggered"]
    assert run.stop(15000) == (0, 6000)
    assert run.stop(16000) == (0, 6000)


def test_uncertain_replacement_is_not_known_worken(monkeypatch):
    run = PublicityRun(SITE_1F_RAMP)
    run.start(10000)
    play = run.motion.play_motion

    def reset_clock(*args, **kwargs):
        accepted = play(*args, **kwargs)
        run.now = 9000  # 受理时已回拨，不能把 11000 请求时刻当作接替时刻。
        return accepted

    monkeypatch.setattr(run.motion, "play_motion", reset_clock)
    receipt = run.remind(11000)
    assert receipt["motion_triggered"] and receipt["audio_triggered"]
    result = run.stop(14000)
    assert run.stop(15000) == result
    assert result == (0, 6000), "无法确认旧宣传的接替边界，应单列为未知计划时长"


def test_stop_while_reminder_motion_is_pending(monkeypatch):
    run = PublicityRun(SITE_1F_RAMP)
    run.start(10000)
    entered, release = Event(), Event()
    play = run.motion.play_motion

    def delayed(*args, **kwargs):
        entered.set()
        if not release.wait(5):
            raise TimeoutError("提醒未释放")
        return play(*args, **kwargs)

    monkeypatch.setattr(run.motion, "play_motion", delayed)
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(run.remind, 11000)
        try:
            assert entered.wait(3)
            before = run.stop(12000)
        finally:
            release.set()
        with pytest.raises(RuntimeError):
            future.result(timeout=5)
    assert before == (2000, 0)
    assert run.stop(14000) == before
    assert len(run.audio.media_calls) == 1, "抢占后不得再发提醒音频"
    assert not run.orch.get_runtime_snapshot()["stop_unconfirmed_reason"]


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
def test_virtual_eight_hours_of_repeated_handover(site):
    run = PublicityRun(site)
    cumulative = []
    for start in range(0, 28_800_000, 10_000):
        run.start(start)
        if start % 20_000 == 0:
            receipt = run.remind(start + 1000)
            assert receipt["motion_triggered"] and receipt["audio_triggered"]
        result = run.stop(start + 4000)
        if (start + 10_000) % 3_600_000 == 0:
            cumulative.append(result)
    # 每小时 180 笔在 1 秒接替，另 180 笔在 4 秒手停，已确认工时合计 900 秒。
    assert run.stop(28_800_000) == cumulative[-1]
    assert run.orch.metrics.snapshot().total_executions == 2880
    assert run.audit.pending_count() == 0
    expected = [(hour * 900_000, 0) for hour in range(1, 9)]
    assert cumulative == expected, f"每小时累计（有效、未知）ms={cumulative}"


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
@pytest.mark.parametrize("remind", [False, True], ids=["uninterrupted", "replaced"])
def test_green_partial_after_reminder_does_not_resettle_red(site, remind):
    run = PublicityRun(site)
    run.start(10000)
    if remind:
        receipt = run.remind(11000)
        assert receipt["motion_triggered"] and receipt["audio_triggered"]
    run.signal.lamp.phase = LampPhase.GREEN
    run.signal.lamp.timestamp_ms = run.now = 12000
    run.motion.healthy = False
    assert not run.orch.handle_traffic_publicity_step(run.now).executed
    entry = run.audit.order[-1]
    assert entry.result == "PARTIAL"
    assert not entry.metadata["motion_accepted"] and entry.metadata["audio_accepted"]
    cleanup = "phase_switch_cleanup" in entry.metadata
    if not remind:
        assert entry.metadata.get("phase_switch_cleanup_ok") is True
    metrics = run.orch.get_runtime_snapshot()["metrics"]
    actual = (cleanup, metrics["worken_active_ms"], metrics["unknown_duration_ms"])
    run.motion.healthy = True
    settled = run.stop(13000)
    assert run.stop(14000) == settled == actual[1:]
    # 允许新请求自身的保护性停止。只有未被接替的红灯宣传才有跨相位清理。
    assert actual == (not remind, 1000 if remind else 2000, 0), actual

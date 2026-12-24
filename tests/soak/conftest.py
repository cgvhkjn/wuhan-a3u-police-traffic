"""压测专用的模拟时钟，按需启用。"""

import pytest

from orchestrator import MissionOrchestrator


@pytest.fixture
def cycle_clock(monkeypatch):
    # 同一周期的初读、提交前复查共享巡检时刻，读信号本身不能推进时间。
    tick = None
    poll = MissionOrchestrator.poll_safety_monitors

    def record_tick(self, now_ms):
        nonlocal tick
        tick = now_ms
        return poll(self, now_ms=now_ms)

    monkeypatch.setattr(MissionOrchestrator, "poll_safety_monitors", record_tick)
    return lambda: tick

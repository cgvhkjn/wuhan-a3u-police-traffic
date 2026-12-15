"""1F/8F 内存端口：宣传占用从受理开始，不从请求开始。"""

from dataclasses import replace

import pytest

from tests.fakes.in_memory_ports import FakeAuditLogPort, FakeMotionPort
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL
from tests.soak.soak_runner import (
    SoakConfig,
    _TrackingSyncExecutor,
    evaluate_soak_acceptance,
    run_soak_test,
)


@pytest.fixture(params=[SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
def config(request):
    return SoakConfig(
        site_config_path=request.param,
        duration_sec=32,
        step_interval_sec=10.0,
        inject_planned_faults=False,
        inject_manual_interventions=False,
        track_memory=False,
    )


def _inject_receipt(monkeypatch, **fields):
    original = _TrackingSyncExecutor.execute_unit

    def delayed(self, *args, **kwargs):
        return replace(original(self, *args, **kwargs), **fields)

    monkeypatch.setattr(_TrackingSyncExecutor, "execute_unit", delayed)


@pytest.mark.parametrize(
    "delay_ms,expected",
    [(5_000, [10, 30]), (4_000, [10, 20, 30]), (4_000.1, [10, 30])],
)
def test_dispatch_waits_for_full_duration_after_acceptance(config, monkeypatch, delay_ms, expected):
    # 10s 请求、15s 受理的 6s 动作在 20s 仍占用；恰好 20s 结束则允许复用。
    _inject_receipt(monkeypatch, dispatch_delay_ms=delay_ms)
    audit = FakeAuditLogPort()
    motion = FakeMotionPort()
    summary = run_soak_test(config, ports={"audit": audit, "motion": motion})
    requests = [e.timestamp_ms for e in audit.order if e.category == "traffic_publicity"]
    assert requests == [1_000_000 + sec * 1_000 for sec in expected]
    assert len(motion.played) == len(expected) == summary.total_executions
    assert not evaluate_soak_acceptance(summary)


@pytest.mark.parametrize(
    "fields",
    [{"motion_accepted": False}, {"audio_accepted": False}, {"clock_backwards": True}],
)
def test_partial_or_uncertain_execution_retains_guard(config, monkeypatch, fields):
    _inject_receipt(monkeypatch, dispatch_delay_ms=750, **fields)
    summary = run_soak_test(replace(config, duration_sec=18, step_interval_sec=6.0))
    # 第 6s 请求，12.750s 才释放；12s 不能再发，18s 可以。
    assert summary.total_executions == 2
    assert summary.unknown_duration_ms == (12_000 if fields.get("clock_backwards") else 0)
    assert evaluate_soak_acceptance(summary)


@pytest.mark.parametrize("delay", [-1, float("nan"), float("inf")])
def test_invalid_receipt_timing_prevents_blind_retry(config, monkeypatch, delay):
    _inject_receipt(monkeypatch, dispatch_delay_ms=delay)
    motion = FakeMotionPort()
    summary = run_soak_test(config, ports={"motion": motion})
    assert len(motion.played) == 1
    assert summary.unexpected_failures and evaluate_soak_acceptance(summary)


def test_realtime_uses_same_clock_at_return(config, monkeypatch):
    # 执行器只测量自身耗时，压测循环还须覆盖受理前信号读取等等待。
    _inject_receipt(monkeypatch, dispatch_delay_ms=0)
    elapsed = 0.0
    requests = []

    def advance(seconds):
        nonlocal elapsed
        elapsed += seconds

    class SlowMotion(FakeMotionPort):
        def play_motion(self, *args, **kwargs):
            requests.append(elapsed)
            advance(5.0)
            return super().play_motion(*args, **kwargs)

    run_soak_test(
        replace(config, realtime=True, duration_sec=40),
        ports={"motion": SlowMotion()},
        sleep_fn=advance,
        monotonic_fn=lambda: elapsed,
        wall_time_fn=lambda: 1_000.0 + elapsed,
    )
    assert requests == [10.0, 30.0]

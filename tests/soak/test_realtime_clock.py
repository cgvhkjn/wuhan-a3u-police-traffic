"""1F/8F 实时路径：内存端口与可控时钟，不接设备、不实际等待。"""

from dataclasses import replace
from types import SimpleNamespace

import pytest

from adapters import A3USafetyAdapter, AimDKRpcClient
from contracts import EmergencyState, models
from orchestrator import MissionOrchestrator
from tests.fakes.in_memory_ports import FakeAuditLogPort, FakeSafetyPort
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL
from tests.soak.soak_runner import (
    SoakConfig,
    _ObservedSafety,
    evaluate_soak_acceptance,
    run_soak_test,
)
from tests.soak.test_alarm_clock import AlarmSource

EPOCH = 1_765_400_000


@pytest.fixture(params=[SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
def config(request):
    return SoakConfig(
        site_config_path=request.param,
        duration_sec=3600,
        realtime=True,
        inject_planned_faults=False,
        inject_manual_interventions=False,
        track_memory=False,
    )


def _replay(config, *, wall_shift=0, adjust_sleep=None, ports=None):
    elapsed = 0.0

    def sleep(sec):
        nonlocal elapsed
        elapsed += adjust_sleep(elapsed, sec) if adjust_sleep else sec

    return run_soak_test(
        config,
        ports=ports,
        sleep_fn=sleep,
        monotonic_fn=lambda: elapsed,
        wall_time_fn=lambda: EPOCH + elapsed + (wall_shift if elapsed >= 30 else 0),
    )


def test_hourly_control_and_independent_coverage_gates(config):
    safety = FakeSafetyPort()
    summary = _replay(config, ports={"safety": safety})
    assert summary.actual_monotonic_elapsed_sec == 3600
    assert summary.startup_safety_reads > 0
    assert summary.safety_polls_executed == safety.poll_calls
    assert safety.poll_calls - summary.startup_safety_reads == 360
    assert summary.monitored_cycles == summary.completed_cycles == 360
    assert summary.expected_executions == summary.total_executions == 360
    assert summary.availability_ratio == 1.0
    assert not evaluate_soak_acceptance(summary)
    for changed in (
        {"monitored_cycles": 2}, {"total_executions": 2}, {"safety_polls_executed": 3},
        {"safety_polls_executed": summary.safety_polls_executed - 1},
        {"actual_monotonic_elapsed_sec": 3599}, {"skipped_catchup_cycles": 1},
    ):
        assert evaluate_soak_acceptance(replace(summary, **changed))


def test_wall_rollback_stops_before_third_workload(config):
    # c54c6ae 的同一序列仍报告 360 周期、100% 可用，实际只跑过两次。
    summary = _replay(config, wall_shift=-3600)
    assert summary.run_status == "aborted" and "墙钟回拨" in summary.abort_reason
    assert summary.shutdown_status["attempted"]
    assert summary.actual_monotonic_elapsed_sec == 30
    assert summary.wall_start_ms == EPOCH * 1000
    assert summary.wall_last_ms == (EPOCH + 30 - 3600) * 1000
    assert summary.monitored_cycles == summary.completed_cycles == summary.total_executions == 2
    assert summary.availability_ratio < 0.01
    assert "monitored_cycles=2/360" in evaluate_soak_acceptance(summary)


def test_small_wall_adjustment_does_not_shift_minimum_poll_interval(config):
    audit = FakeAuditLogPort()
    summary = _replay(
        replace(config, duration_sec=45, step_interval_sec=5.0),
        wall_shift=-0.1,
        ports={"audit": audit},
    )
    assert summary.monitored_cycles == 9
    assert summary.wall_last_ms == (EPOCH + 45) * 1000 - 100
    assert [e.timestamp_ms for e in audit.order if e.category == "traffic_publicity"] == [
        (EPOCH + t) * 1000 for t in (5, 15, 25, 35, 45)
    ]
    assert not evaluate_soak_acceptance(summary)


@pytest.mark.parametrize("miss", ["early", "late", "tail"])
def test_unobserved_intervals_are_not_counted_as_completed(config, miss):
    def delay(elapsed, seconds):
        if miss == "tail" and seconds == 1:
            return 0
        if elapsed == 20 and miss != "tail":
            return 0 if miss == "early" else seconds + 10
        return seconds

    summary = _replay(replace(config, duration_sec=31), adjust_sleep=delay)
    assert summary.run_status == "aborted" and summary.shutdown_status["attempted"]
    assert summary.simulated_elapsed_sec == (30 if miss == "tail" else 20)
    assert summary.skipped_catchup_cycles == int(miss == "late")
    assert evaluate_soak_acceptance(summary)


def test_skipped_poll_is_not_masked_by_self_check(config, monkeypatch):
    poll = MissionOrchestrator.poll_safety_monitors

    def skip_third(self, now_ms):
        if now_ms == (EPOCH + 30) * 1000:
            return False
        return poll(self, now_ms)

    monkeypatch.setattr(MissionOrchestrator, "poll_safety_monitors", skip_third)
    safety = FakeSafetyPort()
    summary = _replay(replace(config, duration_sec=30), ports={"safety": safety})
    assert summary.startup_safety_reads > 0
    assert summary.safety_polls_executed == safety.poll_calls
    assert safety.poll_calls - summary.startup_safety_reads == 2
    assert summary.monitored_cycles == summary.total_executions == 2
    assert summary.run_status == "aborted"
    assert summary.shutdown_status["attempted"] and summary.shutdown_status["all_stopped"]
    assert "monitored_cycles=2/3" in evaluate_soak_acceptance(summary)


def test_adapter_poll_coverage_matches_hds_reads(config):
    source = AlarmSource()
    safety = A3USafetyAdapter(
        rpc_client=AimDKRpcClient(transport=source.send), monotonic_fn=lambda: source.elapsed
    )

    def advance(elapsed, seconds):
        source.elapsed = elapsed + seconds
        return seconds

    summary = _replay(
        replace(config, duration_sec=30), ports={"safety": safety}, adjust_sleep=advance
    )
    assert not source.unexpected
    assert source.reads == [(0, False), (10, False), (20, False), (30, False)]
    assert summary.safety_polls_executed - summary.startup_safety_reads == 3
    assert summary.monitored_cycles == summary.completed_cycles == summary.total_executions == 3
    assert not evaluate_soak_acceptance(summary)


def test_snapshot_coverage_requires_a_new_healthy_sequence():
    def snapshot(seq, healthy=True):
        cls = getattr(models, "SafetySnapshot", SimpleNamespace)
        return cls(snapshot_seq=seq, healthy=healthy, emergency_state=EmergencyState())

    samples = [snapshot(3), snapshot(3), snapshot(2), snapshot(4, False), snapshot(5), snapshot(6)]
    responses = iter(samples)
    port = SimpleNamespace(get_safety_snapshot=lambda: next(responses))
    observed = _ObservedSafety(port)
    for sample, expected in zip(samples, (1, 1, 1, 1, 1, 2), strict=True):
        if sample.snapshot_seq == 5:
            # ROS 帧让缓存版本从 4 升到 5，限频返回该缓存仍不能计入巡检。
            port.peek_safety_snapshot = lambda: snapshot(5)
        assert observed.get_safety_snapshot() is sample
        assert observed.state_reads == observed.alert_reads == expected
    assert not hasattr(_ObservedSafety(FakeSafetyPort()), "get_safety_snapshot")

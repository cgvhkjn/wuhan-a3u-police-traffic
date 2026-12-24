"""两站压测边界。测试只使用虚拟时钟与内存端口。"""

from dataclasses import replace

import pytest

from contracts import LampPhase, SignalLampState
from tests.fakes.in_memory_ports import FakeAuditLogPort, FakeNavPort, FakeQueueCallPort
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
        duration_sec=10,
        snapshot_interval_sec=10,
        inject_planned_faults=False,
        inject_manual_interventions=False,
        track_memory=False,
    )


def test_window_end_dispatch_has_no_confirmed_work(config):
    summary = run_soak_test(config)
    assert summary.total_executions == 1
    assert summary.worken_active_ms == 0
    assert summary.unknown_duration_ms == 0
    assert "worken_active_ms=0" in evaluate_soak_acceptance(summary)


@pytest.mark.parametrize("backwards", [False, True])
def test_tail_counts_only_confirmed_overlap(config, monkeypatch, backwards):
    original = _TrackingSyncExecutor.execute_unit

    def delayed(self, *args, **kwargs):
        receipt = original(self, *args, **kwargs)
        return replace(receipt, dispatch_delay_ms=750, clock_backwards=backwards)

    monkeypatch.setattr(_TrackingSyncExecutor, "execute_unit", delayed)
    summary = run_soak_test(replace(config, duration_sec=22))
    # 10.750s 受理第一笔，20.750s 受理第二笔，尾段只剩 1.250s。
    assert summary.worken_active_ms == (0 if backwards else 7250)
    assert [p["worken_active_ms"] for p in summary.periodic_snapshots] == (
        [0, 0] if backwards else [0, 6000]
    )
    assert summary.unknown_duration_ms == (12000 if backwards else 0)
    assert bool(evaluate_soak_acceptance(summary)) == backwards


@pytest.mark.parametrize("outcome", ["refused", "timeout", "invalid"])
def test_patrol_unconfirmed_cancel_prevents_rotation(config, outcome):
    class NoCancel(FakeNavPort):
        def cancel_task(self, task_id):
            if outcome == "timeout":
                raise TimeoutError("no receipt")
            return "UNCONFIRMED" if outcome == "invalid" else False

    nav = NoCancel()
    summary = run_soak_test(replace(config, duration_sec=900), ports={"nav": nav})
    assert nav.counter == 101
    assert list(nav.active_tasks) == ["101"]
    status = summary.shutdown_status
    assert status["attempted"] and not status["all_stopped"]
    assert status["channels"]["nav"] == "failed"
    assert status["pending_nav_task_ids"] == ["101"]
    assert summary.nav_cleanup_failures and evaluate_soak_acceptance(summary)


def test_patrol_late_confirmation_does_not_erase_failed_rotation(config):
    class LateCancel(FakeNavPort):
        attempts = 0

        def cancel_task(self, task_id):
            self.attempts += 1
            return self.attempts > 1 and super().cancel_task(task_id)

    nav = LateCancel()
    summary = run_soak_test(replace(config, duration_sec=900), ports={"nav": nav})
    assert nav.attempts == 2 and nav.counter == 101 and not nav.active_tasks
    assert summary.shutdown_status["all_stopped"]
    assert summary.shutdown_status["pending_nav_task_ids"] == []
    assert "nav_cleanup_failures=1" in evaluate_soak_acceptance(summary)


@pytest.mark.parametrize("ticket,window", [("OLD", "W01"), ("S0018", "W02"), ("S0018", "W01")])
def test_old_ticket_is_not_the_scheduled_call(config, ticket, window):
    queue = FakeQueueCallPort()
    queue.submit_manual_call(ticket, window, "staff", 1_000_000)
    summary = run_soak_test(replace(config, duration_sec=180), ports={"queue": queue})
    assert queue.fetch_next_call().ticket_no == "S0018"
    assert summary.missing_queue_calls == summary.expected_queue_calls == 1
    assert "missing_queue_calls=1/1" in evaluate_soak_acceptance(summary)


@pytest.mark.parametrize("field,value", [("trace_id", "old_trace"), ("summary", "叫号 B100 -> 1")])
def test_queue_receipt_must_match_current_audio(config, field, value):
    class WrongReceipt(FakeAuditLogPort):
        def append_event(self, entry):
            if entry.category == "queue_call":
                setattr(entry, field, value)
            return super().append_event(entry)

    summary = run_soak_test(replace(config, duration_sec=180), ports={"audit": WrongReceipt()})
    assert summary.missing_queue_calls == 1
    assert evaluate_soak_acceptance(summary)


def test_virtual_reminder_follows_publicity_receipt(config):
    """第 30 轮注入 220 ms 偏斜，提醒必须在宣传受理之后，不能吞掉工时。"""
    audit = FakeAuditLogPort()
    summary = run_soak_test(replace(config, duration_sec=310), ports={"audit": audit})
    assert summary.completed_cycles == 31 and summary.unexpected_failures == 0
    assert summary.sync_skew_samples == 31
    publicity = [e for e in audit.order if e.category == "traffic_publicity"]
    (reminder,) = [e for e in audit.order if e.category == "vision_event"]
    assert reminder.metadata["motion_triggered"] and reminder.metadata["audio_triggered"]
    skew = publicity[29].metadata["start_skew_ms"]
    assert skew == 220
    assert publicity[29].timestamp_ms + skew <= reminder.timestamp_ms < publicity[30].timestamp_ms
    (timing,) = [e for e in audit.order if e.category == "traffic_timing_recommendation"]
    assert reminder.timestamp_ms < timing.timestamp_ms < publicity[30].timestamp_ms
    assert summary.unknown_duration_ms == 0
    assert not evaluate_soak_acceptance(summary)


def test_missing_planned_faults_reject_acceptance(config, cycle_clock):
    class ReadOnlySignal:
        def get_latest_lamp_state(self):
            return SignalLampState(phase=LampPhase.RED, timestamp_ms=cycle_clock() - 100)

    config = replace(config, duration_sec=3600, inject_planned_faults=True)
    summary = run_soak_test(config, ports={"signal": ReadOnlySignal()})
    assert summary.fault_count == 0 and summary.unsupported_fault_injections == 2
    assert "unsupported_fault_injections=2" in evaluate_soak_acceptance(summary)
    assert summary.unexpected_failures == 0
    normal = run_soak_test(config)
    assert normal.unknown_duration_ms == 0 and normal.confirmed_faults == 2
    assert not evaluate_soak_acceptance(normal)


def test_readonly_property_uses_actual_signal_without_faking_faults(config, cycle_clock):
    class ReadOnly:
        @property
        def lamp(self):
            raise AssertionError("不可通过读取属性探测可写性")

        def get_latest_lamp_state(self):
            return SignalLampState(phase=LampPhase.GREEN, timestamp_ms=cycle_clock() - 100)

    audit = FakeAuditLogPort()
    summary = run_soak_test(
        replace(config, duration_sec=60, inject_planned_faults=True),
        ports={"signal": ReadOnly(), "audit": audit},
    )
    actions = [e.metadata["action_id"] for e in audit.order if e.category == "traffic_publicity"]
    assert actions == ["traffic_go_publicity"] * 6
    assert summary.unexpected_failures == summary.unavailable_cycles == 0
    assert summary.unsupported_fault_injections == 2 and summary.confirmed_faults == 0
    assert "confirmed_faults=0/2" in evaluate_soak_acceptance(summary)

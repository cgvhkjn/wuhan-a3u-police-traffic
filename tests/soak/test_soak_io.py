"""压测 I/O 边界。只在临时目录写文件，补传用内存端口。"""

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from tests.fakes.in_memory_ports import FakeAuditLogPort
from tests.soak import soak_runner as runner


@pytest.mark.parametrize("blocked", ["pending_count", "sync_pending"])
def test_blocking_audit_returns_at_budget_and_never_schedules_another_batch(blocked):
    release = threading.Event()
    finished = threading.Event()
    calls = []

    class SlowAudit:
        online = False

        def _call(self, name):
            calls.append(name)
            if name == blocked:
                release.wait(2)
                finished.set()
            return 1

        def pending_count(self):
            return self._call("pending_count")

        def sync_pending(self):
            return self._call("sync_pending")

    port = SlowAudit()
    start = time.monotonic()
    try:
        result = runner._sync_audit_multi_batch(port, timeout_sec=0.1)
        assert time.monotonic() - start < 1
        assert result == 0 and not port.online
    finally:
        release.set()
    assert finished.wait(1)
    expected = ["pending_count"] if blocked == "pending_count" else ["pending_count", "sync_pending"]
    assert calls == expected


@pytest.mark.parametrize("block_at", [1, 2], ids=["periodic", "final"])
def test_timed_out_sync_aborts_with_unknown_balance_and_no_retry(tmp_path, block_at):
    release = threading.Event()
    checkpoint = tmp_path / "summary.json"

    class Delayed(FakeAuditLogPort):
        attempts = 0

        def sync_pending(self):
            self.attempts += 1
            if self.attempts == block_at:
                release.wait(2)
            return 0

    audit = Delayed()
    cfg = runner.SoakConfig(
        duration_sec=30, inject_manual_interventions=False, inject_planned_faults=False,
        track_memory=False, checkpoint_path=checkpoint, audit_sync_timeout_sec=0.1,
    )
    try:
        summary = runner.run_soak_test(cfg, ports={"audit": audit})
        assert not release.is_set() and audit.attempts == block_at
        assert summary.run_status == "aborted" and summary.shutdown_status["attempted"]
        assert summary.pending_audit_logs_end is None and summary.audit_drain_status == "unknown"
        assert summary.offline_sync_recovered_total == 0 and "超时" in summary.abort_reason
        assert "pending_audit_logs_end=unknown" in runner.evaluate_soak_acceptance(summary)
        assert json.loads(checkpoint.read_text(encoding="utf-8")) == summary.to_dict()
    finally:
        release.set()


def test_concurrent_report_publish(tmp_path):
    path = tmp_path / "shared.json"
    gate = threading.Barrier(8)

    def write(i):
        gate.wait(timeout=5)
        runner._atomic_write_json(path, {"writer": i, "payload": str(i) * 2048})

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(write, range(8)))
    record = json.loads(path.read_text(encoding="utf-8"))
    assert record["writer"] in range(8)
    assert record["payload"] == str(record["writer"]) * 2048
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.parametrize("code", [5, 32, 33])
def test_retry_transient_windows_replace_error(tmp_path, monkeypatch, code):
    path = tmp_path / "summary.json"
    path.write_text("{}", encoding="utf-8")
    replace = runner.os.replace
    calls = []

    def busy_once(src, dst):
        calls.append(src)
        if len(calls) == 1:
            error = PermissionError("busy")
            error.winerror = code
            raise error
        assert dst.read_text(encoding="utf-8") == "{}"
        replace(src, dst)

    monkeypatch.setattr(runner.os, "replace", busy_once)
    runner._atomic_write_json(path, {"complete": True})
    assert len(calls) == 2 and calls[0] == calls[1]
    assert json.loads(path.read_text(encoding="utf-8")) == {"complete": True}
    assert list(tmp_path.iterdir()) == [path]


def test_permanent_windows_denial_preserves_previous_checkpoint(tmp_path, monkeypatch):
    path = tmp_path / "summary.json"
    path.write_text("{}", encoding="utf-8")
    calls = []

    def deny(src, dst):
        calls.append(src)
        error = PermissionError("denied")
        error.winerror = 5
        raise error

    monkeypatch.setattr(runner.os, "replace", deny)
    with pytest.raises(PermissionError, match="denied"):
        runner._atomic_write_json(path, {"complete": True})
    assert 1 < len(calls) <= 6
    assert path.read_text(encoding="utf-8") == "{}"
    assert list(tmp_path.iterdir()) == [path]


def test_writable_lamp_can_start_uninitialised():
    class Lamp:
        lamp = None

    source = Lamp()
    assert runner._set_signal_lamp(source, runner.LampPhase.GREEN, 100)
    assert source.lamp.phase == runner.LampPhase.GREEN


@pytest.mark.parametrize("budget", [0, -1, float("nan"), float("inf")])
def test_invalid_audit_sync_budget_is_rejected(budget):
    with pytest.raises(ValueError, match="audit_sync_timeout_sec"):
        runner.run_soak_test(runner.SoakConfig(duration_sec=10, audit_sync_timeout_sec=budget))


def test_audit_deadline_retains_only_confirmed_batches():
    release = threading.Event()

    class SlowSecondBatch:
        pending = 3

        def pending_count(self):
            return self.pending

        def sync_pending(self):
            if self.pending == 2:
                release.wait(2)
            self.pending -= 1
            return 1

    try:
        assert runner._sync_audit_multi_batch(SlowSecondBatch(), timeout_sec=0.1) == 1
    finally:
        release.set()


@pytest.mark.parametrize(
    "blocked_read,interrupt", [(2, False), (4, False), (4, True)],
    ids=["periodic_snapshot", "final_snapshot", "final_interrupt"],
)
def test_snapshot_failure_does_not_reenter_audit_or_skip_checkpoint(
    tmp_path, blocked_read, interrupt
):
    release = threading.Event()

    class DelayedCounter(FakeAuditLogPort):
        reads = 0

        def pending_count(self):
            self.reads += 1
            # 每轮空队列先做一次补传检查，再读取一次运行态快照。
            if self.reads == blocked_read:
                if interrupt:
                    raise KeyboardInterrupt
                release.wait(2)
            return 0

    port = DelayedCounter()
    checkpoint = tmp_path / "status.json"
    cfg = runner.SoakConfig(
        duration_sec=30, inject_manual_interventions=False, inject_planned_faults=False,
        checkpoint_path=checkpoint, track_memory=False, audit_sync_timeout_sec=0.1,
        require_audit_drain=False,
    )
    start = time.monotonic()
    try:
        summary = runner.run_soak_test(cfg, ports={"audit": port})
        assert time.monotonic() - start < 1
        assert port.reads == blocked_read
        assert summary.run_status == ("interrupted" if interrupt else "aborted")
        assert summary.shutdown_status["attempted"]
        assert summary.pending_audit_logs_end is None
        assert "pending_audit_logs_end=unknown" in runner.evaluate_soak_acceptance(summary)
        assert json.loads(checkpoint.read_text(encoding="utf-8")) == summary.to_dict()
    finally:
        release.set()


def test_delayed_failure_also_exhausts_budget_and_keeps_prior_receipts(monkeypatch):
    # 模拟第二批超时后报错，等待线程稍后才获得调度。
    clock = SimpleNamespace(now=0.0)
    clock.perf_counter = lambda: clock.now
    monkeypatch.setattr(runner, "time", clock)

    class FailingSecondBatch:
        pending = 2

        def pending_count(self):
            return self.pending

        def sync_pending(self):
            if self.pending == 1:
                clock.now = 2.0
                raise OSError("late failure")
            self.pending -= 1
            return 1

    timed_out = threading.Event()
    synced = runner._sync_audit_multi_batch(
        FailingSecondBatch(), timeout_sec=1.0, timed_out=timed_out
    )
    assert timed_out.is_set() and synced == 1

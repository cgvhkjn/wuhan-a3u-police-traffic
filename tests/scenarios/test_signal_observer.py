"""C11 门禁自身验证。仅使用本地替身，不连接设备。"""

from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from .contract_gate import checks_adapters as gate


def lamp(phase, stamp):
    return SimpleNamespace(phase=phase, timestamp_ms=stamp)


def test_pull_has_no_observer():
    events = []
    source = gate._PullSignal(lamp("green", 1), events)
    assert not hasattr(source, "get_signal_state_version")
    assert not hasattr(source, "peek_cached_lamp_state")
    assert source.get_latest_lamp_state().timestamp_ms == 1
    assert events == ["读灯"]


def test_same_ms_push_expiry_and_local_reads():
    events = []
    source = gate._ObservedSignal(lamp("green", 100), events)
    for version, state in enumerate(
        [lamp("red", 100), lamp("green", 100), lamp("green", 1)], start=1
    ):
        source.publish(state)
        assert source.get_signal_state_version() == version
        assert source.peek_cached_lamp_state() is state
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(source.publish, [lamp("green", i) for i in range(256)]))
    assert source.get_signal_state_version() == 259
    assert events == []


@pytest.mark.parametrize("defect", ["missing", "bool", "constant", "stale", "read_mutation", "ok"])
def test_observer_cannot_pass_with_stale_cache_or_invalid_version(defect):
    class MockLight:
        signal_state_version = 0
        cached = None

        def set_phase(self, phase, timestamp_ms):
            if defect != "constant":
                self.signal_state_version += 1
            if defect != "stale":
                self.cached = lamp(phase, timestamp_ms)

        def peek_cached_lamp_state(self):
            if defect == "read_mutation":
                self.signal_state_version += 1
            return self.cached

    signal = MockLight()
    if defect == "missing":
        signal.peek_cached_lamp_state = None
    if defect == "bool":
        signal.signal_state_version = True
    problems = gate._mock_observer_issues(signal, "red", "green", 1010000)
    assert bool(problems) == (defect != "ok")


def test_final_media_check_requires_no_rpc_and_same_motion_reset():
    receipt = SimpleNamespace(
        audio_accepted=False, motion_accepted=True, motion_id="M", compensation_reset_ok=True
    )
    decision = SimpleNamespace(executed=False, receipt=receipt)
    stage = "播报提交前"
    events = ["读灯", "动作", stage, "复位"]
    assert gate._interruption_ok(stage, events, decision, "M", [("M", True)])
    assert not gate._interruption_ok(stage, events, decision, "M", [("N", True)])
    assert not gate._interruption_ok(stage, events + ["RPC"], decision, "M", [("M", True)])

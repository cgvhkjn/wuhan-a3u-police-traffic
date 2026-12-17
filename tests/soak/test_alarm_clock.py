"""P1-3：受控双时钟和真实 A3U 安全适配，验证读到的告警没有被覆盖。"""

import pytest

from adapters import A3USafetyAdapter, AimDKRpcClient, RpcResponse
from contracts.models import AlertLevel, SceneMode
from orchestrator.runtime import OrchestratorSupervisor
from tests.scenarios.helpers import SITE_1F_RAMP, build_scenario_orchestrator


class AlarmSource:
    def __init__(self):
        self.elapsed = 0
        self.alarm = False
        self.reads = []
        self.unexpected = []

    def send(self, method, url, payload, timeout):
        if not url.endswith("/GetAlertList"):
            self.unexpected.append(url)
            return RpcResponse(False, 404)
        self.reads.append((self.elapsed, self.alarm))
        alert = {
            "state": "AlertState_ACTIVE",
            "alert_code": "A2000003",
            "level": AlertLevel.H5_STATUS.value,
        }
        return RpcResponse(True, 200, {"data": {"alerts": [alert] if self.alarm else []}})


def _supervisor(source):
    safety = A3USafetyAdapter(
        rpc_client=AimDKRpcClient(transport=source.send),
        monotonic_fn=lambda: source.elapsed,
    )
    orch, ports = build_scenario_orchestrator(SITE_1F_RAMP, port_overrides={"safety": safety})
    assert orch.run_self_check(10000, "qa").passed
    supervisor = OrchestratorSupervisor(orch)
    assert not supervisor.poll_once(10000)
    return orch, supervisor, ports["audit"]


@pytest.mark.parametrize(
    "second,third,persistent",
    [(15000, 20000, False), (14999, 20000, False), (14999, 20000, True), (1000, 6000, False)],
    ids=["exact-5000", "transient-4999", "persistent-4999", "rollback"],
)
def test_hds_alarm_handled_in_observed_cycle(second, third, persistent):
    source = AlarmSource()
    orch, supervisor, audit = _supervisor(source)
    source.elapsed = 5
    source.alarm = True
    supervisor.poll_once(second)
    at_alarm = orch.scene
    source.elapsed = 10
    source.alarm = persistent
    supervisor.poll_once(third)
    assert not source.unexpected
    assert source.reads[:2] == [(0, False), (5, True)]
    assert at_alarm == SceneMode.ESTOP, (source.reads, at_alarm, orch.scene)
    assert orch.scene == SceneMode.ESTOP
    assert any(e.category == "estop" and e.timestamp_ms == second for e in audit.order)


@pytest.mark.parametrize("inject", [False, True], ids=["normal", "transient-at-rollback"])
def test_eight_hour_virtual_hds_rate_and_recovery_from_wall_steps(inject):
    source = AlarmSource()
    orch, supervisor, audit = _supervisor(source)
    gap = orch.config.polling_guard.alert_poll_interval_sec
    assert gap == 5
    # 每个周期先插入一次提前探测，再到达合规读取边界。中途墙钟后退一分钟。
    for elapsed in range(5, 28801, 5):
        wall = 10000 + elapsed * 1000 - (60000 if elapsed >= 14400 else 0)
        source.elapsed = elapsed - 0.001
        supervisor.poll_once(wall - 1)
        source.elapsed = elapsed
        source.alarm = inject and elapsed == 14400
        supervisor.poll_once(wall)
        if elapsed == 14400:
            at_rollback = orch.scene
    assert not source.unexpected
    assert [t for t, _ in source.reads] == list(range(0, 28801, 5))
    expected = SceneMode.ESTOP if inject else SceneMode.IDLE
    assert at_rollback == expected and orch.scene == expected
    assert any(e.category == "estop" for e in audit.order) is inject

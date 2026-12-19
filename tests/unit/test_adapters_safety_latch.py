"""A3U 安全适配器与编排层的模拟联测。只使用虚拟时钟、内存端口和模拟 RPC。"""

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from adapters import A3USafetyAdapter, AimDKRpcClient, RpcResponse
from contracts.models import AlertLevel, EmergencyState, HallQueryRequest, SceneMode
from orchestrator.runtime import OrchestratorSupervisor
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL, build_scenario_orchestrator

HARDWARE = "A2000003"
FATAL = "A1000123"
SUCCESS = RpcResponse(True, 200, {"state": "CommonState_SUCCESS"})


def _batch(*codes):
    alerts = [
        {
            "alert_code": code, "id": code, "state": "AlertState_ACTIVE",
            "level": (
                AlertLevel.H5_STATUS.value if code == HARDWARE else AlertLevel.H1_FATAL.value
            ),
        }
        for code in codes
    ]
    return RpcResponse(True, 200, {"data": {"alerts": alerts}})


class _Source:
    """逐次记录 HDS 时间和 ADU 指令，允许独立改变告警和急停回执。"""

    def __init__(self):
        self.now = 0.0
        self.polls = []
        self.commands = []
        self.hds = _batch()
        self.reply = SUCCESS
        self.safety = A3USafetyAdapter(
            rpc_client=AimDKRpcClient(transport=self.transport), monotonic_fn=lambda: self.now,
        )

    def transport(self, method, url, payload, timeout):
        """所有设备端口仅返回本地预设数据。"""
        if url.endswith("/GetAlertList"):
            self.polls.append(self.now)
            return self.hds
        if url.endswith("/SetEmergencyCommand"):
            self.commands.append(payload["cmd"]["software_emergency_stop"])
            return self.reply
        raise AssertionError(url)


def test_snapshot_event_fields_and_ack_range():
    source = _Source()
    port = source.safety
    source.hds = _batch(HARDWARE, FATAL)
    first = port.get_safety_snapshot()
    assert first.hw_event_id and first.hw_event_id == port.pending_hardware_estop_id
    assert first.sw_event_id and first.sw_event_id == port.pending_software_estop_id
    data = first.model_dump()
    assert data["hw_event_id"] and data["sw_event_id"]
    assert not {"hardware_event_id", "software_event_id", "risk_version"} & data.keys()
    source.now = 5
    source.hds = _batch("A1000999")
    latest = port.get_safety_snapshot()
    for invalid in (True, 0, -1, 1.0, latest.snapshot_seq + 1):
        assert port.acknowledge_critical_alerts(invalid) is False
    assert port.trigger_software_estop()
    assert port.acknowledge_critical_alerts(first.snapshot_seq) is True
    assert port.acknowledge_critical_alerts(first.snapshot_seq) is True
    assert port.pending_hardware_estop_id == first.hw_event_id
    assert port.acknowledge_hardware_estop(first.hw_event_id)
    pending = port.peek_safety_snapshot().pending_critical_alerts
    assert [a.alert_code for a in pending] == ["A1000999"]
    assert port.acknowledge_critical_alerts(latest.snapshot_seq) is True
    assert not port.peek_safety_snapshot().pending_critical_alerts


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL])
@pytest.mark.parametrize("code", [HARDWARE, FATAL])
def test_health_probe_does_not_consume_one_cycle_risk(site, code):
    """第 5 秒探活先读告警，第 10 秒正常回包不得覆盖未处置的事件。"""
    source = _Source()
    port = source.safety
    orch, ports = build_scenario_orchestrator(site, port_overrides={"safety": port})
    assert orch.run_self_check(10000, "op").passed
    source.now = 5
    source.hds = _batch(code)
    assert port.health_check()
    assert not source.commands
    pending = port.peek_safety_snapshot()
    event_id = pending.hardware_event_id if code == HARDWARE else pending.software_event_id
    assert event_id and [a.alert_code for a in pending.pending_critical_alerts] == [code]
    source.now = 9.999
    source.hds = _batch()
    port.get_active_alerts()[0].state = "AlertState_CLEARED"
    assert source.polls == [0, 5]
    source.now = 10
    assert port.health_check()
    assert [a.alert_code for a in port.get_active_alerts()] == [code]
    assert port.get_emergency_state().is_triggered is (code == HARDWARE)
    latest = port.peek_safety_snapshot()
    assert latest.snapshot_seq > pending.snapshot_seq
    assert latest.risk_version == pending.risk_version
    assert event_id == (latest.hardware_event_id if code == HARDWARE else latest.software_event_id)
    source.now = 10.2
    assert OrchestratorSupervisor(orch, poll_interval_sec=10).poll_once(20200)
    assert orch.scene == SceneMode.ESTOP and orch.control_owner.name == "HUMAN"
    assert source.polls == [0, 5, 10]
    assert source.commands == ([True] if code == FATAL else [])
    event = ports["audit"].order[-1]
    assert event.category == "estop"
    assert event.metadata["software_estop_sent"] is (code == FATAL)
    if code == FATAL:
        assert event.metadata["software_estop_ok"] is True
        assert port.pending_software_estop_id is None
        assert port.get_emergency_state().software_emergency_stop
    else:
        if hasattr(orch, "get_business_readiness"):
            assert port.pending_hardware_estop_id is None
        else:
            assert not port.release_software_estop()
            assert port.acknowledge_hardware_estop(port.pending_hardware_estop_id)
        assert not port.acknowledge_hardware_estop(event_id)
        assert not port.get_emergency_state().is_triggered
        assert orch.scene == SceneMode.ESTOP and orch.control_owner.name == "HUMAN"
        assert orch.metrics.estop_count == 1
        recovery = {}
        if hasattr(orch, "pending_recovery_event_id"):
            assert orch.pending_recovery_event_id == event_id
            assert not orch.confirm_recovery("op", "错误事件", 20250, event_id="stale")
            recovery["event_id"] = event_id
        assert orch.confirm_recovery("op", "底层急停已核验", 20300, **recovery)


@pytest.mark.parametrize("code", [HARDWARE, FATAL])
@pytest.mark.parametrize("running", [False, True])
def test_recovery_rejection_blocks_new_work_and_separates_cancel(code, running):
    """新任务的请求计数独立核验，旧导航的取消不能代替新任务入口拒绝。"""
    source = _Source()
    orch, ports = build_scenario_orchestrator(port_overrides={"safety": source.safety})
    assert orch.run_self_check(10000, "op").passed
    if running:
        assert orch.dispatch_patrol_waypoint(1, 1, "op", 10100) == (True, "101")
    source.now = 5
    source.hds = _batch(code)
    assert not orch.confirm_recovery("op", "本次发现风险", 15000)
    assert orch.scene == SceneMode.ESTOP and orch.control_owner.name == "HUMAN"
    assert ports["audit"].order[-1].category == "recovery_blocked"
    source.now = 5.1
    with pytest.raises(RuntimeError):
        orch.dispatch_patrol_waypoint(1, 2, "op", 15100)
    with pytest.raises(RuntimeError):
        orch.handle_traffic_publicity_step(15100)
    with pytest.raises(RuntimeError):
        orch.handle_hall_query(HallQueryRequest(query_text="窗口", timestamp_ms=15100))
    assert ports["nav"].counter == (101 if running else 100)
    assert ports["nav"].cancelled_tasks == (["101"] if running else [])
    assert not ports["motion"].played
    assert not ports["audio"].tts_calls and not ports["audio"].media_calls
    for source.now in (5.2, 5.3, 10.3):
        assert orch.poll_safety_monitors(10000 + round(source.now * 1000))
    assert orch.metrics.estop_count == 1
    assert source.commands == ([True] if code == FATAL else [])
    assert source.polls == [0, 5, 10.3]
    if code == HARDWARE:
        source.hds = _batch(code, FATAL)
        source.now = 16
        assert orch.poll_safety_monitors(26000)
        assert source.commands == [True]
        assert orch.metrics.estop_count == 2
        if hasattr(orch, "get_business_readiness"):
            assert source.safety.pending_hardware_estop_id is None
            assert source.safety.get_emergency_state().is_triggered
        else:
            assert source.safety.pending_hardware_estop_id
        assert source.safety.pending_software_estop_id is None
        assert not source.safety.release_software_estop()
        assert not orch.confirm_recovery("op", "持续硬停不可恢复", 26100)
        assert orch.scene == SceneMode.ESTOP and orch.control_owner.name == "HUMAN"
        assert ports["nav"].cancelled_tasks == (["101"] if running else [])


@pytest.mark.parametrize("bad", [
    RpcResponse(False, 0, error="timeout"),
    RpcResponse(True, 200, {}),
    RpcResponse(True, 200, {"data": {"alerts": [None]}}),
    RpcResponse(True, 200, {"data": {"alerts": [{"state": "bad"}]}}),
    RpcResponse(True, 200, {"data": {"alerts": "bad"}}),
])
def test_monitor_failure_survives_later_healthy_snapshot(bad):
    """恢复通信后的健康快照与正常 ROS 都不能撤销未处置的监控失败。"""
    source = _Source()
    port = source.safety
    source.hds = bad
    assert not port.health_check()
    token = port.pending_software_estop_id
    assert token
    source.now = 5
    source.hds = _batch()
    port.update_ros_emergency_state(EmergencyState())
    assert not port.health_check() and port.hds_available is True
    assert port.get_emergency_state().reason == "Reason_SAFETY_MONITOR_UNAVAILABLE"
    assert not port.release_software_estop()
    assert port.pending_software_estop_id == token
    assert port.trigger_software_estop()
    assert port.health_check() and port.get_emergency_state().software_emergency_stop
    assert port.release_software_estop()
    assert port.get_emergency_state().is_triggered
    port.update_ros_emergency_state(EmergencyState())
    assert not port.get_emergency_state().is_triggered
    assert source.commands == [True, False] and source.polls == [0, 5]


@pytest.mark.parametrize("reply", [
    RpcResponse(False, 0, error="timeout"),
    RpcResponse(True, 200, {"state": "CommonState_FAILED"}),
    RpcResponse(True, 200, {"state": True}),
    RpcResponse(True, 200, {}),
])
def test_failed_stop_receipt_keeps_fatal_pending_for_retry(reply):
    """失败按未确认审计，同一事件重试成功不重复计数。"""
    source = _Source()
    port = source.safety
    orch, ports = build_scenario_orchestrator(port_overrides={"safety": port})
    source.hds = _batch(FATAL)
    source.reply = reply
    assert orch.poll_safety_monitors(10000)
    token = port.pending_software_estop_id
    assert token and source.commands == [True]
    assert ports["audit"].order[-1].metadata["software_estop_ok"] is False
    source.hds = _batch()
    source.now = 5
    assert not port.release_software_estop()
    assert port.pending_software_estop_id == token
    source.reply = SUCCESS
    assert orch.poll_safety_monitors(15000)
    assert source.commands == [True, True]
    assert not port.get_active_alerts() and port.pending_software_estop_id is None
    assert orch.metrics.estop_count == 1
    assert ports["audit"].order[-1].metadata["software_estop_ok"] is True


def test_stale_hardware_ack_cannot_clear_new_or_persistent_risk():
    """底层处置确认只对当次事件有效，持续告警仍须等设备复位。"""
    source = _Source()
    port = source.safety
    source.hds = _batch(HARDWARE)
    assert port.health_check()
    first = port.pending_hardware_estop_id
    assert first
    source.now = 5
    assert port.health_check() and port.pending_hardware_estop_id == first
    source.now = 10
    source.hds = _batch()
    assert port.get_emergency_state().is_triggered
    source.now = 15
    source.hds = _batch(HARDWARE)
    assert port.health_check()
    second = port.pending_hardware_estop_id
    assert second and second != first
    assert not port.acknowledge_hardware_estop(first)
    assert port.acknowledge_hardware_estop(second)
    assert not port.acknowledge_hardware_estop(second)
    assert port.get_emergency_state().is_triggered
    source.now = 20
    assert port.get_emergency_state().is_triggered and port.pending_hardware_estop_id is None
    source.now = 25
    source.hds = _batch()
    assert not port.get_emergency_state().is_triggered
    assert source.commands == []


def test_late_software_stop_receipt_cannot_consume_next_risk():
    """RPC 等待期间出现新风险，旧成功回执只能保留软件急停锁存。"""
    source = _Source()
    entered, finish = threading.Event(), threading.Event()

    def transport(method, url, payload, timeout):
        if url.endswith("/SetEmergencyCommand"):
            entered.set()
            assert finish.wait(4)
        return source.transport(method, url, payload, timeout)

    port = A3USafetyAdapter(
        rpc_client=AimDKRpcClient(transport=transport), monotonic_fn=lambda: source.now,
    )
    source.hds = _batch(FATAL)
    assert port.health_check()
    first = port.pending_software_estop_id
    with ThreadPoolExecutor(max_workers=1) as pool:
        task = pool.submit(port.trigger_software_estop)
        try:
            assert entered.wait(2)
            source.hds = _batch("A1000999")
            source.now = 5
            assert port.health_check()
        finally:
            finish.set()
        assert not task.result(timeout=2)
    assert port.pending_software_estop_id and port.pending_software_estop_id != first
    assert port.get_emergency_state().software_emergency_stop
    assert {a.alert_code for a in port.get_active_alerts()} == {FATAL, "A1000999"}
    assert port.trigger_software_estop()
    assert port.pending_software_estop_id is None
    assert [a.alert_code for a in port.get_active_alerts()] == ["A1000999"]
    assert source.commands == [True, True]


def test_virtual_eight_hours_share_one_poll_gate():
    """含首尾时刻共 5761 次实际 HDS 读取，墙钟跳变或多个读取者都不能穿透门控。"""
    source = _Source()
    port = source.safety
    orch, _ = build_scenario_orchestrator(port_overrides={"safety": port})
    for second in range(0, 8 * 3600 + 1, 5):
        source.now = second
        assert port.health_check()
        assert not orch.poll_safety_monitors(10_000 if second % 10 else 9_000)
        assert not port.get_active_alerts()
        if second < 8 * 3600:
            source.now = second + 4.999
            assert not port.get_emergency_state().is_triggered
    assert source.polls == list(range(0, 8 * 3600 + 1, 5))
    assert len(source.polls) == 5761 and not source.commands


@pytest.mark.parametrize("code", [HARDWARE, FATAL])
def test_supervisor_alone_catches_pulse_at_4999_business_ms(code):
    """不预读适配器。单调钟到 5 秒时，业务时间少 1 ms 也须当轮处置。"""
    source = _Source()
    orch, ports = build_scenario_orchestrator(port_overrides={"safety": source.safety})
    assert orch.run_self_check(10000, "qa").passed
    supervisor = OrchestratorSupervisor(orch)
    assert not supervisor.poll_once(10000)
    source.now = 5
    source.hds = _batch(code)
    supervisor.poll_once(14999)
    assert source.polls == [0, 5]
    assert orch.scene == SceneMode.ESTOP and orch.control_owner.name == "HUMAN"
    assert source.commands == ([True] if code == FATAL else [])
    assert any(e.category == "estop" and e.timestamp_ms == 14999 for e in ports["audit"].order)
    source.now = 10
    source.hds = _batch()
    supervisor.poll_once(20000)
    assert orch.scene == SceneMode.ESTOP
    assert source.commands == ([True] if code == FATAL else [])


def test_supervisor_alone_catches_rollback_pulse_over_eight_hours():
    source = _Source()
    orch, _ = build_scenario_orchestrator(port_overrides={"safety": source.safety})
    assert orch.run_self_check(10000, "qa").passed
    supervisor = OrchestratorSupervisor(orch)
    assert not supervisor.poll_once(10000)
    for second in range(5, 28801, 5):
        wall = 10000 + second * 1000 - (60000 if second >= 14400 else 0)
        source.now = second - 0.001
        supervisor.poll_once(wall - 1)
        if second == 14400:
            assert orch.scene == SceneMode.IDLE
            source.hds = _batch(HARDWARE)
        source.now = second
        supervisor.poll_once(wall)
        if second == 14400:
            assert orch.scene == SceneMode.ESTOP
            source.hds = _batch()
    assert source.polls == list(range(0, 28801, 5))
    assert orch.scene == SceneMode.ESTOP and not source.commands


def test_supervisor_handles_new_fatal_while_hardware_locked():
    source = _Source()
    orch, _ = build_scenario_orchestrator(port_overrides={"safety": source.safety})
    assert orch.run_self_check(10000, "qa").passed
    supervisor = OrchestratorSupervisor(orch)
    source.now = 5
    source.hds = _batch(HARDWARE)
    supervisor.poll_once(15000)
    assert orch.scene == SceneMode.ESTOP and not source.commands
    source.now = 10
    source.hds = _batch(FATAL)
    supervisor.poll_once(20000)
    assert source.polls == [0, 5, 10] and source.commands == [True]
    supervisor.poll_once(20001)
    assert source.commands == [True] and orch.scene == SceneMode.ESTOP


def test_self_check_does_not_consume_fatal_before_supervisor():
    """重做自检时发现的单轮 H1 必须留给后续监督器主动急停。"""
    source = _Source()
    port = source.safety
    orch, _ = build_scenario_orchestrator(port_overrides={"safety": port})
    assert orch.run_self_check(10000, "op").passed
    source.now = 5
    source.hds = _batch(FATAL)
    assert not orch.run_self_check(15000, "op").passed
    assert port.pending_software_estop_id or source.commands == [True]
    source.now = 10
    source.hds = _batch()
    assert orch.poll_safety_monitors(20000)
    assert source.commands == [True]
    assert orch.scene == SceneMode.ESTOP
    assert port.pending_software_estop_id is None


def test_same_fatal_after_clear_requires_a_new_receipt():
    """持续告警不重新登记，正常快照之后同一告警再现必须重新取得急停回执。"""
    source = _Source()
    port = source.safety
    source.hds = _batch(FATAL)
    assert port.health_check()
    first = port.pending_software_estop_id
    assert first and port.trigger_software_estop()
    source.now = 5
    assert port.health_check() and port.pending_software_estop_id is None
    assert not port.release_software_estop()
    source.now = 10
    source.hds = _batch()
    assert port.health_check()
    source.now = 15
    source.hds = _batch(FATAL)
    assert port.health_check()
    assert port.pending_software_estop_id and port.pending_software_estop_id != first
    source.now = 20
    source.hds = _batch()
    assert not port.release_software_estop()
    assert port.trigger_software_estop() and source.commands == [True, True]


def test_distinct_alert_ids_with_same_code_survive_until_stop():
    """同码不同事件分别留存，跨越失联和畸形回包仍可核查事件编号。"""
    source = _Source()
    port = source.safety
    for index in (1, 2):
        source.now += 5
        source.hds = _batch(FATAL)
        source.hds.data["data"]["alerts"][0]["id"] = str(index)
        assert port.health_check()
    for reply in (RpcResponse(False, 0), RpcResponse(True, 200, {}), _batch()):
        source.now += 5
        source.hds = reply
        assert not port.health_check()
        assert {a.alert_id for a in port.get_active_alerts()} == {"1", "2"}
    assert port.trigger_software_estop()
    assert port.health_check() and not port.get_active_alerts()


@pytest.mark.parametrize("hardware_first", [True, False])
def test_hardware_code_with_fatal_level_needs_both_confirmations(hardware_first):
    """同条记录同时命中底层急停码和 H1 时，任一单独确认都不足以清除。"""
    source = _Source()
    port = source.safety
    source.hds = _batch(HARDWARE)
    source.hds.data["data"]["alerts"][0]["level"] = AlertLevel.H1_FATAL.value
    assert port.health_check()
    event = port.pending_hardware_estop_id
    assert event and port.pending_software_estop_id
    source.now = 5
    source.hds = _batch()
    assert port.health_check()
    if hardware_first:
        assert port.acknowledge_hardware_estop(event)
    else:
        assert port.trigger_software_estop()
    assert port.get_active_alerts()[0].level == AlertLevel.H1_FATAL
    assert not port.release_software_estop()
    if hardware_first:
        assert port.trigger_software_estop()
    else:
        assert port.acknowledge_hardware_estop(event)
    assert not port.get_active_alerts() and source.commands == [True]
    assert port.get_emergency_state().software_emergency_stop


def test_uncertain_nav_cancel_stays_in_audit_and_blocks_recovery(monkeypatch):
    """已有导航取消回执不明确时独立保留任务号，补偿成功前禁止恢复和新导航。"""
    source = _Source()
    port = source.safety
    orch, ports = build_scenario_orchestrator(port_overrides={"safety": port})
    assert orch.run_self_check(10000, "op").passed
    assert orch.dispatch_patrol_waypoint(1, 1, "op", 10100) == (True, "101")
    nav = ports["nav"]
    source.now = 5
    source.hds = _batch(HARDWARE)
    with monkeypatch.context() as ctx:
        ctx.setattr(nav, "cancel_task", lambda task: 1)
        assert orch.poll_safety_monitors(15000)
    audit = ports["audit"].order[-1].metadata
    assert audit["nav_cancelled"] is False and audit["remaining_nav_tasks"] == ["101"]
    assert not orch.confirm_recovery("op", "取消未确认", 15100)
    with pytest.raises(RuntimeError):
        orch.dispatch_patrol_waypoint(1, 2, "op", 15200)
    assert nav.counter == 101 and "101" in nav.active_tasks
    assert orch.poll_safety_monitors(15300)
    assert nav.cancelled_tasks == ["101"]
    assert ports["audit"].order[-1].metadata["remaining_nav_tasks"] == []
    assert orch.metrics.estop_count == 1 and source.commands == []

"""P1-3：受控双时钟和真实 A3U 安全适配，验证读到的告警没有被覆盖。"""

import itertools
from contextlib import ExitStack
from inspect import signature
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from adapters import A3USafetyAdapter, AimDKRpcClient, RpcResponse
from contracts.models import AlertLevel, ControlOwner, HallQueryRequest, SceneMode
from dashboard.app import create_app
from dashboard.audit_store import SQLiteAuditLogStore
from orchestrator.runtime import OrchestratorSupervisor
from tests.scenarios.helpers import SITE_1F_RAMP, build_scenario_orchestrator


def test_audio_failure_alone_does_not_impersonate_emergency():
    orch, ports = build_scenario_orchestrator(SITE_1F_RAMP)
    ports["audio"].healthy = False
    report = orch.run_self_check(10000, "qa")
    assert not report.passed and {k for k, ok in report.checks.items() if not ok} == {"audio"}
    assert orch.scene == SceneMode.FAULT
    assert not orch.confirm_recovery("qa", "音频仍故障", 10100)
    ports["audio"].healthy = True
    assert orch.confirm_recovery("qa", "音频已恢复", 10200)
    assert orch.scene == SceneMode.IDLE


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


class SafetySource(AlarmSource):
    """只替换传输与时钟。保留适配器的限频、解析、缓存和软件急停逻辑。"""

    def __init__(self, kind):
        super().__init__()
        self.kind = kind
        self.commands = []

    def now(self):
        return 10000 + round(self.elapsed * 1000)

    def send(self, method, url, payload, timeout):
        if url.endswith("/SetEmergencyCommand"):
            self.commands.append((self.elapsed, payload["cmd"]["software_emergency_stop"]))
            return RpcResponse(True, 200, {"state": "CommonState_SUCCESS"})
        response = super().send(method, url, payload, timeout)
        if self.alarm and url.endswith("/GetAlertList"):
            if self.kind == "offline":
                return RpcResponse(False, 503)
            if self.kind == "malformed":
                return RpcResponse(True, 200, {"data": {"alerts": {}}})
            if self.kind == "H1":
                response.data["data"]["alerts"][0].update(
                    alert_code="TEST_H1", level=AlertLevel.H1_FATAL.value
                )
        return response

    def check_rate(self):
        assert not self.unexpected
        assert self.reads[:2] == [(0, False), (5, True)]
        times = [t for t, _ in self.reads]
        assert all(b - a >= 5 for a, b in itertools.pairwise(times)), self.reads


def _monitored(source, **ports):
    safety = A3USafetyAdapter(
        rpc_client=AimDKRpcClient(transport=source.send), monotonic_fn=lambda: source.elapsed
    )
    orch, bound = build_scenario_orchestrator(
        SITE_1F_RAMP, port_overrides={"safety": safety, **ports}
    )
    assert orch.run_self_check(source.now(), "qa").passed
    return orch, bound


def _post_recovery(client):
    response = client.post("/api/recovery", json={"operator_id": "qa"})
    assert response.status_code == 200
    return response.json()


@pytest.mark.parametrize("kind", ["A2000003", "H1", "offline", "malformed"])
@pytest.mark.parametrize("entry", ["recovery", "self_check"])
@pytest.mark.parametrize("period", [None, 10], ids=["default", "slow"])
@pytest.mark.parametrize("existing", [False, True], ids=["new", "in-flight"])
def test_blocking_read_precedes_next_poll(monkeypatch, kind, entry, period, existing):
    """同步双时钟。实际监督循环等待期间插入看板恢复或自检。"""
    source = SafetySource(kind)
    monkeypatch.setattr("dashboard.app._now_ms", source.now)
    with SQLiteAuditLogStore(":memory:") as store:
        orch, ports = _monitored(source, audit=store)
        loop = OrchestratorSupervisor(orch, now_ms_fn=source.now, poll_interval_sec=period)
        app = create_app(orchestrator=orch, audit_store=store, sync_interval_s=0)
        nav = ports["nav"]
        journal = {}
        source.elapsed = 0.2
        with TestClient(app, base_url="http://localhost", client=("127.0.0.1", 50000)) as client:

            def wait(timeout):
                if journal:
                    return True
                deadline = source.elapsed + timeout
                assert timeout == (period or 5)
                if existing:
                    source.elapsed = 3
                    ok, task = orch.dispatch_patrol_waypoint(1, 2, "qa", source.now())
                    assert ok and task in nav.active_tasks

                source.elapsed = 5
                source.alarm = True
                if entry == "recovery":
                    response = _post_recovery(client)
                    assert response["recovered"] is False
                    assert response["scene"] == orch.scene.value
                    assert response["control_owner"] == orch.control_owner.value
                else:
                    assert not orch.run_self_check(source.now(), "qa").passed
                journal["locked"] = (orch.scene, orch.control_owner)
                journal["immediate_commands"] = list(source.commands)
                journal["cancelled"] = list(nav.cancelled_tasks)
                if existing:
                    journal["old_stopped"] = task in nav.cancelled_tasks and not nav.active_tasks
                else:
                    source.elapsed = 5.1
                    with patch.object(nav, "navigate_to_goal", wraps=nav.navigate_to_goal) as spy:
                        try:
                            journal["accepted"] = orch.dispatch_patrol_waypoint(
                                1, 2, "qa", source.now()
                            )[0]
                        except RuntimeError:
                            journal["accepted"] = False
                        journal["new_calls"] = spy.call_count
                source.alarm = False
                source.elapsed = deadline
                return False

            monkeypatch.setattr(loop._stop_event, "wait", wait)
            loop._run_loop()
        assert loop.poll_cycles == 1
        source.check_rate()
        journal.update(
            final=orch.scene,
            active=list(nav.active_tasks),
            final_cancelled=nav.cancelled_tasks,
            commands=source.commands,
            reads=source.reads,
        )
        expected = [] if kind == "A2000003" else [(5, True)]
        assert (
            journal["locked"] == (SceneMode.ESTOP, ControlOwner.HUMAN)
            and journal["immediate_commands"] == expected
            and (
                journal["old_stopped"]
                if existing
                else journal["new_calls"] == 0 and not journal["accepted"]
            )
            and not nav.active_tasks
            and not orch.active_nav_task_ids
            and orch.scene == SceneMode.ESTOP
            and orch.control_owner == ControlOwner.HUMAN
        ), str(journal)


@pytest.mark.parametrize("kind", ["A2000003", "H1"])
@pytest.mark.parametrize("reader", ["health_check", "release_software_estop"])
@pytest.mark.parametrize("next_poll", [6, 9.999, 10])
def test_unconsumed_alarm_survives_refresh(kind, reader, next_poll):
    source = SafetySource(kind)
    orch, ports = _monitored(source)
    assert not orch.poll_safety_monitors(source.now())
    source.elapsed = 5
    source.alarm = True
    result = getattr(ports["safety"], reader)()
    if reader == "release_software_estop":
        assert result is False
    source.alarm = False
    source.elapsed = next_poll
    orch.poll_safety_monitors(source.now())
    source.check_rate()
    assert orch.scene == SceneMode.ESTOP and orch.control_owner == ControlOwner.HUMAN, source.reads
    assert source.commands == ([(next_poll, True)] if kind == "H1" else [])


@pytest.mark.parametrize("kind", ["A2000003", "H1", "offline", "malformed"])
def test_repeated_recovery_does_not_recount_stop(kind):
    source = SafetySource(kind)
    orch, ports = _monitored(source)
    source.elapsed = 5
    source.alarm = True
    assert OrchestratorSupervisor(orch).poll_once(source.now())
    assert orch.metrics.snapshot().estop_count == 1
    for _ in range(2):
        assert not orch.confirm_recovery("qa", "告警仍在", source.now())
    source.check_rate()
    assert orch.scene == SceneMode.ESTOP and orch.control_owner == ControlOwner.HUMAN
    assert orch.metrics.snapshot().estop_count == 1
    assert sum(e.category == "estop" for e in ports["audit"].order) == 1
    assert source.commands == ([] if kind == "A2000003" else [(5, True)])


@pytest.mark.parametrize("kind", ["A2000003", "H1"])
def test_alarm_closes_all_automatic_entries(kind):
    source = SafetySource(kind)
    orch, ports = _monitored(source)
    source.elapsed = 5
    source.alarm = True
    assert not orch.confirm_recovery("qa", "告警中", source.now())
    ts = source.now() + 100
    ports["signal"].lamp.timestamp_ms = ts
    ports["queue"].submit_manual_call("A001", orch.config.windows[0].window_id, "qa", ts)
    actions = {
        "scene": lambda: orch.start_scene(SceneMode.PATROL, "qa", ts),
        "publicity": lambda: orch.handle_traffic_publicity_step(ts),
        "hall": lambda: orch.handle_hall_query(
            HallQueryRequest(query_text="期满换证", timestamp_ms=ts)
        ),
        "queue": lambda: orch.handle_queue_call(ts),
        "vision": lambda: orch.handle_vision_events(ts),
        "nav": lambda: orch.dispatch_patrol_waypoint(1, 2, "qa", ts),
        "timing": lambda: orch.handle_traffic_timing_step("J1", "peak", ts),
    }
    allowed = []
    with ExitStack() as stack:
        spies = {}
        for key, method in [
            ("motion", "play_motion"),
            ("audio", "play_media_file"),
            ("audio", "play_tts"),
            ("nav", "navigate_to_goal"),
            ("perception", "poll_events"),
            ("perception", "get_flow_snapshot"),
            ("hall_kb", "query_approved_kb"),
            ("queue", "fetch_next_call"),
            ("signal", "get_latest_lamp_state"),
        ]:
            port = ports[key]
            spies[method] = stack.enter_context(
                patch.object(port, method, wraps=getattr(port, method))
            )
        for name, action in actions.items():
            try:
                action()
            except RuntimeError:
                if orch.scene == SceneMode.ESTOP and orch.control_owner == ControlOwner.HUMAN:
                    continue
            allowed.append(name)
    calls = {name: spy.call_count for name, spy in spies.items() if spy.call_count}
    source.check_rate()
    assert not allowed and not calls, f"未拦截入口={allowed}, 端口调用={calls}"


@pytest.mark.parametrize("wall", [14999, 15000, 1000], ids=["4999ms", "5000ms", "rollback"])
def test_h1_read_requires_immediate_software_command(wall):
    source = SafetySource("H1")
    orch, _ = _monitored(source)
    supervisor = OrchestratorSupervisor(orch)
    assert not supervisor.poll_once(source.now())
    source.elapsed = 5
    source.alarm = True
    supervisor.poll_once(wall)
    immediate = (orch.scene, orch.control_owner, list(source.commands))
    source.elapsed = 10
    source.alarm = False
    supervisor.poll_once(wall + 5000)
    source.check_rate()
    assert immediate == (SceneMode.ESTOP, ControlOwner.HUMAN, [(5, True)]), immediate
    assert orch.scene == SceneMode.ESTOP


@pytest.fixture
def hardware_lock():
    source = SafetySource("A2000003")
    orch, ports = _monitored(source)
    supervisor = OrchestratorSupervisor(orch)
    source.elapsed = 5
    source.alarm = True
    assert supervisor.poll_once(source.now())
    assert orch.scene == SceneMode.ESTOP and orch.control_owner == ControlOwner.HUMAN
    assert not source.commands
    return source, orch, supervisor, ports["safety"]


def _recovery_credentials(orch):
    # #43 之前的接口不接受事件参数。支持事件绑定时必须确实签发当前凭据。
    snap = orch.get_runtime_snapshot()
    if "event_id" not in signature(orch.confirm_recovery).parameters:
        assert "pending_recovery_event_id" not in snap
        return {}
    assert snap["recovery_auth_required"] is True
    assert snap["pending_recovery_event_id"] == orch.pending_recovery_event_id
    assert orch.pending_recovery_event_id
    return {"event_id": orch.pending_recovery_event_id}


def test_supervisor_handles_new_h1_without_recovery_request(hardware_lock):
    source, orch, supervisor, _ = hardware_lock
    source.elapsed = 10
    source.kind = "H1"
    # 无人请求恢复时也必须在当前巡检周期补发软件急停，重复巡检不得重发。
    for _ in range(2):
        assert supervisor.poll_once(source.now())
        assert source.commands == [(10, True)]
        assert orch.scene == SceneMode.ESTOP and orch.control_owner == ControlOwner.HUMAN
    source.check_rate()
    assert source.reads[-1] == (10, True)


def test_new_h1_during_hardware_lock_still_requires_software_stop(hardware_lock):
    source, orch, _, _ = hardware_lock
    credentials = _recovery_credentials(orch)
    source.elapsed = 10
    source.kind = "H1"
    for _ in range(2):
        assert not orch.confirm_recovery("qa", "确认新致命告警", source.now(), **credentials)
        assert source.commands == [(10, True)]
        assert orch.scene == SceneMode.ESTOP and orch.control_owner == ControlOwner.HUMAN
    source.check_rate()
    assert source.reads[-1] == (10, True)


def test_hardware_lock_requires_confirmed_recovery_after_clear(hardware_lock):
    source, orch, _, safety = hardware_lock
    credentials = _recovery_credentials(orch)
    assert not orch.confirm_recovery("qa", "硬停仍在", source.now())
    source.elapsed = 10
    source.alarm = False
    if credentials:
        # 危险已经解除，确保拒绝原因确实是凭据缺失、错配或未授权。
        for invalid in ({}, {"event_id": "stale"}, {**credentials, "authorized": False}):
            assert not orch.confirm_recovery("qa", "无效确认", source.now(), **invalid)
            assert orch.scene == SceneMode.ESTOP and orch.control_owner == ControlOwner.HUMAN
            assert orch.pending_recovery_event_id == credentials["event_id"]
            assert source.reads == [(0, False), (5, True)]
    elif hasattr(safety, "pending_hardware_estop_id"):
        # 旧编排器不代办硬停 ACK。单独验证未确认时拒绝恢复，模拟处置方按原事件确认。
        pending = safety.pending_hardware_estop_id
        assert pending and not safety.acknowledge_hardware_estop("stale")
        assert not orch.confirm_recovery("qa", "硬停处置未确认", source.now())
        assert source.reads[-1] == (10, False)
        assert orch.scene == SceneMode.ESTOP and orch.control_owner == ControlOwner.HUMAN
        assert safety.acknowledge_hardware_estop(pending)
        assert orch.scene == SceneMode.ESTOP and orch.control_owner == ControlOwner.HUMAN
    assert orch.confirm_recovery("qa", "确认硬停解除", source.now(), **credentials)
    assert getattr(safety, "pending_hardware_estop_id", None) is None
    assert getattr(orch, "pending_recovery_event_id", None) is None
    source.check_rate()
    assert source.reads[-1] == (10, False) and not source.commands
    assert orch.scene == SceneMode.IDLE and orch.control_owner == ControlOwner.AUTO

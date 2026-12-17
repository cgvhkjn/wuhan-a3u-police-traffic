"""P0-1 / P0-2：在真实编排器与受控端口之间制造确定的回执顺序。"""

from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from contracts.models import AuthorizedCommand, ControlOwner, LampPhase, SceneMode


def _reason(orch):
    return orch.get_runtime_snapshot()["stop_unconfirmed_reason"]


def test_late_cancel_preserves_motion_failure(ramp_orchestrator, monkeypatch):
    orch, ports = ramp_orchestrator
    assert orch.run_self_check(9000, "qa").passed
    nav = ports["nav"]
    entered, release = Event(), Event()
    submit = nav.navigate_to_goal
    cancel = nav.cancel_task
    reset = ports["motion"].reset_motion

    def delayed(**kwargs):
        result = submit(**kwargs)
        entered.set()
        if not release.wait(5):
            raise TimeoutError("未释放导航回执")
        return result

    monkeypatch.setattr(nav, "navigate_to_goal", delayed)
    monkeypatch.setattr(nav, "cancel_task", lambda task_id: False)
    monkeypatch.setattr(ports["motion"], "reset_motion", lambda *args: False)
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(orch.dispatch_patrol_waypoint, 1, 2, "qa", 10000)
        try:
            assert entered.wait(3)
            orch.stop_current_execution("qa", 10100)
            original = _reason(orch)
            assert original and not orch.active_nav_task_ids
        finally:
            release.set()
        with pytest.raises(RuntimeError):
            future.result(timeout=5)

    (task_id,) = orch.active_nav_task_ids
    combined = _reason(orch)
    assert task_id in combined
    assert not orch.confirm_recovery("qa", "两项未确认", 10200)
    monkeypatch.setattr(nav, "cancel_task", cancel)
    orch.stop_current_execution("qa", 10300)
    assert not orch.active_nav_task_ids and _reason(orch) == original
    assert not orch.confirm_recovery("qa", "复位仍未确认", 10400)
    monkeypatch.setattr(ports["motion"], "reset_motion", reset)
    orch.stop_current_execution("qa", 10500)
    assert not _reason(orch) and orch.confirm_recovery("qa", "已核清", 10600)
    assert original in combined, "迟到导航回执覆盖了仍未核清的停机通道"


def _cleanup_request(branch, orch, ports):
    if branch in {"rejected", "missing", "switch"}:
        assert orch.handle_traffic_publicity_step(10000).executed
    if branch == "stale":
        return 19000, None
    if branch == "switch":
        ports["signal"].lamp.phase = LampPhase.GREEN
        ports["motion"].healthy = False
        return 10100, None
    return 10100, AuthorizedCommand(
        command_id="qa",
        operator_id="qa",
        authorized=branch != "rejected",
        issued_at_ms=10100,
        target_phase=LampPhase.GREEN if branch == "conflict" else LampPhase.RED,
        action_id="absent" if branch == "missing" else None,
    )


@pytest.mark.parametrize("branch", ["rejected", "stale", "conflict", "missing", "switch"])
@pytest.mark.parametrize("interleave", ["control", "stop", "recover", "estop", "takeover"])
def test_publicity_cleanup_cannot_lose_failure(ramp_orchestrator, monkeypatch, branch, interleave):
    orch, ports = ramp_orchestrator
    assert orch.run_self_check(9000, "qa").passed
    now, command = _cleanup_request(branch, orch, ports)
    entered, release, expired = Event(), Event(), Event()
    motion = ports["motion"]
    reset = motion.reset_motion

    def first_reset_fails(*args, **kwargs):
        if entered.is_set():
            return reset(*args, **kwargs)
        entered.set()
        if not release.wait(5):
            expired.set()
        return False

    monkeypatch.setattr(motion, "reset_motion", first_reset_fails)
    # 记录实际调用，不能让“已派发又取消”被空任务列表掩盖。
    nav = ports["nav"]
    submit = nav.navigate_to_goal
    attempts = []

    def record_dispatch(*args, **kwargs):
        attempts.append((args, kwargs))
        return submit(*args, **kwargs)

    monkeypatch.setattr(nav, "navigate_to_goal", record_dispatch)
    recovered = dispatched = False
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(orch.handle_traffic_publicity_step, now, command)
        try:
            assert entered.wait(3), "未进入预期清理分支"
            during = orch.get_runtime_snapshot()
            if interleave == "stop":
                orch.stop_current_execution("qa", now + 1)
            elif interleave == "estop":
                orch.trigger_estop("测试急停", now + 1, operator_id="qa")
            elif interleave == "takeover":
                orch.takeover_manual("qa", "测试接管", now + 1)
            elif interleave == "recover":
                recovered = orch.confirm_recovery("qa", "停机仍在等待", now + 1)
                try:
                    dispatched, _ = orch.dispatch_patrol_waypoint(1, 2, "qa", now + 2)
                except RuntimeError:
                    dispatched = False
            # 只接收释放后属于首次复位的审计，不复用抢占方的日志。
            audit_start = len(ports["audit"].order)
            concurrent_resets = len(motion.resets)
            before_release = orch.get_runtime_snapshot()
        finally:
            release.set()
        try:
            decision = future.result(timeout=5)
        except RuntimeError:
            # 被抢占的旧请求可以中止，但不能丢弃失败回执。
            assert interleave != "control"
        else:
            assert not decision.executed

    assert not expired.is_set(), "停机调用锁住了并发请求"
    after = orch.get_runtime_snapshot()
    priority = {"estop": SceneMode.ESTOP, "takeover": SceneMode.MANUAL_OVERRIDE}
    expected_scene = priority.get(interleave, SceneMode.FAULT)
    if interleave in priority:
        assert before_release["scene"] == expected_scene.value
        assert before_release["control_owner"] == ControlOwner.HUMAN.value
        assert orch.control_owner == ControlOwner.HUMAN
        assert orch.scene == expected_scene

    if interleave in {"stop", "estop", "takeover"}:
        assert concurrent_resets == 1, "阻塞期间应有一次独立的成功复位"

    # 先收齐所有观测再判定，保证在途计数失败时仍可定位放行、回执及优先级问题。
    late_events = ports["audit"].order[audit_start:]
    failed_stop = any(
        e.result == "STOP_INCOMPLETE" and e.human_review_required for e in late_events
    )
    # 急停组先解除模拟安全端口自身的急停信号，隔离未确认通道对恢复的阻断。
    if interleave == "estop":
        assert ports["safety"].emergency.software_emergency_stop
        ports["safety"].emergency.software_emergency_stop = False
    checks = {
        "已登记在途": during["stop_in_flight"] > 0,
        "释放前仍在途": before_release["stop_in_flight"] > 0,
        "在途计数已释放": after["stop_in_flight"] == 0,
        "未放行恢复": not recovered,
        "未派发导航": not dispatched and not attempts and not nav.active_tasks,
        "终态正确": after["scene"] == expected_scene.value,
        "保留停机原因": bool(after["stop_unconfirmed_reason"]),
        "晚失败审计": failed_stop,
        "复位未确认时拒绝恢复": not orch.confirm_recovery("qa", "复位未确认", now + 3),
    }
    motion.healthy = True
    orch.stop_current_execution("qa", now + 4)
    assert not _reason(orch)
    assert orch.confirm_recovery("qa", "重停已确认", now + 5)
    assert orch.scene == SceneMode.IDLE and orch.control_owner == ControlOwner.AUTO
    failures = [name for name, ok in checks.items() if not ok]
    assert not failures, (
        f"{branch}/{interleave} 未满足 {failures}，"
        f"在途={during['stop_in_flight']}，场景={after['scene']}，"
        f"导航调用={len(attempts)}，晚到审计={[e.result for e in late_events]}"
    )

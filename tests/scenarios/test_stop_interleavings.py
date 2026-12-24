"""P0-1 / P0-2：在真实编排器与受控端口之间制造确定的回执顺序。"""

from concurrent.futures import ThreadPoolExecutor
from itertools import product
from threading import Event
from unittest.mock import Mock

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


@pytest.mark.parametrize("channel", ["stop_tts", "stop_hal_audio", "reset_motion"])
@pytest.mark.parametrize("interleave", ["recover", "estop", "takeover"])
def test_stale_success_preserves_preemption(ramp_orchestrator, monkeypatch, channel, interleave):
    """先建立真实活动 trace，逐个挂起三个通道的首次成功回执。"""
    orch, ports = ramp_orchestrator
    assert orch.run_self_check(9000, "qa").passed
    assert orch.handle_traffic_publicity_step(10000).executed
    port = ports["motion" if channel == "reset_motion" else "audio"]
    original = getattr(port, channel)
    entered, release, expired = Event(), Event(), Event()
    receipts = []

    def delayed(*args, **kwargs):
        first = not entered.is_set()
        if first:
            entered.set()
            if not release.wait(5):
                expired.set()
        result = original(*args, **kwargs)
        receipts.append((first, result))
        return result

    monkeypatch.setattr(port, channel, delayed)
    nav = ports["nav"]
    attempts = []
    submit = nav.navigate_to_goal

    def observe(*args, **kwargs):
        attempts.append((args, kwargs))
        return submit(*args, **kwargs)

    monkeypatch.setattr(nav, "navigate_to_goal", observe)
    recovered = dispatched = False
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(orch.handle_traffic_publicity_step, 19000)
        try:
            assert entered.wait(3), channel
            during = orch.get_runtime_snapshot()["stop_in_flight"]
            if interleave == "recover":
                recovered = orch.confirm_recovery("qa", "清理中", 19001)
                try:
                    dispatched, _ = orch.dispatch_patrol_waypoint(1, 2, "qa", 19002)
                except RuntimeError:
                    pass
            elif interleave == "estop":
                orch.trigger_estop("急停优先", 19001, operator_id="qa")
            else:
                orch.takeover_manual("qa", "人工优先", 19001)
            before = orch.get_runtime_snapshot()
        finally:
            release.set()
        try:
            decision = future.result(timeout=5)
        except RuntimeError:
            # 允许旧任务报告被抢占，恢复请求本身不得抢占清理。
            assert interleave != "recover" or recovered or dispatched
        else:
            assert not decision.executed
    assert not expired.is_set() and receipts[-1] == (True, True)
    after = orch.get_runtime_snapshot()
    expected = {"estop": SceneMode.ESTOP, "takeover": SceneMode.MANUAL_OVERRIDE}
    if interleave in expected:
        for state in (before, after):
            assert state["scene"] == expected[interleave].value
            assert state["control_owner"] == ControlOwner.HUMAN.value
    assert not after["stop_unconfirmed_reason"] and after["stop_in_flight"] == 0
    assert all(e.result != "STOP_INCOMPLETE" for e in ports["audit"].order)
    observed = (
        during,
        before["stop_in_flight"],
        recovered,
        dispatched,
        len(attempts),
        after["scene"],
    )
    assert (
        during > 0
        and before["stop_in_flight"] > 0
        and not recovered
        and not dispatched
        and not attempts
        and not nav.active_tasks
        and after["scene"] == expected.get(interleave, SceneMode.FAULT).value
    ), observed


# 顺序与 docs/acceptance/a3u_review_32/stop_225.csv 一致。每组都要先建立活动宣传。
_BRANCHES = {
    "rejected": "command_rejected",
    "stale": "signal_stale",
    "conflict": "command_conflict",
    "missing": "action_missing",
    "switch": "traffic_publicity",
}
_CHANNELS = {
    "stop_tts": ("tts_stopped", "tts"),
    "stop_hal_audio": ("hal_audio_stopped", "hal_audio"),
    "reset_motion": ("motion_reset", "motion_reset"),
}


def _stop_matrix():
    rows = product(
        _BRANCHES, _CHANNELS, ("ok", "false", "raise"),
        ("control", "stop", "estop", "takeover", "estop_failure"),
    )
    for index, row in enumerate(rows, 1):
        yield pytest.param(*row, id=f"M{index:03d}")


@pytest.mark.parametrize("branch,channel,reply,interrupt", list(_stop_matrix()))
def test_stop_matrix(ramp_orchestrator, monkeypatch, branch, channel, reply, interrupt):
    """挂起清理的首个目标回执，独立控制抢占方回执，再核对通道、归属和终态。"""
    orch, ports = ramp_orchestrator
    assert orch.run_self_check(9000, "qa").passed
    if branch in {"stale", "conflict"}:
        assert orch.handle_traffic_publicity_step(10000).executed
    now, command = _cleanup_request(branch, orch, ports)
    if branch == "switch":
        ports["audio"].healthy = False  # 新相位双拒，保留原活动 trace 和动作。
    trace, motion = orch.executor.active_trace_id, orch.executor.active_motion_id
    assert trace and motion
    expected_args = {"stop_tts": (trace,), "reset_motion": (motion,), "stop_hal_audio": ()}
    port = ports["motion" if channel == "reset_motion" else "audio"]
    original = getattr(port, channel)
    field, label = _CHANNELS[channel]
    entered, release, expired = Event(), Event(), Event()
    calls = []

    def controlled(*args):
        calls.append(args)
        if len(calls) == 1:
            entered.set()
            if not release.wait(5):
                expired.set()
            if reply == "raise":
                raise OSError("模拟首次通道异常")
            if reply == "false":
                return False
        return original(*args)

    monkeypatch.setattr(port, channel, controlled)
    nav = ports["nav"]
    submit = Mock(wraps=nav.navigate_to_goal)
    monkeypatch.setattr(nav, "navigate_to_goal", submit)
    emergency = interrupt in {"estop", "estop_failure"}
    # 急停自己的失败必须与旧回执来自不同通道，才能检测互相覆盖。
    other = "reset_motion" if channel != "reset_motion" else "stop_hal_audio"
    other_port = ports["motion" if other == "reset_motion" else "audio"]
    emergency_failures = set()
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(orch.handle_traffic_publicity_step, now, command)
        try:
            assert entered.wait(3), (branch, channel, calls)
            assert calls == [expected_args[channel]]
            assert orch.get_runtime_snapshot()["stop_in_flight"] > 0
            if interrupt == "estop_failure":
                rejected = Mock(return_value=False)
                with monkeypatch.context() as patch:
                    patch.setattr(other_port, other, rejected)
                    orch.trigger_estop("急停", now + 1, operator_id="qa")
                rejected.assert_called_once_with(*expected_args[other])
                emergency_failures.add(_CHANNELS[other][1])
            elif emergency:
                orch.trigger_estop("急停", now + 1, operator_id="qa")
            elif interrupt == "takeover":
                orch.takeover_manual("qa", "人工接管", now + 1)
            elif interrupt == "stop":
                orch.stop_current_execution("qa", now + 1)
            assert len(calls) == (1 if interrupt == "control" else 2)
            assert not orch.confirm_recovery("qa", "仍在清理", now + 2)
            with pytest.raises(RuntimeError):
                orch.dispatch_patrol_waypoint(1, 2, "qa", now + 3)
            submit.assert_not_called()
            before = orch.get_runtime_snapshot()
            offset = len(ports["audit"].order)
        finally:
            release.set()
        if interrupt == "control":
            assert not future.result(timeout=5).executed
        else:
            with pytest.raises(RuntimeError, match="急停|接管|故障|中止|未完全确认"):
                future.result(timeout=5)

    after = orch.get_runtime_snapshot()
    assert not expired.is_set() and before["stop_in_flight"] > 0 and after["stop_in_flight"] == 0
    if emergency or interrupt == "takeover":
        expected = SceneMode.ESTOP if emergency else SceneMode.MANUAL_OVERRIDE
        for state in (before, after):
            assert state["scene"] == expected.value and state["control_owner"] == ControlOwner.HUMAN.value
    else:
        fault = reply != "ok" or (branch == "stale" and interrupt == "control")
        assert orch.scene == (SceneMode.FAULT if fault else SceneMode.PAUSED)

    final_failures = emergency_failures | ({label} if reply != "ok" else set())
    for state, expected_labels in ((before, emergency_failures), (after, final_failures)):
        reason = state["stop_unconfirmed_reason"] or ""
        assert bool(reason) == bool(expected_labels)
        assert {name for _, name in _CHANNELS.values() if name in reason} == expected_labels, reason
    late = ports["audit"].order[offset:]
    failures = [e for e in late if e.result == "STOP_INCOMPLETE"]
    if reply == "ok":
        assert not failures
    else:
        (event,) = failures
        assert event.category == _BRANCHES[branch] and event.human_review_required
        info = event.metadata.get("phase_switch_cleanup", event.metadata)
        for key, _ in _CHANNELS.values():
            assert info[key] is (key != field), info
    if interrupt == "control" and reply == "ok":
        (event,) = [e for e in late if e.category == _BRANCHES[branch]]
        info = event.metadata.get("phase_switch_cleanup", event.metadata)
        assert all(info[key] is True for key, _ in _CHANNELS.values())
    if final_failures:
        if emergency:
            ports["safety"].emergency.software_emergency_stop = False
        ports["audio"].healthy = ports["motion"].healthy = True
        assert not orch.confirm_recovery("qa", "未核清", now + 4)

"""C07/C08 跨层反例。只注入设备输入、RPC 回执、停止时序和审计故障。"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractContextManager
from itertools import product
from typing import Any
from unittest.mock import patch

Case = Callable[[], AbstractContextManager[tuple[Any, Any]]]
_STOPS = ("software_emergency_stop", "wired_emergency_stop", "wireless_emergency_stop")
_OPERATOR = "staff_01"


def _confirm(orch, rpc, event):
    return orch.confirm_recovery(
        operator_id=_OPERATOR,
        now_ms=int(rpc.now * 1000),
        event_id=event,
        note="模拟核查现场及设备状态",
    )


def _rows(orch, category):
    return orch._audit.query_recent(limit=2, category=category)


def _held(orch):
    return orch.scene.value == "ESTOP" and orch.control_owner.value == "HUMAN"


def _clear_frame(safety, rpc):
    rpc.now += 5.1
    safety.update_ros_emergency_payload({"data": dict.fromkeys(_STOPS, False)})


def _estop_trial(orch, rpc, stop, alarm, bad):
    """E1 首次受理后插入新上升沿。分别观察旧授权的副作用与最终状态。"""
    safety = orch._safety
    orch.trigger_estop(
        reason="模拟初次急停", now_ms=2000, operator_id=_OPERATOR, trigger_software=True
    )
    old = orch.pending_recovery_event_id
    if not (
        old
        and _held(orch)
        and _confirm(orch, rpc, old) is False
        and _held(orch)
        and rpc.commands == [True, False]
        and safety.software_estop_release_pending is True
    ):
        return "未建立 E1 解除待确认状态"

    data = dict.fromkeys(_STOPS, False)
    data[stop] = True
    if alarm:
        data[alarm] = bad
    try:
        safety.update_ros_emergency_payload({"data": data})
    except ValueError:
        if not alarm:
            return "拒收合法急停帧"
    else:
        if alarm:
            return "未拒绝非法附加告警"
    state = safety.get_emergency_state()
    if not (
        getattr(state, stop) is True
        and state.is_triggered is True
        and safety.software_estop_release_pending is False
        and _held(orch)
    ):
        return "未保留急停或未撤销旧解除"

    denied = _confirm(orch, rpc, old) is False and _held(orch)
    _clear_frame(safety, rpc)
    denied_after_clear = _confirm(orch, rpc, old) is False and _held(orch)
    if not (
        denied
        and denied_after_clear
        and rpc.commands.count(False) == 1
        and not _rows(orch, "manual_recovery")
    ):
        return f"E1 重放 RPC={rpc.commands}，全清后={orch.scene.value}"
    if stop != "software_emergency_stop":
        return ""

    # 不能靠永远拒绝所有请求过关。新授权只能发起解除，再等下一帧确认。
    new = orch.pending_recovery_event_id
    if not new or new == old:
        return "新软件急停未签发独立授权"
    if not (
        _confirm(orch, rpc, new) is False
        and _held(orch)
        and rpc.commands.count(False) == 2
        and safety.software_estop_release_pending is True
    ):
        return "E2 未等待新鲜状态"
    _clear_frame(safety, rpc)
    if not (
        _confirm(orch, rpc, new) is True
        and orch.scene.value == "IDLE"
        and orch.control_owner.value == "AUTO"
        and orch.pending_recovery_event_id is None
        and rpc.commands.count(False) == 2
        and safety.get_emergency_state().is_triggered is False
        and [r["result"] for r in _rows(orch, "manual_recovery")] == ["RECOVERED"]
    ):
        return "E2 新鲜回读后恢复或审计不符"
    return ""


def check_estop_replay(case: Case) -> tuple[bool, list[str]]:
    from contracts import models

    alarms = getattr(models, "ANCILLARY_EMERGENCY_ALARM_FIELDS", ())
    if len(alarms) != 16 or len(set(alarms)) != 16 or set(_STOPS).intersection(alarms):
        return False, ["附加告警字段不完整或重叠"]
    evidence = []
    passed = True
    for stop, label in zip(_STOPS, ("软件", "有线", "无线")):
        for kind, frames in (
            ("合法", [("", None)]),
            ("混合", list(product(alarms, (1, "false", None)))),
        ):
            failures = []
            for alarm, bad in frames:
                with case() as (orch, rpc):
                    issue = _estop_trial(orch, rpc, stop, alarm, bad)
                    if issue or rpc.unexpected:
                        where = f"{alarm}={bad!r} " if alarm else ""
                        failures.append(where + (issue or f"未建模 RPC {rpc.unexpected}"))
            total = len(frames)
            result = f"{label}{kind}帧通过 {total - len(failures)}/{total}"
            if failures:
                passed = False
                result += f"（首例 {failures[0]}）"
            evidence.append(result)
    return passed, evidence


_EVIDENCE = "模拟核实缺号任务已停止"
_TARGET_EVIDENCE = "模拟核实目标201已停止"


def _ack(orch, event, evidence, when):
    return orch.acknowledge_unknown_nav_cleared(
        operator_id=_OPERATOR, event_id=event, evidence=evidence, note=evidence, now_ms=when
    )


def _clearances(orch):
    return [r for r in _rows(orch, "unknown_nav_cleared") if r["result"] == "CLEARED"]


def _pending(orch):
    snap = orch.get_runtime_snapshot()
    return snap["pending_unknown_nav_event_id"], snap["pending_unknown_nav"]


def _bound_record(orch, event, original, when):
    rows = _clearances(orch)
    if len(rows) != 1:
        return False
    row = rows[0]
    meta = row.get("metadata", {})
    target = meta.get("target", {})
    return (
        row.get("timestamp_ms") == when
        and row.get("site_id") == orch.config.site_id
        and meta.get("operator_id") == _OPERATOR
        and meta.get("orchestrator_event_id") == event
        and meta.get("adapter_event_id") == original["event_id"]
        and (target.get("map_id"), target.get("target_id")) == (2, 201)
        and _pending(orch) == (None, None)
        and orch._nav.get_pending_unknown_nav() is None
    )


def _try_resume(orch, rpc):
    """即便核销返回失败，仍用当前恢复号尝试恢复、实际重派，检查副作用。"""
    rpc.now += 5.1
    event = orch.pending_recovery_event_id
    recovered = _confirm(orch, rpc, event) if event else False
    try:
        receipt = orch.dispatch_patrol_waypoint(
            map_id=2, target_id=202, operator_id=_OPERATOR, now_ms=int(rpc.now * 1000) + 1
        )
    except RuntimeError:
        receipt = (False, "")
    return (
        recovered is False
        and receipt[0] is False
        and receipt[1] == ""
        and orch.scene.value == "FAULT"
        and not orch.active_nav_task_id
        and not _rows(orch, "manual_recovery")
    )


def _replace_submission(nav, rpc, original, target):
    # 从真实适配器独立核清第一笔，再通过同一端口制造另一笔 504。
    if (
        nav.acknowledge_unknown_submission_cleared(
            event_id=original["event_id"], operator_id=_OPERATOR, evidence=_EVIDENCE, now_ms=4000
        )
        is not True
    ):
        return None
    rpc.nav_timeouts = 2
    accepted, task = nav.navigate_to_goal(2, target)
    second = nav.get_pending_unknown_nav()
    if (
        accepted is True
        and task == ""
        and second
        and second.get("event_id")
        and second["event_id"] != original["event_id"]
        and (second["map_id"], second["target_id"]) == (2, target)
        and rpc.goals == [(2, 201), (2, target)]
    ):
        return second
    return None


def _interrupt_clearance(orch, event, fault):
    """只在目标调用成功返回前插入停止，或仅使 CLEARED 写入失败。"""
    hits = 0
    if fault == "stop":
        port, method = orch._nav, "acknowledge_unknown_submission_cleared"
        clear = getattr(port, method)

        def interrupt(**kwargs):
            nonlocal hits
            result = clear(**kwargs)
            if result is True:
                hits += 1
                orch.stop_current_execution(operator_id=_OPERATOR, now_ms=5001, reason="核销中停止")
            return result

    else:
        port, method = orch._audit, "append_event"
        append = getattr(port, method)

        def interrupt(entry):
            nonlocal hits
            if entry.category != "unknown_nav_cleared" or entry.result != "CLEARED":
                return append(entry)
            hits += 1
            if fault == "raise":
                raise OSError("模拟核销审计写入失败")
            return False

    with patch.object(port, method, interrupt):
        result = _ack(orch, event, _EVIDENCE, 5000)
    return result, hits


def _nav_trial(orch, rpc, fault, target=201, evidence=_EVIDENCE):
    accepted, task = orch.dispatch_patrol_waypoint(
        map_id=2, target_id=201, operator_id=_OPERATOR, now_ms=2000
    )
    orch.stop_current_execution(operator_id=_OPERATOR, now_ms=3000, reason="停止并待核清")
    event, goal = _pending(orch)
    nav = orch._nav
    original = nav.get_pending_unknown_nav()
    if not (
        accepted is False
        and task == ""
        and rpc.goals == [(2, 201)]
        and orch.scene.value == "FAULT"
        and event
        and goal
        and original
        and original.get("event_id")
        and not _clearances(orch)
        and all((g["map_id"], g["target_id"]) == (2, 201) for g in (goal, original))
    ):
        return "未建立 201 双层待核记录"
    if fault == "control":
        if not (
            _ack(orch, event, evidence, 5000) is True
            and _bound_record(orch, event, original, 5000)
            and _ack(orch, event, evidence, 6000) is False
            and _bound_record(orch, event, original, 5000)
            and rpc.goals == [(2, 201)]
        ):
            return "当前事件未唯一核销或重放未拒绝"
        return ""

    expected = original
    if fault == "mismatch":
        expected = _replace_submission(nav, rpc, original, target)
        if expected is None:
            return "第二笔独立未知提交未建立"
        result = _ack(orch, event, evidence, 5000)
    else:
        result, hits = _interrupt_clearance(orch, event, fault)
        if not hits:
            return "故障注入未命中"
    issues = []
    if result is not False or _clearances(orch):
        issues.append(f"误核销={result}，CLEARED={len(_clearances(orch))}")
    retained = _pending(orch) == (event, goal) and nav.get_pending_unknown_nav() == expected
    if not retained:
        issues.append("待核记录丢失或错配")
    goals = [(2, 201), (2, target)] if fault == "mismatch" else [(2, 201)]
    if not _try_resume(orch, rpc) or rpc.goals != goals:
        issues.append(f"恢复或重派未阻断 RPC={rpc.goals}")
    if retained and (nav.get_pending_unknown_nav() != expected or _pending(orch) != (event, goal)):
        issues.append("恢复尝试后记录不一致")
    if fault != "mismatch":
        # 故障已撤下，使用同一笔提交重新核查。不能用空记录或永久锁定通过门禁。
        when = int(rpc.now * 1000) + 2
        if not (
            _ack(orch, event, _EVIDENCE, when) is True
            and _bound_record(orch, event, original, when)
            and rpc.goals == goals
        ):
            issues.append("重试未唯一结算")
    return "，".join(issues)


def check_nav_clearance(case: Case) -> tuple[bool, list[str]]:
    trials = (
        ("当前号核销及重放", "control", 201, _EVIDENCE),
        ("当前号点名核销及重放", "control", 201, _TARGET_EVIDENCE),
        ("201→203", "mismatch", 203, _EVIDENCE),
        ("201→201", "mismatch", 201, _EVIDENCE),
        ("201→201 点名", "mismatch", 201, _TARGET_EVIDENCE),
        ("核销中停止", "stop", 201, _EVIDENCE),
        ("审计异常", "raise", 201, _EVIDENCE),
        ("审计返回 False", "false", 201, _EVIDENCE),
    )
    evidence = []
    passed = True
    for label, fault, target, note in trials:
        with case() as (orch, rpc):
            issue = _nav_trial(orch, rpc, fault, target, note)
            if rpc.unexpected:
                issue += f" 未建模 RPC {rpc.unexpected}"
            evidence.append(f"{label}={issue or '通过'}")
            passed = passed and not issue
    return passed, evidence
